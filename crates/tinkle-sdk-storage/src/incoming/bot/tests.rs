use super::*;
use crate::{
    create_bot_inbox,
    incoming::{test_bot, test_bot_db, Consumer},
    reopen_bot_inbox,
};
use std::sync::Arc;
use tinkle_sdk_schema::proto::{target::Kind, Target};

fn message(peer: i64, id: i64) -> Message {
    Message {
        from_id: peer,
        target: Some(Target {
            kind: Some(Kind::UserId(peer)),
        }),
        message_id: id,
        accept_seq: Some(id),
        message: "/start".into(),
        ..Default::default()
    }
}

fn apply(db: &Storage, inbox: &Inbox, m: &Message) -> Result<(), StorageError> {
    let mut conn = db.lock()?;
    let tx = conn.transaction()?;
    enqueue(&tx, inbox, m)?;
    tx.commit()?;
    Ok(())
}

#[test]
fn arrivals_rollback_and_merge_without_reopening_completed_work() {
    let (_dir, database) = test_bot_db();
    let db = database.storage();
    let inbox = test_bot(db);
    let mut first = message(8, 9);
    {
        let mut conn = db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        enqueue(&tx, &inbox, &first).unwrap();
        tx.rollback().unwrap();
    }
    assert_eq!(inbox.next_work(db).unwrap(), None);
    apply(db, &inbox, &first).unwrap();
    let original = inbox.next_work(db).unwrap().unwrap();
    apply(db, &inbox, &message(2, 9)).unwrap();
    for revision in [Some(4), Some(4), None, Some(2)] {
        first.body_revision = revision;
        apply(db, &inbox, &first).unwrap();
    }
    first.accept_seq = Some(10);
    first.body_revision = Some(5);
    assert!(apply(db, &inbox, &first).is_err());
    assert!(inbox.prepare_reply(db, &original, "old", 1).is_err());
    assert!(inbox.finish_work(db, &original).is_err());
    let current = inbox.next_work(db).unwrap().unwrap();
    assert_eq!(current.peer, 8);
    assert_eq!(current.body_revision, Some(4));
    inbox.finish_work(db, &current).unwrap();
    first.accept_seq = Some(9);
    apply(db, &inbox, &first).unwrap();
    let second = inbox.next_work(db).unwrap().unwrap();
    assert_eq!(second.peer, 2);
    inbox.finish_work(db, &second).unwrap();
    assert_eq!(inbox.next_work(db).unwrap(), None);
}

#[test]
fn interrupted_reply_survives_reopen_and_fences_replaced_worker() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bot.sqlite");
    let database = create_bot_inbox(&path).unwrap();
    let db = database.storage();
    let inbox = test_bot(db);
    let mut m = message(7, 2);
    apply(db, &inbox, &m).unwrap();
    let work = inbox.next_work(db).unwrap().unwrap();
    let text = "  exact\nreply 🐦 ";
    let key = i64::MIN;
    assert!(inbox.prepare_reply(db, &work, text, 0).is_err());
    assert!(inbox.prepare_reply(db, &work, "\n ", key).is_err());
    assert!(inbox
        .prepare_reply(db, &work, &"x".repeat(MAX_REPLY_BYTES + 1), key)
        .is_err());
    inbox.prepare_reply(db, &work, text, key).unwrap();
    for (body, candidate) in [(text, key), ("changed", key), (text, 1)] {
        assert!(inbox.prepare_reply(db, &work, body, candidate).is_err());
    }
    assert!(inbox.finish_work(db, &work).is_err());
    assert!(inbox.confirm_reply(db, &work, 1).is_err());
    let replacement = test_bot(db);
    assert!(inbox.next_work(db).is_err());
    assert!(inbox.pending_reply(db, &work).is_err());
    assert!(inbox.confirm_reply(db, &work, key).is_err());
    assert!(apply(db, &inbox, &message(9, 1)).is_err());
    m.body_revision = Some(3);
    apply(db, &replacement, &m).unwrap();
    drop(database);

    let database = reopen_bot_inbox(&path).unwrap();
    let db = database.storage();
    let inbox = test_bot(db);
    let current = inbox.next_work(db).unwrap().unwrap();
    assert!(current.reply_pending);
    assert_eq!(current.body_revision, Some(3));
    let reply = inbox.pending_reply(db, &current).unwrap();
    assert_eq!(reply.key, key);
    assert!(reply.text == text);
    let mut changed = current.clone();
    changed.accept_seq += 1;
    assert!(inbox.confirm_reply(db, &changed, key).is_err());
    inbox.confirm_reply(db, &current, key).unwrap();
    assert!(inbox.pending_reply(db, &current).is_err());
    let stripped: bool = db
        .lock()
        .unwrap()
        .query_row(
            "SELECT reply_text IS NULL FROM bot_inbox_v1 WHERE reply_key=?1",
            [key],
            |r| r.get(0),
        )
        .unwrap();
    assert!(stripped);
    apply(db, &inbox, &m).unwrap();
    assert_eq!(inbox.next_work(db).unwrap(), None);
    apply(db, &inbox, &message(9, 1)).unwrap();
    let next = inbox.next_work(db).unwrap().unwrap();
    assert!(inbox.prepare_reply(db, &next, text, key).is_err());
    inbox.prepare_reply(db, &next, text, 1).unwrap();
    inbox.confirm_reply(db, &next, 1).unwrap();
}

#[test]
fn fenced_head_read_blocks_claim_on_another_connection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bot.sqlite");
    let database = create_bot_inbox(&path).unwrap();
    let db = database.storage();
    let inbox = test_bot(db);
    apply(db, &inbox, &message(7, 2)).unwrap();
    let work = inbox.next_work(db).unwrap();

    let reopened = reopen_bot_inbox(&path).unwrap();
    let other = reopened.storage();
    other
        .lock()
        .unwrap()
        .execute_batch("PRAGMA busy_timeout=0")
        .unwrap();
    let cache = other.cache_principal_incarnation("user:42").unwrap();
    let replace = || {
        Inbox::claim(
            other,
            42,
            "test",
            Consumer::Bot(Arc::new(|| true)),
            cache,
            false,
            || true,
        )
    };
    inbox
        .with_bot_head(db, |_, head| {
            // The worker and FIFO head were already checked; keep the read-only operation open.
            assert_eq!(head.map(|(_, work)| work), work);
            assert!(matches!(replace(), Err(StorageError::Unavailable(e)) if e.contains("locked")));
            Ok(())
        })
        .unwrap();

    let replacement = replace().unwrap();
    assert!(matches!(
        inbox.next_work(db),
        Err(StorageError::CacheScopeChanged)
    ));
    assert_eq!(replacement.next_work(other).unwrap(), work);
}

#[test]
fn capacity_blocks_new_work_but_not_duplicates() {
    let (_dir, database) = test_bot_db();
    let db = database.storage();
    let inbox = test_bot(db);
    {
        let mut conn = db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        for id in 1..=MAX_PENDING {
            enqueue(&tx, &inbox, &message(7, id)).unwrap();
        }
        tx.commit().unwrap();
    }
    let extra = message(7, MAX_PENDING + 1);
    assert!(apply(db, &inbox, &extra).is_err());
    apply(db, &inbox, &message(7, 1)).unwrap();
    let first = inbox.next_work(db).unwrap().unwrap();
    inbox.finish_work(db, &first).unwrap();
    apply(db, &inbox, &extra).unwrap();
}

#[test]
fn operator_dismissal_preserves_uncertainty_and_key_without_blocking_the_queue() {
    let (_dir, database) = test_bot_db();
    let db = database.storage();
    let inbox = test_bot(db);
    for id in [1, 2] {
        apply(db, &inbox, &message(7, id)).unwrap();
    }
    let first = inbox.next_work(db).unwrap().unwrap();
    inbox.prepare_reply(db, &first, "pending", 37).unwrap();
    assert!(inbox.dismiss_unconfirmed_reply(db, &first).is_err());
    let pending = inbox.next_work(db).unwrap().unwrap();
    inbox.dismiss_unconfirmed_reply(db, &pending).unwrap();
    assert!(inbox.confirm_reply(db, &pending, 37).is_err());
    let uncertain: bool = db
        .lock()
        .unwrap()
        .query_row(
            "SELECT finished=2 AND reply_text IS NULL FROM bot_inbox_v1 WHERE reply_key=37",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(uncertain);
    apply(db, &inbox, &message(7, 1)).unwrap();
    let next = inbox.next_work(db).unwrap().unwrap();
    assert_eq!(next.message_id, 2);
    assert!(inbox.prepare_reply(db, &next, "changed", 37).is_err());
}
