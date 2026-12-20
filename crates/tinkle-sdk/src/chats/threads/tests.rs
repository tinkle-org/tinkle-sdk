use super::*;
use crate::{
    cache_projector::project_messages_to_ops, chats::snapshots::tests::HOLD,
    session_review_tests::support, ChatId, Client, Enrollment, Storage, TrustSource,
};
use rusqlite::{params, Connection};
use std::{sync::Arc, time::Duration};
use tinkle_sdk_storage::CacheOps;
use tokio::sync::Notify;

const OWNER: &str = "user:42";
const DM: &str = "target:user:7";
const ROOM: &str = "target:room:7";
const ROOT: i64 = i64::MAX;

async fn client(db: Arc<Storage>, epoch: u64) -> Client {
    let mut enrollment = Enrollment::new([9; 32], [8; 8], epoch).unwrap();
    enrollment.active_user_id = Some(42);
    let c = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db,
    );
    c.set_principal_user_id(42).await;
    c
}

fn thread(c: &Client) -> MessageThread {
    c.chat(ChatId::User(7)).unwrap().thread(ROOT).unwrap()
}

fn message(key: &str, id: i64, seq: i64) -> p::Message {
    p::Message {
        target: Some(canonical(key).unwrap()),
        message_id: id,
        from_id: if id == 2 { 42 } else { 7 },
        accept_seq: Some(seq),
        message: format!("body {seq}"),
        body_revision: Some(1),
        reply_to: (id != ROOT).then_some(p::MessageReplyHeader {
            thread_root_id: ROOT,
            reply_to_message_id: ROOT,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn seed(db: &Storage, key: &str) {
    let messages = [
        message(key, ROOT, 1),
        message(key, 9, 3),
        message(key, 2, 8),
    ];
    let ops = project_messages_to_ops(key, &messages, &Default::default()).unwrap();
    db.apply_journal_page_fenced(OWNER, key, &ops, 50, 0)
        .unwrap();
}

fn summary(sql: &Connection, deployment: &str, key: &str, inbox: Option<i64>, outbox: Option<i64>) {
    sql.execute(
        "INSERT INTO recipient_threads_v1 VALUES(?,?,?,?,2,?,?)",
        params![OWNER, deployment, key, ROOT, inbox, outbox],
    )
    .unwrap();
}

fn markers(page: &LocalThreadPage) -> (Option<i32>, Option<i64>, Option<i64>) {
    (
        page.total_count,
        page.read_inbox_max_id,
        page.read_outbox_max_id,
    )
}

#[tokio::test]
async fn offline_reopen_keeps_scoped_counts_and_independent_markers_without_progress() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("threads.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    {
        let db = open();
        let c = client(db.clone(), 1).await;
        let deployment = c.recipient_deployment().await.unwrap();
        let sql = Connection::open(&path).unwrap();
        seed(&db, DM);
        seed(&db, ROOM);
        summary(&sql, &deployment, DM, Some(9), Some(0));
        summary(&sql, &deployment, ROOM, Some(0), None);
    }
    let db = open();
    let c = client(db.clone(), 1).await;
    let proof = db.capture_dialog_scope(OWNER).unwrap();
    let dm = thread(&c);
    let head = dm.local_summary().await.unwrap();
    assert_eq!(head.root_id, ROOT);
    assert_eq!(head.root.as_ref().unwrap().text, "body 1");
    assert!(head.replies.is_empty() && head.older.is_none());
    assert_eq!(markers(&head), (Some(2), Some(9), Some(0)));
    let page = dm.local_messages(None, 1).await.unwrap();
    assert_eq!(page.revision, head.revision);
    assert_eq!(markers(&page), markers(&head));
    assert_eq!(page.replies[0].message_id, 2);
    let last = dm.local_messages(page.older, 1).await.unwrap();
    assert_eq!(last.replies[0].message_id, 9);
    assert!(last.older.is_none());
    assert_eq!(last.coverage, LocalCoverage::Partial);
    let room = c.chat(ChatId::Room(7)).unwrap().thread(ROOT).unwrap();
    assert_eq!(
        markers(&room.local_summary().await.unwrap()),
        (Some(2), Some(0), None)
    );
    let other = client(db.clone(), 2).await;
    let page = thread(&other).local_messages(None, 10).await.unwrap();
    assert_eq!(markers(&page), (None, None, None));
    assert!(page.root.is_some() && page.replies.len() == 2);
    assert!(db.capture_dialog_scope(OWNER).unwrap() == proof);
    assert_eq!(db.load_journal(OWNER, DM).unwrap(), Some(50));
    assert!(!c.is_connected().await && c.tracked_targets().await.is_empty());
}

#[tokio::test]
async fn continuations_reject_other_threads_clients_admissions_and_revisions() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, DM);
    let c = client(db.clone(), 1).await;
    let dm = thread(&c);
    assert!(dm.local_messages(None, 0).await.is_err());
    assert!(dm.local_messages(None, 101).await.is_err());
    let cursor = dm.local_messages(None, 1).await.unwrap().older.unwrap();
    let other = client(db.clone(), 1).await;
    for wrong in [
        dm.chat.thread(9).unwrap(),
        c.chat(ChatId::Room(7)).unwrap().thread(ROOT).unwrap(),
        thread(&other),
    ] {
        assert!(wrong.local_messages(Some(cursor.clone()), 1).await.is_err());
    }
    assert!(dm.local_messages(Some("2".into()), 1).await.is_err());
    let nested = dm.chat.thread(9).unwrap().local_summary().await.unwrap();
    assert!(nested.root.is_none());
    c.set_principal_user_id(43).await;
    c.set_principal_user_id(42).await;
    assert!(dm.local_summary().await.is_err());
    let dm = thread(&c);
    assert!(dm.local_messages(Some(cursor), 1).await.is_err());
    let cursor = dm.local_messages(None, 1).await.unwrap().older.unwrap();
    let mut moved = message(DM, 9, 3);
    moved.body_revision = Some(2);
    moved.reply_to.as_mut().unwrap().thread_root_id = 100;
    let ops = project_messages_to_ops(DM, &[moved], &Default::default()).unwrap();
    db.apply_journal_page_fenced(OWNER, DM, &ops, 51, 0)
        .unwrap();
    assert!(dm.local_messages(Some(cursor), 1).await.is_err());
    let current = dm.local_messages(None, 10).await.unwrap();
    assert!(current.replies.iter().map(|m| m.message_id).eq([2]));
}

#[tokio::test]
async fn withheld_marker_and_root_retire_held_reads_and_hide_dependencies() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("threads.sqlite");
    let writer = Storage::open(path.to_str().unwrap()).unwrap();
    seed(&writer, DM);
    let c = client(Arc::new(Storage::open(path.to_str().unwrap()).unwrap()), 1).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let sql = Connection::open(path).unwrap();
    summary(&sql, &deployment, DM, None, Some(2));
    let dm = thread(&c);
    assert_eq!(
        markers(&dm.local_summary().await.unwrap()),
        (Some(2), None, Some(2))
    );
    for (id, cursor) in [(2, 51), (ROOT, 52)] {
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), dm.local_messages(None, 10));
        let change = async {
            gates.0.notified().await;
            let ops = CacheOps {
                body_invalidations: vec![(DM.into(), id, 2)],
                ..Default::default()
            };
            writer
                .apply_journal_page_fenced(OWNER, DM, &ops, cursor, 0)
                .unwrap();
            gates.1.notify_one();
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(read, change) })
                .await
                .unwrap();
        assert!(matches!(result, Err(TinkleError::Sync(_))));
        let page = dm.local_messages(None, 10).await.unwrap();
        assert_eq!(markers(&page), (None, None, None));
        if id == ROOT {
            assert_eq!(page.coverage, LocalCoverage::Unknown);
            assert!(page.root.is_none() && page.replies.is_empty() && page.older.is_none());
        } else {
            assert!(page.root.is_some());
            assert!(page.replies.iter().map(|m| m.message_id).eq([9]));
            summary(&sql, &deployment, DM, Some(9), None);
        }
    }
}

#[tokio::test]
async fn stale_membership_and_superseded_bodies_cannot_support_a_marker() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("threads.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    seed(&db, DM);
    let c = client(db, 1).await;
    let sql = Connection::open(path).unwrap();
    let dm = thread(&c);
    let deployment = c.recipient_deployment().await.unwrap();
    summary(&sql, &deployment, DM, None, Some(2));
    let mut moved = message(DM, 2, 8);
    moved.reply_to.as_mut().unwrap().thread_root_id = 123;
    sql.execute(
        "UPDATE messages SET proto=? WHERE message_id=2",
        [moved.encode_to_vec()],
    )
    .unwrap();
    let first = dm.local_messages(None, 1).await.unwrap();
    assert_eq!(markers(&first), (None, None, None));
    assert!(first.replies.is_empty() && first.older.is_some());
    let last = dm.local_messages(first.older, 1).await.unwrap();
    assert_eq!(last.replies[0].message_id, 9);
    assert_eq!(markers(&last), (None, None, None));
    sql.execute("UPDATE messages SET body_revision=2 WHERE message_id=9", [])
        .unwrap();
    assert!(dm.local_messages(None, 2).await.unwrap().replies.is_empty());
    let mut root = message(DM, ROOT, 1);
    root.ttl_period = 5;
    sql.execute(
        "UPDATE messages SET proto=? WHERE message_id=?",
        params![root.encode_to_vec(), ROOT],
    )
    .unwrap();
    let hidden = dm.local_messages(None, 1).await.unwrap();
    assert!(hidden.root.is_none() && hidden.replies.is_empty() && hidden.older.is_none());
}
