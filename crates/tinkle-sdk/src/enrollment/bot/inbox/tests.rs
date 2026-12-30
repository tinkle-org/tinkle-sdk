use super::*;
use crate::{
    bot_runtime::{BotSnapshot, BotStore},
    client::incoming::peer::Peer,
    session_review_tests::support,
    SecretBlob, SecureStoreError,
};
use prost::Message as _;
use std::{sync::Mutex, time::Duration};
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tokio::time::timeout;
use zeroize::Zeroizing;

// The enrollment tests exercise staging and activation. Start here with that
// durable tuple and require the actual Returning proof, initialization and echo.
#[derive(Default)]
struct Protected(Mutex<Option<SecretBlob>>, crate::CancelToken);

#[async_trait::async_trait]
impl BotStore for Protected {
    fn inbox_retirement(&self, revision: u64) -> Option<crate::CancelToken> {
        (revision == 1).then(|| self.1.clone())
    }

    async fn load(&self) -> Result<BotSnapshot, SecureStoreError> {
        Ok(BotSnapshot {
            revision: 1,
            record: self
                .0
                .lock()
                .unwrap()
                .as_ref()
                .map(|r| SecretBlob::new(r.expose_secret().into())),
        })
    }
    async fn replace(&self, _: u64, _: Option<&SecretBlob>) -> Result<(), SecureStoreError> {
        Err(SecureStoreError)
    }
}

async fn host(peer: &Peer) -> BotHost {
    let store = Arc::new(Protected::default());
    let mut host = BotHost::new(peer.config(), support::trust(), store.clone()).unwrap();
    let mut record = host.fresh().unwrap();
    record.operation_id = peer.status().operation_id.clone();
    record.status = Some(peer.status().clone());
    record.key = Some(host.epoch.secret(Zeroizing::new([9; 32])).unwrap());
    let slot = super::super::Slot {
        current: record,
        previous: None,
        token_binding: Zeroizing::new([0; 32]),
    };
    *store.0.lock().unwrap() = Some(slot.encode().unwrap());
    host.admit(1, &slot.current).await.unwrap();
    host
}

fn incoming(id: i64, revision: i64) -> p::Message {
    p::Message {
        message_id: id,
        target: Some(tinkle_sdk_schema::sync::target_from_parts("user", 7).unwrap()),
        from_id: 7,
        accept_seq: Some(id),
        body_revision: Some(revision),
        message: format!("/start {revision}"),
        ..Default::default()
    }
}

async fn receive(inbox: &mut BotInbox<'_>) -> BotMessage {
    match timeout(Duration::from_secs(10), inbox.next())
        .await
        .unwrap()
        .unwrap()
    {
        BotDelivery::Message(m) => m,
        _ => panic!("unexpected gap"),
    }
}

fn storage() -> (tempfile::TempDir, BotInboxStorage) {
    let dir = tempfile::tempdir().unwrap();
    let db = BotInboxStorage::create(&dir.path().join("inbox")).unwrap();
    (dir, db)
}

#[test]
fn bot_inbox_rejects_human_files_and_missing_retained_state() {
    let dir = tempfile::tempdir().unwrap();
    let human_path = dir.path().join("human");
    let human = Storage::open(human_path.to_str().unwrap()).unwrap();
    let human_id = human.authored_cache_identity().unwrap();
    assert!(BotInboxStorage::create(&human_path).is_err());
    assert!(BotInboxStorage::open_existing(&human_path).is_err());
    assert!(Storage::open_existing(human_path.to_str().unwrap(), &human_id).is_ok());

    let bot_path = dir.path().join("bot");
    assert!(BotInboxStorage::open_existing(&bot_path).is_err());
    assert!(!bot_path.exists());
    let bot = BotInboxStorage::create(&bot_path).unwrap();
    let bot_id = bot.0.storage().authored_cache_identity().unwrap();
    drop(bot);
    assert!(Storage::open(bot_path.to_str().unwrap()).is_err());
    assert!(Storage::open_existing(bot_path.to_str().unwrap(), &bot_id).is_err());
    assert_eq!(
        BotInboxStorage::open_existing(&bot_path)
            .unwrap()
            .0
            .storage()
            .authored_cache_identity()
            .unwrap(),
        bot_id,
    );
    rusqlite::Connection::open(&bot_path)
        .unwrap()
        .execute("DELETE FROM meta WHERE key='media_encoding'", [])
        .unwrap();
    assert!(BotInboxStorage::open_existing(&bot_path).is_err());
    assert!(Storage::open(bot_path.to_str().unwrap()).is_err());
}

#[tokio::test]
async fn failed_first_claim_does_not_consume_new_consumer() {
    use DirectMessageStart::*;
    let peer = Peer::for_user(17).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inbox");
    let db = BotInboxStorage::create(&path).unwrap();
    let injector = rusqlite::Connection::open(&path).unwrap();
    injector
        .execute_batch(
            "CREATE TRIGGER fail_claim BEFORE INSERT ON incoming_stream_v1
             BEGIN SELECT RAISE(ABORT, 'test claim failure'); END;",
        )
        .unwrap();
    let mut bot = host(&peer).await;
    assert!(matches!(
        bot.direct_messages(db.clone(), NewConsumer).await,
        Err(BotError::Storage)
    ));
    injector.execute_batch("DROP TRIGGER fail_claim").unwrap();
    let inbox = bot.direct_messages(db, NewConsumer).await.unwrap();
    assert!(matches!(
        inbox.binding.record().await.unwrap().phase,
        Phase::Setup(p::DirectMessageRecoveryBaselineReason::Initial, _)
    ));
    drop(inbox);

    let replacement = BotInboxStorage::create(&dir.path().join("replacement")).unwrap();
    let mut inbox = bot.direct_messages(replacement, NewConsumer).await.unwrap();
    assert!(matches!(
        inbox.next().await.unwrap(),
        BotDelivery::Gap { .. }
    ));
    drop(inbox);
    bot.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn close_reports_failure_of_a_cancelled_inbox_claim() {
    let peer = Peer::for_user(17).await;
    let mut bot = host(&peer).await;
    let (dir, db) = storage();
    let writer = rusqlite::Connection::open(dir.path().join("inbox")).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    {
        let open = bot.direct_messages(db, DirectMessageStart::NewConsumer);
        tokio::pin!(open);
        assert!(futures_util::poll!(&mut open).is_pending());
    }
    assert!(bot.inbox_claims.pending.is_some());
    writer.execute_batch("ROLLBACK").unwrap();

    assert_eq!(bot.close().await, Err(BotError::Storage));
    let claims: i64 = writer
        .query_row("SELECT count(*) FROM incoming_stream_v1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(claims, 0);
    assert!(bot.inbox_claims.pending.is_none());
    bot.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn uncertain_bot_reply_is_durable_before_dispatch_and_only_retries_the_original_key() {
    use DirectMessageStart::*;
    let peer = Peer::for_user(17).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inbox");
    let db = BotInboxStorage::create(&path).unwrap();
    let sends = Arc::new(Mutex::new(Vec::new()));
    let observed = sends.clone();
    let file = path.clone();
    peer.configure(|c| {
        c.arrival_at_offer = Some(incoming(8, 1));
        c.dialog = Some(incoming(8, 1));
        c.send = Some(Arc::new(move |request| {
            let db = rusqlite::Connection::open_with_flags(
                &file,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let recorded: bool = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM bot_inbox_v1
                 WHERE principal='user:17' AND peer=7 AND message_id=8
                 AND finished=0 AND reply_key=? AND reply_text=?)",
                    (request.idempotency_key, &request.message),
                    |r| r.get(0),
                )
                .unwrap();
            assert!(
                recorded && request.idempotency_key != 0 && request.message == " exact reply 🐦 "
            );
            assert_eq!(request.target, incoming(8, 1).target);
            let mut sent = observed.lock().unwrap();
            sent.push(request.encode_to_vec());
            if sent.len() == 1 {
                return HandlerOutcome::error(syntra_core::ErrorCode::Unavailable, "interrupted");
            }
            HandlerOutcome::Payload(
                p::SendMessageResponse {
                    message: Some(p::Message {
                        from_id: 17,
                        message: request.message,
                        ..incoming(50, 1)
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        }));
    });
    let mut original = host(&peer).await;
    let mut first = original.direct_messages(db, NewConsumer).await.unwrap();
    let job = receive(&mut first).await;
    assert_eq!(
        (job.message_id(), job.peer_id(), job.text()),
        (8, 7, Some("/start 1"))
    );
    assert!(!job.reply_pending());
    assert!(first.reply(&job, " exact reply 🐦 ".into()).await.is_err());
    assert!(first.finish(&job).await.is_err());
    assert!(first.reply(&job, "substitution".into()).await.is_err());
    drop(first);
    original.close().await.unwrap();
    let mut replacement = host(&peer).await;
    let mut second = replacement
        .direct_messages(BotInboxStorage::open_existing(&path).unwrap(), Resume)
        .await
        .unwrap();
    assert!(second.retry_reply(&job).await.is_err());
    let pending = receive(&mut second).await;
    assert!(pending.reply_pending());
    assert_eq!(pending.text(), None);
    assert_eq!(sends.lock().unwrap().len(), 1);
    assert_eq!(second.retry_reply(&pending).await.unwrap(), Some(50));
    assert!(second.retry_reply(&pending).await.is_err());
    {
        let sent = sends.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert!(sent[0] == sent[1]);
    }
    peer.append(incoming(8, 2));
    peer.append(incoming(9, 1));
    peer.configure(|c| c.dialog = None);
    let next = receive(&mut second).await;
    assert_eq!((next.message_id(), next.text()), (9, None));
    assert!(second.reply(&next, "not authorized".into()).await.is_err());
    second.finish(&next).await.unwrap();
    assert_eq!(peer.trace().confirmed, [1, 2, 3]);
    assert!(peer.trace().methods.iter().all(|m| matches!(
        m.as_str(),
        rpc::GET_MESSAGES
            | rpc::SEND_MESSAGE
            | tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE
    )));
    assert_eq!(sends.lock().unwrap().len(), 2);
    drop(second);
    replacement.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn worker_replacement_fences_late_delivery_and_confirmation() {
    let peer = Peer::for_user(17).await;
    let (_dir, db) = storage();
    let mut first = host(&peer).await;
    let mut consumer = first
        .direct_messages(db.clone(), DirectMessageStart::NewConsumer)
        .await
        .unwrap();
    peer.configure(|c| {
        c.arrival_at_offer = Some(incoming(10, 1));
        c.dialog = Some(incoming(10, 1));
    });
    let job = receive(&mut consumer).await;
    consumer.finish(&job).await.unwrap();
    let mut second = host(&peer).await;
    let mut replacement = second
        .direct_messages(db, DirectMessageStart::Resume)
        .await
        .unwrap();
    peer.configure(|c| c.dialog = Some(incoming(11, 1)));
    peer.publish(incoming(11, 1)).await.unwrap();
    assert!(consumer.next().await.is_err());
    assert_eq!(peer.trace().confirmed, [1]);
    drop(consumer);
    first.close().await.unwrap();
    let new_job = receive(&mut replacement).await;
    assert_eq!(new_job.message_id(), 11);
    assert_eq!(peer.trace().confirmed, [1, 2]);
    assert!(replacement.finish(&job).await.is_err());
    replacement.finish(&new_job).await.unwrap();
    drop(replacement);
    second.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn a_gap_is_not_bot_work_and_only_an_explicit_reset_skips_the_missed_interval() {
    let peer = Peer::for_user(17).await;
    let mut host = host(&peer).await;
    let (_dir, db) = storage();
    let mut consumer = host
        .direct_messages(db, DirectMessageStart::Resume)
        .await
        .unwrap();
    peer.append(incoming(1, 1));
    let BotDelivery::Gap { gap_id } = consumer.next().await.unwrap() else {
        panic!()
    };
    assert!(peer.trace().offers.is_empty());
    assert!(consumer.accept_gap(gap_id + 1).await.is_err());
    consumer.accept_gap(gap_id).await.unwrap();
    peer.configure(|c| {
        c.arrival_at_offer = Some(incoming(2, 1));
        c.dialog = Some(incoming(2, 1));
    });
    let job = receive(&mut consumer).await;
    assert_eq!(job.message_id(), 2);
    assert_eq!(peer.trace().confirmed, [2]);
    assert_eq!(peer.trace().baseline_confirmed, [1]);
    peer.configure(|c| c.dialog = None);
    assert!(consumer
        .reply(&job, "no longer readable".into())
        .await
        .is_err());
    assert_eq!(receive(&mut consumer).await.text(), None);
    assert!(!peer.trace().methods.iter().any(|m| m == rpc::SEND_MESSAGE));
    drop(consumer);
    host.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn overflow_resumes_from_the_last_commit_without_rebasing_or_repeating_work() {
    let peer = Peer::for_user(17).await;
    let (_dir, db) = storage();
    let mut first = host(&peer).await;
    let mut inbox = first
        .direct_messages(db.clone(), DirectMessageStart::NewConsumer)
        .await
        .unwrap();
    peer.configure(|c| {
        c.arrival_at_offer = Some(incoming(1, 1));
        c.dialog = Some(incoming(1, 1));
    });
    let work = receive(&mut inbox).await;
    // Hold the bot's first job while the bounded connection inbox fills.
    for _ in 0..40 {
        peer.publish_raw(vec![18, 0]).await.unwrap();
    }
    timeout(Duration::from_secs(5), async {
        loop {
            let queue = inbox.stream.as_ref().unwrap().queue();
            assert!(queue.data_messages <= 32);
            if queue.control_messages != 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    inbox.finish(&work).await.unwrap();
    assert!(matches!(inbox.next().await, Err(BotError::RecoveryNeeded)));
    assert_eq!(peer.trace().confirmed, [1]);
    drop(inbox);
    first.close().await.unwrap();
    peer.append(incoming(2, 1));
    peer.configure(|c| c.dialog = Some(incoming(2, 1)));
    let mut replacement = host(&peer).await;
    let mut inbox = replacement
        .direct_messages(db, DirectMessageStart::Resume)
        .await
        .unwrap();
    assert_eq!(receive(&mut inbox).await.message_id(), 2);
    let trace = peer.trace();
    assert_eq!(trace.offers.len(), 1);
    assert!(trace.pages.contains(&(1, 42)));
    assert_eq!(trace.confirmed, (1..=42).collect::<Vec<_>>());
    drop(inbox);
    replacement.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn invalid_live_delivery_retires_the_offer_without_consuming_the_next_message() {
    let peer = Peer::for_user(17).await;
    let mut first = host(&peer).await;
    let (_dir, db) = storage();
    let mut inbox = first
        .direct_messages(db, DirectMessageStart::NewConsumer)
        .await
        .unwrap();
    peer.configure(|c| {
        c.arrival_at_offer = Some(incoming(1, 1));
        c.dialog = Some(incoming(1, 1));
    });
    let job = receive(&mut inbox).await;
    inbox.finish(&job).await.unwrap();
    peer.publish_raw(vec![18, 0, 18, 0]).await.unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(5), inbox.next()).await.unwrap(),
        Err(BotError::InvalidReply)
    ));
    assert!(matches!(
        timeout(Duration::from_secs(5), inbox.next()).await.unwrap(),
        Err(BotError::RecoveryNeeded)
    ));
    assert_eq!(peer.trace().confirmed, [1]);
    drop(inbox);
    assert!(matches!(first.owner(), Err(BotError::NotAdmitted)));
    first.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn unresolved_reply_after_withdrawal_allows_explicit_dismissal_but_no_send() {
    let peer = Peer::for_user(17).await;
    let mut owner = host(&peer).await;
    let (_dir, db) = storage();
    let mut inbox = owner
        .direct_messages(db, DirectMessageStart::NewConsumer)
        .await
        .unwrap();
    peer.configure(|c| {
        c.arrival_at_offer = Some(incoming(1, 1));
        c.dialog = Some(incoming(1, 1));
        c.send = Some(Arc::new(|_| {
            HandlerOutcome::error(syntra_core::ErrorCode::Unavailable, "interrupted")
        }));
    });
    let first = receive(&mut inbox).await;
    assert!(inbox.reply(&first, "original".into()).await.is_err());
    peer.configure(|c| c.dialog = None);
    let pending = receive(&mut inbox).await;
    assert!(pending.reply_pending() && pending.text().is_none());
    assert!(inbox.retry_reply(&pending).await.is_err());
    assert!(inbox.finish(&pending).await.is_err());
    inbox.dismiss_unconfirmed_reply(&pending).await.unwrap();
    peer.configure(|c| c.dialog = Some(incoming(2, 1)));
    peer.publish(incoming(2, 1)).await.unwrap();
    assert_eq!(receive(&mut inbox).await.message_id(), 2);
    assert_eq!(
        peer.trace()
            .methods
            .iter()
            .filter(|m| *m == rpc::SEND_MESSAGE)
            .count(),
        1
    );
    drop(inbox);
    owner.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn denied_lookup_can_be_finished_without_granting_a_reply_or_blocking_new_arrivals() {
    let peer = Peer::for_user(17).await;
    let mut owner = host(&peer).await;
    let (_dir, db) = storage();
    let mut inbox = owner
        .direct_messages(db, DirectMessageStart::NewConsumer)
        .await
        .unwrap();
    peer.configure(|c| {
        c.arrival_at_offer = Some(incoming(1, 1));
        c.lookup_denied = true;
    });
    let denied = receive(&mut inbox).await;
    assert_eq!(denied.text(), None);
    assert!(inbox.reply(&denied, "not authorized".into()).await.is_err());
    inbox.finish(&denied).await.unwrap();
    peer.configure(|c| {
        c.lookup_denied = false;
        c.dialog = Some(incoming(2, 1));
    });
    peer.publish(incoming(2, 1)).await.unwrap();
    let job = receive(&mut inbox).await;
    assert_eq!(job.message_id(), 2);
    inbox.revoked.cancel();
    assert!(matches!(
        inbox.finish(&job).await,
        Err(BotError::NotAdmitted)
    ));
    assert!(matches!(inbox.next().await, Err(BotError::NotAdmitted)));
    assert!(!peer.trace().methods.iter().any(|m| m == rpc::SEND_MESSAGE));
    drop(inbox);
    owner.close().await.unwrap();
    peer.close().await;
}

#[tokio::test]
async fn cancelled_stream_wait_requires_a_fresh_connection_and_keeps_the_durable_cut() {
    let peer = Peer::for_user(17).await;
    let (_dir, db) = storage();
    let mut first = host(&peer).await;
    let mut inbox = first
        .direct_messages(db.clone(), DirectMessageStart::NewConsumer)
        .await
        .unwrap();
    tokio::select! {
        _ = inbox.next() => panic!("empty stream produced a delivery"),
        _ = peer.wait(|trace| trace.pages.contains(&(0,0))) => (),
    }
    assert!(matches!(
        timeout(Duration::from_secs(5), inbox.next()).await.unwrap(),
        Err(BotError::RecoveryNeeded)
    ));
    drop(inbox);
    first.close().await.unwrap();
    peer.append(incoming(3, 1));
    peer.configure(|c| c.dialog = Some(incoming(3, 1)));
    let mut second = host(&peer).await;
    let mut resumed = second
        .direct_messages(db, DirectMessageStart::Resume)
        .await
        .unwrap();
    assert_eq!(receive(&mut resumed).await.message_id(), 3);
    assert_eq!(peer.trace().offers.len(), 1);
    assert_eq!(peer.trace().confirmed, [1]);
    drop(resumed);
    second.close().await.unwrap();
    peer.close().await;
}
