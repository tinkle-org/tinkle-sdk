//! Returning over loopback, with the same SQLite file across worker lifetimes.
use super::peer::Peer;
use crate::push_enrollment;
struct Consent;
#[async_trait::async_trait]
impl crate::mobile_push::PushPlatform for Consent {
    async fn consent(&self, owner: i64) -> Result<Option<f64>, TinkleError> {
        Ok((owner == 42).then_some(1.0))
    }
    fn token(&self, _: i64) -> Result<Option<Vec<u8>>, TinkleError> {
        unreachable!()
    }
    fn store_token(&self, _: i64, _: Option<Vec<u8>>) -> Result<(), TinkleError> {
        unreachable!()
    }
}
use crate::{
    ChatId, Client, CloudSyncStatus, DirectMessageRecoveryState as State,
    DirectMessageRecoveryStatus, DirectMessageStart as Start, Storage, TinkleError,
};
use prost::Message as _;
use rusqlite::{Connection, OpenFlags};
use std::{future::Future, sync::Arc, time::Duration};
use tinkle_sdk_schema::{
    methods::{connectionservice::KEEP_ALIVE, updatesservice::LIST_UPDATES},
    proto::{self as p, DirectMessageRecoveryBaselineReason as Reason},
};

async fn bounded(test: impl Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(40), Box::pin(test))
        .await
        .expect("incoming recovery did not settle");
}

fn text(id: i64, revision: i64) -> p::Message {
    p::Message {
        target: Some(p::Target {
            kind: Some(p::target::Kind::UserId(7)),
        }),
        from_id: 7,
        message_id: id,
        accept_seq: Some(id),
        body_revision: Some(revision),
        message: format!("body {revision}"),
        ..Default::default()
    }
}

fn room() -> p::Message {
    p::Message {
        target: Some(p::Target {
            kind: Some(p::target::Kind::ChatId(7)),
        }),
        ..text(8, 9)
    }
}

struct Cache(tempfile::TempDir);

impl Cache {
    async fn restored(&self, peer: &Peer) -> Client {
        let path = self.0.path().join("messages.sqlite");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let client = Client::new_sqlite(
            peer.config(),
            crate::session_review_tests::support::source(),
            Arc::new(db),
        );
        push_enrollment::restore_status(
            &client,
            &crate::session_review_tests::support::trust(),
            peer.status().clone(),
        )
        .await;
        client
    }

    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    async fn open(&self, peer: &Peer) -> Client {
        let path = self.0.path().join("messages.sqlite");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        peer.client(Arc::new(db)).await
    }

    async fn start(&self, peer: &Peer, start: Start) -> Client {
        let client = self.open(peer).await;
        client.start_foreground_sync().await.unwrap();
        client
            .start_direct_message_recovery(42, start)
            .await
            .unwrap();
        client
    }

    // Separate reader: an uncommitted application transaction is not evidence.
    fn scalar(&self, query: &str) -> i64 {
        let path = self.0.path().join("messages.sqlite");
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row(query, [], |row| row.get(0))
            .unwrap()
    }

    fn arrivals(&self) -> i64 {
        self.scalar("SELECT count(*) FROM incoming_arrivals_v1")
    }
}

async fn until(client: &Client, state: State) -> DirectMessageRecoveryStatus {
    let stream = client.subscribe_direct_message_recovery(42).await.unwrap();
    loop {
        let status = stream.next().await.unwrap().expect("observer ended");
        if status.state == state {
            stream.stop();
            return status;
        }
    }
}

async fn caught_up(client: &Client) {
    let stream = client.subscribe_sync_status(42).await.unwrap();
    loop {
        if stream.next().await.unwrap().unwrap() == CloudSyncStatus::CaughtUp {
            break;
        }
    }
    stream.stop();
}

async fn close(client: Client) {
    client.close().await;
}

#[tokio::test]
async fn recipient_live_and_paged_replay_share_one_arrival_without_a_reader() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        peer.configure(|c| {
            c.dialog = Some(text(8, 1));
            c.update = Some(text(8, 1));
        });
        let client = cache.restored(&peer).await;
        client.start_committed_sync().await.unwrap();
        caught_up(&client).await;
        assert!(peer.trace().methods.iter().any(|m| m == LIST_UPDATES));
        assert_eq!(
            cache.scalar(
                "SELECT count(*) FROM recipient_updates_v1
                 WHERE principal='user:42' AND checkpoint=CAST('next' AS BLOB)"
            ),
            1
        );
        assert_eq!(cache.arrivals(), 1);

        let generation = client.session_generation().unwrap();
        let before = generation.dialogs.revision();
        peer.notify(text(8, 1)).await;
        generation.dialogs.changed_since(before).await;
        assert_eq!(cache.arrivals(), 1);
        client
            .start_direct_message_recovery(42, Start::NewConsumer)
            .await
            .unwrap();
        until(&client, State::Ready).await;
        let payload = br#"{"v":1,"account_id":"42","target_id":"7","target_kind":"user","message_ids":[8],"event_id":"overlap"}"#;
        let envelope = crate::parse_push_payload(payload).unwrap();
        let manager = crate::PushManager::new(client.clone());
        let sql = Connection::open(cache.0.path().join("messages.sqlite")).unwrap();
        sql.execute_batch("CREATE TRIGGER interrupt_push BEFORE UPDATE ON background_sync_jobs
            WHEN NEW.state='done' BEGIN SELECT RAISE(ABORT,'hold completion'); END").unwrap();
        let (wake, publish, demand) = tokio::join!(
            manager.process_push(envelope.clone()), peer.publish(text(8, 1)), client.request_sync(42)
        );
        publish.unwrap();
        demand.unwrap();
        assert!(matches!(wake, crate::PushOutcome::Deferred { reason } if reason == "transient:complete"));
        assert_eq!(cache.arrivals(), 1);
        sql.execute_batch("DROP TRIGGER interrupt_push; UPDATE background_sync_jobs SET updated_at=1 WHERE job_id='push:overlap'").unwrap();
        assert!(matches!(manager.process_push(envelope).await, crate::PushOutcome::Committed { .. }));
        assert_eq!(cache.scalar("SELECT attempts FROM background_sync_jobs WHERE state='done' AND job_id='push:overlap'"), 2);
        assert_eq!(cache.scalar("SELECT count(*) FROM recipient_updates_v1 WHERE checkpoint=CAST('next' AS BLOB)"), 1);
        peer.wait(|t| t.confirmed.contains(&1)).await;
        caught_up(&client).await;
        let at = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs_f64();
        let hint = crate::mobile_push::Hint::capture(&client, payload, at, Some(42), &Consent).await.unwrap().unwrap();
        let before = peer.trace().methods.iter().filter(|m| m.ends_with("/GetMessages")).count();
        assert!(client.mobile_wake(42, &hint, &Consent, Duration::from_secs(5)).await.unwrap());
        assert!(client.take_push_notice(42, &hint, &Consent).await.unwrap());
        assert!(!client.take_push_notice(42, &hint, &Consent).await.unwrap());
        assert_eq!(peer.trace().methods.iter().filter(|m| m.ends_with("/GetMessages")).count(), before);
        let delayed = br#"{"v":1,"account_id":"42","target_id":"7","target_kind":"user","message_ids":[8],"event_id":"delayed"}"#;
        let later = crate::mobile_push::Hint::capture(&client, delayed, at, Some(42), &Consent).await.unwrap().unwrap();
        assert!(client.mobile_wake(42, &later, &Consent, Duration::from_secs(5)).await.unwrap());
        assert_eq!(peer.trace().methods.iter().filter(|m| m.ends_with("/GetMessages")).count(), before + 1);
        caught_up(&client).await;
        assert!(!client.take_push_notice(42, &later, &Consent).await.unwrap());
        assert_eq!(cache.scalar("SELECT count(*) FROM background_sync_jobs WHERE kind='notice'"), 1);
        drop(manager);
        drop(sql);
        close(client).await;

        // Same acceptance, edited projection, then the original body on page two.
        peer.append(text(8, 1));
        peer.append(text(8, 2));
        peer.append(text(8, 1));
        let client = cache.start(&peer, Start::Resume).await;
        until(&client, State::Ready).await;
        let trace = peer.wait(|t| t.confirmed.contains(&4)).await;
        assert!(trace.pages.contains(&(1, 4)));
        assert!(trace.pages.contains(&(3, 4)));
        assert_eq!(trace.confirmed, [1, 2, 3, 4]);
        caught_up(&client).await;
        close(client).await;

        let before = peer.trace().methods;
        let offline = cache.open(&peer).await;
        let late = offline.subscribe_chat_revisions(42).await.unwrap();
        let revision = late.next().await.unwrap().unwrap();
        late.stop();
        let chats = offline.local_chats(10).await.unwrap();
        assert_eq!(chats.revision, revision.revision);
        assert_eq!(chats.chats.len(), 1);
        let head = &chats.chats[0];
        assert_eq!(head.target_key, "target:user:7");
        assert_eq!((head.top_message, head.unread_count), (8, 1));
        assert!(!head.read_state_pending);
        let dm = offline.chat(ChatId::User(7)).unwrap();
        let history = dm.local_messages(10).await.unwrap();
        assert_eq!(history.messages.len(), 1);
        let m = &history.messages[0];
        assert_eq!((m.message_id, m.from_id, m.body_revision), (8, 7, Some(2)));
        assert_eq!(m.text, "body 2");
        assert_eq!(cache.arrivals(), 1);
        assert_eq!(peer.trace().methods, before);
        close(offline).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn held_push_lookup_yields_to_live_delivery_and_reopens_before_job_completion() {
    bounded(async {
        use tinkle_sdk_schema::methods::messagesservice::GET_MESSAGES;
        const PAYLOAD: &[u8] = br#"{"v":1,"account_id":"42","target_id":"7","target_kind":"user","message_ids":[8],"event_id":"held"}"#;
        const CLAIM: &str = "SELECT attempts FROM background_sync_jobs WHERE principal='user:42'
            AND job_id='push:held' AND state='claimed' AND claimed_by IS NOT NULL";
        const JOURNAL: &str = "SELECT coalesce(max(cursor),0) FROM checkpoints
            WHERE principal='user:42' AND stream='target:user:7'";
        const RECIPIENT: &str = "SELECT CASE checkpoint WHEN CAST('cut' AS BLOB) THEN 0
            WHEN CAST('next' AS BLOB) THEN 1 ELSE -1 END
            FROM recipient_updates_v1 WHERE principal='user:42'";
        const DM_ADVANCED: &str = "SELECT checkpoint<>baseline FROM incoming_stream_v1
            WHERE principal='user:42'";
        const BODY: &str = "SELECT body_revision FROM messages WHERE principal='user:42'
            AND conversation_key='target:user:7' AND message_id=8";
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.restored(&peer).await;
        client.start_committed_sync().await.unwrap();
        // The initial recipient cut retires pre-cut live disclosure proofs.
        // Establish a fresh Returning socket before racing the next addition.
        caught_up(&client).await;
        close(client).await;
        let client = cache.restored(&peer).await;
        client.start_committed_sync().await.unwrap();
        client.start_direct_message_recovery(42, Start::NewConsumer).await.unwrap();
        until(&client, State::Ready).await;
        caught_up(&client).await;
        assert_eq!(cache.scalar("SELECT coalesce(sum(unread_count),0) FROM dialogs"), 0);
        assert_eq!(cache.arrivals(), 0);
        // Only the held push response supplies revision three.
        let (release, hold) = tokio::sync::oneshot::channel();
        peer.configure(|c| c.hold_lookup = Some((text(8, 3), hold)));
        let path = cache.0.path().join("messages.sqlite");
        Connection::open(&path).unwrap().execute_batch(
            "CREATE TRIGGER interrupt_push BEFORE UPDATE ON background_sync_jobs
             WHEN NEW.job_id='push:held' AND NEW.state='done'
             BEGIN SELECT RAISE(ABORT,'hold completion'); END"
        ).unwrap();
        let manager = crate::PushManager::new(client.clone());
        let envelope = crate::parse_push_payload(PAYLOAD).unwrap();
        let overlap = async {
            peer.wait(|t| t.methods.iter().any(|m| m == GET_MESSAGES)).await;
            assert_eq!(cache.scalar(CLAIM), 1);
            let generation = client.session_generation().unwrap();
            let before = generation.dialogs.revision();
            peer.notify(text(8, 1)).await;
            generation.dialogs.changed_since(before).await;
            assert_eq!(cache.arrivals(), 1);
            assert_eq!(cache.scalar(BODY), 1);
            assert_eq!(cache.scalar(JOURNAL), 0);
            assert_eq!(cache.scalar(RECIPIENT), 0);
            assert_eq!(cache.scalar(DM_ADVANCED), 0);
            assert!(peer.trace().confirmed.is_empty());

            peer.configure(|c| {
                c.dialog = Some(text(8, 1));
                c.update = Some(text(8, 1));
                c.edit = Some((37, text(8, 2)));
            });
            let (published, scan) = tokio::join!(peer.publish(text(8, 1)), client.request_sync(42));
            assert_eq!(published.unwrap(), 1);
            scan.unwrap();
            peer.wait(|t| t.confirmed.contains(&1)).await;
            caught_up(&client).await;
            assert_eq!(cache.scalar(JOURNAL), 37);
            assert_eq!(cache.scalar(RECIPIENT), 1);
            assert_eq!(cache.scalar(DM_ADVANCED), 1);
            assert_eq!(cache.scalar(BODY), 2);
            assert_eq!(cache.scalar(CLAIM), 1);
            release.send(()).unwrap();
        };
        let (wake, ()) = tokio::join!(manager.process_push(envelope), overlap);
        assert!(matches!(&wake, crate::PushOutcome::Deferred { reason } if reason == "transient:complete"), "{wake:?}");
        caught_up(&client).await;
        let check_progress = || {
            assert_eq!(cache.arrivals(), 1);
            assert_eq!(cache.scalar(BODY), 3);
            assert_eq!(cache.scalar(JOURNAL), 37);
            assert_eq!(cache.scalar(RECIPIENT), 1);
            assert_eq!(cache.scalar(DM_ADVANCED), 1);
            assert_eq!(cache.scalar("SELECT unread_count FROM dialogs WHERE peer_id=7 AND read_state_pending=0"), 1);
        };
        check_progress();
        assert_eq!(cache.scalar(CLAIM), 1);
        drop(manager);
        close(client).await;
        check_progress();
        assert_eq!(cache.scalar(CLAIM), 1);
        let resumed = peer.trace().methods.len();
        peer.append(text(8, 1));
        let client = cache.restored(&peer).await;
        client.start_foreground_sync().await.unwrap();
        client.start_direct_message_recovery(42, Start::Resume).await.unwrap();
        until(&client, State::Ready).await;
        caught_up(&client).await;
        peer.wait(|t| t.confirmed.contains(&2)).await;
        assert!(peer.trace().pages.contains(&(1, 2)));
        let at = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs_f64();
        let hint = crate::mobile_push::Hint::capture(&client, PAYLOAD, at, Some(42), &Consent).await.unwrap().unwrap();
        assert_eq!(cache.scalar(CLAIM), 1);
        check_progress();
        assert!(!client.take_push_notice(42, &hint, &Consent).await.unwrap());
        Connection::open(path).unwrap().execute_batch(
            "DROP TRIGGER interrupt_push;
             UPDATE background_sync_jobs SET updated_at=1 WHERE job_id='push:held'"
        ).unwrap();
        assert!(client.mobile_wake(42, &hint, &Consent, Duration::from_secs(5)).await.unwrap());
        caught_up(&client).await;
        assert_eq!(cache.scalar("SELECT attempts FROM background_sync_jobs WHERE job_id='push:held' AND state='done'"), 2);
        let (a, b) = tokio::join!(
            client.take_push_notice(42, &hint, &Consent),
            client.take_push_notice(42, &hint, &Consent)
        );
        assert_ne!(a.unwrap(), b.unwrap());
        assert_eq!(cache.scalar("SELECT count(*) FROM background_sync_jobs WHERE kind='notice'"), 1);
        check_progress();
        let history = client.chat(ChatId::User(7)).unwrap().local_messages(10).await.unwrap();
        assert_eq!(history.messages.len(), 1);
        assert_eq!(history.messages[0].text, "body 3");
        assert_eq!(peer.trace().confirmed, [1, 2]);
        assert!(!peer.trace().methods[resumed..].iter().any(|m| m == LIST_UPDATES));
        close(client).await;
        peer.close().await;
    }).await;
}

#[tokio::test]
async fn retry_of_lost_offer_keeps_the_original_cut_and_recovers_its_suffix() {
    bounded(async {
        let peer = Peer::new().await;
        peer.append(text(7, 1));
        peer.configure(|c| {
            c.lose_next_offer = true;
            c.arrival_at_offer = Some(text(8, 1));
        });
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        until(&client, State::Ready).await;
        let trace = peer.wait(|t| t.confirmed.contains(&2)).await;
        assert_eq!(trace.offers, [(Reason::Initial, 1); 2]);
        assert_eq!(trace.selectors[0], trace.selectors[1]);
        assert_eq!(trace.baseline_confirmed, [1]);
        assert!(trace.pages.contains(&(1, 2)));
        assert_eq!(trace.confirmed, [2]);
        assert_eq!(cache.arrivals(), 1);
        assert_eq!(
            cache.scalar("SELECT message_id FROM incoming_arrivals_v1"),
            8
        );
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn retry_of_failed_claim_preserves_first_use() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.open(&peer).await;
        client.start_foreground_sync().await.unwrap();
        let db = Connection::open(cache.0.path().join("messages.sqlite")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER interrupt_claim BEFORE INSERT ON incoming_stream_v1
             BEGIN SELECT RAISE(ABORT,'interrupted claim'); END;",
        )
        .unwrap();

        assert!(matches!(
            client
                .start_direct_message_recovery(42, Start::NewConsumer)
                .await,
            Err(TinkleError::CursorStore(_))
        ));
        assert_eq!(cache.scalar("SELECT count(*) FROM incoming_stream_v1"), 0);

        db.execute_batch("DROP TRIGGER interrupt_claim").unwrap();
        client
            .start_direct_message_recovery(42, Start::NewConsumer)
            .await
            .unwrap();
        assert_eq!(
            cache.scalar("SELECT count(*) FROM incoming_stream_v1 WHERE gap IS NOT NULL"),
            0
        );
        until(&client, State::Ready).await;
        assert_eq!(peer.trace().offers, [(Reason::Initial, 0)]);
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn lost_confirmation_reopens_after_the_commit_not_the_last_ack() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        until(&client, State::Ready).await;
        peer.configure(|c| c.lose_next_confirm = true);
        peer.publish(text(8, 1)).await.unwrap();
        peer.wait(|t| t.lost.contains(&1)).await;
        assert_eq!(cache.arrivals(), 1);
        assert_eq!(
            cache.scalar("SELECT checkpoint<>baseline FROM incoming_stream_v1"),
            1
        );
        close(client).await;
        peer.append_raw(
            p::DirectMessageRecoveryEntry {
                entry: Some(p::direct_message_recovery_entry::Entry::Advance(
                    Default::default(),
                )),
            }
            .encode_to_vec(),
        );
        let client = cache.start(&peer, Start::Resume).await;
        until(&client, State::Ready).await;
        let trace = peer.wait(|t| t.confirmed.contains(&2)).await;
        assert_eq!(trace.offers, [(Reason::Initial, 0)]);
        assert!(trace.pages.contains(&(1, 2)));
        assert!(!trace.pages.contains(&(0, 2)));
        assert_eq!(trace.confirmed, [2]);
        assert_eq!(cache.arrivals(), 1);
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn missing_and_expired_positions_require_the_current_gap_decision() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.start(&peer, Start::Resume).await;
        let first = until(&client, State::Gap).await.gap_id.unwrap();
        assert!(first > 0);
        assert!(peer.trace().offers.is_empty());
        close(client).await;

        let client = cache.start(&peer, Start::Resume).await;
        assert_eq!(until(&client, State::Gap).await.gap_id, Some(first));
        assert!(matches!(
            client.accept_direct_message_gap(42, first + 1).await,
            Err(TinkleError::Sync(_))
        ));
        assert!(peer.trace().offers.is_empty());
        client.accept_direct_message_gap(42, first).await.unwrap();
        until(&client, State::Ready).await;
        close(client).await;

        peer.append(text(7, 1));
        peer.append(text(8, 1));
        peer.configure(|c| c.retention_floor = 1);
        let client = cache.start(&peer, Start::Resume).await;
        let second = until(&client, State::Gap).await.gap_id.unwrap();
        assert_ne!(first, second);
        assert!(matches!(
            client.accept_direct_message_gap(42, first).await,
            Err(TinkleError::Sync(_))
        ));
        assert_eq!(peer.trace().offers, [(Reason::Gap, 0)]);
        peer.configure(|c| c.arrival_at_offer = Some(text(9, 1)));
        client.accept_direct_message_gap(42, second).await.unwrap();
        until(&client, State::Ready).await;
        let trace = peer.wait(|t| t.confirmed.contains(&3)).await;
        assert!(trace.pages.contains(&(0, 2)));
        assert!(trace.pages.contains(&(2, 3)));
        assert_eq!(trace.offers, [(Reason::Gap, 0), (Reason::Gap, 2)]);
        assert_eq!(trace.confirmed, [3]);
        assert_eq!(cache.arrivals(), 1);
        assert_eq!(
            cache.scalar("SELECT message_id FROM incoming_arrivals_v1"),
            9
        );
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn unknown_baseline_and_non_dm_entry_never_confirm_or_install_progress() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        peer.configure(|c| {
            c.baseline_bytes = Some(p::DirectMessageRecoveryBaseline { reason: 99 }.encode_to_vec())
        });
        let client = cache.start(&peer, Start::NewConsumer).await;
        peer.wait(|trace| !trace.offers.is_empty()).await;
        until(&client, State::Failed).await;
        close(client).await;
        assert!(peer.trace().baseline_confirmed.is_empty());
        assert_eq!(
            cache.scalar("SELECT checkpoint IS NULL FROM incoming_stream_v1"),
            1
        );

        peer.configure(|c| c.baseline_bytes = None);
        let client = cache.start(&peer, Start::Resume).await;
        until(&client, State::Ready).await;
        peer.publish(room()).await.unwrap();
        until(&client, State::Failed).await;
        close(client).await;
        assert!(peer.trace().confirmed.is_empty());
        assert_eq!(cache.arrivals(), 0);
        assert_eq!(
            cache.scalar("SELECT checkpoint=baseline FROM incoming_stream_v1"),
            1
        );
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn unsupported_profile_preserves_ordinary_notifications_and_room_identity() {
    bounded(async {
        let peer = Peer::new().await;
        peer.configure(|c| c.unsupported = true);
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        peer.wait(|t| t.methods.iter().any(|m| m == KEEP_ALIVE))
            .await;
        until(&client, State::Unavailable).await;
        caught_up(&client).await;
        let changes = client.subscribe_chat_revisions(42).await.unwrap();
        changes.next().await.unwrap().unwrap();
        peer.notify(room()).await;
        peer.notify(text(8, 1)).await;
        while cache.scalar(
            "SELECT count(*) FROM messages WHERE principal='user:42' AND message_id=8
             AND conversation_key IN ('target:user:7','target:room:7')",
        ) != 2
        {
            changes.next().await.unwrap().unwrap();
        }
        changes.stop();
        assert!(peer.trace().selectors.is_empty());
        assert_eq!(
            cache.scalar("SELECT count(checkpoint) FROM incoming_stream_v1"),
            0
        );
        close(client).await;
        let offline = cache.open(&peer).await;
        for (id, body) in [(ChatId::User(7), "body 1"), (ChatId::Room(7), "body 9")] {
            let chat = offline.chat(id).unwrap();
            let messages = chat.local_messages(10).await.unwrap().messages;
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].text, body);
        }
        close(offline).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn stopping_a_pending_observer_does_not_retire_recovery() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        until(&client, State::Ready).await;
        assert!(matches!(
            client.subscribe_direct_message_recovery(43).await,
            Err(TinkleError::SignedOut)
        ));
        let observer = client.subscribe_direct_message_recovery(42).await.unwrap();
        assert_eq!(observer.next().await.unwrap().unwrap().state, State::Ready);
        let pending = observer.next();
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
        observer.stop();
        assert!(pending.await.unwrap().is_none());
        peer.publish(text(8, 1)).await.unwrap();
        peer.wait(|t| t.confirmed.contains(&1)).await;
        assert_eq!(cache.arrivals(), 1);
        let late = client.subscribe_direct_message_recovery(42).await.unwrap();
        assert_eq!(late.next().await.unwrap().unwrap().state, State::Ready);
        close(client).await;
        assert!(late.next().await.unwrap().is_none());
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn another_active_session_cannot_adopt_or_reset_the_first_sessions_position() {
    bounded(async {
        let original = Peer::new().await;
        let cache = Cache::new();
        let client = cache.start(&original, Start::NewConsumer).await;
        until(&client, State::Ready).await;
        close(client).await;

        let other = Peer::new().await;
        assert_ne!(original.status().session_id, other.status().session_id);
        let client = cache.open(&other).await;
        client.start_foreground_sync().await.unwrap();
        until(&client, State::Unavailable).await;
        for start in [Start::Resume, Start::NewConsumer] {
            assert!(matches!(
                client.start_direct_message_recovery(42, start).await,
                Err(TinkleError::CursorStore(_))
            ));
        }
        close(client).await;
        assert!(other.trace().selectors.is_empty());
        other.close().await;

        original.append(text(8, 1));
        let client = cache.start(&original, Start::Resume).await;
        until(&client, State::Ready).await;
        let trace = original.wait(|t| t.confirmed.contains(&1)).await;
        assert_eq!(trace.offers, [(Reason::Initial, 0)]);
        assert!(trace.pages.contains(&(0, 1)));
        close(client).await;
        original.close().await;
    })
    .await;
}

#[tokio::test]
async fn negotiation_is_not_stream_permission_and_no_raw_path_controls_it() {
    bounded(async {
        for unavailable in [true, false] {
            let peer = Peer::new().await;
            peer.configure(|c| {
                c.unsupported_stream = unavailable;
                c.denied = !unavailable;
            });
            let cache = Cache::new();
            let client = cache.open(&peer).await;
            assert!(client
                .start_direct_message_recovery(42, Start::NewConsumer)
                .await
                .is_err());
            client.start_foreground_sync().await.unwrap();
            for path in syntra_runtime::recovery::wire::METHODS {
                assert!(matches!(
                    client.call_raw(path, Vec::new(), 1000).await,
                    Err(TinkleError::Configuration(_))
                ));
                assert!(matches!(
                    client
                        .call_raw_cancellable(path, Vec::new(), 1000, &crate::CancelToken::new())
                        .await,
                    Err(TinkleError::Configuration(_))
                ));
            }
            let status = client.subscribe_direct_message_recovery(42).await.unwrap();
            assert_eq!(
                status.next().await.unwrap().unwrap().state,
                State::Unavailable
            );
            assert_eq!(cache.scalar("SELECT count(*) FROM incoming_stream_v1"), 0);
            client
                .start_direct_message_recovery(42, Start::NewConsumer)
                .await
                .unwrap();
            until(
                &client,
                if unavailable {
                    State::Unavailable
                } else {
                    State::Failed
                },
            )
            .await;
            assert!(peer.trace().offers.is_empty());
            assert_eq!(
                cache.scalar("SELECT count(checkpoint) FROM incoming_stream_v1"),
                0
            );
            assert!(peer.trace().confirmed.is_empty());
            status.stop();
            close(client).await;
            peer.close().await;
        }
    })
    .await;
}

#[tokio::test]
async fn withdrawal_fences_a_live_body_and_only_a_settled_prefix_can_advance() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        until(&client, State::Ready).await;
        peer.publish(text(8, 1)).await.unwrap();
        peer.wait(|t| t.confirmed.contains(&1)).await;
        caught_up(&client).await;
        let g = client.session_generation().unwrap();
        let before = g.dialogs.revision();
        peer.withdraw(text(8, 1).target).await;
        g.dialogs.changed_since(before).await;
        let hidden =
            || cache.scalar("SELECT count(*) FROM messages WHERE conversation_key='target:user:7'");
        assert_eq!(hidden(), 0);
        peer.publish(text(8, 2)).await.unwrap();
        until(&client, State::Failed).await;
        assert_eq!(peer.trace().confirmed, [1]);
        assert_eq!(hidden(), 0);
        assert_eq!(cache.arrivals(), 1);
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn losing_the_recovery_lane_never_replaces_the_interactive_session() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        until(&client, State::Ready).await;
        let interactive = client.session_generation().unwrap();
        peer.append(text(8, 1));
        peer.disconnect_stream().await;
        peer.wait(|t| t.pages.contains(&(0, 1))).await;
        peer.wait(|t| t.confirmed.contains(&1)).await;
        until(&client, State::Ready).await;
        assert!(Arc::ptr_eq(
            &interactive,
            &client.session_generation().unwrap()
        ));
        client.suspend().await;
        peer.append(text(9, 1));
        client.resume().await;
        client.reconnect().await.unwrap();
        let current = client.session_generation().unwrap();
        assert!(!Arc::ptr_eq(&current, &interactive));
        assert!(client
            .incoming
            .active
            .borrow()
            .as_ref()
            .is_some_and(|r| r.matches(&client, 42, 0)));
        peer.wait(|t| t.pages.contains(&(1, 2))).await;
        peer.wait(|t| t.confirmed.contains(&2)).await;
        until(&client, State::Ready).await;
        let trace = peer.trace();
        assert_eq!(trace.offers.len(), 1);
        assert_eq!(trace.confirmed, [1, 2]);
        assert_eq!(cache.arrivals(), 2);
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn accepting_a_gap_during_attachment_is_bound_to_exactly_one_decision() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.open(&peer).await;
        client.start_foreground_sync().await.unwrap();
        let observer = client.subscribe_direct_message_recovery(42).await.unwrap();
        client
            .start_direct_message_recovery(42, Start::Resume)
            .await
            .unwrap();
        let pending = observer.next().await.unwrap().unwrap();
        assert_eq!(pending.state, State::Gap);
        let id = pending.gap_id.unwrap();
        let (first, second) = tokio::join!(
            client.accept_direct_message_gap(42, id),
            client.accept_direct_message_gap(42, id)
        );
        assert_ne!(first.is_ok(), second.is_ok());
        until(&client, State::Ready).await;
        assert_eq!(peer.trace().offers, [(Reason::Gap, 0)]);
        assert!(!peer.trace().methods.iter().any(|s| s == LIST_UPDATES));
        client
            .sqlite_storage()
            .unwrap()
            .clear_principal("user:42")
            .unwrap();
        assert!(observer.next().await.unwrap().is_none());
        assert!(client.accept_direct_message_gap(42, id).await.is_err());
        client
            .start_direct_message_recovery(42, Start::NewConsumer)
            .await
            .unwrap();
        let next = until(&client, State::Gap).await;
        assert_ne!(next.gap_id, Some(id));
        assert_eq!(peer.trace().offers.len(), 1);
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn lost_baseline_confirmation_resumes_without_a_second_setup_or_skipped_suffix() {
    bounded(async {
        let peer = Peer::new().await;
        peer.configure(|c| {
            c.lose_next_confirm = true;
            c.arrival_at_offer = Some(text(8, 1));
        });
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        until(&client, State::Ready).await;
        let trace = peer.trace();
        assert_eq!(trace.lost, [0]);
        assert!(trace.baseline_confirmed.is_empty());
        assert_eq!(trace.offers, [(Reason::Initial, 0)]);
        assert_eq!(trace.confirmed, [1]);
        assert_eq!(cache.arrivals(), 1);
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn provider_gap_during_first_use_requires_explicit_consent() {
    bounded(async {
        let peer = Peer::new().await;
        peer.configure(|c| {
            c.baseline_bytes = Some(
                p::DirectMessageRecoveryBaseline {
                    reason: Reason::Gap as i32,
                }
                .encode_to_vec(),
            )
        });
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        let gap = until(&client, State::Gap).await;
        assert!(peer.trace().baseline_confirmed.is_empty());
        assert_eq!(
            cache.scalar("SELECT count(checkpoint) FROM incoming_stream_v1"),
            0
        );
        peer.append(text(7, 1));
        client
            .accept_direct_message_gap(42, gap.gap_id.unwrap())
            .await
            .unwrap();
        until(&client, State::Ready).await;
        assert_eq!(peer.trace().baseline_confirmed, [1]);
        assert_eq!(cache.arrivals(), 0);
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn expiry_of_an_uncertain_attempt_never_moves_the_cut_silently() {
    bounded(async {
        let peer = Peer::new().await;
        peer.configure(|c| {
            c.lose_next_offer = true;
            c.expire_attempt = true;
            c.arrival_at_offer = Some(text(8, 1));
        });
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        let decision = until(&client, State::Gap).await.gap_id.unwrap();
        assert_eq!(peer.trace().offers, [(Reason::Initial, 0)]);
        assert!(peer.trace().baseline_confirmed.is_empty());
        assert_eq!(
            cache.scalar("SELECT count(checkpoint) FROM incoming_stream_v1"),
            0
        );
        assert_eq!(cache.arrivals(), 0);
        client
            .accept_direct_message_gap(42, decision)
            .await
            .unwrap();
        until(&client, State::Ready).await;
        assert_eq!(
            peer.trace().offers,
            [(Reason::Initial, 0), (Reason::Gap, 1)]
        );
        assert_eq!(peer.trace().baseline_confirmed, [1]);
        assert_eq!(cache.arrivals(), 0);
        close(client).await;
        peer.close().await;
    })
    .await;
}

#[tokio::test]
async fn stopping_the_client_withdraws_opt_in_until_a_new_host_request() {
    bounded(async {
        let peer = Peer::new().await;
        let cache = Cache::new();
        let client = cache.start(&peer, Start::NewConsumer).await;
        until(&client, State::Ready).await;
        let before = peer.trace().selectors.len();
        client.stop().await;
        peer.append(text(8, 1));
        client.reconnect().await.unwrap();
        client.start_foreground_sync().await.unwrap();
        caught_up(&client).await;
        let observer = client.subscribe_direct_message_recovery(42).await.unwrap();
        assert_eq!(
            observer.next().await.unwrap().unwrap().state,
            State::Unavailable
        );
        assert_eq!(peer.trace().selectors.len(), before);
        assert_eq!(cache.arrivals(), 0);
        client
            .start_direct_message_recovery(42, Start::Resume)
            .await
            .unwrap();
        until(&client, State::Ready).await;
        assert_eq!(peer.trace().confirmed, [1]);
        assert_eq!(peer.trace().offers, [(Reason::Initial, 0)]);
        observer.stop();
        close(client).await;
        peer.close().await;
    })
    .await;
}
