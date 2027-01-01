//! Synthetic provider evidence, not a claim about provenance in shipping Keychain records.
#[expect(
    dead_code,
    reason = "Returning tests do not use the shared Bootstrap accept helper"
)]
mod support;
#[path = "authored_legacy/writers.rs"]
mod writers;
use prost::Message as _;
use std::sync::{Arc, Mutex};
use syntra_core::secure_channel::{self, Mode, Secret32};
use tinkle_sdk::{
    sending::{AuthoredSendInput as Input, AuthoredSendState as State},
    Client, Enrollment, OutgoingRequest, OutgoingState, SendError, SendRetry, Storage, TrustSource,
};
use tinkle_sdk_schema::proto as p;

const ID: &str = "11111111-1111-4111-8111-111111111111";
const WIRE: &str = "compact-wire-reset-v2";
const DAILY: &str = "reply.7.9007199254740993";

fn peer() -> p::Target {
    p::Target {
        kind: Some(p::target::Kind::UserId(7)),
    }
}

fn daily() -> p::SendMessageRequest {
    p::SendMessageRequest {
        target: Some(peer()),
        message: "  private 😀\n".into(),
        idempotency_key: i64::MAX,
        reply_to: Some(p::ReplyInput {
            daily_id: Some(9_007_199_254_740_993),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn reply() -> p::SendMessageRequest {
    p::SendMessageRequest {
        reply_to: Some(p::ReplyInput {
            reply_to_message_id: 9_007_199_254_740_995,
            thread_root_id: Some(9_007_199_254_740_993),
            ..Default::default()
        }),
        idempotency_key: i64::MIN,
        ..daily()
    }
}

fn returning(epoch: u64) -> TrustSource {
    let status = p::DeviceEnrollmentStatus {
        operation_id: ID.into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: epoch,
        scope: 1,
        state: 2,
        user_id: 42,
        account_auth_epoch: 1,
        expires_at: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
    };
    TrustSource::Returning {
        trust: support::trust(),
        enrollment: Enrollment::from_active_status([9; 32], &status).unwrap(),
    }
}

async fn client(db: Arc<Storage>, epoch: u64) -> Client {
    let c = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        returning(epoch),
        db,
    );
    c.set_principal_user_id(42).await;
    c
}

// Only these fixtures have separately recorded origin evidence.
macro_rules! proven {
    ($client:expr,$account:expr,$db:expr) => {{
        let c = &$client;
        c.sending()
            .legacy_authored_slot(42, peer(), $account)
            .await
            .unwrap()
            .bind_origin(
                42,
                &support::trust(),
                ("127.0.0.1", c.config().primary_port),
                Some(WIRE),
                (&$db, 0),
            )
            .await
            .unwrap()
    }};
}

#[tokio::test]
async fn stale_principal_bootstrap_unproven_epoch_fresh_database_and_wipe_cannot_adopt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let origin = db.authored_cache_identity().unwrap();
    let bootstrap = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        db.clone(),
    );
    bootstrap.set_principal_user_id(42).await;
    assert!(bootstrap
        .sending()
        .legacy_authored_slot(42, peer(), DAILY)
        .await
        .is_err());
    bootstrap.close().await;
    let c = client(db.clone(), 1).await;
    let s = c.sending();
    for account in [
        "reply.07.9007199254740993",
        "reply.8.1",
        "reply.7.0",
        "reply.room:7",
        "reply.user:07",
        "other.user:7",
    ] {
        assert!(s.legacy_authored_slot(42, peer(), account).await.is_err());
    }
    let slot = || s.legacy_authored_slot(42, peer(), DAILY);
    let mut trust = support::trust();
    trust.server_key_id += 1;
    for (owner, t, port) in [
        (42, trust, 1),
        (43, support::trust(), 1),
        (42, support::trust(), 2),
    ] {
        assert!(matches!(
            slot()
                .await
                .unwrap()
                .bind_origin(owner, &t, ("127.0.0.1", port), Some(WIRE), (&origin, 0))
                .await,
            Err(SendError::ScopeChanged)
        ));
    }
    let stale = proven!(c, DAILY, origin);
    c.set_principal_user_id(43).await;
    assert!(s.legacy_authored_slot(43, peer(), DAILY).await.is_err());
    c.set_principal_user_id(42).await;
    assert!(matches!(
        stale.adopt_daily(daily().encode_to_vec()).await,
        Err(SendError::ScopeChanged)
    ));
    for wire in [None, Some("compact-wire-reset-v1")] {
        assert!(slot()
            .await
            .unwrap()
            .bind_origin(42, &support::trust(), ("127.0.0.1", 1), wire, (&origin, 0))
            .await
            .is_err());
    }
    assert!(s.jobs().await.unwrap().is_empty());
    c.close().await;
    let c = client(open(), 1).await;
    assert!(matches!(
        c.sending()
            .prepare_authored_send(
                42,
                peer(),
                "new".into(),
                Input::DailyReply {
                    text: "replacement".into(),
                    author_id: 7,
                    daily_id: 9_007_199_254_740_993
                }
            )
            .await,
        Err(SendError::Conflict)
    ));
    let stale = proven!(c, DAILY, origin);
    db.clear_principal("user:42").unwrap();
    assert!(matches!(
        stale.adopt_daily(daily().encode_to_vec()).await,
        Err(SendError::ScopeChanged)
    ));
    let volatile = client(Arc::new(Storage::open_in_memory().unwrap()), 1).await;
    assert!(matches!(
        volatile
            .sending()
            .legacy_authored_slot(42, peer(), DAILY)
            .await,
        Err(SendError::Storage)
    ));
    volatile.close().await;
    let fresh = client(
        Arc::new(Storage::open(dir.path().join("fresh.db").to_str().unwrap()).unwrap()),
        1,
    )
    .await;
    for c in [&fresh, &c] {
        assert!(c
            .sending()
            .legacy_authored_slot(42, peer(), DAILY)
            .await
            .unwrap()
            .bind_origin(
                42,
                &support::trust(),
                ("127.0.0.1", 1),
                Some(WIRE),
                (&origin, 0)
            )
            .await
            .is_err());
        c.close().await;
    }
}

#[tokio::test]
async fn room_rename_and_receipt_are_atomic_and_retire_the_old_dispatcher() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let origin = db.authored_cache_identity().unwrap();
    let c = client(db.clone(), 1).await;
    let s = c.sending();
    let old = s
        .enqueue(ID.into(), OutgoingRequest::Text(reply()))
        .await
        .unwrap();
    let key = i64::MIN.to_string();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("CREATE TRIGGER interrupt BEFORE INSERT ON outgoing_authored_imports BEGIN SELECT RAISE(ABORT,'interrupted'); END;").unwrap();
    assert!(matches!(
        proven!(c, "reply.user:7", origin)
            .adopt_room(ID, &key, "unconfirmed", old.payload.clone())
            .await,
        Err(SendError::Storage)
    ));
    assert_eq!(s.get(ID.into()).await.unwrap(), old);
    sql.execute_batch("DROP TRIGGER interrupt").unwrap();
    let other = client(open(), 1).await;
    let a = proven!(c, "reply.user:7", origin);
    let b = proven!(other, "reply.user:7", origin);
    let (first, second) = tokio::join!(
        a.adopt_room(ID, &key, "unconfirmed", old.payload.clone()),
        b.adopt_room(ID, &key, "unconfirmed", old.payload.clone())
    );
    let adopted = first.unwrap().unwrap();
    assert_eq!(Some(&adopted), second.unwrap().as_ref());
    assert_eq!(adopted.state, State::Unconfirmed);
    assert_eq!(adopted.revision, old.revision + 1);
    assert_eq!(s.jobs().await.unwrap().len(), 1);
    assert_eq!(
        s.get(adopted.operation_id.clone()).await.unwrap().payload,
        old.payload
    );
    assert!(!db
        .transition_outgoing("user:42", &old, OutgoingState::Dispatching, &[])
        .unwrap());
    assert!(matches!(
        s.enqueue(ID.into(), OutgoingRequest::Text(reply())).await,
        Err(SendError::Conflict)
    ));
    assert!(s
        .resume(
            adopted.operation_id.clone(),
            SendRetry::ExactKeyedRequest,
            None
        )
        .await
        .is_err());
    assert!(!s.discard(adopted.operation_id.clone()).await.unwrap());
    let replacement = client(open(), 2).await;
    assert!(replacement
        .sending()
        .authored_sends(42, peer())
        .await
        .is_err());
    assert!(matches!(
        s.retry_authored_send(42, peer(), adopted.operation_id.clone(), old.revision, None)
            .await,
        Err(SendError::Conflict)
    ));
    sql.execute(
        "UPDATE outgoing_jobs SET payload=?1",
        [daily().encode_to_vec()],
    )
    .unwrap();
    assert!(matches!(
        s.retry_authored_send(42, peer(), adopted.operation_id, adopted.revision, None)
            .await,
        Err(SendError::Conflict)
    ));
    replacement.close().await;
    other.close().await;
    c.close().await;
}

#[tokio::test]
async fn invalid_daily_bytes_and_selector_mismatches_never_form_a_job() {
    let (_dir, db) = disk();
    let origin = db.authored_cache_identity().unwrap();
    let c = client(db, 1).await;
    for n in 0..11 {
        let mut req = daily();
        match n {
            0 => {
                req.target = Some(p::Target {
                    kind: Some(p::target::Kind::UserId(8)),
                })
            }
            1 => req.idempotency_key = 0,
            2 => req.idempotency_key = -1,
            3 => req.reply_to.as_mut().unwrap().daily_id = Some(42),
            4 => req.reply_to.as_mut().unwrap().thread_root_id = Some(1),
            5 => req.message = " ".into(),
            6 => req.schedule_date = Some(5),
            7 => req.message = "a".repeat(65536),
            _ => (),
        }
        let mut bytes = req.encode_to_vec();
        match n {
            8 => bytes.extend([0x18, 1]),       // duplicate key
            9 => bytes.extend([0xf8, 0x07, 1]), // unknown
            10 => bytes.clear(),
            _ => (),
        }
        assert!(matches!(
            proven!(c, DAILY, origin).adopt_daily(bytes).await,
            Err(SendError::InvalidRequest)
        ));
    }
    assert!(c.sending().jobs().await.unwrap().is_empty());
    c.close().await;
}

#[tokio::test]
async fn missing_or_conflicting_room_evidence_fences_replacement_without_consuming_generic_jobs() {
    let (_dir, db) = disk();
    let origin = db.authored_cache_identity().unwrap();
    let c = client(db, 1).await;
    let s = c.sending();
    let old = s
        .enqueue(ID.into(), OutgoingRequest::Text(reply()))
        .await
        .unwrap();
    // Interrupted between SQLite preparation and native journal write; no record to import.
    drop(
        s.legacy_authored_slot(42, peer(), "reply.user:7")
            .await
            .unwrap(),
    );
    assert!(matches!(
        s.prepare_authored_send(
            42,
            peer(),
            "replacement".into(),
            Input::Reply {
                text: "reply".into(),
                message_id: 2,
                thread_root_id: None
            }
        )
        .await,
        Err(SendError::Conflict)
    ));
    assert_eq!(s.get(ID.into()).await.unwrap(), old);
    let mut schedule = reply();
    schedule.idempotency_key = 7;
    schedule.reply_to = None;
    schedule.schedule_date = Some(1);
    assert!(matches!(
        proven!(c, "schedule.user:7", origin)
            .adopt_room(ID, "7", "unconfirmed", schedule.encode_to_vec())
            .await,
        Err(SendError::Conflict)
    ));
    assert_eq!(s.get(ID.into()).await.unwrap(), old);
    assert!(matches!(
        proven!(c, "reply.user:7", origin)
            .adopt_room(ID, "0", "unconfirmed", old.payload)
            .await,
        Err(SendError::InvalidRequest)
    ));
    c.close().await;
}

#[tokio::test]
async fn poll_options_are_exact_and_lagging_mirror_cannot_downgrade_success() {
    let (_dir, db) = disk();
    let origin = db.authored_cache_identity().unwrap();
    let c = client(db.clone(), 1).await;
    let s = c.sending();
    let poll = |second| p::SendMediaRequest {
        target: Some(peer()),
        idempotency_key: -8,
        media: Some(p::MediaSource {
            media: Some(p::media_source::Media::Poll(p::PollSource {
                question: " Who? ".into(),
                answers: [("one", 0), ("二", second)]
                    .into_iter()
                    .map(|(text, n)| p::PollAnswer {
                        text: text.into(),
                        option: vec![n].into(),
                    })
                    .collect(),
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    let old = s
        .enqueue(ID.into(), OutgoingRequest::Media(poll(1)))
        .await
        .unwrap();
    assert!(matches!(
        proven!(c, "poll.user:7", origin)
            .adopt_room(ID, "-8", "unconfirmed", poll(2).encode_to_vec())
            .await,
        Err(SendError::InvalidRequest)
    ));
    assert!(matches!(
        proven!(c, "poll.user:7", origin)
            .adopt_room(ID, "-8", "accepted", old.payload.clone())
            .await,
        Err(SendError::Conflict)
    ));
    assert!(db
        .transition_outgoing("user:42", &old, OutgoingState::Dispatching, &[])
        .unwrap());
    let sent = s.get(ID.into()).await.unwrap();
    assert!(db
        .transition_outgoing("user:42", &sent, OutgoingState::Accepted, &[])
        .unwrap());
    let done = proven!(c, "poll.user:7", origin)
        .adopt_room(ID, "-8", "unconfirmed", old.payload.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.state, State::AcceptedWithheld);
    assert_eq!(done.revision, 3);
    assert!(!done.can_retry && done.can_dismiss);
    assert_eq!(
        s.get(done.operation_id.clone()).await.unwrap().payload,
        old.payload
    );
    s.dismiss_authored_send(42, peer(), done.operation_id, done.revision)
        .await
        .unwrap();
    assert!(proven!(c, "poll.user:7", origin)
        .adopt_room(ID, "-8", "unconfirmed", old.payload)
        .await
        .unwrap()
        .is_none());
    assert!(s
        .enqueue(ID.into(), OutgoingRequest::Media(poll(1)))
        .await
        .is_err());
    c.close().await;
}

#[tokio::test]
async fn schedule_requires_the_matching_pending_result_and_never_rekeys_after_due() {
    let (_dir, db) = disk();
    let origin = db.authored_cache_identity().unwrap();
    let c = client(db.clone(), 1).await;
    let s = c.sending();
    let request = p::SendMessageRequest {
        schedule_date: Some(1),
        reply_to: None,
        idempotency_key: 7,
        ..reply()
    };
    let bytes = request.encode_to_vec();
    assert!(matches!(
        proven!(c, "schedule.user:7", origin)
            .adopt_room(ID, "7", "unconfirmed", bytes.clone())
            .await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        s.enqueue(ID.into(), OutgoingRequest::Text(request.clone()))
            .await,
        Err(SendError::Conflict)
    ));
    c.close().await;
    // The failed handoff keeps its fence. The positive case starts with an existing job.
    let (_other, db) = disk();
    let origin = db.authored_cache_identity().unwrap();
    let c = client(db.clone(), 1).await;
    let s = c.sending();
    let old = s
        .enqueue(ID.into(), OutgoingRequest::Text(request))
        .await
        .unwrap();
    assert!(db
        .transition_outgoing("user:42", &old, OutgoingState::Dispatching, &[])
        .unwrap());
    let sent = s.get(ID.into()).await.unwrap();
    let response = p::SendMessageResponse {
        message: Some(p::Message {
            message_id: 11,
            target: Some(peer()),
            message: reply().message,
            scheduled_state: p::MessageScheduledState::Pending as i32,
            schedule_date: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    assert!(db
        .transition_outgoing("user:42", &sent, OutgoingState::AcceptedPending, &response)
        .unwrap());
    let done = proven!(c, "schedule.user:7", origin)
        .adopt_room(ID, "7", "scheduled", bytes)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.state, State::Scheduled);
    assert!(!done.can_retry && !done.can_dismiss);
    assert_eq!(s.get(done.operation_id).await.unwrap().response, response);
    c.close().await;
}

#[tokio::test]
async fn conflicting_key_and_orphaned_lane_block_import_and_racing_dispatch() {
    let (_dir, db) = disk();
    let origin = db.authored_cache_identity().unwrap();
    let c = client(db.clone(), 1).await;
    let s = c.sending();
    let old = s
        .enqueue(ID.into(), OutgoingRequest::Text(reply()))
        .await
        .unwrap();
    let orphan = p::SendMessageRequest {
        idempotency_key: i64::MAX,
        ..reply()
    };
    s.enqueue(
        "22222222-2222-4222-8222-222222222222".into(),
        OutgoingRequest::Text(orphan),
    )
    .await
    .unwrap();
    assert!(matches!(
        proven!(c, DAILY, origin)
            .adopt_daily(daily().encode_to_vec())
            .await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        proven!(c, "reply.user:7", origin)
            .adopt_room(ID, &i64::MIN.to_string(), "unconfirmed", old.payload)
            .await,
        Err(SendError::Conflict)
    ));
    let prepared = s
        .prepare_authored_send(
            42,
            peer(),
            "poll".into(),
            Input::Poll {
                question: "?".into(),
                answers: vec!["A".into(), "B".into()],
            },
        )
        .await
        .unwrap();
    let stale = s.get(prepared.operation_id).await.unwrap();
    drop(
        s.legacy_authored_slot(42, peer(), "poll.user:7")
            .await
            .unwrap(),
    );
    assert!(!db
        .transition_outgoing("user:42", &stale, OutgoingState::Dispatching, &[])
        .unwrap());
    assert_eq!(s.get(stale.job_id.clone()).await.unwrap(), stale);
    assert_eq!(s.jobs().await.unwrap().len(), 3);
    c.close().await;
}

fn disk() -> (tempfile::TempDir, Arc<Storage>) {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("legacy.db").to_str().unwrap()).unwrap();
    (dir, Arc::new(db))
}

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, ctx: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        if ctx.epoch == 1 && ctx.handle == [8; 8] {
            Ok(Secret32::new([9; 32]))
        } else {
            Err(secure_channel::Error::Authentication)
        }
    }
}

#[tokio::test]
async fn daily_import_reconnect_exact_retry_withheld_dismiss_and_reimport() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("daily.db");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let origin = open().authored_cache_identity().unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let seen = seen.clone();
            let handle = support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |req, _| {
                    if req.method.ends_with("/SendMessage") || req.method.ends_with("/SendMedia") {
                        seen.lock().unwrap().push((req.method, req.payload));
                    }
                    async move {
                        use syntra_core::proto::{
                            frame::Body, rpc_result::Outcome, Frame, RpcResult,
                        };
                        Frame {
                            body: Some(Body::Result(RpcResult {
                                outcome: Some(Outcome::Payload(vec![])),
                            })),
                            ..Default::default()
                        }
                    }
                },
            )
            .await
            .unwrap();
            while !handle.is_closed() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            handle.close().await;
        }
    });
    let bytes = daily().encode_to_vec();
    let c = Client::new_sqlite(config.clone(), returning(1), open());
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    let first = proven!(c, DAILY, origin)
        .adopt_daily(bytes.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.state, State::Unconfirmed);
    assert!(first.can_retry && !first.can_dismiss);
    c.close().await;
    drop(c);
    let c = Client::new_sqlite(config.clone(), returning(1), open());
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    let s = c.sending();
    assert_eq!(
        s.authored_sends(42, peer()).await.unwrap(),
        std::slice::from_ref(&first)
    );
    assert_eq!(
        proven!(c, DAILY, origin)
            .adopt_daily(bytes.clone())
            .await
            .unwrap()
            .unwrap(),
        first
    );
    assert!(calls.lock().unwrap().is_empty());
    let done = s
        .retry_authored_send(42, peer(), first.operation_id.clone(), first.revision, None)
        .await
        .unwrap();
    assert_eq!(done.state, State::AcceptedWithheld);
    assert!(done.can_dismiss && !done.can_retry);
    assert_eq!(
        proven!(c, DAILY, origin)
            .adopt_daily(bytes.clone())
            .await
            .unwrap()
            .unwrap(),
        done
    );
    assert!(s
        .dismiss_authored_send(42, peer(), first.operation_id, first.revision)
        .await
        .is_err());
    s.dismiss_authored_send(42, peer(), done.operation_id, done.revision)
        .await
        .unwrap();
    c.close().await;
    drop(c);
    server.await.unwrap();
    assert_eq!(
        *calls.lock().unwrap(),
        [(
            "/tinkle.v1.MessagesService/SendMessage".into(),
            bytes.clone()
        )]
    );
    let db = open();
    let c = Client::new_sqlite(config, returning(1), db.clone());
    c.set_principal_user_id(42).await;
    assert!(proven!(c, DAILY, origin)
        .adopt_daily(bytes)
        .await
        .unwrap()
        .is_none());
    let mut changed = daily();
    changed.idempotency_key -= 1;
    assert!(matches!(
        proven!(c, DAILY, origin)
            .adopt_daily(changed.encode_to_vec())
            .await,
        Err(SendError::Conflict)
    ));
    changed.idempotency_key = i64::MAX;
    changed.message.push('!');
    assert!(matches!(
        proven!(c, DAILY, origin)
            .adopt_daily(changed.encode_to_vec())
            .await,
        Err(SendError::Conflict)
    ));
    assert!(c.sending().jobs().await.unwrap().is_empty());
    // Replaying the exact dismissed import cannot resurrect it or block a later
    // explicit gesture. A never-written claim is still inconsistent with the receipt.
    assert!(proven!(c, DAILY, origin).verify_fresh().await.is_err());
    assert!(proven!(c, DAILY, origin)
        .commit(None, daily().encode_to_vec(), true)
        .await
        .unwrap()
        .0
        .is_none());
    let later = c
        .sending()
        .prepare_authored_send(
            42,
            peer(),
            "later".into(),
            Input::DailyReply {
                author_id: 7,
                daily_id: 9_007_199_254_740_993,
                text: "later".into(),
            },
        )
        .await
        .unwrap();
    assert!(proven!(c, DAILY, origin)
        .commit(None, daily().encode_to_vec(), true)
        .await
        .unwrap()
        .0
        .is_none());
    assert_eq!(
        c.sending().authored_sends(42, peer()).await.unwrap(),
        vec![later]
    );
    c.close().await;
    db.clear_principal("user:42").unwrap();
    assert_eq!(
        rusqlite::Connection::open(path)
            .unwrap()
            .query_row("SELECT count(*) FROM outgoing_authored_imports", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap(),
        0
    );
}
