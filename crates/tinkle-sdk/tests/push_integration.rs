//! Push-wake integration: envelope → durable SQLite message.
//!
//! Spins a minimal in-process Syntra mock gateway (handshake +
//! `ListMessageChanges` / `GetMessages` / `GetHistory` / push-token RPCs)
//! and drives `tinkle_sdk::PushManager` through the required scenarios:
//! duplicate idempotent, pending work across reopen, same-client claim races,
//! logout fencing, deadline expiry → deferred, and the KEY test (a
//! new-message push with an EMPTY mutation journal produces a durable
//! SQLite message).

#[path = "support/push_enrollment.rs"]
mod push_enrollment;
#[allow(dead_code)]
mod support;
use prost::Message;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::net::TcpListener;

use syntra_core::proto::{frame::Body, rpc_result::Outcome, Frame, RpcRequest, RpcResult};
use syntra_core::secure_channel::{self, Mode, Secret32};
use tinkle_sdk_schema::proto::{
    target, GetHistoryRequest, GetHistoryResponse, GetMessagesRequest, GetMessagesResponse,
    ListMessageChangesRequest, ListMessageChangesResponse, LogoutResponse, RegisterPushResponse,
    Target, UnregisterPushResponse,
};

// -- Minimal mock gateway ----------------------------------------------------

fn target_key_of(t: &Option<Target>) -> String {
    match t.as_ref().and_then(|x| x.kind.as_ref()) {
        Some(target::Kind::UserId(id)) => format!("target:user:{id}"),
        Some(target::Kind::ChatId(id)) => format!("target:room:{id}"),
        None => "target:unknown".to_string(),
    }
}

async fn handle_mock_request(id: u64, req: RpcRequest) -> Frame {
    let result = match req.method.as_str() {
        "/tinkle.v1.MessagesService/ListMessageChanges" => {
            // EMPTY mutation journal for every target: the KEY scenario.
            let r = ListMessageChangesRequest::decode(&*req.payload).unwrap_or(
                ListMessageChangesRequest {
                    target: None,
                    after_accept_seq: 0,
                    limit: 0,
                },
            );
            if target_key_of(&r.target) == "target:room:12" {
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
            let resp = ListMessageChangesResponse {
                changes: vec![],
                more_available: Some(false),
                // Room 11 advances its filtered horizon on each read so opens are observable.
                last_accept_seq: r.after_accept_seq
                    + i64::from(target_key_of(&r.target) == "target:room:11"),
            };
            let mut b = Vec::new();
            resp.encode(&mut b).unwrap();
            RpcResult {
                outcome: Some(Outcome::Payload(b)),
            }
        }
        "/tinkle.v1.MessagesService/GetMessages" => {
            // Authoritative echo: every requested id returns a body.
            let r = GetMessagesRequest::decode(&*req.payload).unwrap_or(GetMessagesRequest {
                target: None,
                message_ids: vec![],
            });
            let key = target_key_of(&r.target);
            let (peer_kind, peer_id) = match r.target.as_ref().and_then(|t| t.kind.as_ref()) {
                Some(target::Kind::ChatId(cid)) => ("room".to_string(), *cid),
                Some(target::Kind::UserId(uid)) => ("user".to_string(), *uid),
                None => ("unknown".to_string(), 0),
            };
            let _ = (key, peer_kind, peer_id);
            let mut messages = Vec::new();
            for mid in r.message_ids {
                if mid <= 0 {
                    continue;
                }
                messages.push(tinkle_sdk_schema::proto::Message {
                    message_id: mid,
                    target: r.target,
                    from_id: 42,
                    message: format!("push-body-{mid}"),
                    // A synthetic invalid cache input exercises terminal job classification.
                    accept_seq: Some(if mid == 9099 { 0 } else { mid }),
                    ..Default::default()
                });
            }
            let resp = GetMessagesResponse {
                messages,
                users: vec![],
                chats: vec![],
            };
            let mut b = Vec::new();
            resp.encode(&mut b).unwrap();
            RpcResult {
                outcome: Some(Outcome::Payload(b)),
            }
        }
        "/tinkle.v1.MessagesService/GetHistory" => {
            let r = GetHistoryRequest::decode(&*req.payload).unwrap_or(GetHistoryRequest {
                target: None,
                offset_id: None,
                offset_date: None,
                add_offset: 0,
                limit: 20,
                max_id: None,
                min_id: None,
            });
            let _ = r;
            let resp = GetHistoryResponse {
                messages: vec![],
                users: vec![],
                chats: vec![],
                count: 0,
                offset_id_offset: None,
                more_available: Some(false),
            };
            let mut b = Vec::new();
            resp.encode(&mut b).unwrap();
            RpcResult {
                outcome: Some(Outcome::Payload(b)),
            }
        }
        "/tinkle.v1.AccountService/RegisterPush" => {
            let resp = RegisterPushResponse {
                device: Some(tinkle_sdk_schema::proto::PushDevice {
                    token: "apns-token-abc".into(),
                    r#type: 1,
                    lang_code: "en".into(),
                    registered_at: None,
                }),
            };
            let mut b = Vec::new();
            resp.encode(&mut b).unwrap();
            RpcResult {
                outcome: Some(Outcome::Payload(b)),
            }
        }
        "/tinkle.v1.AccountService/UnregisterPush" => {
            let resp = UnregisterPushResponse { removed: true };
            let mut b = Vec::new();
            resp.encode(&mut b).unwrap();
            RpcResult {
                outcome: Some(Outcome::Payload(b)),
            }
        }
        "/tinkle.v1.AccountService/Logout" => {
            let resp = LogoutResponse { logged_out: true };
            let mut b = Vec::new();
            resp.encode(&mut b).unwrap();
            RpcResult {
                outcome: Some(Outcome::Payload(b)),
            }
        }
        "/tinkle.v1.AccountService/GetSessions" => RpcResult {
            outcome: Some(Outcome::Payload(vec![])),
        },
        "/fixture/deny" => RpcResult {
            outcome: Some(Outcome::Error(syntra_core::proto::RpcError {
                code: 7,
                message: "fixture refusal".into(),
            })),
        },
        _ => RpcResult {
            outcome: Some(Outcome::Error(syntra_core::proto::RpcError {
                code: 12,
                message: "unknown method".into(),
            })),
        },
    };
    Frame {
        version: 1,
        request_id: id,
        body: Some(Body::Result(result)),
    }
}

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, context: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        if context.handle == [8; 8] && context.epoch == 1 {
            Ok(Secret32::new([9; 32]))
        } else {
            Err(secure_channel::Error::Authentication)
        }
    }
}

/// Serve the push fixture through encrypted admission and record message RPC dispatch.
async fn mock_gateway(
    listener: TcpListener,
    mode: Mode,
    reads: Arc<AtomicUsize>,
    disconnect: Arc<tokio::sync::Notify>,
) {
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(v) => v,
            Err(_) => return,
        };
        let reads = reads.clone();
        let disconnect = disconnect.clone();
        tokio::spawn(async move {
            let mut security = support::server_security();
            security.mode = mode;
            if mode == Mode::Returning {
                security.store = Some(Arc::new(Keys));
            }
            let handle = support::accept_with_security(stream, security, move |req, _host| {
                if req.method.starts_with("/tinkle.v1.MessagesService/") {
                    reads.fetch_add(1, Ordering::SeqCst);
                }
                handle_mock_request(1, req)
            })
            .await;
            if let Ok(handle) = handle {
                while !handle.is_closed() {
                    tokio::select! {
                        _ = disconnect.notified() => break,
                        _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
                    }
                }
                handle.close().await;
            }
        });
    }
}

async fn start_mock(mode: Mode) -> (SocketAddr, Arc<AtomicUsize>, Arc<tokio::sync::Notify>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let disconnect = Arc::new(tokio::sync::Notify::new());
    tokio::spawn(mock_gateway(
        listener,
        mode,
        reads.clone(),
        disconnect.clone(),
    ));
    (addr, reads, disconnect)
}

/// Attach a fixture-pinned Bootstrap client to the SQLite cache used for push assertions.
fn push_client(addr: SocketAddr, storage: Arc<tinkle_sdk_storage::Storage>) -> tinkle_sdk::Client {
    let cfg = support::config(addr);
    tinkle_sdk::Client::new_sqlite(cfg, support::source(), storage)
}

async fn active_client(
    addr: SocketAddr,
    storage: Arc<tinkle_sdk_storage::Storage>,
) -> tinkle_sdk::Client {
    let c = push_client(addr, storage);
    push_enrollment::restore(&c, &support::trust(), 42).await;
    assert!(c.is_connected().await);
    c
}

fn file_storage() -> (tempfile::TempDir, Arc<tinkle_sdk_storage::Storage>) {
    let dir = tempfile::tempdir().unwrap();
    let storage =
        tinkle_sdk_storage::Storage::open(dir.path().join("push.db").to_str().unwrap()).unwrap();
    (dir, Arc::new(storage))
}

fn push_envelope(event: &str, ids: Vec<i64>) -> tinkle_sdk::PushEnvelope {
    tinkle_sdk::PushEnvelope {
        version: tinkle_sdk::PUSH_ENVELOPE_VERSION,
        account_user_id: Some(42),
        target_kind: Some("room".to_string()),
        target_id: Some(10),
        message_ids: ids,
        event_id: event.to_string(),
    }
}

// -- Tests -------------------------------------------------------------------

/// KEY test: a new-message push with an EMPTY mutation journal produces a
/// durable SQLite message (the bodies come from `GetMessages`, never from
/// notification text, and commit without moving the journal cursor).
#[tokio::test]
async fn push_new_message_with_empty_journal_persists() {
    let (addr, reads, disconnect) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let c = active_client(addr, storage.clone()).await;
    let old_connection = c.connection_id().await.unwrap();
    disconnect.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while c.is_connected().await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let mgr = tinkle_sdk::PushManager::new(c.clone());
    let outcome = mgr
        .process_push(push_envelope("evt-key-1", vec![100, 101]))
        .await;
    let (target_key, ids) = match outcome {
        tinkle_sdk::PushOutcome::Committed {
            target_key,
            message_ids,
        } => (target_key, message_ids),
        other => panic!("expected Committed, got {other:?}"),
    };
    assert_eq!(target_key, "target:room:10");
    assert_eq!(ids, vec![100, 101]);
    assert_ne!(
        c.connection_id().await.as_deref(),
        Some(old_connection.as_str())
    );
    assert!(reads.load(Ordering::SeqCst) >= 2);
    assert_eq!(
        storage
            .get_background_job("user:42", "push:evt-key-1")
            .unwrap()
            .unwrap()
            .state,
        "done"
    );

    let rows = storage
        .get_messages("user:42", "target:room:10", 20, None)
        .unwrap();
    let got: std::collections::HashSet<i64> = rows.iter().map(|r| r.message_id).collect();
    assert!(
        got.contains(&100) && got.contains(&101),
        "push bodies must be durable, got {got:?}"
    );
    // Same-cursor commit: the empty journal never advances.
    let cursor = storage.load_journal("user:42", "target:room:10").unwrap();
    assert!(
        cursor.is_none() || cursor == Some(0),
        "push ingest must not move the journal cursor, got {cursor:?}"
    );
    c.close().await;
}

/// Invalid authoritative cache input fails durably, rather than retrying the same bad body.
#[tokio::test]
async fn push_invalid_cache_input_fails_job_without_partial_commit() {
    let (addr, _, _) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let c = active_client(addr, storage.clone()).await;
    let mgr = tinkle_sdk::PushManager::new(c.clone());
    let env = push_envelope("evt-invalid-cache", vec![9099]);
    let job_id = tinkle_sdk::push_job_id(&env);
    let outcome = mgr.process_push(env).await;
    assert!(
        matches!(outcome, tinkle_sdk::PushOutcome::Failed { ref reason } if reason.starts_with("invalid:")),
        "{outcome:?}"
    );
    assert_eq!(
        storage
            .get_background_job("user:42", &job_id)
            .unwrap()
            .unwrap()
            .state,
        "failed"
    );
    assert!(storage
        .get_messages("user:42", "target:room:10", 10, None)
        .unwrap()
        .is_empty());
    assert!(storage.list_dialogs("user:42", 10).unwrap().is_empty());
    assert_eq!(
        storage.load_journal("user:42", "target:room:10").unwrap(),
        None
    );
    c.close().await;
}

/// Duplicate delivery of the same event is idempotent: the second wake
/// replays Committed without duplicating rows.
#[tokio::test]
async fn push_duplicate_event_is_idempotent() {
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let c = active_client(addr, storage.clone()).await;

    let mgr = tinkle_sdk::PushManager::new(c.clone());
    let env = push_envelope("evt-dup-1", vec![200]);
    let first = mgr.process_push(env.clone()).await;
    assert!(
        matches!(first, tinkle_sdk::PushOutcome::Committed { .. }),
        "first wake must commit, got {first:?}"
    );
    let before = reads.load(Ordering::SeqCst);
    let second = mgr.process_push(env.clone()).await;
    assert!(
        matches!(second, tinkle_sdk::PushOutcome::Committed { .. }),
        "duplicate wake must replay Committed, got {second:?}"
    );
    let mut conflict = env;
    conflict.message_ids = vec![201];
    assert!(matches!(
        mgr.process_push(conflict).await,
        tinkle_sdk::PushOutcome::Deferred { .. }
    ));
    assert_eq!(reads.load(Ordering::SeqCst), before);
    let rows = storage
        .get_messages("user:42", "target:room:10", 20, None)
        .unwrap();
    let count = rows.iter().filter(|r| r.message_id == 200).count();
    assert_eq!(count, 1, "duplicate push must not duplicate rows");
    c.close().await;
}

#[tokio::test]
async fn push_open_cannot_infer_membership_from_completed_job() {
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let c = active_client(addr, storage.clone()).await;
    let mgr = tinkle_sdk::PushManager::new(c.clone());
    let mut env = push_envelope("opened", vec![200]);
    env.target_id = Some(11);
    let key = "target:room:11";
    for _ in 0..2 {
        assert!(matches!(
            mgr.process_push(env.clone()).await,
            tinkle_sdk::PushOutcome::Committed { .. }
        ));
        assert_eq!(c.target_cursor(key).await, Some(1));
    }
    let before = reads.load(Ordering::SeqCst);
    assert_eq!(c.open_push_notification(&env).await, None);
    assert_eq!(c.target_cursor(key).await, Some(1));
    assert_eq!(reads.load(Ordering::SeqCst), before);
    let job = storage
        .get_background_job("user:42", "push:opened")
        .unwrap()
        .unwrap();
    assert_eq!(job.state, "done");
    assert_eq!(job.attempts, 1);
    c.close().await;
}

#[tokio::test]
async fn push_open_miss_never_starts_a_reconcile_slot() {
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let c = active_client(addr, storage).await;
    let mut env = push_envelope("slow-open", vec![]);
    env.target_id = Some(12);
    let key = "target:room:12";
    assert_eq!(c.open_push_notification(&env).await, None);
    assert_eq!(c.target_status(key).await, None);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    c.close().await;
}

#[tokio::test]
async fn push_open_and_wake_require_sqlite() {
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let c = tinkle_sdk::Client::new(
        support::config(addr),
        support::source(),
        tinkle_sdk::InMemoryCursorStore::new(),
    );
    push_enrollment::restore(&c, &support::trust(), 42).await;
    let mut env = push_envelope("cursor-only", vec![201]);
    env.target_id = Some(11);
    let key = "target:room:11";
    let mgr = tinkle_sdk::PushManager::new(c.clone());
    assert_eq!(
        mgr.process_push(env.clone()).await,
        tinkle_sdk::PushOutcome::Failed {
            reason: "no_storage".into()
        }
    );
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert_eq!(c.open_push_notification(&env).await, None);
    assert_eq!(c.target_cursor(key).await, None);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    c.close().await;
}

/// Same-client wakes share the durable claim; the loser may see the completed job.
#[tokio::test]
async fn push_concurrent_foreground_wakes_fetch_once() {
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let c = active_client(addr, storage.clone()).await;

    let mgr_a = tinkle_sdk::PushManager::new(c.clone());
    let mgr_b = tinkle_sdk::PushManager::new(c.clone());
    let env = push_envelope("evt-race-1", vec![300]);
    let (a, b) = tokio::join!(mgr_a.process_push(env.clone()), mgr_b.process_push(env));
    let mut committed = 0;
    for o in [a, b] {
        match o {
            tinkle_sdk::PushOutcome::Committed { .. } => committed += 1,
            tinkle_sdk::PushOutcome::Deferred { .. } => {}
            tinkle_sdk::PushOutcome::Failed { reason } => {
                panic!("race loser must defer, not fail: {reason}")
            }
        }
    }
    assert!(committed >= 1);
    assert_eq!(
        reads.load(Ordering::SeqCst),
        3,
        "one body fetch, one journal read, and one history catch-up"
    );
    let rows = storage
        .get_messages("user:42", "target:room:10", 20, None)
        .unwrap();
    assert_eq!(
        rows.iter().filter(|r| r.message_id == 300).count(),
        1,
        "raced push must persist exactly once"
    );
    c.close().await;
}

/// Logout fencing: after `logout()` the same envelope defers as logged
/// out and commits nothing; the principal's rows are wiped.
#[tokio::test]
async fn push_after_logout_defers_and_wipes() {
    let (addr, _, _) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let c = active_client(addr, storage.clone()).await;

    let mgr = tinkle_sdk::PushManager::new(c.clone());
    let committed = mgr.process_push(push_envelope("evt-lo-1", vec![400])).await;
    assert!(
        matches!(committed, tinkle_sdk::PushOutcome::Committed { .. }),
        "pre-logout wake must commit, got {committed:?}"
    );
    let pre_rows = storage
        .get_messages("user:42", "target:room:10", 20, None)
        .unwrap();
    assert!(
        pre_rows.iter().any(|r| r.message_id == 400),
        "message 400 must be present before logout()"
    );
    assert!(c.logout().await.is_ok());

    let after = mgr.process_push(push_envelope("evt-lo-2", vec![401])).await;
    assert!(storage
        .get_background_job("user:42", "push:evt-lo-2")
        .unwrap()
        .is_none());
    match after {
        tinkle_sdk::PushOutcome::Deferred { reason } => assert_eq!(reason, "logged_out"),
        other => panic!("post-logout wake must defer logged_out, got {other:?}"),
    }
    let rows = storage
        .get_messages("user:42", "target:room:10", 20, None)
        .unwrap();
    assert!(
        rows.is_empty(),
        "logout must wipe the principal's rows, got {}",
        rows.len()
    );
    c.close().await;
}

/// Logged-out wakes must neither resurrect an account nor recreate its queue.
#[tokio::test]
async fn push_logged_out_wakes_do_not_self_resurrect() {
    let (addr, _, _) = start_mock(Mode::Bootstrap).await;
    let storage = Arc::new(tinkle_sdk_storage::Storage::open_in_memory().unwrap());
    let c = push_client(addr, storage.clone());
    c.connect().await.unwrap();
    c.set_principal_user_id(42).await;
    assert!(c.logout().await.is_ok());

    let mgr = tinkle_sdk::PushManager::new(c.clone());
    for evt in ["evt-lo-self-1", "evt-lo-self-2"] {
        match mgr.process_push(push_envelope(evt, vec![401])).await {
            tinkle_sdk::PushOutcome::Deferred { reason } => assert_eq!(reason, "logged_out"),
            other => panic!("logged-out wake must defer logged_out, got {other:?}"),
        }
    }
    let rows = storage
        .get_messages("user:42", "target:room:10", 20, None)
        .unwrap();
    assert!(
        rows.is_empty(),
        "logged-out wakes must write no rows, got {}",
        rows.len()
    );
    c.close().await;
}

#[tokio::test]
async fn push_cached_dialog_bodies_and_other_jobs_do_not_select_a_principal() {
    let (addr, _, _) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let enrolled = active_client(addr, storage.clone()).await;
    assert!(matches!(
        tinkle_sdk::PushManager::new(enrolled.clone())
            .process_push(push_envelope("seed", vec![100]))
            .await,
        tinkle_sdk::PushOutcome::Committed { .. }
    ));
    enrolled.close().await;
    assert!(!storage
        .get_messages("user:42", "target:room:10", 10, None)
        .unwrap()
        .is_empty());
    assert!(!storage.list_dialogs("user:42", 10).unwrap().is_empty());
    storage
        .enqueue_background_job(
            "user:42",
            &tinkle_sdk_storage::BackgroundSyncJob {
                job_id: "fixture-catchup".into(),
                kind: "catchup".into(),
                target_key: "target:room:10".into(),
                state: "pending".into(),
                payload: vec![],
                attempts: 0,
                next_due: 0,
                claimed_by: None,
                updated_at: 0,
            },
        )
        .unwrap();

    let (addr, reads, _) = start_mock(Mode::Bootstrap).await;
    let cold = push_client(addr, storage.clone());
    cold.connect().await.unwrap();
    let before = cold.principal().await;
    let outcome = tinkle_sdk::PushManager::new(cold.clone())
        .process_push(push_envelope("cold", vec![101]))
        .await;
    assert_eq!(
        outcome,
        tinkle_sdk::PushOutcome::Deferred {
            reason: "logged_out".into()
        }
    );
    assert_eq!(cold.principal().await, before);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert_eq!(
        storage
            .get_messages("user:42", "target:room:10", 10, None)
            .unwrap()
            .len(),
        1
    );
    cold.close().await;
}

#[tokio::test]
async fn push_rejects_bootstrap_wrong_owner_and_returning_without_installation() {
    let (_dir, storage) = file_storage();
    for (mode, owner, expected) in [
        (Mode::Bootstrap, None, "enrollment_unavailable"),
        (Mode::Returning, None, "enrollment_unavailable"),
        (Mode::Returning, Some(43), "account_mismatch"),
    ] {
        let (addr, reads, _) = start_mock(mode).await;
        let c = if let Some(owner) = owner {
            let c = push_client(addr, storage.clone());
            push_enrollment::restore(&c, &support::trust(), owner).await;
            c
        } else {
            let source = if mode == Mode::Returning {
                tinkle_sdk::TrustSource::Returning {
                    trust: support::trust(),
                    enrollment: tinkle_sdk::Enrollment::from_active_status(
                        [9; 32],
                        &push_enrollment::status(42),
                    )
                    .unwrap(),
                }
            } else {
                support::source()
            };
            let c = tinkle_sdk::Client::new_sqlite(support::config(addr), source, storage.clone());
            c.set_principal_user_id(42).await;
            c.connect().await.unwrap();
            c
        };
        assert!(c.is_connected().await);
        let env = push_envelope("no-authority", vec![101]);
        let outcome = tinkle_sdk::PushManager::new(c.clone())
            .process_push(env.clone())
            .await;
        assert_eq!(
            outcome,
            tinkle_sdk::PushOutcome::Deferred {
                reason: expected.into()
            }
        );
        assert_eq!(c.open_push_notification(&env).await, None);
        assert!(storage
            .get_background_job("user:42", "push:no-authority")
            .unwrap()
            .is_none());
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        c.close().await;
    }
}

#[tokio::test]
async fn push_missing_queue_table_or_memory_only_queue_never_fetches() {
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let (dir, file) = file_storage();
    let memory = Arc::new(tinkle_sdk_storage::Storage::open_in_memory().unwrap());
    for storage in [file, memory] {
        let c = active_client(addr, storage.clone()).await;
        if storage.is_file_backed().unwrap() {
            // Fault injection on the disposable open database. Production migrations are unchanged.
            rusqlite::Connection::open(dir.path().join("push.db"))
                .unwrap()
                .execute_batch("ALTER TABLE background_sync_jobs RENAME TO unavailable_queue")
                .unwrap();
            assert!(!storage.has_table("background_sync_jobs").unwrap());
        }
        for ids in [vec![101], vec![]] {
            let outcome = tinkle_sdk::PushManager::new(c.clone())
                .process_push(push_envelope("no-queue", ids))
                .await;
            assert_eq!(
                outcome,
                tinkle_sdk::PushOutcome::Deferred {
                    reason: "transient:enqueue".into()
                }
            );
            assert_eq!(reads.load(Ordering::SeqCst), 0);
        }
        assert!(storage
            .get_messages("user:42", "target:room:10", 10, None)
            .unwrap()
            .is_empty());
        c.close().await;
    }
}

#[tokio::test]
async fn push_open_socket_without_current_authorization_does_not_fetch_or_reconcile() {
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let (_dir, storage) = file_storage();
    let c = active_client(addr, storage.clone()).await;
    assert_eq!(
        c.call_raw("/fixture/deny", vec![], 1000)
            .await
            .unwrap_err()
            .code(),
        syntra_core::ErrorCode::PermissionDenied
    );
    // The legacy fixture has no retirement observer to close the socket on denial.
    assert!(c.is_connected().await);
    for ids in [vec![101], vec![]] {
        let env = push_envelope("denied", ids);
        let outcome = tinkle_sdk::PushManager::new(c.clone())
            .process_push(env.clone())
            .await;
        assert_eq!(
            outcome,
            tinkle_sdk::PushOutcome::Deferred {
                reason: "returning_unavailable".into()
            }
        );
        assert_eq!(c.open_push_notification(&env).await, None);
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        assert!(storage
            .get_background_job("user:42", "push:denied")
            .unwrap()
            .is_none());
    }
    assert!(storage
        .get_messages("user:42", "target:room:10", 10, None)
        .unwrap()
        .is_empty());
    c.close().await;
}

/// An expired deadline defers without touching the network; the durable
/// job survives for the next wake.
#[tokio::test]
async fn push_deadline_expiry_defers() {
    let (_dir, storage) = file_storage();
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let c = active_client(addr, storage.clone()).await;

    let mgr = tinkle_sdk::PushManager::new(c.clone());
    let past = tokio::time::Instant::now() - std::time::Duration::from_secs(1);
    let outcome = mgr
        .process_push_with_deadline(push_envelope("evt-dl-1", vec![500]), past)
        .await;
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    match outcome {
        tinkle_sdk::PushOutcome::Deferred { reason } => assert_eq!(reason, "deadline"),
        other => panic!("expired deadline must defer, got {other:?}"),
    }
    let job = storage
        .get_background_job("user:42", "push:evt-dl-1")
        .unwrap();
    assert!(
        job.is_some(),
        "deferred push must leave a durable job for retry"
    );
    c.close().await;
}

/// Pending job metadata survives a database reopen; this is not a process-death test.
#[tokio::test]
async fn push_pending_work_survives_sqlite_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "tinkle-push-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("push.db");
    let path_str = path.to_str().unwrap().to_string();

    let job_id = "push:evt-cold-1".to_string();
    {
        let storage = Arc::new(tinkle_sdk_storage::Storage::open(&path_str).unwrap());
        let job = tinkle_sdk_storage::BackgroundSyncJob {
            job_id: job_id.clone(),
            kind: tinkle_sdk::PUSH_JOB_KIND.to_string(),
            target_key: "target:room:10".to_string(),
            state: "pending".to_string(),
            payload: br#"{"v":1}"#.to_vec(),
            attempts: 0,
            next_due: 0,
            claimed_by: None,
            updated_at: 0,
        };
        storage.enqueue_background_job("user:42", &job).unwrap();
        // Simulate an extension killed mid-wake holding the claim.
        assert!(storage
            .claim_background_job("user:42", &job_id, "push-ext-1", None, 1)
            .unwrap());
        // `storage` (and its owner) drops here: process death.
    }
    {
        let storage = Arc::new(tinkle_sdk_storage::Storage::open(&path_str).unwrap());
        let job = storage
            .get_background_job("user:42", &job_id)
            .unwrap()
            .expect("job must survive reopen");
        assert_eq!(job.state, "claimed");
        // Cold start requeues the stale lease, then the app claims it.
        // The claim landed at updated_at=1: a cutoff of 0 keeps it.
        let requeued = storage
            .requeue_stale_background_jobs("user:42", 0, 2, 2)
            .unwrap();
        assert_eq!(requeued, 0, "fresh lease must not requeue yet");
        let requeued = storage
            .requeue_stale_background_jobs("user:42", 2, 3, 3)
            .unwrap();
        assert_eq!(requeued, 1, "expired lease must requeue");
        assert!(storage
            .claim_background_job("user:42", &job_id, "push-app-1", None, 4)
            .unwrap());
        for state in ["done", "pending", "failed"] {
            assert!(!storage
                .settle_background_claim("user:42", &job_id, "push-ext-1", state, 5)
                .unwrap());
        }
        storage
            .complete_background_job("user:42", &job_id, "done", 5)
            .unwrap();
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
#[ignore = "subprocess for push_claim_reopens_after_process_death"]
async fn push_interrupted_child() {
    let path = std::env::var("PUSH_FIXTURE_CACHE").unwrap();
    let storage = Arc::new(tinkle_sdk::Storage::open(&path).unwrap());
    let (addr, _, _) = start_mock(Mode::Returning).await;
    let c = active_client(addr, storage.clone()).await;
    c.check_push_owner(42).await.unwrap();
    let manager = tinkle_sdk::PushManager::new(c);
    let event = push_envelope("process", vec![301]);
    if std::env::var("PUSH_FIXTURE_PHASE").unwrap() == "before" {
        let outcome = manager
            .process_push_with_deadline(event, tokio::time::Instant::now())
            .await;
        assert!(matches!(outcome, tinkle_sdk::PushOutcome::Deferred { .. }));
        assert!(storage
            .claim_background_job("user:42", "push:process", "dead", None, 1)
            .unwrap());
        std::process::exit(70);
    }
    let sql = rusqlite::Connection::open(path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER hold_completion BEFORE UPDATE ON background_sync_jobs
        WHEN NEW.state='done' BEGIN SELECT RAISE(ABORT,'hold'); END;",
    )
    .unwrap();
    let outcome = manager.process_push(event).await;
    assert!(
        matches!(outcome, tinkle_sdk::PushOutcome::Deferred { reason } if reason == "transient:complete")
    );
    std::process::exit(71);
}

#[tokio::test]
async fn push_claim_reopens_after_process_death() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    for (phase, exit) in [("before", 70), ("after", 71)] {
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", "push_interrupted_child", "--ignored"])
            .env("PUSH_FIXTURE_CACHE", &path)
            .env("PUSH_FIXTURE_PHASE", phase)
            .kill_on_drop(true);
        let status = tokio::time::timeout(std::time::Duration::from_secs(15), child.status())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.code(), Some(exit));
        let db = tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap();
        assert_eq!(
            db.get_background_job("user:42", "push:process")
                .unwrap()
                .unwrap()
                .state,
            "claimed"
        );
        let rows = db
            .get_messages("user:42", "target:room:10", 5, None)
            .unwrap();
        assert_eq!(rows.len(), usize::from(phase == "after"));
        assert!(
            db.load_journal("user:42", "target:room:10")
                .unwrap()
                .unwrap_or(0)
                == 0
        );
    }
    rusqlite::Connection::open(&path).unwrap().execute_batch(
        "DROP TRIGGER hold_completion; UPDATE background_sync_jobs SET updated_at=1 WHERE job_id='push:process';"
    ).unwrap();
    let storage = Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap());
    let (addr, reads, _) = start_mock(Mode::Returning).await;
    let client = active_client(addr, storage.clone()).await;
    let manager = tinkle_sdk::PushManager::new(client.clone());
    let event = push_envelope("process", vec![301]);
    assert!(matches!(
        manager.process_push(event.clone()).await,
        tinkle_sdk::PushOutcome::Committed { .. }
    ));
    let attempts = reads.load(Ordering::SeqCst);
    assert!(matches!(
        manager.process_push(event).await,
        tinkle_sdk::PushOutcome::Committed { .. }
    ));
    assert_eq!(reads.load(Ordering::SeqCst), attempts);
    assert_eq!(
        storage
            .get_messages("user:42", "target:room:10", 5, None)
            .unwrap()
            .len(),
        1
    );
    let job = storage
        .get_background_job("user:42", "push:process")
        .unwrap()
        .unwrap();
    assert_eq!((job.state.as_str(), job.attempts), ("done", 3));
    client.close().await;
}

/// Typed push-token lifecycle over the mock AccountService.
#[tokio::test]
async fn push_token_lifecycle_round_trip() {
    let (addr, _, _) = start_mock(Mode::Returning).await;
    let storage = Arc::new(tinkle_sdk_storage::Storage::open_in_memory().unwrap());
    let c = push_client(addr, storage);
    c.set_principal_user_id(42).await;
    assert!(c
        .register_push(
            "not-authority".into(),
            tinkle_sdk::PushTokenKind::Apns,
            "en".into()
        )
        .await
        .is_err());
    assert!(c.unregister_push("not-authority".into()).await.is_err());
    push_enrollment::restore(&c, &support::trust(), 42).await;

    c.register_push(
        "apns-token-abc".to_string(),
        tinkle_sdk::PushTokenKind::Apns,
        "en".to_string(),
    )
    .await
    .unwrap();
    assert!(tinkle_sdk::PushTokenKind::parse("nope").is_err());
    let removed = c
        .unregister_push("apns-token-abc".to_string())
        .await
        .unwrap();
    assert!(removed);
    c.logout().await.unwrap();
    c.close().await;
}
