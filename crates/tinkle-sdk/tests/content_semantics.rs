//! Receipt semantics over the public Returning facade and its SQLite consumers.
#![cfg(not(target_arch = "wasm32"))]

#[path = "support/push_enrollment.rs"]
mod push_enrollment;
#[path = "support/retirement_store.rs"]
mod retirement_store;
#[path = "support/snapshot.rs"]
mod snapshot;
#[allow(dead_code)]
mod support;

use p::update::Change;
use prost::Message;
use std::{future::Future, sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
    secure_channel::{self, Secret32},
};
use tinkle_sdk::{chats::MessageEdit, ChatId, Client, LocalUser, SendError, Storage, TinkleError};
use tinkle_sdk_schema::{methods, methods::messagesservice as rpc, proto as p};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(5);
const OP: &str = "11111111-1111-4111-8111-111111111111";
const ID: i64 = 9_007_199_254_740_993;
const OWNER: &str = "user:42";
const KEY: &str = "target:user:7";
const ROOM: &str = "target:room:7";
const OTHER: p::Target = p::Target {
    kind: Some(p::target::Kind::ChatId(7)),
};
type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

async fn connect(db: Arc<Storage>) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    connect_with_directory(db, None).await
}

async fn connect_with_directory(
    db: Arc<Storage>,
    dir: Option<&tempfile::TempDir>,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let c = Client::new_sqlite(config, support::source(), db);
    let mut security = support::server_security();
    security.mode = secure_channel::Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let (tx, calls) = mpsc::channel(2);
    let server = async {
        // A revisioned ACTIVE restore first observes disposition on Bootstrap.
        let bootstrap = if dir.is_some() {
            let stream = listener.accept().await.unwrap().0;
            let status = support::accept(stream, |req, _| async move {
                assert_eq!(req.method, methods::authservice::GET_ENROLLMENT_DISPOSITION);
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(Outcome::Payload(vec![])),
                    })),
                }
            })
            .await
            .unwrap();
            Some(status)
        } else {
            None
        };
        let stream = listener.accept().await.unwrap().0;
        if let Some(status) = bootstrap {
            status.close().await;
        }
        support::accept_with_security(stream, security, move |req, _| {
            let tx = tx.clone();
            async move {
                let outcome = if req.method == methods::accountservice::GET_SESSIONS {
                    Outcome::Payload(vec![])
                } else {
                    let (reply, rx) = oneshot::channel();
                    tx.send((req, reply)).await.unwrap();
                    rx.await.unwrap()
                };
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                }
            }
        })
        .await
        .unwrap()
    };
    let trust = support::trust();
    let restore = async {
        let Some(dir) = dir else {
            return push_enrollment::restore(&c, &trust, 42).await;
        };
        use tinkle_sdk::{SecretBlob, SecureEnrollmentStore, SecureWrite};
        let store = Arc::new(retirement_store::DiskStore::new(dir.path().join("store")));
        let status = push_enrollment::status(42);
        let metadata = status.encode_to_vec();
        let mut record = b"TINKLE-ENROLL-1".to_vec();
        record.extend_from_slice(status.operation_id.as_bytes());
        record.extend_from_slice(&[7; 32]);
        record.extend_from_slice(&trust.server_public_key);
        record.extend_from_slice(&trust.server_key_id.to_be_bytes());
        record.extend_from_slice(&(trust.scope.len() as u16).to_be_bytes());
        record.extend_from_slice(trust.scope.as_bytes());
        record.extend_from_slice(&(metadata.len() as u32).to_be_bytes());
        record.extend_from_slice(&metadata);
        record.extend_from_slice(&[9; 32]);
        let active = SecretBlob::new(record);
        let mut rev = store.namespace_snapshot().await.unwrap().unwrap().revision;
        for kind in [SecureWrite::Operation, SecureWrite::Active] {
            rev = store
                .commit_current(&rev, kind, OP, &active)
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(c.restore_active_enrollment(store).await.unwrap(), status);
    };
    let ((), host) = timeout(WAIT, async { tokio::join!(restore, server) })
        .await
        .unwrap();
    (c, host, calls)
}

fn body(message_id: i64, seq: i64) -> p::Message {
    p::Message {
        target: Some(p::Target {
            kind: Some(p::target::Kind::UserId(7)),
        }),
        message_id,
        from_id: 42,
        accept_seq: Some(seq),
        body_revision: Some(2),
        message: "before".into(),
        ..Default::default()
    }
}

fn sent() -> p::Message {
    body(ID, 4)
}

fn seeded(db: &Storage) {
    use tinkle_sdk_storage::{CacheOps, MessageRow};
    let mut ops = CacheOps::default();
    for row in [sent(), body(7, 5)] {
        ops.messages.push(MessageRow {
            conversation_key: KEY.into(),
            origin_stream: KEY.into(),
            message_id: row.message_id,
            peer_kind: "user".into(),
            peer_id: 7,
            from_id: row.from_id,
            proto: row.encode_to_vec(),
            body: row.message,
            accept_seq: row.accept_seq,
            edit_date_secs: None,
            edit_date_nanos: None,
        });
        ops.message_body_revisions.push((row.message_id, 2));
    }
    let proof = db.capture_message_scope(OWNER, KEY).unwrap();
    db.apply_journal_page_with_scope(OWNER, KEY, &ops, 71, &proof)
        .unwrap();
    db.save_journal(OWNER, ROOM, 23).unwrap();
    db.save_journal("user:43", ROOM, 19).unwrap();
}

fn withdrawals(db: &Storage) {
    assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [ID]);
    assert!(db.stream_state(OWNER, KEY).unwrap().valid);
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.stream_state("user:43", ROOM).unwrap().valid);
    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
    assert_eq!(db.load_journal("user:43", ROOM).unwrap(), Some(19));
}

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

fn mixed() -> Vec<p::Update> {
    vec![
        update(Change::MessageAdded(p::MessageAdded {
            message: Some(body(8, 6)),
        })),
        update(Change::MessagesRemoved(p::MessagesRemoved {
            target: sent().target,
            removals: vec![p::MessageRemoval {
                message_id: 7,
                scope: 1,
                message_revision: Some(3),
            }],
        })),
        update(Change::ConversationAccessChanged(
            p::ConversationAccessChanged {
                target: Some(OTHER),
            },
        )),
    ]
}

async fn respond<T, E: std::fmt::Debug>(
    calls: &mut Calls,
    work: impl Future<Output = Result<T, E>>,
    method: &str,
    request: impl Message,
    response: impl Message,
) -> Result<T, E> {
    let mut work = Box::pin(work);
    let (req, tx) = tokio::select! {
        result = &mut work => panic!("early result: {:?}", result.err()),
        call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(req.method, method);
    assert!(req.payload == request.encode_to_vec());
    tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
    let result = timeout(WAIT, work).await.unwrap();
    assert!(calls.is_empty());
    result
}

#[tokio::test]
async fn direct_delete_history_requires_echo_and_success_completion() {
    for case in ["wrong id", "missing completion", "refusal"] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seeded(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let req = p::DeleteHistoryRequest {
            target: sent().target,
            operation_id: OP.into(),
            ..Default::default()
        };
        let mut resp = progress(OP, 3);
        match case {
            "wrong id" => resp.operation_id = "22222222-2222-4222-8222-222222222222".into(),
            "missing completion" => resp.completed = None,
            _ => resp.success = false,
        }
        let result = respond(
            &mut calls,
            c.messages().delete_history(req.clone()),
            rpc::DELETE_HISTORY,
            req,
            resp,
        )
        .await;
        c.close().await;
        host.close().await;
        withdrawals(&db);
        if case == "refusal" {
            assert!(!result.unwrap().success);
        } else {
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
    }
}

fn progress(id: &str, processed_count: u64) -> p::DeleteHistoryResponse {
    p::DeleteHistoryResponse {
        success: true,
        completed: Some(true),
        processed_count,
        operation_id: id.into(),
        updates: mixed(),
        ..Default::default()
    }
}

#[tokio::test]
async fn retained_history_rejects_regression_before_projection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("progress.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    seeded(&db);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let mut start = Box::pin(chat.start_history_deletion(Default::default()));
    let (r, tx) = tokio::select! {
        result = &mut start => panic!("early result: {result:?}"),
        call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(r.method, rpc::DELETE_HISTORY);
    let req = p::DeleteHistoryRequest::decode(&*r.payload).unwrap();
    let mut first = progress(&req.operation_id, u64::MAX);
    first.completed = Some(false);
    first.updates.clear();
    tx.send(Outcome::Payload(first.encode_to_vec())).unwrap();
    let pending = timeout(WAIT, start).await.unwrap().unwrap();
    assert_eq!(pending.processed_count, Some(u64::MAX));
    let result = respond(
        &mut calls,
        chat.resume_history_deletion(pending.operation_id.clone()),
        rpc::DELETE_HISTORY,
        req,
        progress(&pending.operation_id, u64::MAX - 1),
    )
    .await;
    assert!(matches!(result, Err(SendError::Conflict)));
    assert_eq!(chat.local_history_deletion().await.unwrap(), Some(pending));
    c.close().await;
    host.close().await;
    withdrawals(&db);
}

#[tokio::test]
async fn direct_delete_messages_counts_distinct_selections() {
    for deleted_count in [-1, 2, 1] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seeded(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let req = p::DeleteMessagesRequest {
            target: sent().target,
            message_ids: vec![ID, ID],
            revoke: Some(false),
        };
        let resp = p::DeleteMessagesResponse {
            deleted_count,
            updates: mixed(),
        };
        let result = respond(
            &mut calls,
            c.messages().delete_messages(req.clone()),
            rpc::DELETE_MESSAGES,
            req,
            resp,
        )
        .await;
        c.close().await;
        host.close().await;
        if deleted_count == 1 {
            assert_eq!(result.unwrap().deleted_count, 1);
            assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [8, ID]);
        } else {
            withdrawals(&db);
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
    }
}

#[tokio::test]
async fn direct_pin_refusal_only_withdraws() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seeded(&db);
    let (c, host, mut calls) = connect(db.clone()).await;
    let req = p::SetMessagePinRequest {
        target: sent().target,
        message_id: ID,
        ..Default::default()
    };
    let result = respond(
        &mut calls,
        c.messages().set_message_pin(req),
        rpc::SET_MESSAGE_PIN,
        req,
        p::SetMessagePinResponse {
            success: false,
            updates: mixed(),
        },
    )
    .await;
    c.close().await;
    host.close().await;
    withdrawals(&db);
    assert!(!result.unwrap().success);
}

#[tokio::test]
async fn negative_unpin_count_only_withdraws_for_chat_and_thread() {
    for thread_root_id in [None, Some(ID)] {
        for direct in [false, true] {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            seeded(&db);
            let (c, host, mut calls) = connect(db.clone()).await;
            let chat = c.chat(ChatId::User(7)).unwrap();
            let req = p::UnpinAllMessagesRequest {
                target: sent().target,
                thread_root_id,
            };
            let work = async {
                if direct {
                    Ok(c.messages().unpin_all_messages(req).await?.unpinned_count)
                } else if let Some(id) = thread_root_id {
                    chat.thread(id).unwrap().clear_shared_pins(None).await
                } else {
                    chat.clear_shared_pins(None).await
                }
            };
            let resp = p::UnpinAllMessagesResponse {
                unpinned_count: -1,
                updates: mixed(),
            };
            let result = respond(&mut calls, work, rpc::UNPIN_ALL_MESSAGES, req, resp).await;
            c.close().await;
            host.close().await;
            withdrawals(&db);
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
    }
}

#[tokio::test]
async fn direct_edit_binds_disclosure_before_sidecars() {
    for case in [
        "id",
        "target",
        "text",
        "preview",
        "entities",
        "absent",
        "media",
        "date",
        "sender",
        "foreign",
        "missing_seq",
        "pending_seq",
        "sent_date",
        "scheduled",
        "valid",
    ] {
        edit(case, true).await;
    }
}

#[tokio::test]
async fn scoped_edit_requires_original_body_before_sidecars() {
    for case in ["revision", "sender", "acceptance", "absent", "valid"] {
        edit(case, false).await;
    }
}

async fn edit(case: &str, direct: bool) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap());
    seeded(&db);
    let (c, host, mut calls) = connect_with_directory(db.clone(), Some(&dir)).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let req = p::EditMessageRequest {
        target: sent().target,
        message_id: ID,
        message: Some("edited".into()),
        suppress_link_preview: Some(false),
        schedule_date: matches!(case, "date" | "scheduled").then_some(123),
        media: (case == "media").then_some(p::MediaSource {
            media: Some(p::media_source::Media::Photo(p::PhotoSource {
                file_id: 23,
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    let work = async {
        if direct {
            c.messages().edit_message(req.clone()).await.map(drop)
        } else {
            let patch = MessageEdit {
                text: req.message.clone(),
                suppress_link_preview: req.suppress_link_preview,
            };
            chat.edit_message(ID, patch, None).await.map(drop)
        }
    };
    let mut row = sent();
    row.message = "edited".into();
    row.body_revision = Some(3);
    row.suppress_link_preview = Some(false);
    match case {
        "id" => row.message_id += 1,
        "target" => row.target = Some(OTHER),
        "text" => row.message.clear(),
        "preview" => row.suppress_link_preview = None,
        "entities" => row.entities.push(p::Entity {
            r#type: 1,
            length: 1,
            ..Default::default()
        }),
        "revision" => row.body_revision = Some(2),
        "sender" => row.from_id = 7,
        "foreign" => row.from_id = 99,
        "missing_seq" => row.accept_seq = None,
        "sent_date" => row.scheduled_state = p::MessageScheduledState::Sent as i32,
        "pending_seq" | "scheduled" => {
            row.scheduled_state = p::MessageScheduledState::Pending as i32;
            row.schedule_date = Some(123);
            if case == "scheduled" {
                row.accept_seq = None;
            }
        }
        "acceptance" => row.accept_seq = Some(9),
        "absent" | "valid" | "media" | "date" => {}
        _ => unreachable!(),
    }
    let user = p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id: 7,
            name: Some("peer".into()),
            ..Default::default()
        })),
    };
    let resp = p::EditMessageResponse {
        message: (case != "absent").then_some(row),
        users: vec![user],
        updates: mixed(),
        ..Default::default()
    };
    let result = respond(&mut calls, work, rpc::EDIT_MESSAGE, req.clone(), resp).await;
    // The final directory check can race other SQLite work after the edit returns.
    let users = snapshot::stable_snapshot(|| c.local_users(42, vec![7]))
        .await
        .unwrap();
    c.close().await;
    host.close().await;
    let visible = matches!(users[0], LocalUser::Visible { .. });
    assert_eq!(visible, matches!(case, "valid" | "scheduled"), "{case}");
    if visible {
        result.unwrap();
        assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [8, ID]);
    } else {
        withdrawals(&db);
        assert!(matches!(result, Err(TinkleError::Codec(_))));
    }
}
