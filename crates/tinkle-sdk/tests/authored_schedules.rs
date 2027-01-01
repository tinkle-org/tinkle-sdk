//! One encrypted peer; it never decides local action eligibility or replays a mutation.
#[expect(dead_code, reason = "Returning fixture does not use Bootstrap helpers")]
mod support;
use prost::Message as _;
use std::sync::Arc;
use syntra_core::proto::{
    frame::Body, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult,
};
use syntra_core::secure_channel::{self, Mode, Secret32};
use tinkle_sdk::{
    sending::{AuthoredSendInput, ScheduleJobState as State},
    Client, Storage,
};
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tokio::sync::{mpsc, oneshot};

const ID: i64 = 9_007_199_254_740_993;
const DUE: i32 = i32::MAX - 100;
const TARGET: p::Target = p::Target {
    kind: Some(p::target::Kind::UserId(7)),
};
type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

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

fn returning() -> tinkle_sdk::TrustSource {
    let status = p::DeviceEnrollmentStatus {
        operation_id: "11111111-1111-4111-8111-111111111111".into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        scope: 1,
        state: 2,
        user_id: 42,
        account_auth_epoch: 1,
        expires_at: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
    };
    tinkle_sdk::TrustSource::Returning {
        trust: support::trust(),
        enrollment: tinkle_sdk::Enrollment::from_active_status([9; 32], &status).unwrap(),
    }
}

fn descriptor(key: i64, state: i32, due: i32) -> p::ScheduledMessage {
    p::ScheduledMessage {
        target: Some(TARGET),
        message_id: ID,
        idempotency_key: key,
        state,
        scheduled_at: Some(prost_types::Timestamp {
            seconds: due.into(),
            nanos: 0,
        }),
        ..Default::default()
    }
}

fn result(messages: Vec<p::ScheduledMessage>) -> Outcome {
    Outcome::Payload(p::GetScheduledMessagesResponse { messages }.encode_to_vec())
}

async fn exchange<T: std::fmt::Debug>(
    calls: &mut Calls,
    task: impl std::future::Future<Output = T>,
    method: &str,
    response: impl FnOnce(Vec<u8>) -> Outcome,
) -> T {
    let mut task = std::pin::pin!(task);
    tokio::select! {
        biased;
        early = &mut task => panic!("missing {method}: {early:?}"),
        call = calls.recv() => {
            let (request, reply) = call.unwrap();
            assert_eq!(request.method, method);
            reply.send(response(request.payload)).unwrap();
        }
    }
    task.await
}

async fn lookup<T: std::fmt::Debug>(
    calls: &mut Calls,
    task: impl std::future::Future<Output = T>,
    key: i64,
    reply: Outcome,
) -> T {
    exchange(calls, task, rpc::GET_SCHEDULED_MESSAGES, |bytes| {
        assert_eq!(
            p::GetScheduledMessagesRequest::decode(&*bytes).unwrap(),
            p::GetScheduledMessagesRequest {
                target: Some(TARGET),
                message_ids: vec![],
                idempotency_keys: vec![key],
            }
        );
        reply
    })
    .await
}

fn gateway(
    listener: tokio::net::TcpListener,
    connections: usize,
) -> (Calls, tokio::task::JoinHandle<()>) {
    let (tx, calls) = mpsc::channel(4);
    let server = tokio::spawn(async move {
        for _ in 0..connections {
            let (stream, _) = listener.accept().await.unwrap();
            let tx = tx.clone();
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let handle = support::accept_with_security(stream, security, move |request, _| {
                let tx = tx.clone();
                async move {
                    let outcome = if request.method
                        == tinkle_sdk_schema::methods::accountservice::GET_SESSIONS
                    {
                        Outcome::Payload(vec![])
                    } else {
                        let (reply, rx) = oneshot::channel();
                        tx.send((request, reply)).await.unwrap();
                        rx.await.unwrap()
                    };
                    Frame {
                        body: Some(Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                        ..Default::default()
                    }
                }
            })
            .await
            .unwrap();
            while !handle.is_closed() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            handle.close().await;
        }
    });
    (calls, server)
}

#[tokio::test]
async fn lost_change_reopens_lookup_only_and_terminal_readback_fences_dismissal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("schedules.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let open = || {
        Client::new_sqlite(
            config.clone(),
            returning(),
            Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let (mut calls, server) = gateway(listener, 3);
    let client = open();
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    let send = client.sending();
    let input = AuthoredSendInput::ScheduledText {
        text: "later".into(),
        due: DUE,
    };
    let first = send
        .prepare_authored_send(42, TARGET, "later".into(), input.clone())
        .await
        .unwrap();
    let id = first.operation_id;
    let mut key = 0;
    let sent = exchange(
        &mut calls,
        send.retry_authored_send(42, TARGET, id.clone(), first.revision, None),
        rpc::SEND_MESSAGE,
        |bytes| {
            key = p::SendMessageRequest::decode(&*bytes)
                .unwrap()
                .idempotency_key;
            assert_ne!(key, 0);
            Outcome::Payload(vec![])
        },
    )
    .await
    .unwrap();
    assert!(!sent.can_retry && !sent.can_dismiss);
    assert!(send
        .schedule_cancel(42, TARGET, id.clone(), sent.revision)
        .await
        .is_err());
    let pending = lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), sent.revision),
        key,
        result(vec![descriptor(key, 1, DUE)]),
    )
    .await
    .unwrap();
    assert!(pending.can_change && !pending.can_dismiss);
    assert!(send
        .schedule_reschedule(42, TARGET, id.clone(), pending.revision, 1)
        .await
        .is_err());
    assert!(send
        .schedule_cancel(42, TARGET, id.clone(), sent.revision)
        .await
        .is_err());
    let edit = |bytes: Vec<u8>| {
        assert_eq!(
            p::EditMessageRequest::decode(&*bytes).unwrap(),
            p::EditMessageRequest {
                target: Some(TARGET),
                message_id: ID,
                schedule_date: Some(DUE + 1),
                ..Default::default()
            }
        );
    };
    // Drop after transmission. The peer may still commit.
    {
        let mut work = std::pin::pin!(send.schedule_reschedule(
            42,
            TARGET,
            id.clone(),
            pending.revision,
            DUE + 1
        ));
        let (request, reply) = tokio::select! {
            _ = &mut work => panic!("edit not dispatched"),
            call = calls.recv() => call.unwrap(),
        };
        assert_eq!(request.method, rpc::EDIT_MESSAGE);
        edit(request.payload);
        let interrupted = send.schedule_inspect(42, TARGET, id.clone()).await.unwrap();
        assert_eq!(interrupted.requested_due, Some(DUE + 1));
        assert!(!interrupted.can_change);
        reply.send(Outcome::Payload(vec![])).unwrap();
    }
    client.close().await;
    drop(client);
    let client = open();
    client.set_principal_user_id(42).await;
    let send = client.sending();
    let current = send.schedule_inspect(42, TARGET, id.clone()).await.unwrap();
    assert_eq!(current.requested_due, Some(DUE + 1));
    assert!(!current.can_change && !current.can_dismiss);
    assert!(send.schedule_inspect(43, TARGET, id.clone()).await.is_err());
    client.connect().await.unwrap();
    assert!(calls.try_recv().is_err());
    assert!(lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), current.revision),
        key,
        Outcome::Error(RpcError {
            code: syntra_core::ErrorCode::PermissionDenied as i32,
            message: "denied".into(),
        }),
    )
    .await
    .is_err());
    // Denial fences this session; only a fresh Returning admission may check again.
    client.close().await;
    drop(client);
    let client = open();
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    let send = client.sending();
    let mut current = send.schedule_inspect(42, TARGET, id.clone()).await.unwrap();
    assert_eq!(current.requested_due, Some(DUE + 1));
    assert!(!current.can_change && !current.can_dismiss);
    for reply in [
        result(vec![]),
        result(vec![p::ScheduledMessage {
            message_id: ID + 1,
            ..descriptor(key, 4, DUE)
        }]),
    ] {
        assert!(lookup(
            &mut calls,
            send.schedule_lookup(42, TARGET, id.clone(), current.revision),
            key,
            reply
        )
        .await
        .is_err());
        current = send.schedule_inspect(42, TARGET, id.clone()).await.unwrap();
        assert_eq!(current.requested_due, Some(DUE + 1));
        assert!(!current.can_change && !current.can_dismiss);
    }
    current = lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), current.revision),
        key,
        result(vec![descriptor(key, 1, DUE + 1)]),
    )
    .await
    .unwrap();
    assert_eq!(current.due, Some(DUE + 1));
    assert!(current.can_change);
    let cancel = |bytes: Vec<u8>| {
        assert_eq!(
            p::CancelScheduledMessagesRequest::decode(&*bytes).unwrap(),
            p::CancelScheduledMessagesRequest {
                target: Some(TARGET),
                message_ids: vec![ID],
            }
        );
    };
    assert!(exchange(
        &mut calls,
        send.schedule_cancel(42, TARGET, id.clone(), current.revision),
        rpc::CANCEL_SCHEDULED_MESSAGES,
        |bytes| {
            cancel(bytes);
            result(vec![])
        }
    )
    .await
    .is_err());
    current = send.schedule_inspect(42, TARGET, id.clone()).await.unwrap();
    assert!(current.cancel_requested && !current.can_change);
    current = lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), current.revision),
        key,
        result(vec![descriptor(key, 1, DUE + 1)]),
    )
    .await
    .unwrap();
    let canceled = exchange(
        &mut calls,
        send.schedule_cancel(42, TARGET, id.clone(), current.revision),
        rpc::CANCEL_SCHEDULED_MESSAGES,
        |bytes| {
            cancel(bytes);
            result(vec![descriptor(key, 4, DUE + 1)])
        },
    )
    .await
    .unwrap();
    assert_eq!(canceled.state, State::Canceled);
    assert!(!canceled.can_dismiss);
    current = canceled.clone();
    for rows in [
        vec![],
        vec![descriptor(key, 3, DUE + 1)],
        vec![descriptor(key, 4, DUE)],
    ] {
        assert!(lookup(
            &mut calls,
            send.schedule_lookup(42, TARGET, id.clone(), current.revision),
            key,
            result(rows)
        )
        .await
        .is_err());
        current = send.schedule_inspect(42, TARGET, id.clone()).await.unwrap();
        assert_eq!(current.state, State::Canceled);
        assert!(!current.can_dismiss);
    }
    let terminal = lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), current.revision),
        key,
        result(vec![descriptor(key, 4, DUE + 1)]),
    )
    .await
    .unwrap();
    assert!(terminal.can_dismiss && !terminal.can_change);
    assert!(send
        .schedule_dismiss(42, TARGET, id.clone(), canceled.revision)
        .await
        .is_err());
    send.schedule_dismiss(42, TARGET, id, terminal.revision)
        .await
        .unwrap();
    assert!(send
        .prepare_authored_send(42, TARGET, "later".into(), input)
        .await
        .is_err());
    assert!(send.authored_sends(42, TARGET).await.unwrap().is_empty());
    assert!(calls.try_recv().is_err());
    client.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn pending_edit_preserves_original_and_processing_cannot_regress_or_dismiss() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let (mut calls, server) = gateway(listener, 1);
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let client = Client::new_sqlite(config, returning(), db.clone());
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    let send = client.sending();
    let prepared = send
        .prepare_authored_send(
            42,
            TARGET,
            "edit".into(),
            AuthoredSendInput::ScheduledText {
                text: "later".into(),
                due: DUE,
            },
        )
        .await
        .unwrap();
    let id = prepared.operation_id;
    let original = send.get(id.clone()).await.unwrap();
    let key = p::SendMessageRequest::decode(&*original.payload)
        .unwrap()
        .idempotency_key;
    let body = |due| p::Message {
        message_id: ID,
        target: Some(TARGET),
        from_id: 42,
        message: "later".into(),
        scheduled_state: p::MessageScheduledState::Pending as i32,
        schedule_date: Some(due),
        ..Default::default()
    };
    let sent = exchange(
        &mut calls,
        send.retry_authored_send(42, TARGET, id.clone(), prepared.revision, None),
        rpc::SEND_MESSAGE,
        |_| {
            Outcome::Payload(
                p::SendMessageResponse {
                    message: Some(body(DUE)),
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        },
    )
    .await
    .unwrap();
    let pending = lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), sent.revision),
        key,
        result(vec![descriptor(key, 1, DUE)]),
    )
    .await
    .unwrap();
    let edited = exchange(
        &mut calls,
        send.schedule_reschedule(42, TARGET, id.clone(), pending.revision, DUE + 1),
        rpc::EDIT_MESSAGE,
        |_| {
            Outcome::Payload(
                p::EditMessageResponse {
                    message: Some(body(DUE + 1)),
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        },
    )
    .await
    .unwrap();
    assert_eq!(edited.due, Some(DUE + 1));
    assert_eq!(edited.requested_due, None);
    assert_eq!(
        send.get(id.clone()).await.unwrap().payload,
        original.payload
    );
    let processing = lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), edited.revision),
        key,
        result(vec![descriptor(key, 2, DUE + 1)]),
    )
    .await
    .unwrap();
    assert_eq!(processing.state, State::Processing);
    assert!(!processing.can_change && !processing.can_dismiss);
    assert!(send
        .schedule_cancel(42, TARGET, id.clone(), processing.revision)
        .await
        .is_err());
    assert!(send
        .schedule_dismiss(42, TARGET, id.clone(), processing.revision)
        .await
        .is_err());
    assert!(lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), processing.revision),
        key,
        result(vec![descriptor(key, 1, DUE)])
    )
    .await
    .is_err());
    let latest = send.schedule_inspect(42, TARGET, id.clone()).await.unwrap();
    assert_eq!(latest.state, State::Processing);
    let delivered = lookup(
        &mut calls,
        send.schedule_lookup(42, TARGET, id.clone(), latest.revision),
        key,
        result(vec![descriptor(key, 3, DUE + 1)]),
    )
    .await
    .unwrap();
    assert!(delivered.can_dismiss && !delivered.can_change);
    assert_eq!(delivered.state, State::Delivered);
    assert!(db
        .get_messages("user:42", &original.target_key, 10, None)
        .unwrap()
        .is_empty());
    send.schedule_dismiss(42, TARGET, id, delivered.revision)
        .await
        .unwrap();
    client.close().await;
    server.await.unwrap();
}
