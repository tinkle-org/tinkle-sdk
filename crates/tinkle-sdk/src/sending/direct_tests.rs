//! Exercise typed and raw sends against the original wire and SQLite owner.
use super::*;
use crate::session_review_tests::{mutation_response as wire, support};
use p::update::Change;
use std::time::Duration;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods::messagesservice as rpc;
use tokio::sync::{mpsc, oneshot};

#[path = "boost_command_tests.rs"]
mod boost_command_tests;
#[path = "bot_command_tests.rs"]
mod bot_command_tests;
#[path = "call_command_tests.rs"]
mod call_command_tests;
#[path = "channel_command_tests.rs"]
mod channel_command_tests;
#[path = "group_command_tests.rs"]
mod group_command_tests;
#[path = "payment_command_tests.rs"]
mod payment_command_tests;
#[path = "publication_command_tests.rs"]
mod publication_command_tests;
#[path = "room_command_tests.rs"]
mod room_command_tests;
#[path = "room_management_tests.rs"]
mod room_management_tests;
#[path = "scheduled_tests.rs"]
mod scheduled_tests;
#[path = "sticker_command_tests.rs"]
mod sticker_command_tests;
#[path = "workforce_tests.rs"]
mod workforce_tests;

const TARGET: Option<p::Target> = Some(p::Target {
    kind: Some(p::target::Kind::ChatId(7)),
});
const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";
const KEYS: [i64; 3] = [i64::MIN, -7, i64::MAX];
const WAIT: Duration = Duration::from_secs(5);

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

async fn connected(
    db: Option<Arc<crate::Storage>>,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    connect_as(db, Some(42)).await
}

async fn connect_as(
    db: Option<Arc<crate::Storage>>,
    principal: Option<i64>,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let source = crate::TrustSource::Returning {
        trust: support::trust(),
        enrollment,
    };
    let client = match db {
        Some(db) => Client::new_sqlite(config, source, db),
        None => Client::new(config, source, crate::InMemoryCursorStore::new()),
    };
    let (tx, calls) = mpsc::channel(2);
    let accept = async {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                async move {
                    let outcome =
                        if req.method == tinkle_sdk_schema::methods::accountservice::GET_SESSIONS {
                            Outcome::Payload(vec![])
                        } else {
                            let (reply, result) = oneshot::channel();
                            tx.send((req, reply)).await.unwrap();
                            result.await.unwrap_or(Outcome::Payload(vec![]))
                        };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    };
    if let Some(id) = principal {
        client.set_principal_user_id(id).await;
    }
    if client.sqlite_storage().is_some() {
        let (store, status) =
            crate::enrollment::review_tests::fixture_store(&client, 4_102_444_800).await;
        client.bind_enrollment_store(store.clone()).await.unwrap();
        client
            .retirement
            .bind(support::trust(), &status, store, false, true);
        client.arm_retirement_schedule().await;
    }
    let (connected, host) = tokio::join!(client.connect(), accept);
    connected.unwrap();
    (client, host, calls)
}

fn photo(id: i64) -> Option<p::MediaSource> {
    Some(p::MediaSource {
        media: Some(p::media_source::Media::Photo(p::PhotoSource {
            file_id: id,
            ..Default::default()
        })),
    })
}

fn request(method: &str, schedule_date: Option<i32>) -> OutgoingRequest {
    match method {
        rpc::SEND_MESSAGE => OutgoingRequest::Text(p::SendMessageRequest {
            target: TARGET,
            schedule_date,
            idempotency_key: KEYS[0],
            message: " original ".into(),
            clear_draft: Some(true),
            clear_draft_dialog_id: Some(99),
            clear_draft_revision: Some(0),
            ..Default::default()
        }),
        rpc::SEND_MEDIA => OutgoingRequest::Media(p::SendMediaRequest {
            target: TARGET,
            schedule_date,
            idempotency_key: KEYS[0],
            media: photo(81),
            ..Default::default()
        }),
        rpc::SEND_ALBUM => OutgoingRequest::Album(p::SendAlbumRequest {
            target: TARGET,
            schedule_date,
            items: KEYS
                .iter()
                .enumerate()
                .map(|(i, &idempotency_key)| p::AlbumItem {
                    idempotency_key,
                    media: photo(81 + i as i64),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }),
        _ => unreachable!(),
    }
}

fn body(method: &str, index: i64) -> p::Message {
    p::Message {
        target: TARGET,
        from_id: 42,
        message_id: 100 - index,
        accept_seq: Some(5 + index),
        body_revision: Some(1),
        album_id: (method == rpc::SEND_ALBUM).then_some(17),
        message: if method == rpc::SEND_MESSAGE {
            " original ".into()
        } else {
            String::new()
        },
        media: (method != rpc::SEND_MESSAGE).then_some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: 81 + index,
                ..Default::default()
            })),
        }),
        ..Default::default()
    }
}

fn status(count: usize) -> p::SendStatus {
    p::SendStatus {
        target: TARGET,
        idempotency_key: KEYS[0],
        revision: 2,
        state: 3,
        retain_until: Some(prost_types::Timestamp {
            seconds: 4_100_000_000,
            nanos: 0,
        }),
        accepted: KEYS[..count]
            .iter()
            .enumerate()
            .map(|(i, &idempotency_key)| p::SendReceipt {
                idempotency_key,
                reference_withheld: Some(false),
                message_id: Some(100 - i as i64),
                album_id: (count > 1).then_some(17),
            })
            .collect(),
        ..Default::default()
    }
}

fn identity(key: i64) -> p::Update {
    p::Update {
        change: Some(Change::MessageAccepted(p::MessageAccepted {
            target: TARGET,
            idempotency_key: key,
            message_id: 100,
        })),
    }
}

async fn invoke(c: &Client, req: OutgoingRequest) -> Result<Vec<u8>, TinkleError> {
    let api = c.messages();
    Ok(match req {
        OutgoingRequest::Text(r) => api.send_message(r).await?.encode_to_vec(),
        OutgoingRequest::Media(r) => api.send_media(r).await?.encode_to_vec(),
        OutgoingRequest::Album(r) => api.send_album(r).await?.encode_to_vec(),
    })
}

async fn attempt(
    c: &Client,
    calls: &mut Calls,
    req: OutgoingRequest,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, TinkleError> {
    let (method, _, payload) = req.encode().unwrap();
    exchange(calls, method, &payload, bytes, invoke(c, req)).await
}

async fn exchange(
    calls: &mut Calls,
    method: &str,
    payload: &[u8],
    bytes: Vec<u8>,
    work: impl std::future::Future<Output = Result<Vec<u8>, TinkleError>>,
) -> Result<Vec<u8>, TinkleError> {
    let mut work = Box::pin(work);
    let (sent, reply) = tokio::select! {
        result = &mut work => panic!("early completion: {:?}", result.err()),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, method);
    assert_eq!(sent.payload, payload);
    reply.send(Outcome::Payload(bytes)).unwrap();
    let result = tokio::time::timeout(WAIT, work).await.unwrap();
    assert!(calls.is_empty());
    result
}

#[tokio::test]
async fn returning_without_cache_principal_still_binds_the_enrolled_sender() {
    let (client, host, mut calls) = connect_as(None, None).await;
    for method in METHODS {
        let req = request(method, None);
        let good = result(method, None);
        let foreign = result_from(method, None, 43);
        assert!(matches!(
            attempt(&client, &mut calls, req.clone(), foreign).await,
            Err(TinkleError::Codec(_))
        ));
        assert_eq!(
            attempt(&client, &mut calls, req, good.clone())
                .await
                .unwrap(),
            good
        );
    }
    assert_eq!(client.principal().await, crate::sync::UNKNOWN_PRINCIPAL);
    client.close().await;
    host.close().await;

    let (client, host, calls) = connect_as(None, Some(43)).await;
    assert!(
        tokio::time::timeout(WAIT, invoke(&client, request(rpc::SEND_MESSAGE, None)))
            .await
            .unwrap()
            .is_err()
    );
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn text_rejects_foreign_keys_and_merged_bodies_without_replay() {
    let (client, host, mut calls) = connected(None).await;
    let req = request(rpc::SEND_MESSAGE, None);
    let mut reply = p::SendMessageResponse {
        message: Some(body(rpc::SEND_MESSAGE, 0)),
        ..Default::default()
    };
    let good = reply.encode_to_vec();
    reply.updates.push(identity(-1));
    for bad in [
        reply.encode_to_vec(),
        good.repeat(2),
        wire::message(4, identity(KEYS[0]).encode_to_vec().repeat(2)),
    ] {
        assert!(matches!(
            attempt(&client, &mut calls, req.clone(), bad).await,
            Err(TinkleError::Codec(_))
        ));
    }
    reply.message = None;
    reply.updates = vec![identity(KEYS[0])];
    let one = reply.encode_to_vec();
    assert_eq!(
        attempt(&client, &mut calls, req, one.repeat(2))
            .await
            .unwrap(),
        one
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn immediate_media_requires_status_and_matching_original_main() {
    let (client, host, mut calls) = connected(None).await;
    let req = request(rpc::SEND_MEDIA, None);
    let mut reply = p::SendMediaResponse {
        message: Some(body(rpc::SEND_MEDIA, 0)),
        ..Default::default()
    };
    let missing = reply.encode_to_vec();
    reply.send_status = Some(status(1));
    let valid = reply.encode_to_vec();
    reply.message.as_mut().unwrap().media = body(rpc::SEND_MEDIA, 1).media;
    let substituted = reply.encode_to_vec();
    reply.message = None;
    for bad in [
        vec![],
        missing,
        substituted,
        reply.encode_to_vec().repeat(2),
    ] {
        assert!(matches!(
            attempt(&client, &mut calls, req.clone(), bad).await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert_eq!(
        attempt(&client, &mut calls, req, valid.clone())
            .await
            .unwrap(),
        valid
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn album_binds_all_slots_even_when_references_are_withheld() {
    let (client, host, mut calls) = connected(None).await;
    let req = request(rpc::SEND_ALBUM, None);
    let mut reply = p::SendAlbumResponse {
        messages: (0..3).map(|i| body(rpc::SEND_ALBUM, i)).collect(),
        send_status: Some(status(3)),
        ..Default::default()
    };
    let valid = reply.encode_to_vec();
    reply.messages.swap(1, 2);
    let reversed = reply.encode_to_vec();
    reply.messages.pop();
    let partial = reply.encode_to_vec();
    reply.messages.clear();
    let slots = &mut reply.send_status.as_mut().unwrap().accepted;
    slots[1].reference_withheld = Some(true);
    slots[1].message_id = None;
    slots[1].album_id = None;
    let withheld = reply.encode_to_vec();
    reply.send_status.as_mut().unwrap().accepted.swap(1, 2);
    for bad in [
        reversed,
        partial,
        reply.encode_to_vec(),
        wire::message(5, identity(KEYS[0]).encode_to_vec()),
    ] {
        assert!(matches!(
            attempt(&client, &mut calls, req.clone(), bad).await,
            Err(TinkleError::Codec(_))
        ));
    }
    for good in [valid, withheld] {
        assert_eq!(
            attempt(&client, &mut calls, req.clone(), good.clone())
                .await
                .unwrap(),
            good
        );
    }
    client.close().await;
    host.close().await;
}

const METHODS: [&str; 3] = [rpc::SEND_MESSAGE, rpc::SEND_MEDIA, rpc::SEND_ALBUM];

// Put the target last without changing any signed key or repeated item order.
fn raw_request(method: &str, due: Option<i32>) -> Vec<u8> {
    let mut payload = request(method, due).encode().unwrap().2;
    let target = wire::message(1, TARGET.unwrap().encode_to_vec());
    assert!(payload.starts_with(&target));
    payload.rotate_left(target.len());
    payload
}

#[tokio::test]
async fn raw_send_selectors_preserve_member_key_and_reject_foreign_receipts() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    // Get and Cancel use the same selector. Put the non-leading member key first.
    let mut payload = p::CancelSendRequest {
        target: None,
        idempotency_key: KEYS[1],
    }
    .encode_to_vec();
    payload.extend(
        p::CancelSendRequest {
            target: TARGET,
            idempotency_key: 0,
        }
        .encode_to_vec(),
    );
    for method in [rpc::GET_SEND_STATUS, rpc::CANCEL_SEND] {
        let raw = || client.call_raw(method, payload.clone(), 3000);
        let good = wire::message(1, status(3).encode_to_vec());
        assert_eq!(
            exchange(&mut calls, method, &payload, good.clone(), raw())
                .await
                .unwrap(),
            good
        );
        let foreign = wire::message(1, status(1).encode_to_vec());
        assert!(matches!(
            exchange(&mut calls, method, &payload, foreign, raw()).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(matches!(
            exchange(&mut calls, method, &payload, good.repeat(2), raw()).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(matches!(
            client.call_raw(method, payload.repeat(2), 3000).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(calls.is_empty());
    }
    let seed =
        crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0)).unwrap();
    db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, 0)
        .unwrap();
    let mixed = wire::joined([
        wire::message(1, status(1).encode_to_vec()),
        removal(2, 100),
        addition(2),
    ]);
    let method = rpc::CANCEL_SEND;
    let reply = exchange(
        &mut calls,
        method,
        &payload,
        mixed,
        client.call_raw_cancellable(method, payload.clone(), 3000, &crate::CancelToken::new()),
    )
    .await;
    assert!(matches!(reply, Err(TinkleError::Codec(_))));
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(21));
    assert!(client.sending().jobs().await.unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn raw_sends_reject_foreign_keys_but_apply_removals_before_return() {
    for method in METHODS {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let seed =
            crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0))
                .unwrap();
        db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, 0)
            .unwrap();
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [100]);
        let tag = if method == rpc::SEND_MESSAGE { 4 } else { 5 };
        let payload = raw_request(method, None);
        let mixed = wire::joined([
            result(method, None),
            wire::message(tag, identity(-999).encode_to_vec()),
            removal(tag, 100),
        ]);
        let reply = exchange(
            &mut calls,
            method,
            &payload,
            mixed,
            client.call_raw(method, payload.clone(), 3000),
        )
        .await;
        assert!(matches!(reply, Err(TinkleError::Codec(_))), "{method}");
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(21));
        assert!(client.sending().jobs().await.unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn cancellable_raw_sends_keep_order_and_separate_scheduled_receipts() {
    let (client, host, mut calls) = connected(None).await;
    let token = crate::CancelToken::new();
    for method in METHODS {
        let tag = if method == rpc::SEND_MESSAGE { 4 } else { 5 };
        let due = Some(i32::MAX);
        for (schedule, other) in [(due, None), (None, due)] {
            let payload = raw_request(method, schedule);
            let send = || client.call_raw_cancellable(method, payload.clone(), 3000, &token);
            assert!(matches!(
                exchange(&mut calls, method, &payload, result(method, other), send()).await,
                Err(TinkleError::Codec(_))
            ));
            let good = result(method, schedule);
            assert_eq!(
                exchange(&mut calls, method, &payload, good.clone(), send())
                    .await
                    .unwrap(),
                good
            );
        }
        let payload = raw_request(method, None);
        let mixed = wire::joined([result(method, None), removal(tag, 100), addition(tag)]);
        let receipt = exchange(
            &mut calls,
            method,
            &payload,
            mixed,
            client.call_raw_cancellable(method, payload.clone(), 3000, &token),
        )
        .await
        .unwrap();
        match method {
            rpc::SEND_MESSAGE => assert!(receipt.is_empty()),
            rpc::SEND_MEDIA => assert_eq!(receipt, wire::message(4, status(1).encode_to_vec())),
            _ => assert_eq!(receipt, wire::message(4, status(3).encode_to_vec())),
        }
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn raw_sends_reject_merged_selectors_and_cancellation_before_dispatch() {
    let (client, host, calls) = connected(None).await;
    let token = crate::CancelToken::new();
    token.cancel();
    for method in METHODS {
        let payload = raw_request(method, None);
        let ambiguous = wire::joined([
            wire::message(1, TARGET.unwrap().encode_to_vec()),
            payload.clone(),
        ]);
        assert!(matches!(
            client.call_raw(method, ambiguous, 1000).await,
            Err(TinkleError::Codec(_))
        ));
        assert_eq!(
            client
                .call_raw_cancellable(method, payload, 1000, &token)
                .await
                .unwrap_err()
                .code(),
            crate::ErrorCode::Cancelled
        );
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn raw_album_cancellation_ends_the_dispatched_wait_without_retry() {
    let (client, host, mut calls) = connected(None).await;
    let method = rpc::SEND_ALBUM;
    let payload = raw_request(method, None);
    let token = crate::CancelToken::new();
    let mut work = Box::pin(client.call_raw_cancellable(method, payload.clone(), 30_000, &token));
    let (sent, reply) = tokio::select! {
        _ = &mut work => panic!("missing album"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, method);
    assert_eq!(sent.payload, payload);
    token.cancel();
    assert_eq!(
        tokio::time::timeout(WAIT, work)
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        crate::ErrorCode::Cancelled
    );
    drop(reply);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

fn result(method: &str, due: Option<i32>) -> Vec<u8> {
    result_from(method, due, 42)
}

fn result_from(method: &str, due: Option<i32>, from_id: i64) -> Vec<u8> {
    let count = if method == rpc::SEND_ALBUM { 3 } else { 1 };
    let mut bytes = Vec::new();
    for i in 0..count {
        let mut m = body(method, i);
        m.from_id = from_id;
        if due.is_some() {
            m.scheduled_state = p::MessageScheduledState::Pending as i32;
            m.schedule_date = due;
            m.accept_seq = None;
        }
        bytes.extend(wire::message(1, m.encode_to_vec()));
    }
    if method != rpc::SEND_MESSAGE && due.is_none() {
        bytes.extend(wire::message(4, status(count as usize).encode_to_vec()));
    }
    bytes
}

fn user() -> p::User {
    p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id: 7,
            name: Some("peer".into()),
            ..Default::default()
        })),
    }
}

fn sibling(tag: u32, change: Change) -> Vec<u8> {
    wire::message(
        tag,
        p::Update {
            change: Some(change),
        }
        .encode_to_vec(),
    )
}

fn removal(tag: u32, message_id: i64) -> Vec<u8> {
    sibling(
        tag,
        Change::MessagesRemoved(p::MessagesRemoved {
            target: TARGET,
            removals: vec![p::MessageRemoval {
                message_id,
                scope: 1,
                message_revision: None,
            }],
        }),
    )
}

fn addition(tag: u32) -> Vec<u8> {
    sibling(
        tag,
        Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                message_id: 55,
                accept_seq: Some(55),
                from_id: 7,
                ..body(rpc::SEND_MESSAGE, 0)
            }),
        }),
    )
}

#[tokio::test]
async fn scheduled_sends_require_exact_due_time_and_no_file_status_or_history() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let due = Some(i32::MAX);
    for method in METHODS {
        let req = request(method, due);
        let valid = result(method, due);
        let mut bad = vec![result(method, Some(10)), result(method, None)];
        if method != rpc::SEND_MESSAGE {
            bad.push(wire::joined([
                valid.clone(),
                wire::message(4, status(1).encode_to_vec()),
            ]));
        }
        for wire in bad {
            assert!(matches!(
                attempt(&client, &mut calls, req.clone(), wire).await,
                Err(TinkleError::Codec(_))
            ));
        }
        assert_eq!(
            attempt(&client, &mut calls, req, valid.clone())
                .await
                .unwrap(),
            valid
        );
    }
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(client.sending().jobs().await.unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn non_file_media_and_withheld_text_have_no_file_status() {
    let (client, host, mut calls) = connected(None).await;
    let req = OutgoingRequest::Media(p::SendMediaRequest {
        target: TARGET,
        idempotency_key: KEYS[0],
        media: Some(p::MediaSource {
            media: Some(p::media_source::Media::Geo(Default::default())),
        }),
        ..Default::default()
    });
    let mut m = body(rpc::SEND_MEDIA, 0);
    m.media = Some(p::Media {
        media: Some(p::media::Media::Geo(Default::default())),
    });
    let mut reply = p::SendMediaResponse {
        message: Some(m),
        updates: vec![identity(KEYS[0])],
        ..Default::default()
    };
    let good = reply.encode_to_vec();
    assert_eq!(
        attempt(&client, &mut calls, req.clone(), good.clone())
            .await
            .unwrap(),
        good
    );
    reply.send_status = Some(status(1));
    assert!(matches!(
        attempt(&client, &mut calls, req, reply.encode_to_vec()).await,
        Err(TinkleError::Codec(_))
    ));
    let req = request(rpc::SEND_MESSAGE, None);
    assert!(attempt(&client, &mut calls, req.clone(), vec![])
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        attempt(
            &client,
            &mut calls,
            req,
            wire::message(2, user().encode_to_vec())
        )
        .await,
        Err(TinkleError::Codec(_))
    ));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn rejected_sends_apply_independent_withdrawals_but_no_bodies_or_users() {
    for method in METHODS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reply.sqlite");
        let db = Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let sender = client.own_dialog_scope(42).await.unwrap();
        let tag = if method == rpc::SEND_MESSAGE { 4 } else { 5 };
        let seed = body(rpc::SEND_MESSAGE, 0);
        let ops = crate::cache_projector::project_message_to_ops(ROOM, &seed).unwrap();
        db.apply_journal_page_fenced(OWNER, ROOM, &ops, 21, 0)
            .unwrap();
        db.apply_journal_page_fenced("user:43", ROOM, &ops, 22, 0)
            .unwrap();
        let other = "target:user:7";
        db.save_journal(OWNER, other, 19).unwrap();
        let mixed = wire::joined([
            addition(tag),
            wire::message(tag, wire::message(999, [])),
            wire::message(tag, [0xff]),
            wire::message(
                tag,
                wire::message(
                    27,
                    wire::message(1, wire::joined([wire::scalar(1, 7), wire::scalar(2, 7)])),
                ),
            ),
            result(method, None),
            wire::message(2, user().encode_to_vec()),
            wire::message(tag, identity(-999).encode_to_vec()),
            removal(tag, 100),
            removal(tag, 100),
            sibling(
                tag,
                Change::ConversationAccessChanged(p::ConversationAccessChanged {
                    target: Some(p::Target {
                        kind: Some(p::target::Kind::UserId(7)),
                    }),
                }),
            ),
            addition(tag),
        ]);
        assert!(matches!(
            attempt(&sender, &mut calls, request(method, None), mixed).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
        assert!(!db.stream_state(OWNER, other).unwrap().valid);
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(21));
        assert_eq!(db.cached_message_ids("user:43", ROOM).unwrap(), [100]);
        assert!(matches!(
            client.local_users(42, vec![7]).await.unwrap()[0],
            crate::LocalUser::Unknown { .. }
        ));
        assert!(client.sending().jobs().await.unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn scoped_matching_replies_publish_only_after_withdrawal_and_never_replay() {
    for method in METHODS {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let tag = if method == rpc::SEND_MESSAGE { 4 } else { 5 };
        let valid = wire::joined([
            result(method, None),
            wire::message(2, user().encode_to_vec()),
        ]);
        let valid = match method {
            rpc::SEND_MESSAGE => p::SendMessageResponse::decode(&*valid)
                .unwrap()
                .encode_to_vec(),
            rpc::SEND_MEDIA => p::SendMediaResponse::decode(&*valid)
                .unwrap()
                .encode_to_vec(),
            _ => p::SendAlbumResponse::decode(&*valid)
                .unwrap()
                .encode_to_vec(),
        };
        let mixed = wire::joined([
            addition(tag),
            wire::message(tag, wire::message(999, [])),
            valid.clone(),
            removal(tag, 88),
            addition(tag),
        ]);
        assert_eq!(
            attempt(&client, &mut calls, request(method, None), mixed)
                .await
                .unwrap(),
            valid
        );
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [55]);
        assert!(
            matches!(&client.local_users(42, vec![7]).await.unwrap()[0], crate::LocalUser::Visible { profile } if profile.name.as_deref() == Some("peer"))
        );
        let withheld = wire::joined([result(method, None), removal(tag, 100), addition(tag)]);
        let hidden = attempt(&client, &mut calls, request(method, None), withheld)
            .await
            .unwrap();
        match method {
            rpc::SEND_MESSAGE => assert!(hidden.is_empty()),
            rpc::SEND_MEDIA => assert_eq!(hidden, wire::message(4, status(1).encode_to_vec())),
            _ => assert_eq!(hidden, wire::message(4, status(3).encode_to_vec())),
        }
        assert!(client.sending().jobs().await.unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn earlier_removal_blocks_later_body_and_sidecars_even_in_a_valid_conversation() {
    for method in METHODS {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let id = if method == rpc::SEND_ALBUM { 99 } else { 100 };
        let first = wire::joined([result(rpc::SEND_MESSAGE, None), removal(4, id)]);
        attempt(&client, &mut calls, request(rpc::SEND_MESSAGE, None), first)
            .await
            .unwrap();
        assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
        assert!(db.capture_thread_scope(OWNER, ROOM, id).is_err());
        let tag = if method == rpc::SEND_MESSAGE { 4 } else { 5 };
        let stale = wire::joined([
            result(method, None),
            wire::message(2, user().encode_to_vec()),
            addition(tag),
        ]);
        let reply = attempt(&client, &mut calls, request(method, None), stale).await;
        assert!(matches!(reply, Err(TinkleError::Sync(_))), "{method}");
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert!(matches!(
            client.local_users(42, vec![7]).await.unwrap()[0],
            crate::LocalUser::Unknown { .. }
        ));
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn dropped_waiter_leaves_withdrawal_but_no_sibling_or_directory_disclosure() {
    interrupted_withdrawal(Interrupt::Drop).await;
}

#[tokio::test]
async fn raw_send_cancellation_and_timeout_leave_withdrawal_but_no_disclosure() {
    interrupted_withdrawal(Interrupt::Cancel).await;
    interrupted_withdrawal(Interrupt::Timeout).await;
}

#[tokio::test]
async fn cancel_send_waiter_does_not_own_admitted_withdrawals() {
    interrupted_withdrawal(Interrupt::CancelSelector).await;
}

enum Interrupt {
    Drop,
    Cancel,
    CancelSelector,
    Timeout,
}

async fn interrupted_withdrawal(interrupt: Interrupt) {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let generation = client.session_generation().unwrap();
    let profile = generation.profile.get().unwrap();
    let seed =
        crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0)).unwrap();
    db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, 0)
        .unwrap();
    let selector = matches!(interrupt, Interrupt::CancelSelector);
    let method = if selector {
        rpc::CANCEL_SEND
    } else {
        rpc::SEND_MESSAGE
    };
    let token = crate::CancelToken::new();
    let mut work = Box::pin(async {
        match interrupt {
            Interrupt::Drop => invoke(&client, request(method, None)).await,
            Interrupt::Cancel => {
                client
                    .call_raw_cancellable(method, raw_request(method, None), 3000, &token)
                    .await
            }
            Interrupt::CancelSelector => {
                let request = p::CancelSendRequest {
                    target: TARGET,
                    idempotency_key: KEYS[1],
                };
                client
                    .call_raw_cancellable(method, request.encode_to_vec(), 3000, &token)
                    .await
            }
            Interrupt::Timeout => {
                client
                    .call_raw(method, raw_request(method, None), 1000)
                    .await
            }
        }
    });
    let (sent, reply) = tokio::select! {
        _ = &mut work => panic!("missing send"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, method);
    let held = client.checkpoint_save.lock().await;
    let bytes = if selector {
        wire::joined([
            wire::message(1, status(3).encode_to_vec()),
            addition(2),
            removal(2, 100),
        ])
    } else {
        wire::joined([
            wire::message(1, body(rpc::SEND_MESSAGE, 1).encode_to_vec()),
            wire::message(2, user().encode_to_vec()),
            addition(4),
            removal(4, 100),
        ])
    };
    reply.send(Outcome::Payload(bytes)).unwrap();
    tokio::select! {
        _ = &mut work => panic!("published before withdrawal"),
        wait = tokio::time::timeout(WAIT, async {
            while client.pending_message_withdrawals.load(Ordering::SeqCst) == 0 { tokio::task::yield_now().await; }
        }) => wait.unwrap(),
    }
    if !matches!(interrupt, Interrupt::Drop) {
        let expected = if matches!(interrupt, Interrupt::Cancel | Interrupt::CancelSelector) {
            token.cancel();
            crate::ErrorCode::Cancelled
        } else {
            crate::ErrorCode::DeadlineExceeded
        };
        assert_eq!(
            tokio::time::timeout(WAIT, &mut work)
                .await
                .unwrap()
                .unwrap_err()
                .code(),
            expected
        );
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [100]);
    }
    assert!(profile.pending_replies() > 0);
    drop(work);
    drop(held);
    tokio::time::timeout(WAIT, async {
        // The read barrier ends before the detached worker finishes queuing
        // repairs. Wait for this installation's producer before checking users.
        while client.pending_message_withdrawals.load(Ordering::SeqCst) != 0
            || profile.pending_replies() != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(21));
    assert!(matches!(
        client.local_users(42, vec![7]).await.unwrap()[0],
        crate::LocalUser::Unknown { .. }
    ));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_typed_sends_reject_same_revision_withdrawal_before_publication() {
    for method in METHODS {
        held_withdrawal(method, false).await;
    }
}

#[tokio::test]
async fn held_raw_album_rejects_same_revision_withdrawal_of_middle_item() {
    held_withdrawal(rpc::SEND_ALBUM, true).await;
}

async fn held_withdrawal(method: &str, raw: bool) {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let mut work = Box::pin(async {
        if raw {
            client
                .call_raw(method, raw_request(method, None), 3000)
                .await
        } else {
            invoke(&client, request(method, None)).await
        }
    });
    let (sent, reply) = tokio::select! {
        _ = &mut work => panic!("missing send"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, method);
    let item = body(method, i64::from(method == rpc::SEND_ALBUM));
    let id = item.message_id;
    db.apply_journal_page_fenced(
        OWNER,
        ROOM,
        &tinkle_sdk_storage::CacheOps {
            body_invalidations: vec![(ROOM.into(), id, item.body_revision.unwrap())],
            ..Default::default()
        },
        21,
        0,
    )
    .unwrap();
    // A fresh authorized read could return this revision. This send predates the withdrawal.
    let fresh = db.capture_thread_scope(OWNER, ROOM, id).unwrap();
    db.check_thread_page(
        &fresh,
        &[(id, item.accept_seq.unwrap(), item.body_revision)],
    )
    .unwrap();
    let tag = if method == rpc::SEND_MESSAGE { 4 } else { 5 };
    reply
        .send(Outcome::Payload(wire::joined([
            result(method, None),
            wire::message(2, user().encode_to_vec()),
            addition(tag),
            removal(tag, 88),
        ])))
        .unwrap();
    let response = tokio::time::timeout(WAIT, work).await.unwrap();
    assert!(matches!(response, Err(TinkleError::Sync(_))), "{method}");
    assert!(db.capture_thread_scope(OWNER, ROOM, 88).is_err());
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(21));
    assert!(matches!(
        client.local_users(42, vec![7]).await.unwrap()[0],
        crate::LocalUser::Unknown { .. }
    ));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_album_cannot_disclose_into_replaced_cache() {
    held_album_replacement(|db| db.clear_principal(OWNER).unwrap()).await;
}

#[tokio::test]
async fn held_album_cannot_disclose_after_target_revalidation() {
    held_album_replacement(|db| {
        db.mark_rebuild(OWNER, ROOM).unwrap();
        db.install_snapshot(OWNER, ROOM, 21, 0, None).unwrap();
        assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
    })
    .await;
}

async fn held_album_replacement(replace: impl FnOnce(&crate::Storage)) {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let mut work = Box::pin(invoke(&client, request(rpc::SEND_ALBUM, None)));
    let (sent, reply) = tokio::select! {
        _ = &mut work => panic!("missing album"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, rpc::SEND_ALBUM);
    replace(&db);
    reply
        .send(Outcome::Payload(wire::joined([
            result(rpc::SEND_ALBUM, None),
            wire::message(2, user().encode_to_vec()),
            addition(5),
        ])))
        .unwrap();
    assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(!matches!(
        client.local_users(42, vec![7]).await.as_deref(),
        Ok([crate::LocalUser::Visible { .. }])
    ));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn denial_and_socket_loss_do_not_retry_a_direct_send() {
    for method in METHODS {
        for denied in [true, false] {
            let (client, host, mut calls) = connected(None).await;
            let req = request(method, None);
            let expected = req.encode().unwrap().2;
            let mut work = Box::pin(invoke(&client, req));
            let (sent, reply) = tokio::select! {
                _ = &mut work => panic!("missing send"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.method, method);
            assert_eq!(sent.payload, expected);
            if denied {
                reply
                    .send(Outcome::Error(syntra_core::proto::RpcError {
                        code: crate::ErrorCode::PermissionDenied as i32,
                        message: "private diagnostic".into(),
                    }))
                    .unwrap();
            } else {
                host.suspend();
            }
            let error = tokio::time::timeout(WAIT, work).await.unwrap().unwrap_err();
            if denied {
                assert_eq!(error.code(), crate::ErrorCode::PermissionDenied);
                assert!(!error.to_string().contains("private diagnostic"));
            } else {
                assert!(error.is_unknown_outcome(), "{method}: {error:?}");
            }
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn file_receipts_reject_nested_duplicates_identity_leaks_and_orphan_sidecars() {
    let (client, host, mut calls) = connected(None).await;
    for method in [rpc::SEND_MEDIA, rpc::SEND_ALBUM] {
        let req = request(method, None);
        let count = if method == rpc::SEND_MEDIA { 1 } else { 3 };
        let good = status(count);
        let mut foreign = good.clone();
        foreign.target = Some(p::Target {
            kind: Some(p::target::Kind::UserId(7)),
        });
        let mut missing = good.clone();
        missing.accepted[0].reference_withheld = None;
        let mut hidden = good.clone();
        hidden.accepted[0].reference_withheld = Some(true);
        hidden.accepted[0].message_id = None;
        hidden.accepted[0].album_id = None;
        let mut pending = good.clone();
        pending.state = 1;
        pending.revision = 1;
        pending.retain_until = None;
        pending.accepted.clear();
        for bad in [
            wire::message(4, foreign.encode_to_vec()),
            wire::message(4, missing.encode_to_vec()),
            wire::message(4, wire::joined([wire::scalar(3, 1), good.encode_to_vec()])),
            wire::joined([
                wire::message(4, hidden.encode_to_vec()),
                wire::message(5, identity(KEYS[0]).encode_to_vec()),
            ]),
            wire::joined([
                wire::message(4, good.encode_to_vec()),
                wire::message(2, user().encode_to_vec()),
            ]),
            wire::joined([
                wire::message(4, pending.encode_to_vec()),
                wire::message(1, body(method, 0).encode_to_vec()),
            ]),
        ] {
            assert!(matches!(
                attempt(&client, &mut calls, req.clone(), bad).await,
                Err(TinkleError::Codec(_))
            ));
        }
        for status in [good, hidden, pending] {
            let wire = wire::message(4, status.encode_to_vec());
            assert_eq!(
                attempt(&client, &mut calls, req.clone(), wire.clone())
                    .await
                    .unwrap(),
                wire
            );
        }
    }
    client.close().await;
    host.close().await;
}
