use super::*;
use crate::{session_review_tests::support, Enrollment, ErrorCode, InMemoryCursorStore, Storage};
use std::time::Duration;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods;
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(3);
const KEY: &str = "target:user:7";
const ROOT: i64 = i64::MAX - 1;

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

fn returning(owner: Option<i64>) -> TrustSource {
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = owner;
    TrustSource::Returning {
        trust: support::trust(),
        enrollment,
    }
}

type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

async fn connect(
    source: TrustSource,
    principal: i64,
    db: Option<Arc<Storage>>,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut security = support::server_security();
    if matches!(source, TrustSource::Returning { .. }) {
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
    }
    let config = support::config(listener.local_addr().unwrap());
    let client = match db {
        Some(db) => Client::new_sqlite(config, source, db),
        None => Client::new(config, source, InMemoryCursorStore::new()),
    };
    let (tx, calls) = mpsc::channel(2);
    let server = tokio::spawn(async move {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                async move {
                    let outcome = match req.method.as_str() {
                        methods::accountservice::GET_SESSIONS => Outcome::Payload(vec![]),
                        methods::connectionservice::KEEP_ALIVE => Outcome::Payload(
                            p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                        ),
                        _ => {
                            let (reply, result) = oneshot::channel();
                            tx.send((req, reply)).await.unwrap();
                            result.await.unwrap_or(Outcome::Payload(vec![]))
                        }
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
    });
    client.set_principal_user_id(principal).await;
    client.connect().await.unwrap();
    (client, server.await.unwrap(), calls)
}

fn row(id: i64, seq: i64) -> p::Message {
    p::Message {
        target: Some(parse_target_key(KEY).unwrap()),
        message_id: id,
        accept_seq: Some(seq),
        from_id: 7,
        body_revision: Some(2),
        message: "  你好  ".into(),
        reply_to: Some(p::MessageReplyHeader {
            thread_root_id: ROOT,
            reply_to_message_id: ROOT,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn page(messages: Vec<p::Message>) -> p::ListThreadMessagesResponse {
    p::ListThreadMessagesResponse {
        messages,
        count: 93,
        read_inbox_max_id: Some(0),
        read_outbox_max_id: Some(i64::MAX),
        ..Default::default()
    }
}

async fn read(c: &Client) -> Result<ThreadPage, E> {
    c.load_thread_messages(42, KEY.into(), ROOT, None, 20, None)
        .await
}

#[tokio::test]
async fn scoped_thread_requests_only_its_own_chat_and_root() {
    let (client, host, mut calls) = connect(returning(Some(42)), 42, None).await;
    let thread = client
        .chat(crate::ChatId::User(7))
        .unwrap()
        .thread(ROOT)
        .unwrap();
    assert!(calls.is_empty());
    let mut load = Box::pin(thread.load_messages(Some(100), 20));
    let response = held(&mut calls, &mut load, KEY, Some(100)).await;
    response
        .send(Outcome::Payload(page(vec![row(97, 8)]).encode_to_vec()))
        .unwrap();
    let result = load.await.unwrap();
    assert_eq!((result.root_id, result.replies[0].message_id), (ROOT, 97));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

async fn held(
    calls: &mut Calls,
    read: &mut (impl Future<Output = Result<ThreadPage, E>> + Unpin),
    key: &str,
    offset_id: Option<i64>,
) -> oneshot::Sender<Outcome> {
    let (req, reply) = tokio::select! {
        result = read => panic!("premature completion: {:?}", result.err()),
        call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(req.method, LIST_THREAD_MESSAGES);
    assert_eq!(
        req.payload,
        p::ListThreadMessagesRequest {
            target: Some(parse_target_key(key).unwrap()),
            message_id: ROOT,
            offset_id,
            limit: 20,
            ..Default::default()
        }
        .encode_to_vec()
    );
    reply
}

#[tokio::test]
async fn one_scoped_page_preserves_source_order_optional_markers_and_opaque_ids() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(returning(Some(42)), 42, Some(db.clone())).await;
    let mut first = Box::pin(read(&c));
    let tx = held(&mut calls, &mut first, KEY, None).await;
    let mut nested = row(3, 11);
    nested.reply_to.as_mut().unwrap().reply_to_message_id = i64::MAX;
    let mut rich = row(i64::MAX, 10);
    rich.from_id = 42;
    rich.entities.push(Default::default());
    tx.send(Outcome::Payload(page(vec![nested, rich]).encode_to_vec()))
        .unwrap();
    let result = timeout(WAIT, first).await.unwrap().unwrap();
    assert_eq!(
        (result.owner, &*result.target_key, result.root_id),
        (42, KEY, ROOT)
    );
    assert_eq!((result.total_count, result.replies.len()), (93, 2));
    assert_eq!(
        (result.read_inbox_max_id, result.read_outbox_max_id),
        (Some(0), Some(i64::MAX))
    );
    assert_eq!(result.replies[0].message_id, 3);
    assert_eq!(result.replies[0].from_id, 7);
    assert_eq!(result.replies[0].plain_text.as_deref(), Some("  你好  "));
    assert_eq!(result.replies[1].plain_text, None);
    assert_eq!(result.older_before_id, Some(i64::MAX));
    let mut next =
        Box::pin(c.load_thread_messages(42, KEY.into(), ROOT, result.older_before_id, 20, None));
    held(&mut calls, &mut next, KEY, Some(i64::MAX))
        .await
        .send(Outcome::Payload(page(vec![]).encode_to_vec()))
        .unwrap();
    let empty = timeout(WAIT, next).await.unwrap().unwrap();
    assert!(empty.replies.is_empty());
    assert_eq!(empty.older_before_id, None);
    assert_eq!(empty.total_count, 93);
    assert!(db.cached_message_ids("user:42", KEY).unwrap().is_empty());
    assert_eq!(db.load_checkpoint("user:42", KEY).unwrap(), None);
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn rejected_thread_pages_leave_history_and_progress_unchanged() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(returning(Some(42)), 42, Some(db.clone())).await;
    let room = "target:room:7";
    for (key, inbox, outbox) in [
        (KEY, Some(ROOT), None),
        (KEY, None, Some(ROOT)),
        (room, None, Some(0)),
        (room, Some(0), Some(9)),
    ] {
        let mut reply = row(9, 4);
        reply.target = Some(parse_target_key(key).unwrap());
        let mut response = page(vec![reply]);
        response.read_inbox_max_id = inbox;
        response.read_outbox_max_id = outbox;
        let mut work = Box::pin(c.load_thread_messages(42, key.into(), ROOT, None, 20, None));
        held(&mut calls, &mut work, key, None)
            .await
            .send(Outcome::Payload(response.encode_to_vec()))
            .unwrap();
        assert!(matches!(work.await, Err(E::InvalidResponse)));
        assert!(db.cached_message_ids("user:42", key).unwrap().is_empty());
        assert_eq!(db.load_journal("user:42", key).unwrap(), None);
        assert_eq!(db.load_checkpoint("user:42", key).unwrap(), None);
        assert!(calls.is_empty());
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn invalid_requests_and_unproved_owners_never_dispatch() {
    for (source, principal) in [
        (support::source(), 42),
        (returning(None), 42),
        (returning(Some(43)), 42),
        (returning(Some(42)), 43),
    ] {
        let (c, host, calls) = connect(source, principal, None).await;
        for (owner, key, root, offset, limit) in [
            (0, KEY, ROOT, None, 20),
            (42, "target:room:07", ROOT, None, 20),
            (42, "target:chat:7", ROOT, None, 20),
            (42, "target:user:42", ROOT, None, 20),
            (42, KEY, -1, None, 20),
            (42, KEY, ROOT, Some(0), 20),
            (42, KEY, ROOT, Some(ROOT), 20),
            (42, KEY, ROOT, None, 0),
            (42, KEY, ROOT, None, 101),
        ] {
            assert!(matches!(
                c.load_thread_messages(owner, key.into(), root, offset, limit, None)
                    .await,
                Err(E::InvalidRequest)
            ));
        }
        assert!(matches!(
            timeout(WAIT, read(&c)).await.unwrap(),
            Err(E::OwnerMismatch | E::Client(TinkleError::NotConnected(_)))
        ));
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[test]
fn duplicate_wire_scope_cannot_be_overwritten_by_a_valid_last_value() {
    let mut bytes = row(15, 10).encode_to_vec();
    // A second target is merged into the first, and the last oneof arm wins.
    bytes.extend([0x12, 4, 0x10, 7, 0x08, 7]);
    let mut payload = vec![0x0a, u8::try_from(bytes.len()).unwrap()];
    payload.extend(bytes);
    payload.extend([0x20, 1]);
    let decoded = p::ListThreadMessagesResponse::decode(payload.as_slice()).unwrap();
    assert_eq!(decoded.messages[0].target, row(15, 10).target);
    assert!(matches!(decode(&payload, 1), Err(E::InvalidResponse)));
}

#[test]
fn a_bad_second_reply_rejects_the_whole_page() {
    let request = p::ListThreadMessagesRequest {
        target: Some(parse_target_key(KEY).unwrap()),
        message_id: ROOT,
        offset_id: Some(17),
        limit: 2,
        ..Default::default()
    };
    let reject = |bytes: &[u8]| {
        assert!(matches!(
            project(42, KEY.into(), request, bytes),
            Err(E::InvalidResponse)
        ))
    };
    let mutate: &[fn(&mut p::Message)] = &[
        |m| m.target = None,
        |m| m.target = Some(parse_target_key("target:room:7").unwrap()),
        |m| m.target = Some(parse_target_key("target:user:8").unwrap()),
        |m| m.reply_to = None,
        |m| m.reply_to.as_mut().unwrap().thread_root_id = 0,
        |m| m.reply_to.as_mut().unwrap().thread_root_id = 8,
        |m| m.reply_to.as_mut().unwrap().daily_id = Some(5),
        |m| m.reply_to.as_mut().unwrap().reply_to_peer_id = 9,
        |m| m.message_id = 0,
        |m| m.message_id = ROOT,
        |m| m.message_id = 17,
        |m| m.message_id = 15,
        |m| m.from_id = 9,
        |m| m.accept_seq = None,
        |m| m.accept_seq = Some(10),
        |m| m.accept_seq = Some(11),
        |m| m.body_revision = Some(0),
        |m| m.scheduled_state = p::MessageScheduledState::Pending as i32,
        |m| m.ttl_period = 30,
    ];
    for change in mutate {
        let mut bad = row(16, 9);
        change(&mut bad);
        reject(&page(vec![row(15, 10), bad]).encode_to_vec());
    }
    let mut inconsistent = page(vec![row(15, 10)]);
    inconsistent.count = 0;
    reject(&inconsistent.encode_to_vec());
    inconsistent.count = 1;
    inconsistent.read_outbox_max_id = Some(-1);
    reject(&inconsistent.encode_to_vec());
    reject(&page(vec![row(1, 3), row(2, 2), row(3, 1)]).encode_to_vec());
    reject(&[0xff]);
    reject(&[0x20, 1].repeat(1024 * 1024 + 1));
}

#[tokio::test]
async fn cancelled_and_dropped_reads_release_correlation_without_affecting_another_thread() {
    let (c, host, mut calls) = connect(returning(Some(42)), 42, None).await;
    let cancel = CancelToken::new();
    cancel.cancel();
    assert!(matches!(
        c.load_thread_messages(42, KEY.into(), ROOT, None, 20, Some(cancel))
            .await,
        Err(E::Cancelled)
    ));
    assert!(calls.is_empty());
    for drop_waiter in [false, true] {
        let cancel = CancelToken::new();
        let mut work =
            Box::pin(c.load_thread_messages(42, KEY.into(), ROOT, None, 20, Some(cancel.clone())));
        let late = held(&mut calls, &mut work, KEY, None).await;
        if drop_waiter {
            drop(work);
        } else {
            cancel.cancel();
            assert!(matches!(
                timeout(WAIT, work).await.unwrap(),
                Err(E::Cancelled)
            ));
        }
        let _ = late.send(Outcome::Payload(page(vec![row(9, 1)]).encode_to_vec()));
        let key = "target:room:7";
        let mut other = Box::pin(c.load_thread_messages(42, key.into(), ROOT, None, 20, None));
        let tx = held(&mut calls, &mut other, key, None).await;
        let mut m = row(21, 10);
        m.target = Some(parse_target_key(key).unwrap());
        m.from_id = 99;
        let mut response = page(vec![m]);
        response.read_outbox_max_id = None;
        tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
        let result = timeout(WAIT, other).await.unwrap().unwrap();
        assert_eq!(result.replies[0].message_id, 21);
        assert_eq!(c.pending_len().await, 0);
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn thread_denial_fences_a_concurrent_message_lookup() {
    let (c, host, mut calls) = connect(returning(Some(42)), 42, None).await;
    let mut warm = Box::pin(read(&c));
    held(&mut calls, &mut warm, KEY, None)
        .await
        .send(Outcome::Payload(vec![]))
        .unwrap();
    timeout(WAIT, warm).await.unwrap().unwrap();

    let target = parse_target_key(KEY).unwrap();
    let mut lookup = Box::pin(c.get_messages(target, (1..=101).collect()));
    let (request, reply) = tokio::select! {
        _ = &mut lookup => panic!("lookup ended before reply"),
        result = timeout(WAIT, calls.recv()) => result.unwrap().unwrap(),
    };
    assert_eq!(request.method, tinkle_sdk_schema::sync::GET_MESSAGES_METHOD);
    let mut denied = Box::pin(read(&c));
    held(&mut calls, &mut denied, KEY, None)
        .await
        .send(Outcome::Error(RpcError {
            code: ErrorCode::PermissionDenied as i32,
            message: "denied".into(),
        }))
        .unwrap();
    assert!(matches!(
        timeout(WAIT, denied).await.unwrap(),
        Err(E::Client(_))
    ));
    reply.send(Outcome::Payload(vec![])).unwrap();
    assert!(matches!(
        timeout(WAIT, lookup).await.unwrap(),
        Err(crate::TinkleError::Sync(_))
    ));
    assert!(c.is_connected().await);
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn denial_is_redacted_and_withdraws_a_concurrent_read_on_the_open_socket() {
    let (c, host, mut calls) = connect(returning(Some(42)), 42, None).await;
    let mut warm = Box::pin(read(&c));
    held(&mut calls, &mut warm, KEY, None)
        .await
        .send(Outcome::Payload(vec![]))
        .unwrap();
    timeout(WAIT, warm).await.unwrap().unwrap();
    let mut pending = Box::pin(read(&c));
    let late = held(&mut calls, &mut pending, KEY, None).await;
    let mut denied = Box::pin(read(&c));
    held(&mut calls, &mut denied, KEY, None)
        .await
        .send(Outcome::Error(RpcError {
            code: ErrorCode::PermissionDenied as i32,
            message: "private quote".into(),
        }))
        .unwrap();
    let error = timeout(WAIT, denied).await.unwrap().err().unwrap();
    assert!(!format!("{error:?}").contains("private quote"));
    assert!(matches!(error, E::Client(e) if e.code() == ErrorCode::PermissionDenied));
    assert!(matches!(
        timeout(WAIT, pending).await.unwrap(),
        Err(E::ScopeChanged)
    ));
    let _ = late.send(Outcome::Payload(vec![]));
    assert!(c.is_connected().await);
    assert!(matches!(read(&c).await, Err(E::ScopeChanged)));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn releasing_last_host_owner_ends_a_background_read_before_reply() {
    let (c, host, mut calls) = connect(returning(Some(42)), 42, None).await;
    let worker = c.background_clone();
    let mut pending = Box::pin(read(&worker));
    let late = held(&mut calls, &mut pending, KEY, None).await;
    drop(c);
    assert!(matches!(
        timeout(WAIT, pending).await.unwrap(),
        Err(E::ScopeChanged)
    ));
    let _ = late.send(Outcome::Payload(vec![]));
    worker.close().await;
    host.close().await;
}

#[tokio::test]
async fn pending_page_cannot_follow_replaced_source_or_principal() {
    for same_owner in [false, true] {
        let (c, host, mut calls) = connect(returning(Some(42)), 42, None).await;
        let mut pending = Box::pin(read(&c));
        let late = held(&mut calls, &mut pending, KEY, None).await;
        if same_owner {
            c.replace_trust_source(returning(Some(42))).await.unwrap();
        } else {
            c.set_principal_user_id(43).await;
        }
        let _ = late.send(Outcome::Payload(page(vec![row(9, 1)]).encode_to_vec()));
        assert!(matches!(
            timeout(WAIT, pending).await.unwrap(),
            Err(E::ScopeChanged)
        ));
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn pending_page_observes_durable_removal_invalidation_rebuild_and_wipe() {
    use tinkle_sdk_storage::CacheOps;
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(returning(Some(42)), 42, Some(db.clone())).await;
    let principal = "user:42";
    for action in ["withhold", "remove", "rebuild", "wipe"] {
        let mut work = Box::pin(read(&c));
        let tx = held(&mut calls, &mut work, KEY, None).await;
        let mut ops = CacheOps::default();
        match action {
            "withhold" => {
                ops.body_invalidations.push((KEY.into(), 9, 2));
                db.apply_journal_page_fenced(principal, KEY, &ops, 1, 0)
                    .unwrap();
            }
            "remove" => {
                ops.remove_messages.push((KEY.into(), 9));
                db.apply_journal_page_fenced(principal, KEY, &ops, 2, 0)
                    .unwrap();
            }
            "rebuild" => db.mark_rebuild(principal, KEY).unwrap(),
            _ => db.clear_principal(principal).unwrap(),
        }
        let reply_id = if action == "rebuild" { 10 } else { 9 };
        tx.send(Outcome::Payload(
            page(vec![row(reply_id, 1)]).encode_to_vec(),
        ))
        .unwrap();
        assert!(matches!(
            timeout(WAIT, work).await.unwrap(),
            Err(E::ScopeChanged)
        ));
        if action == "rebuild" {
            assert!(matches!(read(&c).await, Err(E::ScopeChanged)));
            db.clear_principal(principal).unwrap();
        }
    }
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}
