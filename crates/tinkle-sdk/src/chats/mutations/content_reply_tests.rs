use super::*;
use crate::chats::{snapshots::tests::HOLD, Chat, HistoryDeletionState::*, MessageContentEdit};
use crate::SendError;
use tokio::sync::Notify;

#[tokio::test]
async fn history_completion_cannot_cross_wipe_after_finalization() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let work = HOLD.scope(
        gates.clone(),
        chat.start_history_deletion(Default::default()),
    );
    let wipe = async {
        let (r, tx) = calls.recv().await.unwrap();
        assert_eq!(r.method, rpc::DELETE_HISTORY);
        let req = p::DeleteHistoryRequest::decode(&*r.payload).unwrap();
        let done = success(rpc::DELETE_HISTORY, req.operation_id);
        tx.send(Outcome::Payload(done)).unwrap();
        gates.0.notified().await;
        let saved = chat.local_history_deletion().await.unwrap().unwrap();
        assert_eq!(saved.state, Completed);
        db.clear_principal(OWNER).unwrap();
        gates.1.notify_one();
    };
    let (result, ()) = timeout(WAIT, async { tokio::join!(work, wipe) })
        .await
        .unwrap();
    c.close().await;
    host.close().await;
    assert!(matches!(result, Err(SendError::ScopeChanged)));
    assert!(calls.is_empty());
}

#[tokio::test]
async fn delete_history_delivery_and_recovery() {
    exercise(rpc::DELETE_HISTORY).await;
}

#[tokio::test]
async fn delete_messages_delivery_and_recovery() {
    exercise(rpc::DELETE_MESSAGES).await;
}

#[tokio::test]
async fn set_message_pin_delivery_and_recovery() {
    exercise(rpc::SET_MESSAGE_PIN).await;
}

#[tokio::test]
async fn unpin_all_messages_delivery_and_recovery() {
    exercise(rpc::UNPIN_ALL_MESSAGES).await;
}

#[tokio::test]
async fn edit_message_delivery_and_recovery() {
    exercise(rpc::EDIT_MESSAGE).await;
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    CommitThenSession,
    CommitThenAccount,
    BadSibling,
    BadReceipt,
    Cancel,
    Denied,
    Lost,
    Account,
    Session,
    Wipe,
}
use Case::*;

async fn exercise(method: &str) {
    for case in [
        CommitThenSession,
        CommitThenAccount,
        Cancel,
        Denied,
        Account,
        Session,
        Wipe,
        Lost,
        BadSibling,
        BadReceipt,
    ] {
        for compat in [false, true] {
            let result = timeout(WAIT, run(method, case, compat))
                .await
                .unwrap_or_else(|_| panic!("{method}: {case:?} compat={compat} stalled"));
            // The two shared delivery contracts have separate regression probes below.
            if case == Lost && compat {
                assert!(matches!(result, Err(SendError::Rpc(e)) if e.is_unknown_outcome()));
            } else if case == Lost || case == Wipe && !compat {
                result.unwrap_err();
            }
        }
    }
}

const OP: &str = "11111111-1111-4111-8111-111111111111";

async fn direct(c: &Client, method: &str) -> Result<(), SendError> {
    let target = sent().target;
    let api = c.messages();
    let reply = match method {
        rpc::DELETE_HISTORY => {
            let req = p::DeleteHistoryRequest {
                target,
                operation_id: OP.into(),
                ..Default::default()
            };
            api.delete_history(req).await?.encode_to_vec()
        }
        rpc::DELETE_MESSAGES => {
            let req = p::DeleteMessagesRequest {
                target,
                message_ids: vec![ID],
                revoke: Some(false),
            };
            api.delete_messages(req).await?.encode_to_vec()
        }
        rpc::SET_MESSAGE_PIN => {
            let req = p::SetMessagePinRequest {
                target,
                message_id: ID,
                unpin: Some(true),
                silent: None,
                pin_scope: Some(p::PinScope::Personal as i32),
            };
            api.set_message_pin(req).await?.encode_to_vec()
        }
        rpc::UNPIN_ALL_MESSAGES => {
            let req = p::UnpinAllMessagesRequest {
                target,
                thread_root_id: Some(ID),
            };
            api.unpin_all_messages(req).await?.encode_to_vec()
        }
        rpc::EDIT_MESSAGE => {
            let req = p::EditMessageRequest {
                target,
                message_id: ID,
                message: Some("edited".into()),
                ..Default::default()
            };
            api.edit_message(req).await?.encode_to_vec()
        }
        _ => unreachable!(),
    };
    assert!(reply == success(method, OP.into()));
    Ok(())
}

async fn command(chat: &Arc<Chat>, method: &str, token: CancelToken) -> Result<(), SendError> {
    let cancel = Some(token);
    match method {
        rpc::DELETE_HISTORY => {
            let op = chat.start_history_deletion(Default::default()).await?;
            assert_eq!(op.state, Completed);
            assert_eq!(op.processed_count, Some(1));
        }
        rpc::DELETE_MESSAGES => {
            let n = chat
                .delete_messages(vec![ID], RemovalMode::ForMe, cancel)
                .await?;
            assert_eq!(n, 1);
        }
        rpc::SET_MESSAGE_PIN => {
            chat.set_message_pin(ID, MessagePinScope::Personal, false, Some(true), cancel)
                .await?;
        }
        rpc::UNPIN_ALL_MESSAGES => {
            assert_eq!(chat.thread(ID).unwrap().clear_shared_pins(cancel).await?, 1);
        }
        rpc::EDIT_MESSAGE => {
            let patch = MessageContentEdit {
                text: Some("edited".into()),
                ..Default::default()
            };
            assert_eq!(chat.edit_message_content(ID, patch, cancel).await?, 3);
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn disclosed(method: &str) -> Option<p::Message> {
    let mut row = sent();
    row.body_revision = Some(3);
    match method {
        rpc::EDIT_MESSAGE => row.message = "edited".into(),
        rpc::SET_MESSAGE_PIN => row.personal_pin = Some(false),
        rpc::UNPIN_ALL_MESSAGES => row.pinned = false,
        rpc::DELETE_HISTORY | rpc::DELETE_MESSAGES => return None,
        _ => unreachable!(),
    }
    Some(row)
}

fn success(method: &str, operation_id: String) -> Vec<u8> {
    let row = disclosed(method);
    let entry = match row.clone() {
        Some(row) => Change::MessageEdited(p::MessageEdited { message: Some(row) }),
        None => Change::MessagesRemoved(p::MessagesRemoved {
            target: sent().target,
            removals: vec![p::MessageRemoval {
                message_id: ID,
                scope: 1,
                message_revision: Some(3),
            }],
        }),
    };
    if method == rpc::EDIT_MESSAGE {
        return p::EditMessageResponse {
            message: row,
            updates: vec![update(entry)],
            ..Default::default()
        }
        .encode_to_vec();
    }
    if method == rpc::DELETE_HISTORY {
        return p::DeleteHistoryResponse {
            operation_id,
            success: true,
            completed: Some(true),
            processed_count: 1,
            updates: vec![update(entry)],
            ..Default::default()
        }
        .encode_to_vec();
    }
    joined([scalar(1, 1), field(2, update(entry).encode_to_vec())])
}

async fn replace(c: &Client, case: Case) {
    if matches!(case, Account | CommitThenAccount) {
        c.set_principal_user_id(43).await;
        assert_eq!(c.principal().await, "user:43");
    } else {
        c.replace_trust_source(source()).await.unwrap();
    }
    c.set_principal_user_id(42).await;
}

async fn run(method: &str, case: Case, compat: bool) -> Result<(), SendError> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.sqlite");
    let path = path.to_str().unwrap();
    let db = Arc::new(Storage::open(path).unwrap());
    let identity = db.authored_cache_identity().unwrap();
    let malformed = matches!(case, BadSibling | BadReceipt);
    if malformed {
        seeded(&db);
    } else {
        seed(&db, &[sent()]);
    }
    let (c, host, mut calls) = connect(db.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let chat = c.chat(ChatId::User(7)).unwrap();
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let mut initial = observer.next().await.unwrap().unwrap();
    let token = CancelToken::new();
    let mut work = Box::pin(async {
        if compat {
            direct(&c, method).await
        } else {
            command(&chat, method, token.clone()).await
        }
    });
    let (req, tx) = tokio::select! {
        result = &mut work => panic!("early result: {result:?}"),
        call = calls.recv() => call.unwrap(),
    };
    assert_eq!(req.method, method);
    let pending = db.message_repairs_pending(OWNER, &deployment).unwrap();
    assert_eq!(pending, !compat);
    let mut saved = chat.local_history_deletion().await.unwrap();
    assert_eq!(saved.is_some(), !compat && method == rpc::DELETE_HISTORY);
    let mut id = OP.to_owned();
    if let Some(op) = &saved {
        assert_eq!((op.state, op.processed_count), (Pending, None));
        // Inserting the pending history operation itself publishes a revision.
        let pending = observer.next().await.unwrap().unwrap();
        assert!(pending.revision > initial.revision);
        initial = pending;
        id.clone_from(&op.operation_id);
        let request = p::DeleteHistoryRequest::decode(&*req.payload).unwrap();
        assert_eq!(request.operation_id, id);
    }
    let wire = success(method, id);
    let mut delivery = Ok(());
    match case {
        BadSibling | BadReceipt => {
            let tag = match method {
                rpc::EDIT_MESSAGE => 4,
                rpc::DELETE_HISTORY => 6,
                _ => 2,
            };
            let mut bytes = siblings(tag, case == BadSibling);
            if case == BadReceipt {
                bytes.extend(scalar(999, 1));
            }
            let positive = update(Change::MessageAdded(p::MessageAdded {
                message: Some(body(8, 6)),
            }));
            bytes.extend(field(tag, positive.encode_to_vec()));
            bytes.extend(wire);
            tx.send(Outcome::Payload(bytes)).unwrap();
            assert!(matches!(
                work.await,
                Err(SendError::Rpc(TinkleError::Codec(_)))
            ));
            // The valid explicit removal inside a delete success is independent too.
            assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
            assert!(db.stream_state("user:43", ROOM).unwrap().valid);
            assert!(db.stream_state(OWNER, KEY).unwrap().valid);
        }
        CommitThenSession | CommitThenAccount => {
            tx.send(Outcome::Payload(wire)).unwrap();
            work.await.unwrap();
            assert!(chat.local_messages(1).await.unwrap().revision > initial.revision);
            if let Some(op) = &mut saved {
                op.state = Completed;
                op.processed_count = Some(1);
                assert_eq!(chat.local_history_deletion().await.unwrap(), saved);
            }
            // Hold a committed revision after selection, not just the network reply.
            let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let delivery = HOLD.scope(gates.clone(), observer.next());
            let switch = async {
                gates.0.notified().await;
                replace(&c, case).await;
                gates.1.notify_one();
            };
            let (late, ()) = tokio::join!(delivery, switch);
            assert_eq!(late.unwrap(), None);
        }
        Denied => {
            tx.send(Outcome::Error(RpcError {
                code: ErrorCode::PermissionDenied as i32,
                message: "private diagnostic".into(),
            }))
            .unwrap();
            let Err(SendError::Rpc(e)) = work.await else {
                panic!("missing refusal")
            };
            assert_eq!(e.code(), ErrorCode::PermissionDenied);
            if !compat {
                assert!(!e.to_string().contains("private diagnostic"));
            }
            if let Some(op) = &mut saved {
                op.state = Rejected;
            }
        }
        Lost => {
            host.suspend();
            delivery = work.await;
            drop(tx);
        }
        Cancel => {
            if compat || method == rpc::DELETE_HISTORY {
                drop(work); // No token on a typed facade or history step.
            } else {
                token.cancel();
                assert!(
                    matches!(work.await, Err(SendError::Rpc(e)) if e.code() == ErrorCode::Cancelled)
                );
            }
            let _ = tx.send(Outcome::Payload(wire));
            c.account().get_sessions().await.unwrap();
        }
        Account | Session | Wipe => {
            if case == Wipe {
                db.clear_principal(OWNER).unwrap();
                seed(&db, &[sent()]);
                saved = None;
            } else {
                replace(&c, case).await;
                assert!(chat.local_messages(1).await.is_err());
            }
            let _ = tx.send(Outcome::Payload(wire));
            delivery = work.await;
            if case != Wipe {
                assert!(delivery.is_err());
            }
            assert_eq!(observer.next().await.unwrap(), None);
        }
    }
    c.close().await;
    host.close().await;
    assert!(calls.is_empty());
    drop((chat, observer, c, db));

    let db = Arc::new(Storage::open_existing(path, &identity).unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    assert_eq!(c.recipient_deployment().await.unwrap(), deployment);
    let chat = c.chat(ChatId::User(7)).unwrap();
    assert_eq!(chat.local_history_deletion().await.unwrap(), saved);
    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
    let committed = matches!(case, CommitThenSession | CommitThenAccount);
    let pending = case != Wipe && (!compat || committed || malformed);
    assert_eq!(
        db.message_repairs_pending(OWNER, &deployment).unwrap(),
        pending
    );
    assert!(!db.message_repairs_pending("user:43", &deployment).unwrap());
    let removed = (committed || malformed) && disclosed(method).is_none();
    let ids = db.cached_message_ids(OWNER, KEY).unwrap();
    assert_eq!(ids, if removed { vec![] } else { vec![ID] });
    assert!(db.cached_message_ids("user:43", KEY).unwrap().is_empty());
    if !removed && !committed {
        let snapshot = db.capture_search_snapshot(OWNER).unwrap();
        let stored = db.search_reference(&snapshot, KEY, ID).unwrap();
        assert!(stored == Some(sent().encode_to_vec()));
    }
    assert!(calls.is_empty());
    let sub = c.subscribe_chat_revisions(42).await.unwrap();
    if case == Lost {
        // The one-shot facade has no durable intent. Exercise a real supervisor
        // turn on independent demand rather than inferring no replay from idle.
        if compat {
            db.capture_dialog_scope(OWNER)
                .unwrap()
                .commit_message_updates(&db, &deployment, &[], &[KEY.into()], || true)
                .unwrap();
        }
        assert_eq!(sub.next().await.unwrap(), Some(initial));
        c.start(vec![]).await.unwrap();
        recover(method, &mut calls).await;
        while db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
        assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(72));
        assert_eq!(chat.local_history_deletion().await.unwrap(), saved);
    }
    if committed || case == Lost {
        let page = chat.local_messages(1).await.unwrap();
        assert_eq!(sub.next().await.unwrap().unwrap().revision, page.revision);
        assert!(page.revision > initial.revision);
        let row = disclosed(method);
        assert_eq!(page.messages.len(), usize::from(row.is_some()));
        if let Some(row) = row {
            assert_eq!(page.messages[0].text, row.message);
            let pins = chat.local_message_pins(ID).await.unwrap().unwrap();
            assert_eq!(
                (pins.body_revision, pins.shared, pins.personal),
                (Some(3), row.pinned, row.personal_pin)
            );
        }
    }
    c.close().await;
    host.close().await;
    assert!(calls.is_empty());
    delivery
}

const METHODS: [&str; 5] = [
    rpc::DELETE_HISTORY,
    rpc::DELETE_MESSAGES,
    rpc::SET_MESSAGE_PIN,
    rpc::UNPIN_ALL_MESSAGES,
    rpc::EDIT_MESSAGE,
];

#[tokio::test]
async fn typed_receipts_cannot_escape_cache_replacement() {
    let mut stale = Vec::new();
    for method in METHODS {
        let result = timeout(WAIT, run(method, Wipe, true)).await.unwrap();
        if result.is_ok() {
            stale.push(method);
        }
    }
    assert!(stale.is_empty(), "stale receipts: {stale:?}");
}

#[tokio::test]
async fn scoped_transport_loss_preserves_unknown_outcome() {
    let mut lost = Vec::new();
    for method in METHODS {
        let err = timeout(WAIT, run(method, Lost, false))
            .await
            .unwrap()
            .unwrap_err();
        if !matches!(&err, SendError::Rpc(e) if e.is_unknown_outcome()) {
            lost.push((method, err));
        }
    }
    assert!(lost.is_empty(), "lost outcome classification: {lost:?}");
}

async fn recover(method: &str, calls: &mut Calls) {
    let row = disclosed(method);
    let mut seen = HashSet::new();
    while seen.len() < 2 {
        let (req, tx) = calls.recv().await.unwrap();
        if req.method == rpc::BATCH_GET_MESSAGE_REACTIONS {
            tx.send(Outcome::Payload(vec![])).unwrap();
            continue;
        }
        assert!(seen.insert(req.method.clone()));
        match req.method.as_str() {
            rpc::LIST_MESSAGE_CHANGES => {
                let r = p::ListMessageChangesRequest::decode(&*req.payload).unwrap();
                assert_eq!((r.target, r.after_accept_seq), (sent().target, 71));
                let removed = p::TargetChange {
                    accept_seq: 72,
                    message_id: ID,
                    kind: p::TargetChangeKind::Deleted as i32,
                    message_revision: Some(3),
                    ..Default::default()
                };
                let page = p::ListMessageChangesResponse {
                    changes: if row.is_none() { vec![removed] } else { vec![] },
                    last_accept_seq: 72,
                    more_available: Some(false),
                };
                reply(tx, page);
            }
            rpc::GET_HISTORY => {
                let r = p::GetHistoryRequest::decode(&*req.payload).unwrap();
                assert_eq!(r.target, sent().target);
                let page = p::GetHistoryResponse {
                    messages: row.clone().into_iter().collect(),
                    more_available: Some(false),
                    ..Default::default()
                };
                reply(tx, page);
            }
            other => panic!("unexpected recovery RPC {other}"),
        }
    }
}
