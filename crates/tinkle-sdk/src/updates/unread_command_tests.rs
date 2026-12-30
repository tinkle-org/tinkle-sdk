use super::*;
use crate::own_dialog::{Command, Outcome as Decision};
use crate::session_review_tests::mutation_response::{joined, message, scalar};
use tinkle_sdk_storage::unread::{Kind, Request};
use tokio::sync::Notify;

#[tokio::test]
async fn mark_history_read_delivery_and_recovery() {
    exercise(rpc::MARK_HISTORY_READ, Kind::Markers).await;
}

#[tokio::test]
async fn read_thread_delivery_and_recovery() {
    exercise(rpc::READ_THREAD, Kind::Markers).await;
}

#[tokio::test]
async fn read_mentions_delivery_and_recovery() {
    exercise(rpc::READ_MENTIONS, Kind::Mentions).await;
}

#[tokio::test]
async fn read_reactions_delivery_and_recovery() {
    exercise(rpc::READ_REACTIONS, Kind::Reactions).await;
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Route {
    Owner,
    Handle,
    Typed,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    AcceptedThenAccountChange,
    AcceptedThenSessionChange,
    Refused,
    BadSibling,
    BadReceipt,
    Cancel,
    CancelReadback,
    Lost,
    Account,
    Session,
    Wipe,
}
use Case::*;
use Route::*;

async fn exercise(method: &str, kind: Kind) {
    for route in [Handle, Owner, Typed] {
        let roots: &[Option<i64>] = match method {
            rpc::READ_THREAD => &[Some(ROOT)],
            rpc::MARK_HISTORY_READ => &[None],
            _ if route == Owner => &[None],
            _ => &[None, Some(ROOT)],
        };
        for &root in roots {
            let req = Request {
                target: DM.into(),
                root,
                kind,
            };
            timeout(PAGE_TIME, denied(method, &req, route))
                .await
                .unwrap();
            for case in [
                AcceptedThenAccountChange,
                AcceptedThenSessionChange,
                Refused,
                BadSibling,
                BadReceipt,
                Cancel,
                CancelReadback,
                Account,
                Session,
                Wipe,
                Lost,
            ] {
                if case == CancelReadback && route != Owner {
                    continue;
                }
                timeout(PAGE_TIME, run(method, route, &req, case))
                    .await
                    .unwrap_or_else(|_| panic!("{method} {route:?} {root:?} {case:?} stalled"));
            }
        }
    }
}

#[tokio::test]
async fn replacement_between_read_reservation_and_dispatch_cannot_rebind() {
    for route in [Owner, Handle] {
        for (kind, root) in [
            (Kind::Markers, None),
            (Kind::Markers, Some(ROOT)),
            (Kind::Mentions, None),
            (Kind::Reactions, None),
        ] {
            let mut f = Fixture::new().await;
            seed(&f);
            let deployment = f.reader.recipient_deployment().await.unwrap();
            let req = Request {
                target: DM.into(),
                root,
                kind,
            };
            let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let work =
                crate::chats::RESERVED.scope(gates.clone(), issue(&f.client, route, &req, false));
            let wipe = async {
                gates.0.notified().await;
                assert_eq!(pending(&f.db, &deployment), Some(req.clone()));
                f.db.clear_principal(USER).unwrap();
                seed(&f);
                gates.1.notify_one();
            };
            let (result, ()) = timeout(PAGE_TIME, async { tokio::join!(work, wipe) })
                .await
                .unwrap();
            assert!(result.is_err());
            assert!(f.calls.try_recv().is_err());
            assert_eq!(pending(&f.db, &deployment), None);
            assert_eq!(f.db.cached_message_ids(USER, DM).unwrap(), [3, ROOT, REPLY]);
            f.close().await;
        }
    }
}

#[tokio::test]
async fn chat_must_not_rebind_an_inherited_read_session() {
    let mut f = Fixture::new().await;
    let generation = f.client.session_generation().unwrap();
    let old = LiveGeneration::new(true, generation.source_revision);
    let bound = f.client.for_session_generation(old);
    let chat = bound.chat(ChatId::User(7)).unwrap();
    tokio::select! {
        r = timeout(PAGE_TIME, chat.acknowledge_mentions()) => assert!(r.unwrap().is_err()),
        call = f.calls.recv() => panic!("stale caller sent {}", call.unwrap().0.method),
    }
    let deployment = f.reader.recipient_deployment().await.unwrap();
    assert_eq!(pending(&f.db, &deployment), None);
    f.close().await;
}

fn dialog() -> p::Dialog {
    p::Dialog {
        target: target(DM),
        read_inbox_max_id: REPLY,
        unread_count: 2,
        ..Default::default()
    }
}

fn dialog_page() -> Vec<u8> {
    p::GetDialogsResponse {
        dialogs: vec![dialog()],
        ..Default::default()
    }
    .encode_to_vec()
}

fn history() -> p::MarkHistoryReadRequest {
    p::MarkHistoryReadRequest {
        target: target(DM),
        max_id: REPLY,
    }
}

fn thread() -> p::ReadThreadRequest {
    p::ReadThreadRequest {
        target: target(DM),
        thread_root_id: ROOT,
        read_max_id: REPLY,
    }
}

fn read_mentions(thread_root_id: Option<i64>) -> p::ReadMentionsRequest {
    p::ReadMentionsRequest {
        target: target(DM),
        thread_root_id,
    }
}

fn read_reactions(thread_root_id: Option<i64>) -> p::ReadReactionsRequest {
    p::ReadReactionsRequest {
        target: target(DM),
        thread_root_id,
    }
}

async fn issue(
    c: &Client,
    route: Route,
    req: &Request,
    readback: bool,
) -> Result<Option<bool>, TinkleError> {
    match route {
        Owner => {
            let command = match req.kind {
                Kind::Markers => match req.root {
                    Some(root) => Command::Thread {
                        root,
                        message_id: REPLY,
                    },
                    None => Command::History { message_id: REPLY },
                },
                Kind::Mentions => Command::Mentions,
                Kind::Reactions => Command::Reactions,
            };
            let result = c
                .own_dialog_command(42, target(DM).unwrap(), command)
                .await?;
            assert_eq!(result.snapshot.map(|s| s.dialog), readback.then(dialog));
            match result.outcome {
                Decision::Confirmed => Ok(Some(true)),
                Decision::Rejected => Ok(Some(false)),
                Decision::Unconfirmed => Ok(None),
                Decision::Stale => panic!("unexpected draft conflict"),
            }
        }
        Handle => {
            let chat = c.chat(ChatId::User(7))?;
            match (req.kind, req.root) {
                (Kind::Markers, None) => chat.read_through(REPLY).await,
                (Kind::Markers, Some(id)) => chat.thread(id).unwrap().read_through(REPLY).await,
                (Kind::Mentions, Some(id)) => chat.thread(id).unwrap().acknowledge_mentions().await,
                (Kind::Reactions, Some(id)) => {
                    chat.thread(id).unwrap().acknowledge_reactions().await
                }
                (Kind::Mentions, None) => chat.acknowledge_mentions().await,
                (Kind::Reactions, None) => chat.acknowledge_reactions().await,
            }
            .map(Some)
        }
        Typed => {
            let api = c.messages();
            Ok(Some(match (req.kind, req.root) {
                (Kind::Markers, None) => api.mark_history_read(history()).await?.success,
                (Kind::Markers, Some(_)) => api.read_thread(thread()).await?.success,
                (Kind::Mentions, root) => api.read_mentions(read_mentions(root)).await?.success,
                (Kind::Reactions, root) => api.read_reactions(read_reactions(root)).await?.success,
            }))
        }
    }
}

async fn denied(method: &str, req: &Request, route: Route) {
    // The owner gateway can refuse a request; the thread fixture holds payloads only.
    let f = Fixture::new().await;
    seed(&f);
    let dir = f.close().await;
    let db = Arc::new(reopen(&dir));
    let (c, mut server) = connected(db.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let (result, ()) = tokio::join!(issue(&c, route, req, false), async {
        let reply = match (req.kind, req.root) {
            (Kind::Markers, None) => server.request(method, history()).await,
            (Kind::Markers, Some(_)) => server.request(method, thread()).await,
            (Kind::Mentions, root) => server.request(method, read_mentions(root)).await,
            (Kind::Reactions, root) => server.request(method, read_reactions(root)).await,
        };
        deny(reply);
    });
    if route == Owner {
        assert_eq!(result.unwrap(), Some(false));
    } else {
        let error = result.unwrap_err();
        assert_eq!(
            error.code(),
            crate::ErrorCode::PermissionDenied,
            "{error:?}"
        );
        if route == Handle {
            assert!(
                matches!(error, TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) if message.is_empty())
            );
        }
    }
    assert!(c.session_state.denied());
    server.close(c).await;
    drop(db);
    let db = reopen(&dir);
    assert_eq!(
        pending(&db, &deployment),
        (route != Typed).then_some(req.clone())
    );
    assert_eq!(db.load_journal(USER, DM).unwrap(), Some(71));
}

fn reopen(dir: &tempfile::TempDir) -> Storage {
    Storage::open(dir.path().join("threads.sqlite").to_str().unwrap()).unwrap()
}

fn pending(db: &Storage, deployment: &str) -> Option<Request> {
    let job = db.next_unread_repair(USER, deployment, 0).unwrap()?;
    assert!(db
        .next_unread_repair(USER, deployment, job.id())
        .unwrap()
        .is_none());
    Some(job.request().clone())
}

fn seed(f: &Fixture) {
    f.seed(&[body(DM, ROOT, 1), body(DM, REPLY, 1), body(DM, 3, 1)]);
    f.db.save_journal(USER, ROOM, 23).unwrap();
    f.db.save_journal("user:43", ROOM, 19).unwrap();
}

fn wire(case: Case, req: &Request) -> Vec<u8> {
    let entry = |change| {
        message(
            2,
            p::Update {
                change: Some(change),
            }
            .encode_to_vec(),
        )
    };
    let removed = Change::MessagesRemoved(p::MessagesRemoved {
        target: target(DM),
        removals: vec![p::MessageRemoval {
            message_id: 3,
            scope: 1,
            message_revision: None,
        }],
    });
    let receipt = match case {
        BadReceipt => scalar(1, 2),
        BadSibling => {
            let mixed = joined([scalar(2, 8), scalar(1, 7)]);
            joined([scalar(1, 1), message(2, message(27, message(1, mixed)))])
        }
        _ => scalar(1, u64::from(case != Refused)),
    };
    let mut bytes = joined([
        entry(removed),
        receipt,
        entry(Change::ConversationAccessChanged(
            p::ConversationAccessChanged {
                target: target(ROOM),
            },
        )),
    ]);
    if case != Refused {
        bytes.extend(entry(Change::MessageAdded(p::MessageAdded {
            message: Some(body(DM, 4, 1)),
        })));
        let hint = match req.kind {
            Kind::Markers => Change::ReadStateChanged(p::ReadStateChanged {
                target: target(DM),
                scope: p::ReadScope::Inbox as i32,
                thread_root_id: req.root,
                max_message_id: 123,
                unread_count: Some(99),
            }),
            Kind::Mentions => mention(req.root).change.unwrap(),
            Kind::Reactions => reactions(req.root),
        };
        bytes.extend(entry(hint));
    }
    bytes
}

async fn replace(c: &Client, session: bool) {
    if session {
        c.replace_trust_source(Fixture::returning()).await.unwrap();
    } else {
        c.set_principal_user_id(43).await;
        assert_eq!(c.principal().await, "user:43");
    }
    c.set_principal_user_id(42).await;
}

async fn run(method: &str, route: Route, req: &Request, case: Case) {
    let mut f = Fixture::new().await;
    seed(&f);
    let deployment = f.reader.recipient_deployment().await.unwrap();
    let reserved = (route != Typed).then_some(req.clone());
    let accepted = matches!(case, AcceptedThenAccountChange | AcceptedThenSessionChange);
    let delivered = accepted || matches!(case, Refused | BadSibling | BadReceipt);
    let observer = f.client.subscribe_chat_revisions(42).await.unwrap();
    let initial = observer.next().await.unwrap().unwrap();
    let mut work = Box::pin(issue(&f.client, route, req, delivered));
    let (r, tx) = tokio::select! {
        r = &mut work => panic!("{method} {route:?}: early {r:?}"),
        call = receive(&mut f.calls, method) => call,
    };
    let expected = match method {
        rpc::MARK_HISTORY_READ => history().encode_to_vec(),
        rpc::READ_THREAD => thread().encode_to_vec(),
        rpc::READ_MENTIONS => read_mentions(req.root).encode_to_vec(),
        rpc::READ_REACTIONS => read_reactions(req.root).encode_to_vec(),
        _ => unreachable!(),
    };
    assert_eq!(r.payload, expected);
    assert_eq!(pending(&f.db, &deployment), reserved);
    match case {
        Lost => {
            f.host.suspend();
            let result = work.await;
            if route == Owner {
                assert_eq!(result.unwrap(), None);
            } else {
                let error = result.unwrap_err();
                assert!(error.is_unknown_outcome(), "{method} {route:?}: {error:?}");
            }
            drop(tx);
        }
        Cancel => {
            if route != Typed {
                assert_eq!(f.sql.execute("DELETE FROM unread_work", []).unwrap(), 1);
            }
            drop(work);
            let _ = tx.send(wire(case, req));
            f.client.account().get_sessions().await.unwrap();
            while pending(&f.db, &deployment) != reserved {
                tokio::task::yield_now().await;
            }
        }
        Account | Session | Wipe => {
            if case == Wipe {
                f.db.clear_principal(USER).unwrap();
                seed(&f);
            } else {
                replace(&f.client, case == Session).await;
            }
            let _ = tx.send(wire(case, req));
            let result = work.await;
            assert!(result.is_err(), "{method} {route:?} {case:?}");
            assert_eq!(observer.next().await.unwrap(), None);
        }
        _ => {
            tx.send(if case == CancelReadback {
                scalar(1, 1)
            } else {
                wire(case, req)
            })
            .unwrap();
            if route == Owner {
                let (r, reply) = tokio::select! {
                    r = &mut work => panic!("missing readback {r:?}"),
                    call = receive(&mut f.calls, rpc::GET_DIALOGS) => call,
                };
                assert_eq!(
                    r.payload,
                    p::GetDialogsRequest {
                        limit: Some(100),
                        ..Default::default()
                    }
                    .encode_to_vec()
                );
                if case == CancelReadback {
                    drop(work);
                    let _ = reply.send(dialog_page());
                    f.client.account().get_sessions().await.unwrap();
                    assert!(f.db.own_dialog_proto(USER, "user", 7).unwrap().is_none());
                } else {
                    reply.send(dialog_page()).unwrap();
                    let result = work.await.unwrap();
                    assert_eq!(result, (accepted || case == Refused).then_some(accepted));
                }
            } else {
                let result = work.await;
                if matches!(case, BadSibling | BadReceipt) {
                    assert!(matches!(result, Err(TinkleError::Codec(_))));
                } else {
                    assert_eq!(result.unwrap(), Some(accepted));
                }
            }
        }
    }
    if accepted {
        let chat = f.client.chat(ChatId::User(7)).unwrap();
        let state = match req.root {
            Some(id) => chat.thread(id).unwrap().local_read_state().await.unwrap(),
            None => chat.local_read_state().await.unwrap(),
        };
        assert!(state.revision > initial.revision);
        let scanned = route == Owner && req.root.is_none();
        assert_eq!(state.unread_count, scanned.then_some(2));
        assert_eq!(state.read_inbox_max_id, scanned.then_some(REPLY));
        assert!(state.unread_mention_count.is_none() && state.unread_reaction_count.is_none());
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let pull = crate::chats::engagement::held_revision(gates.clone(), &observer);
        let (late, ()) = tokio::join!(pull, async {
            gates.0.notified().await;
            replace(&f.client, case == AcceptedThenSessionChange).await;
            gates.1.notify_one();
        });
        assert_eq!(late.unwrap(), None);
    }
    drop(observer);
    if case == Wipe {
        // Inspect before Fixture::open installs a new recipient cut after the wipe.
        let dir = f.close().await;
        let db = reopen(&dir);
        assert_eq!(db.cached_message_ids(USER, DM).unwrap(), [3, ROOT, REPLY]);
        assert!(db.stream_state(USER, ROOM).unwrap().valid);
        assert_eq!(pending(&db, &deployment), None);
        return;
    }
    let mut f = Fixture::open(f.close().await, 42).await;
    assert_eq!(f.reader.recipient_deployment().await.unwrap(), deployment);
    assert!(f
        .db
        .next_unread_repair("user:43", &deployment, 0)
        .unwrap()
        .is_none());
    let expected = if delivered && route == Owner && method == rpc::MARK_HISTORY_READ {
        None // GetDialogs already satisfied the reservation.
    } else if accepted {
        Some(req.clone()) // The typed route received an explicit read hint.
    } else {
        reserved
    };
    assert_eq!(
        pending(&f.db, &deployment),
        expected,
        "{method} {route:?} {case:?}"
    );
    let ids: &[i64] = if accepted {
        &[4, ROOT, REPLY]
    } else if delivered {
        &[ROOT, REPLY]
    } else {
        &[3, ROOT, REPLY]
    };
    assert_eq!(
        f.db.cached_message_ids(USER, DM).unwrap(),
        ids,
        "{method} {route:?} {case:?}"
    );
    assert_eq!(f.db.stream_state(USER, ROOM).unwrap().valid, !delivered);
    assert_eq!(f.db.load_journal("user:43", ROOM).unwrap(), Some(19));
    if matches!(case, Lost | Cancel | CancelReadback) {
        if route == Typed {
            f.client.start(vec![]).await.unwrap();
            assert!(timeout(Duration::from_millis(100), f.calls.recv())
                .await
                .is_err());
        } else {
            recover(&mut f, req).await;
        }
    }
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
    f.checkpoint(b"cut").await;
    f.close().await;
}

async fn recover(f: &mut Fixture, req: &Request) {
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    let state = async || match req.root {
        None => chat.local_read_state().await.unwrap(),
        Some(root) => chat.thread(root).unwrap().local_read_state().await.unwrap(),
    };
    let before = state().await;
    assert!(
        before.read_inbox_max_id.is_none()
            && before.unread_mention_count.is_none()
            && before.unread_reaction_count.is_none()
    );
    let observer = f.client.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(
        observer.next().await.unwrap().unwrap().revision,
        before.revision
    );
    f.client.start(vec![]).await.unwrap();
    if req.root.is_some() {
        list_page(&mut f.calls, DM, None, listed(DM)).await;
    }
    match req.kind {
        Kind::Markers if req.root.is_none() => {
            let (_, tx) = receive(&mut f.calls, rpc::GET_DIALOGS).await;
            tx.send(dialog_page()).unwrap();
        }
        Kind::Markers => {}
        Kind::Mentions => mentions(&mut f.calls, req.root, 0, 0, vec![]).await,
        Kind::Reactions => {
            let (r, tx) = receive(&mut f.calls, rpc::GET_UNREAD_REACTIONS).await;
            assert_eq!(
                r.payload,
                p::GetUnreadReactionsRequest {
                    target: target(DM),
                    thread_root_id: req.root,
                    limit: 32,
                    ..Default::default()
                }
                .encode_to_vec()
            );
            tx.send(vec![]).unwrap();
        }
    }
    if req.root.is_some() {
        bodies(
            &mut f.calls,
            DM,
            &[ROOT, REPLY],
            vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
        )
        .await;
    }
    drained(&f.sql).await;
    let after = state().await;
    assert_eq!(
        observer.next().await.unwrap().unwrap().revision,
        after.revision
    );
    assert!(after.revision > before.revision);
    assert_eq!(
        after.unread_mention_count,
        (req.kind == Kind::Mentions).then_some(0)
    );
    assert_eq!(
        after.unread_reaction_count,
        (req.kind == Kind::Reactions).then_some(0)
    );
    if req.root.is_some() {
        assert_eq!(
            (after.read_inbox_max_id, after.read_outbox_max_id),
            (Some(0), Some(REPLY))
        );
        assert!(chat
            .local_read_state()
            .await
            .unwrap()
            .read_outbox_max_id
            .is_none());
    } else if req.kind == Kind::Markers {
        assert_eq!(
            (after.read_inbox_max_id, after.unread_count),
            (Some(REPLY), Some(2))
        );
    }
}
