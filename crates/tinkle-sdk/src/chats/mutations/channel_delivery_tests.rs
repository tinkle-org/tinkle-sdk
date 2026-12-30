use super::*;
use crate::chats::snapshots::tests::HOLD;
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Command {
    Read,
    Clear,
    Delete,
}
use Command::*;

#[tokio::test]
async fn read_channel_history_delivery_and_recovery() {
    exercise(Read).await;
}

#[tokio::test]
async fn delete_channel_history_delivery_and_recovery() {
    exercise(Clear).await;
}

#[tokio::test]
async fn delete_channel_messages_delivery_and_recovery() {
    exercise(Delete).await;
}

async fn exercise(command: Command) {
    for compat in [false, true] {
        receipts(command, compat).await;
        interrupted(command, compat).await;
        final_revision(command, compat).await;
        transport_loss(command, compat).await;
    }
}

impl Command {
    async fn run(self, c: &Client, compat: bool) -> Result<u32, TinkleError> {
        if !compat {
            let chat = c.chat(ChatId::Room(7))?;
            return match self {
                Read => chat.read_channel_through(30).await.map(u32::from),
                Clear => chat
                    .clear_channel_history(30, ForEveryone, None)
                    .await
                    .map(u32::from),
                Delete => chat.delete_channel_messages(vec![ID, 9], None).await,
            };
        }
        let api = c.channels();
        match self {
            Read => {
                let request = p::ReadChannelHistoryRequest {
                    channel_id: 7,
                    max_id: 30,
                };
                Ok(api.read_channel_history(request).await?.success.into())
            }
            Clear => {
                let request = p::DeleteChannelHistoryRequest {
                    channel_id: 7,
                    max_id: 30,
                    for_everyone: Some(true),
                };
                Ok(api.delete_channel_history(request).await?.success.into())
            }
            Delete => {
                let response = api.delete_channel_messages(delete(vec![ID, 9])).await?;
                Ok(response.affected.unwrap().deleted_count.try_into().unwrap())
            }
        }
    }

    async fn dispatch(
        self,
        calls: &mut Calls,
        work: &mut (impl Future<Output = Result<u32, TinkleError>> + Unpin),
    ) -> oneshot::Sender<Outcome> {
        match self {
            Delete => {
                let req = delete(vec![ID, 9]);
                held(calls, work, ch::DELETE_CHANNEL_MESSAGES, req).await
            }
            _ => history_request(calls, work, (self == Clear).then_some(true)).await,
        }
    }
}

#[tokio::test]
async fn contradictory_cached_room_cannot_authorize_channel_commands() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db);
    let mut row = db.get_chat(OWNER, 7).unwrap().unwrap();
    let group = p::Chat {
        chat_type: p::ChatType::Group as i32,
        ..Default::default()
    };
    let channel = row.proto;
    row.proto = joined([group.encode_to_vec(), channel.clone()]);
    db.upsert_chat(OWNER, &row).unwrap();
    let (c, host, mut calls) = connect(db.clone()).await;
    for command in [Read, Clear, Delete] {
        tokio::select! {
            result = timeout(WAIT, command.run(&c, false)) => {
                assert!(matches!(result.unwrap(), Err(TinkleError::Codec(_))));
            }
            _ = calls.recv() => panic!("ambiguous room dispatched {command:?}"),
        }
    }
    row.proto = joined([channel, group.encode_to_vec()]);
    assert_eq!(crate::chats::is_channel(&row), None);
    let scope = c.recipient_deployment().await.unwrap();
    assert!(!db.message_repairs_pending(OWNER, &scope).unwrap());
    c.close().await;
    host.close().await;
}

async fn interrupted(command: Command, compat: bool) {
    for case in ["denied", "drop", "owner", "session"] {
        timeout(WAIT, async {
            let db = seeded();
            let (c, host, mut calls) = connect(db.clone()).await;
            let scope = c.recipient_deployment().await.unwrap();
            let mut work = Box::pin(command.run(&c, compat));
            let tx = command.dispatch(&mut calls, &mut work).await;
            let late = Outcome::Payload(siblings(command, scalar(1, 1), vec![]));
            match case {
                "denied" => {
                    tx.send(Outcome::Error(RpcError {
                        code: ErrorCode::PermissionDenied as i32,
                        message: "private diagnostic".into(),
                    }))
                    .unwrap();
                    let err = work.await.unwrap_err();
                    assert_eq!(err.code(), ErrorCode::PermissionDenied);
                    if !compat {
                        assert!(!err.to_string().contains("private diagnostic"));
                    }
                }
                "drop" => {
                    drop(work);
                    let _ = tx.send(late);
                    c.account().get_sessions().await.unwrap();
                }
                _ => {
                    if case == "owner" {
                        c.set_principal_user_id(43).await;
                    } else {
                        c.replace_trust_source(source()).await.unwrap();
                    }
                    c.set_principal_user_id(42).await;
                    let _ = tx.send(late);
                    assert!(work.await.is_err());
                }
            }
            c.close().await;
            host.close().await;
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
            assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
            assert!(db.stream_state(OWNER, KEY).unwrap().valid);
            assert!(db.stream_state("user:43", KEY).unwrap().valid);
            assert!(db.cached_message_ids("user:43", ROOM).unwrap().is_empty());
            assert_eq!(db.message_repairs_pending(OWNER, &scope).unwrap(), !compat);
            assert!(!db.message_repairs_pending("user:43", &scope).unwrap());
            assert!(calls.is_empty());
        })
        .await
        .unwrap_or_else(|_| panic!("{command:?} {case} compat={compat} stalled"));
    }
}

#[tokio::test]
async fn wiped_cache_rejects_held_receipts_and_both_update_lists() {
    let mut stale = Vec::new();
    for command in [Read, Clear, Delete] {
        for compat in [false, true] {
            let db = seeded();
            let (c, host, mut calls) = connect(db.clone()).await;
            let scope = c.recipient_deployment().await.unwrap();
            let mut work = Box::pin(command.run(&c, compat));
            let tx = command.dispatch(&mut calls, &mut work).await;
            db.clear_principal(OWNER).unwrap();
            seed(&db);
            db.save_journal(OWNER, KEY, 41).unwrap();
            tx.send(Outcome::Payload(siblings(command, scalar(1, 1), vec![])))
                .unwrap();
            if timeout(WAIT, work).await.unwrap().is_ok() {
                stale.push((command, compat));
            }
            c.close().await;
            host.close().await;
            assert!(calls.is_empty());
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
            assert!(db.stream_state(OWNER, KEY).unwrap().valid);
            assert!(!db.message_repairs_pending(OWNER, &scope).unwrap());
            assert!(db.next_channel_repair(OWNER, &scope, 0).unwrap().is_none());
        }
    }
    assert!(
        stale.is_empty(),
        "stale successes (command, compat): {stale:?}"
    );
}

fn seeded() -> Arc<Storage> {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db);
    db.save_journal(OWNER, KEY, 41).unwrap();
    db.save_journal("user:43", KEY, 19).unwrap();
    db
}

async fn final_revision(command: Command, compat: bool) {
    for session in [false, true] {
        timeout(WAIT, async {
            let db = seeded();
            let (c, host, mut calls) = connect(db.clone()).await;
            let sub = c.subscribe_chat_revisions(42).await.unwrap();
            sub.next().await.unwrap().unwrap();
            let mut work = Box::pin(command.run(&c, compat));
            let tx = command.dispatch(&mut calls, &mut work).await;
            tx.send(Outcome::Payload(siblings(command, scalar(1, 1), vec![])))
                .unwrap();
            assert_eq!(work.await.unwrap(), 1);
            assert!(db.cached_message_ids(OWNER, ROOM).unwrap().contains(&77));
            // Stop the observer after it selected the committed revision, before handoff.
            let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut pull = Box::pin(HOLD.scope(gates.clone(), sub.next()));
            tokio::select! {
                _ = &mut pull => panic!("revision escaped barrier"),
                _ = gates.0.notified() => {},
            }
            if session {
                c.replace_trust_source(source()).await.unwrap();
            } else {
                c.set_principal_user_id(43).await;
            }
            c.set_principal_user_id(42).await;
            gates.1.notify_one();
            assert_eq!(pull.await.unwrap(), None);
            assert!(db.cached_message_ids("user:43", ROOM).unwrap().is_empty());
            assert!(calls.is_empty());
            c.close().await;
            host.close().await;
        })
        .await
        .unwrap_or_else(|_| panic!("{command:?} session={session} compat={compat} stalled"));
    }
}

fn siblings(command: Command, receipt: Vec<u8>, extra: Vec<u8>) -> Vec<u8> {
    let positive = p::Update {
        change: Some(Change::MessageAdded(p::MessageAdded {
            message: Some(message(77, 4)),
        })),
    };
    let inner = joined([receipt, field(2, positive.encode_to_vec()), access()]);
    let mut wire = if command == Delete {
        field(1, joined([inner, field(2, removed(9).encode_to_vec())]))
    } else {
        inner
    };
    wire.extend(extra);
    wire.extend(field(2, removed(ID).encode_to_vec()));
    wire
}

async fn receipts(command: Command, compat: bool) {
    for case in ["success", "receipt", "sibling"] {
        timeout(WAIT, async {
            let db = seeded();
            let (c, host, mut calls) = connect(db.clone()).await;
            let sub = c.subscribe_chat_revisions(42).await.unwrap();
            let before = sub.next().await.unwrap().unwrap().revision;
            let mut work = Box::pin(command.run(&c, compat));
            let tx = command.dispatch(&mut calls, &mut work).await;
            let count = if command == Delete { 2 } else { 1 };
            let mut receipt = scalar(1, count);
            let mut extra = Vec::new();
            if case == "receipt" {
                receipt.extend(scalar(1, 0));
            } else if case == "sibling" {
                let ambiguous = removed(30).encode_to_vec();
                extra = field(2, joined([ambiguous.clone(), ambiguous]));
            }
            tx.send(Outcome::Payload(siblings(command, receipt, extra)))
                .unwrap();
            let result = work.await;
            let mut expected = if command == Delete {
                vec![30]
            } else {
                vec![9, 30]
            };
            if case == "success" {
                assert_eq!(result.unwrap(), count as u32);
                expected.push(77);
            } else {
                assert!(
                    matches!(result, Err(TinkleError::Codec(_))),
                    "{command:?} {compat} {case}"
                );
            }
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), expected);
            assert!(!db.stream_state(OWNER, KEY).unwrap().valid);
            assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
            assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
            assert_eq!(db.load_journal("user:43", KEY).unwrap(), Some(19));
            assert!(db.stream_state("user:43", KEY).unwrap().valid);
            let delivered = sub.next().await.unwrap().unwrap();
            let chat = c.chat(ChatId::Room(7)).unwrap();
            let page = chat.local_messages(10).await.unwrap();
            assert!(delivered.revision > before);
            assert_eq!(delivered.revision, page.revision);
            let mut visible: Vec<_> = page.messages.iter().map(|m| m.message_id).collect();
            visible.sort_unstable();
            assert_eq!(visible, expected);
            let state = chat.local_read_state().await.unwrap();
            assert!(state.read_inbox_max_id.is_none());
            assert!(calls.is_empty());
            c.close().await;
            host.close().await;
        })
        .await
        .unwrap_or_else(|_| panic!("{command:?} {case} compat={compat} stalled"));
    }
}

async fn transport_loss(command: Command, compat: bool) {
    timeout(WAIT * 2, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("channel.sqlite");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        seed(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let scope = c.recipient_deployment().await.unwrap();
        let mut work = Box::pin(command.run(&c, compat));
        let held_reply = command.dispatch(&mut calls, &mut work).await;
        // Close the peer with an outstanding RPC, not an Unavailable status reply.
        host.close().await;
        let error = work.await.unwrap_err();
        if compat {
            assert!(error.is_unknown_outcome(), "{command:?}: {error:?}");
        }
        drop(held_reply);
        c.close().await;
        assert!(calls.is_empty());
        drop((db, c));

        let db = open();
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let sub = c.subscribe_chat_revisions(42).await.unwrap();
        let before = sub.next().await.unwrap().unwrap().revision;
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
        let state = chat.local_read_state().await.unwrap();
        assert!(state.read_inbox_max_id.is_none());
        assert!(calls.is_empty());
        let pending = || db.next_channel_repair(OWNER, &scope, 0).unwrap();
        let marker = || db.next_unread_repair(OWNER, &scope, 0).unwrap();
        let ids = if compat {
            // Single-attempt calls reserve nothing. Give supervision independent work
            // so no-replay is checked through a completed turn, not an idle socket.
            assert!(pending().is_none() && marker().is_none());
            assert!(!db.message_repairs_pending(OWNER, &scope).unwrap());
            db.capture_dialog_scope(OWNER)
                .unwrap()
                .reserve_channel_reads(&db, &scope, ROOM, &[30], true, || true)
                .unwrap();
            vec![30]
        } else {
            match command {
                Read => vec![30],
                Clear => vec![ID, 30],
                Delete => vec![ID, 9],
            }
        };
        assert_eq!(pending().unwrap().ids(), ids);
        assert_eq!(marker().unwrap().request().target, ROOM);
        // Let the dialog commit first; a racing body commit would invalidate its proof.
        let generation = c.session_generation().unwrap();
        let gate = generation.channel_dispatch.read().await;
        c.start(vec![]).await.unwrap();
        loop {
            let (req, tx) = calls.recv().await.unwrap();
            if req.method == rpc::GET_DIALOGS {
                let dialog = p::Dialog {
                    target: Some(canonical(ROOM).unwrap()),
                    top_message: 9,
                    read_inbox_max_id: 9,
                    ..Default::default()
                };
                let page = p::GetDialogsResponse {
                    dialogs: vec![dialog],
                    messages: vec![message(9, 3)],
                    ..Default::default()
                };
                reply(tx, page);
                break;
            }
            answer_history(&req.method, tx);
        }
        while marker().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(gate);
        let tx = exact(&mut calls, &ids).await;
        let mut current = if ids.contains(&9) {
            message(9, 3)
        } else {
            message(30, 2)
        };
        current.body_revision = Some(3);
        current.message = "current".into();
        let messages = vec![current];
        reply(tx, p::GetChannelMessagesResponse { messages });
        while pending().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let state = chat.local_read_state().await.unwrap();
        assert_eq!(
            (state.read_inbox_max_id, state.read_inbox_accept_seq),
            (Some(9), Some(3))
        );
        let page = chat.local_messages_by_id(ids.clone()).await.unwrap();
        let last = page.messages.last().unwrap().as_ref().unwrap();
        assert_eq!(last.text, "current");
        if ids.len() == 2 {
            assert!(page.messages[0].is_none());
        }
        let delivered = sub.next().await.unwrap().unwrap();
        assert!(delivered.revision > before);
        assert_eq!(delivered.revision, page.revision);
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
        c.close().await;
        host.close().await;
        while let Ok((req, _)) = calls.try_recv() {
            assert!(matches!(
                req.method.as_str(),
                rpc::GET_HISTORY | rpc::LIST_MESSAGE_CHANGES
            ));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{command:?} compat={compat} recovery stalled"));
}

#[tokio::test]
async fn dispatched_chat_loss_is_an_unknown_outcome() {
    let mut unclassified = Vec::new();
    for command in [Read, Clear, Delete] {
        let (c, host, mut calls) = connect(seeded()).await;
        let mut work = Box::pin(command.run(&c, false));
        let held_reply = command.dispatch(&mut calls, &mut work).await;
        timeout(WAIT, host.close()).await.unwrap();
        let error = timeout(WAIT, work).await.unwrap().unwrap_err();
        if !error.is_unknown_outcome() {
            unclassified.push((command, error));
        }
        drop(held_reply);
        c.close().await;
        assert!(calls.is_empty());
    }
    assert!(unclassified.is_empty(), "{unclassified:?}");
}
