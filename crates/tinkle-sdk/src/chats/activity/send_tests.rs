use super::*;
use crate::chats::ChatActivityAction as Action;

#[path = "send_tests/contributors.rs"]
mod contributors;

fn request(action: p::TypingAction, thread_root_id: Option<i64>) -> p::SetTypingRequest {
    p::SetTypingRequest {
        target: Some(canonical(KEY).unwrap()),
        action: action as i32,
        thread_root_id,
    }
}

#[tokio::test]
async fn exact_chat_and_thread_commands_preserve_false_and_cancel() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let thread = chat.thread(i64::MAX).unwrap();
    let mut send = Box::pin(chat.send_activity(Action::Typing));
    reply(
        held(
            &mut calls,
            &mut send,
            rpc::SET_TYPING,
            request(p::TypingAction::Typing, None),
        )
        .await,
        p::SetTypingResponse { success: false },
    );
    assert!(!send.await.unwrap());
    for (action, expected) in [
        (Action::UploadRound, p::TypingAction::UploadRound),
        (Action::Cancel, p::TypingAction::Cancel),
    ] {
        let mut send = Box::pin(thread.send_activity(action));
        reply(
            held(
                &mut calls,
                &mut send,
                rpc::SET_TYPING,
                request(expected, Some(i64::MAX)),
            )
            .await,
            p::SetTypingResponse { success: true },
        );
        assert!(send.await.unwrap());
    }
    assert!(db.load_journal(OWNER, KEY).unwrap().is_none());
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

fn seed_group(db: &Storage, id: i64) {
    let target = canonical(&format!("target:room:{id}")).unwrap();
    let room = p::Chat {
        chat_id: id,
        chat_type: p::ChatType::Group as i32,
        ..Default::default()
    };
    let row = tinkle_sdk_storage::ChatRow {
        chat_id: id,
        proto: room.encode_to_vec(),
    };
    db.upsert_chat(OWNER, &row).unwrap();
    let dialog = p::Dialog {
        target: Some(target),
        top_message: 1,
        ..Default::default()
    };
    let row = DialogRow {
        peer_kind: "room".into(),
        peer_id: id,
        top_message: 1,
        unread_count: 0,
        read_inbox_max_id: 0,
        read_outbox_max_id: 0,
        pinned: false,
        proto: dialog.encode_to_vec(),
        origin_stream: String::new(),
        read_state_pending: false,
    };
    db.upsert_dialog(OWNER, &row).unwrap();
}

async fn room_request(calls: &mut Calls, id: i64) -> oneshot::Sender<Outcome> {
    loop {
        let (req, reply) = calls.recv().await.unwrap();
        match req.method.as_str() {
            rpc::GET_ROOM_ONLINE_COUNT => {
                let request = p::GetRoomOnlineCountRequest::decode(&*req.payload).unwrap();
                assert_eq!(
                    request.target.unwrap().room,
                    Some(p::room_query_target::Room::ChatId(id))
                );
                return reply;
            }
            rpc::GET_DIALOGS
            | methods::paymentsservice::GET_MY_ENTITLEMENTS
            | methods::boostsservice::GET_BOOST_STATUS
            | methods::helpservice::GET_CONFIG
            | methods::helpservice::GET_APP_CONFIG => {
                reply.send(Outcome::Payload(vec![])).unwrap();
            }
            method => panic!("unexpected {method}"),
        }
    }
}

#[tokio::test]
async fn boost_status_exact_denial_retires_a_held_local_read_but_not_the_other_room() {
    use crate::chats::snapshots::tests::HOLD;
    use methods::boostsservice::GET_BOOST_STATUS;
    use tinkle_sdk_storage::boosts::{Inventory, InventorySlot, Room};
    use tokio::sync::Notify;
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed_group(&db, 7);
    seed_group(&db, 8);
    let (c, host, mut calls) = connect(db.clone()).await;
    db.boost_inventory_read(OWNER, &c.cloud_namespace)
        .unwrap()
        .commit(
            &db,
            Inventory {
                revision: 11,
                coverage_revision: 3,
                slot: Some(InventorySlot {
                    expires_at: 4_102_444_800,
                    target: Some(Room::Group(7)),
                }),
            },
            || true,
        )
        .unwrap();
    let inventory = c.local_boost_inventory().await.unwrap();
    let socket = c.session_generation().unwrap();
    let reader = c.for_session_generation(socket.clone());
    let first = c.chat(ChatId::Room(7)).unwrap();
    let other = c.chat(ChatId::Room(8)).unwrap();
    let changes = c.subscribe_chat_revisions(42).await.unwrap();
    changes.next().await.unwrap().unwrap();
    let query = |id| p::GetBoostStatusRequest {
        target: Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChatId(id)),
        }),
    };
    let scenario = async {
        for id in [7, 8] {
            let (request, send) = calls.recv().await.unwrap();
            assert_eq!(request.method, GET_BOOST_STATUS);
            assert_eq!(request.payload, query(id).encode_to_vec());
            reply(
                send,
                p::GetBoostStatusResponse {
                    revision: 3,
                    active_boost_count: id as u64,
                    shared_pin_limit: 8,
                },
            );
            changes.next().await.unwrap().unwrap();
        }
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), first.local_boost_status(false));
        let denied = async {
            gates.0.notified().await;
            let api = c.boosts();
            let mut call = Box::pin(api.get_boost_status(query(7)));
            let tx = held(&mut calls, &mut call, GET_BOOST_STATUS, query(7)).await;
            tx.send(Outcome::Error(RpcError {
                code: ErrorCode::NotFound as i32,
                message: "withdrawn".into(),
            }))
            .unwrap();
            assert_eq!(call.await.unwrap_err().code(), ErrorCode::NotFound);
            changes.next().await.unwrap().unwrap();
            gates.1.notify_one();
        };
        let (late, ()) = tokio::join!(read, denied);
        assert!(late.is_err());
        assert!(first
            .local_boost_status(false)
            .await
            .unwrap()
            .room_revision
            .is_none());
        assert_eq!(
            other
                .local_boost_status(false)
                .await
                .unwrap()
                .active_boost_count,
            Some(8)
        );
        assert_eq!(
            c.local_boost_inventory().await.unwrap().state,
            inventory.state
        );
        assert!(calls.is_empty());
    };
    timeout(WAIT, async {
        tokio::select! {
            _ = reader.boost_status_loop(&socket, 42) => panic!("reader retired"),
            _ = scenario => (),
        }
    })
    .await
    .unwrap();
    changes.stop();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn denied_room_sample_retires_the_exact_room_without_retry() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed_group(&db, 7);
    seed_group(&db, 8);
    let (c, host, mut calls) = connect(db).await;
    let startup = c.subscribe_session_state().await.unwrap();
    crate::session_review_tests::review(&startup).await;
    startup.stop();
    let room = c.chat(ChatId::Room(7)).unwrap();
    let counts = room.observe_online_count().await.unwrap();
    let initial = counts.next().await.unwrap().unwrap();
    assert!(initial.sample.is_none());
    assert!(counts.is_current(&initial));
    let delayed = room.observe_online_count().await.unwrap();
    assert_eq!(delayed.next().await.unwrap().unwrap(), initial);
    assert!(calls.is_empty());
    c.start(vec![]).await.unwrap();
    assert!(timeout(Duration::from_millis(250), calls.recv())
        .await
        .is_err());
    c.start_foreground_sync().await.unwrap();
    timeout(WAIT, async {
        let denied = room_request(&mut calls, 7).await;
        // Discovery renews the cache proof. Leave that replacement unread on one handle.
        let renewal = tokio::select! {
            value = counts.next() => value.unwrap().unwrap(),
            _ = room_request(&mut calls, 8) => panic!("overlapping room samples"),
        };
        assert_eq!(renewal, initial);
        denied
            .send(Outcome::Error(RpcError {
                code: ErrorCode::NotFound as i32,
                message: "withheld".into(),
            }))
            .unwrap();

        // Sampling is serial: the next room proves the client processed the denial.
        let other = room_request(&mut calls, 8).await;
        assert!(!counts.is_current(&initial));
        assert!(counts.next().await.unwrap().is_none());
        assert!(delayed.next().await.unwrap().is_none());
        assert!(room.observe_online_count().await.is_err());
        let dm = c.chat(ChatId::User(7)).unwrap();
        assert!(dm.observe_activity().await.is_ok());
        let allowed = c.chat(ChatId::Room(8)).unwrap();
        assert!(allowed.observe_online_count().await.is_ok());

        // Rescan from the head on the same socket while the original sampler is held at 8.
        let rescan = tokio::select! {
            _ = c.supervise_online_counts() => panic!("sampler exited"),
            reply = room_request(&mut calls, 8) => reply,
        };
        drop(rescan);
        reply(other, p::GetRoomOnlineCountResponse::default());
        while let Ok((req, _)) = calls.try_recv() {
            assert_ne!(req.method, rpc::GET_ROOM_ONLINE_COUNT);
        }
    })
    .await
    .unwrap();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn reconnect_retires_unread_activity_and_never_resends() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let cfg = support::config(listener.local_addr().unwrap());
    let c = Client::new_sqlite(cfg, source(), db);
    c.set_principal_user_id(42).await;
    let (tx, mut requests) = mpsc::channel(4);
    let accept = || async {
        let tx = tx.clone();
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            async move {
                if r.method != methods::accountservice::GET_SESSIONS {
                    tx.send(r.method).await.unwrap();
                }
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(Outcome::Payload(vec![])),
                    })),
                }
            }
        })
        .await
        .unwrap()
    };
    timeout(WAIT, async {
        let (connected, host) = tokio::join!(c.connect(), accept());
        connected.unwrap();
        let chat = c.chat(ChatId::User(7)).unwrap();
        let old = chat.observe_activity().await.unwrap();
        let active = chat.observe_activity().await.unwrap();
        chat.send_activity(Action::Typing).await.unwrap();
        assert_eq!(requests.recv().await.unwrap(), rpc::SET_TYPING);
        let hint = p::TypingChanged {
            target: Some(canonical(KEY).unwrap()),
            actor_id: 7,
            action: p::TypingAction::Typing as i32,
            expires_at: Some((std::time::SystemTime::now() + WAIT).into()),
            thread_root_id: None,
        };
        let payload = prost_types::Any {
            type_url: "type.googleapis.com/tinkle.v1.TypingChanged".into(),
            value: hint.encode_to_vec(),
        };
        host.host.notify(payload.encode_to_vec()).await.unwrap();
        let held = loop {
            let row = active.next().await.unwrap().unwrap();
            if !row.activities.is_empty() {
                break row;
            }
        };
        assert!(active.is_current(&held));
        let (connected, fresh) = tokio::join!(c.reconnect(), accept());
        connected.unwrap();
        assert!(!active.is_current(&held));
        assert!(old.next().await.unwrap().is_none());
        assert!(active.next().await.unwrap().is_none());
        let current = c.chat(ChatId::User(7)).unwrap();
        let activity = current.observe_activity().await.unwrap();
        let snapshot = activity.next().await.unwrap().unwrap();
        assert!(snapshot.activities.is_empty());
        assert!(requests.is_empty());
        c.close().await;
        host.close().await;
        fresh.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn no_late_ack_after_withdrawal_replacement_wipe_or_dropped_send() {
    for case in [
        "access",
        "aba",
        "wipe",
        "drop",
        "malformed",
        "denied",
        "replace",
    ] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::User(7)).unwrap();
        let changes = chat.observe_activity().await.unwrap();
        let initial = changes.next().await.unwrap().unwrap();
        assert!(changes.is_current(&initial));
        let mut send = Box::pin(chat.send_activity(Action::Cancel));
        let late = held(
            &mut calls,
            &mut send,
            rpc::SET_TYPING,
            request(p::TypingAction::Cancel, None),
        )
        .await;
        match case {
            "access" => {
                let access = p::ConversationAccessChanged {
                    target: Some(canonical(KEY).unwrap()),
                };
                host.host
                    .notify(
                        prost_types::Any {
                            type_url: "type.googleapis.com/tinkle.v1.ConversationAccessChanged"
                                .into(),
                            value: access.encode_to_vec(),
                        }
                        .encode_to_vec(),
                    )
                    .await
                    .unwrap();
                let next = timeout(WAIT, changes.next()).await.unwrap().unwrap();
                assert!(next.is_none());
            }
            "aba" => {
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
            }
            "replace" => c.replace_trust_source(source()).await.unwrap(),
            "wipe" => db.clear_principal(OWNER).unwrap(),
            _ => {}
        }
        let outcome = match case {
            "denied" => Outcome::Error(RpcError {
                code: ErrorCode::NotFound as i32,
                message: "untrusted".into(),
            }),
            "malformed" => Outcome::Payload(vec![8, 2]),
            _ => Outcome::Payload(p::SetTypingResponse { success: true }.encode_to_vec()),
        };
        if case == "drop" {
            drop(send);
            let _ = late.send(outcome);
        } else {
            let _ = late.send(outcome);
            let error = timeout(WAIT, send).await.unwrap().unwrap_err();
            if case == "denied" {
                assert_eq!(error.code(), ErrorCode::NotFound);
                assert!(!error.to_string().contains("untrusted"));
            }
            if case != "malformed" {
                assert!(!changes.is_current(&initial));
                let next = timeout(WAIT, changes.next()).await.unwrap().unwrap();
                assert!(next.is_none());
            }
        }
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}
