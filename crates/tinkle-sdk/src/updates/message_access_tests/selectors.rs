use super::*;

const DM: &str = "target:user:3";

fn marker(target: Option<p::Target>, id: i64) -> p::Update {
    p::Update {
        change: Some(Change::MessageChanged(p::MessageChanged {
            target,
            message_id: id,
            body_revision: 500,
            change_kind: p::TargetChangeKind::Deleted as i32,
            ..Default::default()
        })),
    }
}

fn exact(messages: Vec<p::Message>) -> Outcome {
    Outcome::Payload(
        p::GetMessagesResponse {
            messages,
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

pub(super) async fn settle_mixed(
    reader: &Client,
    server: &mut gateway::Gateway,
    pass: &Pass,
    db: &Storage,
    scope: &str,
) {
    let mgr = reader.live_mgr().await.unwrap();
    let mut completed = HashSet::new();
    for _ in 0..4 {
        let (turn, ()) = tokio::join!(reader.message_turn(&mgr, pass, scope, 0), async {
            let (r, reply) = server.next().await;
            let pos = pass.position(db, scope).unwrap();
            assert_eq!(pos.targets(db).unwrap(), [ROOM, DM]);
            assert!(pos.commit(db, Transition::Scanned, || true).is_err());
            let (target, payload) = match r.method.as_str() {
                rpc::LIST_MESSAGE_CHANGES => {
                    let req = p::ListMessageChangesRequest::decode(&*r.payload).unwrap();
                    assert_eq!(req.after_accept_seq, 0);
                    (
                        req.target,
                        p::ListMessageChangesResponse {
                            last_accept_seq: 100,
                            more_available: Some(false),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    )
                }
                rpc::GET_HISTORY => {
                    let req = p::GetHistoryRequest::decode(&*r.payload).unwrap();
                    assert_eq!((req.offset_id, req.limit), (None, 100));
                    let id = if req.target == target() { 8 } else { 9 };
                    (
                        req.target,
                        p::GetHistoryResponse {
                            messages: vec![p::Message {
                                target: req.target,
                                ..body(id, 3)
                            }],
                            count: 1,
                            ..terminal()
                        }
                        .encode_to_vec(),
                    )
                }
                other => panic!("unexpected repair {other}"),
            };
            let key = key(target).unwrap();
            assert!([ROOM, DM].contains(&key.as_str()));
            assert!(completed.insert((key, r.method)));
            reply.send(Outcome::Payload(payload)).unwrap();
        });
        assert!(turn.unwrap());
    }
    assert_eq!(completed.len(), 4);
    assert!(matches!(
        reader.update_step(pass, true).await,
        Ok(Step::Done)
    ));
    let pos = pass.position(db, scope).unwrap();
    assert!(pos.pending() == Pending::None && pos.targets(db).unwrap().is_empty());
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    for key in [ROOM, DM] {
        assert_eq!(db.load_journal(OWNER, key).unwrap(), Some(100));
        assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [8, 9]);
    }
}

#[tokio::test]
async fn populated_history_reset_rejects_held_lanes_and_rebuilds_after_reopen() {
    for held_method in [rpc::LIST_MESSAGE_CHANGES, rpc::GET_HISTORY] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reset");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let (c, mut server) = gateway::connected(db.clone()).await;
        let reader = c.own_dialog_scope(42).await.unwrap();
        let pass = access_pass(&reader, &db).await;
        let scope = reader.recipient_deployment().await.unwrap();
        seed(&db, 8);
        let hint = p::Update {
            change: Some(Change::HistoryChanged(p::HistoryChanged {
                target: target(),
            })),
        };
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", vec![hint])
        );
        assert!(matches!(step, Ok(Step::Rescan)));
        let pos = pass.position(&db, &scope).unwrap();
        assert!(pos.admit_targets(&db, "").unwrap().is_none());
        let mgr = reader.live_mgr().await.unwrap();
        for method in [rpc::LIST_MESSAGE_CHANGES, rpc::GET_HISTORY] {
            let (turn, ()) = tokio::join!(reader.message_turn(&mgr, &pass, &scope, 0), async {
                let (r, held) = server.next().await;
                assert_eq!(r.method, method);
                assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [8]);
                if method == held_method {
                    // The encrypted peer is holding this lane; commit a competing
                    // reset through the same storage transition as ResetRequired.
                    pass.position(&db, &scope)
                        .unwrap()
                        .commit(&db, Transition::Reset(b"replacement"), || true)
                        .unwrap();
                    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
                }
                let payload = if method == rpc::GET_HISTORY {
                    p::GetHistoryResponse {
                        messages: vec![body(8, 99)],
                        count: 1,
                        ..terminal()
                    }
                    .encode_to_vec()
                } else {
                    p::ListMessageChangesResponse {
                        last_accept_seq: if method == held_method { 99 } else { 7 },
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                };
                held.send(Outcome::Payload(payload)).unwrap();
            });
            if method == held_method {
                assert!(turn.is_err());
                break;
            }
            assert!(turn.unwrap());
        }
        server.close(c).await;
        drop((reader, db, mgr));
        let db = open();
        let (c, mut server) = gateway::connected(db.clone()).await;
        let reader = c.own_dialog_scope(42).await.unwrap();
        let pass = Pass { id: 6, ..pass };
        pass.begin(&db).unwrap();
        let pos = pass.position(&db, &scope).unwrap();
        assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert_eq!(
            db.load_journal(OWNER, ROOM).unwrap().unwrap_or_default(),
            if held_method == rpc::GET_HISTORY {
                7
            } else {
                0
            }
        );
        history_lanes(&reader, &mut server, &pass, &db, &scope, None).await;
        reader
            .finish_recipient_scan(pass.position(&db, &scope).unwrap())
            .await
            .unwrap();
        let pos = pass.position(&db, &scope).unwrap();
        assert_eq!(pos.checkpoint(), Some(b"replacement".as_slice()));
        assert!(pos.pending() == Pending::None);
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(7));
        let rows = db.get_messages(OWNER, ROOM, 10, None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(p::Message::decode(&*rows[0].proto).unwrap(), body(8, 2));
        server.close(c).await;
    }
}

#[tokio::test]
async fn unknown_room_markers_survive_discovery_and_require_current_group_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unknown");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, mut server) = gateway::connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = access_pass(&reader, &db).await;
    let scope = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(
            b"cut",
            b"next",
            vec![
                marker(target(), 9),
                marker(target(), 8),
                marker(target(), 9)
            ]
        )
    );
    assert!(matches!(step, Ok(Step::Rescan)));
    assert!(db.get_chat(OWNER, 7).unwrap().is_none());
    assert!(db.next_channel_repair(OWNER, &scope, 0).unwrap().is_none());
    server.close(c).await;
    drop((db, reader));

    let db = open();
    let (c, mut server) = gateway::connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = Pass { id: 6, ..pass };
    pass.begin(&db).unwrap();
    history_lanes(&reader, &mut server, &pass, &db, &scope, None).await;
    // The authorized history head supplied the group and ID 8, but not ID 9.
    let next = || db.next_channel_repair(OWNER, &scope, 0).unwrap();
    for attempt in ["metadata", "refused", "current"] {
        let job = next().unwrap();
        assert_eq!(job.ids(), [9, 8]);
        let pos = pass
            .position(&db, &scope)
            .unwrap()
            .require_discovery(reader.cloud_namespace.clone());
        assert!(pos.commit(&db, Transition::Scanned, || true).is_err());
        let (result, ()) = tokio::join!(reader.refresh_channel(42, job), async {
            let held = server
                .request(
                    rpc::GET_MESSAGES,
                    p::GetMessagesRequest {
                        target: target(),
                        message_ids: vec![9, 8],
                    },
                )
                .await;
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [8]);
            if attempt == "metadata" {
                let mut row = db.get_chat(OWNER, 7).unwrap().unwrap();
                let mut chat = p::Chat::decode(&*row.proto).unwrap();
                chat.title = "changed".into();
                row.proto = chat.encode_to_vec();
                db.upsert_chat(OWNER, &row).unwrap();
            }
            held.send(match attempt {
                "refused" => refusal(ErrorCode::NotFound),
                "metadata" => exact(vec![body(9, 99)]),
                _ => exact(vec![body(9, 2)]),
            })
            .unwrap();
        });
        assert_eq!(result.is_ok(), attempt == "current");
    }
    assert!(next().is_none());
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9]);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(7));
    let pos = pass
        .position(&db, &scope)
        .unwrap()
        .require_discovery(reader.cloud_namespace.clone());
    reader.finish_recipient_scan(pos).await.unwrap();
    assert!(pass.position(&db, &scope).unwrap().pending() == Pending::None);

    // A later live hint uses the same queue. Access withdrawn while its
    // response is held must win over even a newer exact body.
    let mgr = reader.live_mgr().await.unwrap();
    reader
        .apply_message_updates(
            reader.message_update_scope().await.unwrap(),
            &[marker(target(), 9)],
            &mgr,
        )
        .await;
    let (result, ()) = tokio::join!(reader.refresh_channel(42, next().unwrap()), async {
        let held = server
            .request(
                rpc::GET_MESSAGES,
                p::GetMessagesRequest {
                    target: target(),
                    message_ids: vec![9],
                },
            )
            .await;
        assert!(pass
            .position(&db, &scope)
            .unwrap()
            .quarantine(&db, &[ROOM.into()], || true)
            .unwrap()
            .is_some());
        held.send(exact(vec![body(9, 99)])).unwrap();
    });
    assert!(result.is_err());
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(db.get_chat(OWNER, 7).unwrap().is_none());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(7));
    server.close(c).await;
}

#[tokio::test]
async fn populated_pins_reject_held_reply_across_reset_and_require_fresh_disclosure() {
    use crate::client::cloud::Mode as SyncMode;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pin-reset");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let target = Some(parse_target_key(DM).unwrap());
    let req = p::GetMessagesRequest {
        target,
        message_ids: vec![8, 9],
    };
    let hints = || {
        vec![p::Update {
            change: Some(Change::MessagePinsChanged(p::MessagePinsChanged {
                target,
                message_ids: req.message_ids.clone(),
                thread_root_id: None,
            })),
        }]
    };
    let pins = |revision, private_id| {
        [8, 9].map(|id| p::Message {
            target,
            personal_pin: Some(id == private_id),
            pinned: id != private_id,
            ..body(id, revision)
        })
    };
    let check = |db: &Storage, expected: &[p::Message]| {
        let snap = db.capture_search_snapshot(OWNER).unwrap();
        for id in [8, 9] {
            let stored = db.search_reference(&snap, DM, id).unwrap();
            assert_eq!(
                stored
                    .as_deref()
                    .map(|bytes| p::Message::decode(bytes).unwrap()),
                expected.iter().find(|m| m.message_id == id).cloned()
            );
        }
        assert_eq!(db.load_journal(OWNER, DM).unwrap(), None);
    };

    let db = open();
    let (client, mut server) = gateway::connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = access_pass(&reader, &db).await;
    let scope = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", hints()).await;
        server
            .request(rpc::GET_MESSAGES, req.clone())
            .await
            .send(exact(pins(1, 8).into()))
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Rescan)));
    check(&db, &pins(1, 8));

    // A second encrypted reader shares the installation and pass. Only the
    // ResetRequired response, not a new pass or a closed socket, fences the read.
    let (other, mut reset) = gateway::connected(db.clone()).await;
    let mut resetting = other.own_dialog_scope(42).await.unwrap();
    resetting.foreground_sync = tokio::sync::watch::channel(SyncMode::Incremental).0;
    assert_eq!(resetting.recipient_deployment().await.unwrap(), scope);
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"next", b"late", hints()).await;
        let held = server.request(rpc::GET_MESSAGES, req.clone()).await;
        check(&db, &pins(1, 8));
        Box::pin(reset.reset(&resetting, &pass)).await;
        check(&db, &[]);
        held.send(exact(pins(99, 8).into())).unwrap();
    });
    assert!(step.is_err());
    check(&db, &[]);
    assert!(pass.position(&db, &scope).unwrap().pending() == Pending::Build);
    reset.close(other).await;
    server.close(client).await;
    drop((resetting, reader, db));

    // Rebuild from an empty dialog scan. Neither the baseline nor a denied
    // exact read may restore the old pin fields.
    let db = open();
    let (client, mut server) = gateway::connected(db.clone()).await;
    let mut reader = client.own_dialog_scope(42).await.unwrap();
    reader.foreground_sync = tokio::sync::watch::channel(SyncMode::Incremental).0;
    let mgr = reader.live_mgr().await.unwrap();
    let mut status = mgr.cloud_status.subscribe();
    check(&db, &[]);
    timeout(PAGE_TIME, async {
        tokio::select! {
            result = Box::pin(reader.cloud_pass(&mgr, OWNER.into(), (0, 0))) => {
                assert!(client.session_state.denied(), "early pass exit: {result:?}");
            }
            _ = async {
                server
                    .dialogs(None)
                    .await
                    .send(Outcome::Payload(vec![]))
                    .unwrap();
                benefits_tests::empty_inventory(&mut server).await;
                server.page(b"reset", b"fresh", hints()).await;
                let held = server.request(rpc::GET_MESSAGES, req.clone()).await;
                check(&db, &[]);
                gateway::deny(held);
                status.wait_for(|s| s.status == Status::Failed).await.unwrap();
            } => {}
        }
    })
    .await
    .unwrap();
    assert!(client.session_state.denied());
    check(&db, &[]);
    server.close(client).await;
    drop((reader, mgr, status, db));

    let db = open();
    let (client, mut server) = gateway::connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass { id: 7, ..pass };
    pass.begin(&db).unwrap();
    let pos = pass.position(&db, &scope).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"reset".as_slice()));
    assert!(pos.pending() == Pending::None);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"reset", b"fresh", hints()).await;
        let held = server.request(rpc::GET_MESSAGES, req.clone()).await;
        check(&db, &[]);
        held.send(exact(pins(2, 9).into())).unwrap();
    });
    assert!(matches!(step, Ok(Step::Rescan)));
    check(&db, &pins(2, 9));
    let pos = pass.position(&db, &scope).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"fresh".as_slice()));
    assert!(pos.pending() == Pending::Refresh);
    assert_eq!(pos.targets(&db).unwrap(), [DM]);
    server.close(client).await;
}

#[tokio::test]
async fn populated_pin_and_marker_denial_reopen_at_original_token() {
    for (key, pin) in [(ROOM, false), (ROOM, true), (DM, false), (DM, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("denial");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let (c, mut server) = gateway::connected(db.clone()).await;
        let reader = c.own_dialog_scope(42).await.unwrap();
        let pass = access_pass(&reader, &db).await;
        let scope = reader.recipient_deployment().await.unwrap();
        if key == ROOM {
            let room = crate::cache_projector::encode_chat_row(&p::Chat {
                chat_id: 7,
                chat_type: p::ChatType::Group as i32,
                owner_id: 42,
                title: "group".into(),
                ..Default::default()
            })
            .unwrap();
            db.upsert_chat(OWNER, &room).unwrap();
        }
        let target = Some(parse_target_key(key).unwrap());
        let old = p::Message {
            target,
            ..body(8, 1)
        };
        let ops = crate::cache_projector::project_message_to_ops(key, &old).unwrap();
        let fence = db.capture_message_scope(OWNER, key).unwrap();
        db.hydrate_messages_fenced(OWNER, key, &ops, &fence)
            .unwrap();
        let hint = if pin {
            p::Update {
                change: Some(Change::MessagePinsChanged(p::MessagePinsChanged {
                    target,
                    message_ids: vec![8],
                    ..Default::default()
                })),
            }
        } else {
            marker(target, 8)
        };
        let req = p::GetMessagesRequest {
            target,
            message_ids: vec![8],
        };
        let (result, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", vec![hint.clone()]).await;
            gateway::deny(server.request(rpc::GET_MESSAGES, req.clone()).await);
        });
        assert!(result.is_err() && c.session_state.denied());
        server.close(c).await;
        drop((db, reader));

        let db = open();
        let (c, mut server) = gateway::connected(db.clone()).await;
        let reader = c.own_dialog_scope(42).await.unwrap();
        let pass = Pass { id: 6, ..pass };
        pass.begin(&db).unwrap();
        let stored = || {
            p::Message::decode(&*db.get_messages(OWNER, key, 1, None).unwrap()[0].proto).unwrap()
        };
        assert_eq!(stored(), old);
        assert_eq!(
            pass.position(&db, &scope).unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
        let fresh = p::Message {
            target,
            pinned: pin,
            ..body(8, 2)
        };
        let (result, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", vec![hint]).await;
            server
                .request(rpc::GET_MESSAGES, req)
                .await
                .send(exact(vec![fresh.clone()]))
                .unwrap();
        });
        assert!(matches!(result, Ok(Step::Rescan)));
        assert_eq!(stored(), fresh);
        assert_eq!(
            pass.position(&db, &scope).unwrap().targets(&db).unwrap(),
            [key]
        );
        server.close(c).await;
    }
}
