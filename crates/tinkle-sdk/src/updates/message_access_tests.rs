use super::super::own_dialog_tests as gateway;
use super::*;
use syntra_core::{proto::rpc_result::Outcome, proto::RpcError, ErrorCode};

#[path = "message_access_tests/selectors.rs"]
mod selectors;

fn refusal(code: ErrorCode) -> Outcome {
    Outcome::Error(RpcError {
        code: code as i32,
        message: "unavailable".into(),
    })
}

fn terminal() -> p::GetHistoryResponse {
    p::GetHistoryResponse {
        more_available: Some(false),
        ..Default::default()
    }
}

fn head_request() -> p::GetHistoryRequest {
    p::GetHistoryRequest {
        target: target(),
        limit: 1,
        ..Default::default()
    }
}

fn hidden_batch() -> p::UpdateBatch {
    let changes = [
        Change::UnreadMentionsChanged(p::UnreadMentionsChanged {
            target: target(),
            thread_root_id: None,
        }),
        Change::ConversationAccessChanged(access()),
        Change::UnreadReactionsChanged(p::UnreadReactionsChanged {
            target: target(),
            thread_root_id: None,
        }),
        Change::MessageChanged(p::MessageChanged {
            target: target(),
            message_id: 8,
            body_revision: 3,
            change_kind: p::TargetChangeKind::Deleted as i32,
            ..Default::default()
        }),
        Change::ReconciliationRequired(Default::default()),
    ];
    p::UpdateBatch {
        updates: changes
            .into_iter()
            .map(|change| p::Update {
                change: Some(change),
            })
            .collect(),
        next_state: Some(p::UpdateState {
            checkpoint: b"next".as_slice().into(),
        }),
    }
}

// The reopened supervisor must satisfy the broad demand through its real readers.
fn recovery_reply(request: syntra_core::proto::RpcRequest) -> Vec<u8> {
    use tinkle_sdk_schema::methods::{
        connectionservice, contactsservice, helpservice, usersservice,
    };
    let bytes = request.payload.as_slice();
    if let Some(reply) = super::super::empty_foreground_reply(&request.method, bytes) {
        return reply;
    }
    match request.method.as_str() {
        LIST_UPDATES => {
            let after = p::ListUpdatesRequest::decode(bytes)
                .unwrap()
                .after_checkpoint;
            use p::list_updates_response::Result::{CaughtUp, Complete};
            let result = match after.as_ref() {
                b"cut" => Complete(hidden_batch()),
                b"next" => CaughtUp(p::UpdateState { checkpoint: after }),
                _ => panic!("unexpected position"),
            };
            p::ListUpdatesResponse {
                result: Some(result),
            }
            .encode_to_vec()
        }
        rpc::GET_HISTORY => {
            assert_eq!(bytes, head_request().encode_to_vec());
            terminal().encode_to_vec()
        }
        rpc::GET_DIALOGS
        | contactsservice::GET_CONTACTS
        | contactsservice::GET_BLOCKED
        | contactsservice::GET_SAVED => vec![],
        tinkle_sdk_schema::methods::boostsservice::GET_BOOST_CONFIGURATION => {
            p::GetBoostConfigurationResponse {
                extra_shared_pins: 2,
            }
            .encode_to_vec()
        }
        helpservice::GET_CONFIG => p::GetConfigResponse {
            expires: 300,
            ..Default::default()
        }
        .encode_to_vec(),
        helpservice::GET_APP_CONFIG => p::GetAppConfigResponse {
            hash: 1,
            config: Some(Default::default()),
        }
        .encode_to_vec(),
        accountservice::GET_SESSIONS => p::GetSessionsResponse {
            sessions: vec![p::Session {
                id: "12345678-1234-4234-8234-123456789abc".into(),
                current: true,
                active_date: 1,
                ..Default::default()
            }],
        }
        .encode_to_vec(),
        usersservice::GET_USER_COMPLETE => p::GetUserCompleteResponse {
            id: 42,
            name: Some("Owner".into()),
            phone_number: Some("+12025550148".into()),
            ..Default::default()
        }
        .encode_to_vec(),
        accountservice::GET_PRIVACY => p::GetPrivacyResponse {
            setting: Some(p::PrivacySetting {
                kind: p::GetPrivacyRequest::decode(bytes).unwrap().kind,
                allow_value: crate::PrivacyAudience::Contacts as i32,
                rules: vec![],
            }),
        }
        .encode_to_vec(),
        accountservice::GET_NOTIFICATION_SETTINGS => p::GetNotificationSettingsResponse {
            settings: vec![p::NotificationSetting {
                scope: 1,
                preview: Some(true),
                ..Default::default()
            }],
        }
        .encode_to_vec(),
        accountservice::GET_CONTENT_SETTINGS => p::GetContentSettingsResponse {
            settings: Some(Default::default()),
        }
        .encode_to_vec(),
        accountservice::GET_PROFILE_PHOTOS => p::GetProfilePhotosResponse {
            gallery_revision: Some(1),
            selected_photo_id: Some(0),
            photos: vec![],
        }
        .encode_to_vec(),
        connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
            sequence: p::KeepAliveRequest::decode(bytes).unwrap().sequence,
        }
        .encode_to_vec(),
        other => panic!("unexpected repair: {other}"),
    }
}

async fn recovery_client(db: Arc<Storage>) -> (Client, syntra_net::tcp::HostHandle) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db,
    );
    c.set_principal_user_id(42).await;
    let (store, status) = crate::enrollment::review_tests::fixture_store(&c, 4102444800).await;
    c.bind_enrollment_store(store.clone()).await.unwrap();
    c.retirement
        .bind(support::trust(), &status, store, false, false);
    c.arm_retirement_schedule().await;
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let server = async {
        support::accept_with_security(listener.accept().await.unwrap().0, security, |r, _| async {
            Frame {
                body: Some(frame::Body::Result(RpcResult {
                    outcome: Some(Outcome::Payload(recovery_reply(r))),
                })),
                ..Default::default()
            }
        })
        .await
        .unwrap()
    };
    let (result, host) = tokio::join!(c.connect(), server);
    result.unwrap();
    let startup = c.subscribe_session_state().await.unwrap();
    crate::session_review_tests::review(&startup).await;
    startup.stop();
    (c, host)
}

#[tokio::test]
async fn terminal_hidden_page_retires_unread_and_exact_work_before_broad_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, host) = recovery_client(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = access_pass(&reader, &db).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    for (principal, scope) in [
        (OWNER, deployment.as_str()),
        ("user:43", deployment.as_str()),
        (OWNER, "other"),
    ] {
        sql.execute(
            "INSERT INTO unread_work(principal,deployment,target,root,kind) VALUES(?,?,?,9,'markers')",
            (principal, scope, ROOM),
        )
        .unwrap();
    }
    let work = || -> (i64, i64, i64, i64) {
        sql.query_row(
            "SELECT (SELECT count(*) FROM unread_work WHERE principal=?1 AND deployment=?2),
                    (SELECT count(*) FROM unread_work WHERE principal<>?1 OR deployment<>?2),
                    (SELECT count(*) FROM channel_reads_v1), (SELECT count(*) FROM channel_scans_v1)",
            (OWNER, &deployment),
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap()
    };
    gateway::fail_checkpoint(&sql);
    assert!(matches!(
        reader.update_step(&pass, true).await,
        Err(TinkleError::CursorStore(_))
    ));
    assert_eq!(work(), (1, 2, 0, 0));
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert_eq!(
        pass.position(&db, &deployment).unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    assert!(matches!(
        reader.update_step(&pass, true).await,
        Ok(Step::Rescan)
    ));
    let pos = pass.position(&db, &deployment).unwrap();
    assert!(pos.demand().actions && pos.demand().config && pos.demand().sessions);
    assert!(pos.targets(&db).unwrap().is_empty());
    assert_eq!(work(), (0, 2, 0, 0));
    c.stop().await;
    host.close().await;
    drop((reader, c, db));

    let db = open();
    let (c, host) = recovery_client(db.clone()).await;
    c.start_committed_sync().await.unwrap();
    timeout(Duration::from_secs(16), async {
        while c.cloud_sync_status().await != Status::CaughtUp {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let done = "SELECT checkpoint=? AND pending=0 AND actions=0 AND config=0 AND sessions=0
                FROM recipient_updates_v1 WHERE principal=? AND deployment=?";
    assert!(sql
        .query_row(done, (b"next".as_slice(), OWNER, &deployment), |r| r
            .get::<_, bool>(0))
        .unwrap());
    assert_eq!(work(), (0, 2, 0, 0));
    assert!(db.save_journal(OWNER, ROOM, 1).is_err());
    assert!(db.stream_state("user:43", ROOM).unwrap().valid);
    c.stop().await;
    host.close().await;
}

fn access_page() -> Vec<p::Update> {
    [
        Change::ConversationAccessChanged(access()),
        Change::HistoryChanged(p::HistoryChanged { target: target() }),
        Change::MessageAdded(p::MessageAdded {
            message: Some(body(8, 99)),
        }),
        Change::MessagesRemoved(removal(5)),
        Change::ConversationAccessChanged(access()),
    ]
    .into_iter()
    .map(|change| p::Update {
        change: Some(change),
    })
    .collect()
}

async fn access_pass(reader: &Client, db: &Storage) -> Pass {
    let pass = Pass {
        id: 5,
        principal: OWNER.into(),
        incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
    };
    pass.begin(db).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(db, change, || true)
            .unwrap();
    }
    pass
}

async fn answer(server: &mut gateway::Gateway, result: Outcome) {
    server.page(b"cut", b"next", access_page()).await;
    server
        .request(rpc::GET_HISTORY, head_request())
        .await
        .send(result)
        .unwrap();
}

#[tokio::test]
async fn history_denial_prevents_settlement_until_authorized_restart() {
    for (refused, code) in [
        (rpc::LIST_MESSAGE_CHANGES, ErrorCode::NotFound),
        (rpc::GET_HISTORY, ErrorCode::NotFound),
        (rpc::LIST_MESSAGE_CHANGES, ErrorCode::PermissionDenied),
        (rpc::GET_HISTORY, ErrorCode::PermissionDenied),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let (c, mut server) = gateway::connected(db.clone()).await;
        let reader = c.own_dialog_scope(42).await.unwrap();
        let pass = access_pass(&reader, &db).await;
        let scope = reader.recipient_deployment().await.unwrap();
        let hint = p::Update {
            change: Some(Change::HistoryChanged(p::HistoryChanged {
                target: target(),
            })),
        };
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", vec![hint.clone(), hint])
        );
        assert!(matches!(step, Ok(Step::Rescan)));
        {
            history_lanes(
                &reader,
                &mut server,
                &pass,
                &db,
                &scope,
                Some((refused, code)),
            )
            .await;
            if code == ErrorCode::NotFound {
                assert!(pass.progress(&db).unwrap() == Progress::Failed);
            } else {
                assert!(c.session_state.denied());
            }
            let pos = pass.position(&db, &scope).unwrap();
            assert_eq!(pos.targets(&db).unwrap(), [ROOM]);
            assert!(reader.finish_recipient_scan(pos).await.is_err());
            // A history write can initialize the lane at zero. Only the
            // authorized journal response is allowed to advance it.
            assert_eq!(
                db.load_journal(OWNER, ROOM).unwrap().unwrap_or_default(),
                if refused == rpc::LIST_MESSAGE_CHANGES {
                    0
                } else {
                    7
                }
            );
        }
        server.close(c).await;
        drop((reader, db));

        let db = open();
        let (c, mut server) = gateway::connected(db.clone()).await;
        let reader = c.own_dialog_scope(42).await.unwrap();
        let pass = Pass { id: 6, ..pass };
        pass.begin(&db).unwrap();
        history_lanes(&reader, &mut server, &pass, &db, &scope, None).await;
        assert!(matches!(
            reader.update_step(&pass, true).await,
            Ok(Step::Done)
        ));
        let pos = pass.position(&db, &scope).unwrap();
        assert!(pos.pending() == Pending::None);
        assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
        assert!(pos.targets(&db).unwrap().is_empty());
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(7));
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [8]);
        server.close(c).await;
    }
}

async fn history_lanes(
    reader: &Client,
    server: &mut gateway::Gateway,
    pass: &Pass,
    db: &Storage,
    scope: &str,
    refused: Option<(&str, ErrorCode)>,
) {
    let mgr = reader.live_mgr().await.unwrap();
    let pos = pass.position(db, scope).unwrap();
    let rebuilding = pos.pending() == Pending::Build;
    if rebuilding {
        pass.discover(db, &[ROOM.into()], 0).unwrap();
    } else {
        assert!(pos.pending() == Pending::Refresh);
        assert!(pos.admit_targets(db, "").unwrap().is_none());
    }
    let mut methods = HashSet::from([rpc::LIST_MESSAGE_CHANGES, rpc::GET_HISTORY]);
    for _ in 0..2 {
        let before = db.load_journal(OWNER, ROOM).unwrap();
        let (turn, retired) = tokio::join!(reader.message_turn(&mgr, pass, scope, 0), async {
            let (r, reply) = server.next().await;
            let method = r.method.as_str();
            assert!(methods.remove(method));
            let payload = if method == rpc::LIST_MESSAGE_CHANGES {
                let req = p::ListMessageChangesRequest::decode(&*r.payload).unwrap();
                assert_eq!(req.target, target());
                assert_eq!(
                    req.after_accept_seq,
                    db.load_journal(OWNER, ROOM).unwrap().unwrap_or_default()
                );
                p::ListMessageChangesResponse {
                    last_accept_seq: 7,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            } else {
                let req = p::GetHistoryRequest::decode(&*r.payload).unwrap();
                assert_eq!(
                    (req.target, req.offset_id, req.limit),
                    (target(), None, 100)
                );
                p::GetHistoryResponse {
                    count: 1,
                    messages: vec![body(8, 2)],
                    chats: vec![p::Chat {
                        chat_id: 7,
                        chat_type: p::ChatType::Group as i32,
                        title: "current".into(),
                        owner_id: 42,
                        ..Default::default()
                    }],
                    ..terminal()
                }
                .encode_to_vec()
            };
            let held = pass.position(db, scope).unwrap();
            assert_eq!(
                held.checkpoint(),
                (!rebuilding).then_some(b"next".as_slice())
            );
            assert!(held.commit(db, Transition::Scanned, || true).is_err());
            if let Some((_, code)) = refused.filter(|&(lane, _)| lane == method) {
                reply.send(refusal(code)).unwrap();
                code == ErrorCode::PermissionDenied
            } else {
                reply.send(Outcome::Payload(payload)).unwrap();
                false
            }
        });
        if refused.is_some_and(|(method, _)| method == rpc::LIST_MESSAGE_CHANGES)
            && !methods.contains(rpc::LIST_MESSAGE_CHANGES)
            && methods.contains(rpc::GET_HISTORY)
        {
            assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), before);
        }
        if retired {
            break;
        }
        assert!(turn.unwrap());
    }
}

fn selector_page() -> Vec<p::Update> {
    let peer = Some(parse_target_key("target:user:3").unwrap());
    let pins = |target, message_ids| {
        Change::MessagePinsChanged(p::MessagePinsChanged {
            target,
            thread_root_id: None,
            message_ids,
        })
    };
    let marker = |target, message_id| {
        Change::MessageChanged(p::MessageChanged {
            target,
            message_id,
            body_revision: 500,
            change_kind: p::TargetChangeKind::Deleted as i32,
            ..Default::default()
        })
    };
    [
        pins(peer, vec![8]),
        marker(target(), 9),
        pins(target(), vec![8]),
        pins(peer, vec![]),
        marker(peer, 9),
        marker(peer, 8),
        marker(target(), 9),
    ]
    .into_iter()
    .map(|change| p::Update {
        change: Some(change),
    })
    .collect()
}

#[tokio::test]
async fn pin_denial_and_marker_reply_held_across_reset_cannot_advance_or_repopulate() {
    let peer = Some(parse_target_key("target:user:3").unwrap());
    for denied in [true, false] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (c, mut server) = gateway::connected(db.clone()).await;
        let reader = c.own_dialog_scope(42).await.unwrap();
        let pass = access_pass(&reader, &db).await;
        let scope = reader.recipient_deployment().await.unwrap();
        let change = if denied {
            Change::MessagePinsChanged(p::MessagePinsChanged {
                target: peer,
                message_ids: vec![8],
                ..Default::default()
            })
        } else {
            Change::MessageChanged(p::MessageChanged {
                target: peer,
                message_id: 8,
                change_kind: p::TargetChangeKind::Edited as i32,
                body_revision: 1,
                body_invalidated: true,
                ..Default::default()
            })
        };
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(
                    b"cut",
                    b"next",
                    vec![p::Update {
                        change: Some(change),
                    }],
                )
                .await;
            let held = server
                .request(
                    rpc::GET_MESSAGES,
                    p::GetMessagesRequest {
                        target: peer,
                        message_ids: vec![8],
                    },
                )
                .await;
            let pos = pass.position(&db, &scope).unwrap();
            assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
            if denied {
                gateway::deny(held);
            } else {
                pos.commit(&db, Transition::Reset(b"replacement"), || true)
                    .unwrap();
                held.send(Outcome::Payload(
                    p::GetMessagesResponse {
                        messages: vec![p::Message {
                            target: peer,
                            ..body(8, 2)
                        }],
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            }
        });
        assert!(step.is_err());
        let pos = pass.position(&db, &scope).unwrap();
        assert_eq!(pos.checkpoint(), denied.then_some(b"cut".as_slice()));
        assert!(pos.targets(&db).unwrap().is_empty());
        assert!(db
            .cached_message_ids(OWNER, "target:user:3")
            .unwrap()
            .is_empty());
        server.close(c).await;
    }
}

#[tokio::test]
async fn mixed_pins_and_markers_revalidate_each_scope_and_withhold_only_missing_ids() {
    const DM: &str = "target:user:3";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pins");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, mut server) = gateway::connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = access_pass(&reader, &db).await;
    let scope = reader.recipient_deployment().await.unwrap();
    db.upsert_chat(
        OWNER,
        &tinkle_sdk_storage::ChatRow {
            chat_id: 7,
            proto: p::Chat {
                chat_id: 7,
                chat_type: p::ChatType::Group as i32,
                ..Default::default()
            }
            .encode_to_vec(),
        },
    )
    .unwrap();
    let message = |key: &str, id, revision| p::Message {
        target: Some(parse_target_key(key).unwrap()),
        pinned: key == ROOM,
        personal_pin: Some(key == DM),
        ..body(id, revision)
    };
    let request = |key: &str| p::GetMessagesRequest {
        target: Some(parse_target_key(key).unwrap()),
        message_ids: vec![8, 9],
    };
    let response = |messages| {
        Outcome::Payload(
            p::GetMessagesResponse {
                messages,
                ..Default::default()
            }
            .encode_to_vec(),
        )
    };
    let original = [ROOM, DM]
        .into_iter()
        .flat_map(|key| {
            [8, 9].map(|id| p::Update {
                change: Some(Change::MessageAdded(p::MessageAdded {
                    message: Some(message(key, id, 1)),
                })),
            })
        })
        .collect::<Vec<_>>();
    let mgr = reader.live_mgr().await.unwrap();
    reader
        .apply_message_updates(
            reader.message_update_scope().await.unwrap(),
            &original,
            &mgr,
        )
        .await;
    for key in [ROOM, DM] {
        assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [8, 9]);
    }
    let held = db.capture_message_scope(OWNER, DM).unwrap();
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let before = observer.next().await.unwrap().unwrap();
    for bad in [
        refusal(ErrorCode::NotFound),
        response(vec![message(ROOM, 8, 2)]),
        response(vec![message(DM, 7, 2)]),
        response(vec![message(DM, 8, 2), message(DM, 8, 2)]),
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", selector_page()).await;
            server
                .request(rpc::GET_MESSAGES, request(ROOM))
                .await
                .send(response(vec![message(ROOM, 9, 2), message(ROOM, 8, 2)]))
                .unwrap();
            server
                .request(rpc::GET_MESSAGES, request(DM))
                .await
                .send(bad)
                .unwrap();
        });
        assert!(step.is_err());
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
        assert_eq!(
            db.chat_revision(OWNER, pass.incarnation, None).unwrap(),
            Some(before.revision)
        );
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", selector_page()).await;
        server
            .request(rpc::GET_MESSAGES, request(ROOM))
            .await
            .send(response(vec![message(ROOM, 9, 2)]))
            .unwrap();
        let reply = server.request(rpc::GET_MESSAGES, request(DM)).await;
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9]);
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
        reply.send(response(vec![message(DM, 8, 2)])).unwrap();
    });
    assert!(matches!(step, Ok(Step::Rescan)));
    let observed = timeout(PAGE_TIME, observer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(observed.revision > before.revision);
    let stale = crate::cache_projector::project_message_to_ops(DM, &message(DM, 9, 700)).unwrap();
    assert!(db.history_hydration(OWNER, DM, &stale, &held).is_err());
    server.close(c).await;
    drop((reader, db, observer, mgr));
    let db = open();
    let (c, mut server) = gateway::connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = Pass { id: 6, ..pass };
    pass.begin(&db).unwrap();
    let pos = pass.position(&db, &scope).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    assert_eq!(pos.targets(&db).unwrap(), [ROOM, DM]);
    assert!(pos.admit_targets(&db, "").unwrap().is_none());
    for (key, id) in [(ROOM, 9), (DM, 8)] {
        let rows = db.get_messages(OWNER, key, 10, None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            p::Message::decode(&*rows[0].proto).unwrap(),
            message(key, id, 2)
        );
        assert_eq!(db.load_journal(OWNER, key).unwrap(), None);
    }
    selectors::settle_mixed(&reader, &mut server, &pass, &db, &scope).await;
    server.close(c).await;
}

#[tokio::test]
async fn hidden_history_commits_only_conclusive_reads_and_rolls_back_with_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, mut server) = gateway::connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = access_pass(&reader, &db).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let photo = p::Message {
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: 71,
                ..Default::default()
            })),
        }),
        ..body(7, 4)
    };
    let ops = crate::cache_projector::project_message_to_ops(ROOM, &photo).unwrap();
    let held = db.capture_message_scope(OWNER, ROOM).unwrap();
    db.apply_journal_page_with_scope(OWNER, ROOM, &ops, 31, &held)
        .unwrap();
    assert_eq!(db.file_refcount(OWNER, "", 71).unwrap(), 1);
    let mut blocked = access_page();
    // Keep the independent withdrawal distinct from the next page's atomic removal.
    blocked.retain(|u| !matches!(u.change, Some(Change::MessagesRemoved(_))));
    blocked.insert(
        0,
        p::Update {
            change: Some(Change::WorkforceUserInfoChanged(
                p::WorkforceUserInfoChanged { user_id: 77 },
            )),
        },
    );
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"cut", b"next", blocked)
    );
    assert!(step.is_err());
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert_eq!(db.file_refcount(OWNER, "", 71).unwrap(), 0);
    assert!(db.history_hydration(OWNER, ROOM, &ops, &held).is_err());
    let mut conflicting = p::GetHistoryResponse {
        more_available: Some(true),
        ..Default::default()
    }
    .encode_to_vec();
    conflicting.extend(terminal().encode_to_vec());
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        answer(&mut server, Outcome::Payload(conflicting))
    );
    assert!(step.is_err());
    for response in [
        p::GetHistoryResponse::default(),
        p::GetHistoryResponse {
            more_available: Some(true),
            ..Default::default()
        },
        p::GetHistoryResponse {
            count: 1,
            ..terminal()
        },
        p::GetHistoryResponse {
            offset_id_offset: Some(7),
            ..terminal()
        },
        p::GetHistoryResponse {
            messages: vec![body(7, 3)],
            ..terminal()
        },
        p::GetHistoryResponse {
            messages: vec![body(5, 12)],
            ..terminal()
        },
    ] {
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            answer(&mut server, Outcome::Payload(response.encode_to_vec()))
        );
        assert!(step.is_err());
        assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    }
    let sql = rusqlite::Connection::open(&path).unwrap();
    let removals = || {
        sql.query_row("SELECT count(*) FROM message_tombstones", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    gateway::fail_checkpoint(&sql);
    pass.discover(&db, &[ROOM.into()], 0).unwrap();
    let empty = || Outcome::Payload(terminal().encode_to_vec());
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        answer(&mut server, empty())
    );
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert!(pass.next(&db, 0).unwrap().is_some());
    assert_eq!(removals(), 0);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        answer(&mut server, empty())
    );
    assert!(matches!(step, Ok(Step::Rescan)));
    assert!(pass.next(&db, 0).unwrap().is_none());
    assert_eq!(removals(), 1);
    server.close(c).await;
    drop((sql, reader, db));
    let db = open();
    let position = pass.position(&db, &deployment).unwrap();
    assert_eq!(position.checkpoint(), Some(&b"next"[..]));
    assert!(position.targets(&db).unwrap().is_empty());
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.save_journal(OWNER, ROOM, 32).is_err());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(31));
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(db.list_message_files(OWNER, ROOM, 7).unwrap().is_empty());
    position.commit(&db, Transition::Scanned, || true).unwrap();
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
}

#[tokio::test]
async fn only_target_not_found_can_finish_a_refused_history_read() {
    for code in [
        ErrorCode::NotFound,
        ErrorCode::Unauthenticated,
        ErrorCode::PermissionDenied,
        ErrorCode::Unavailable,
    ] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (c, mut server) = gateway::connected(db.clone()).await;
        let reader = c.own_dialog_scope(42).await.unwrap();
        let pass = access_pass(&reader, &db).await;
        let scope = reader.recipient_deployment().await.unwrap();
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            answer(&mut server, refusal(code))
        );
        let pos = pass.position(&db, &scope).unwrap();
        if code == ErrorCode::NotFound {
            assert!(matches!(step, Ok(Step::Rescan)));
            assert_eq!(pos.checkpoint(), Some(&b"next"[..]));
            assert!(pos.targets(&db).unwrap().is_empty());
        } else {
            assert!(step.is_err());
            assert_eq!(pos.checkpoint(), Some(&b"cut"[..]));
        }
        assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        server.close(c).await;
    }
}

#[tokio::test]
async fn hidden_repair_rejects_held_head_then_retires_only_the_current_claim() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, mut server) = gateway::connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = access_pass(&reader, &db).await;
    let mgr = reader.live_mgr().await.unwrap();
    let scope = reader.recipient_deployment().await.unwrap();
    let withdraw = || {
        db.capture_dialog_scope(OWNER)
            .unwrap()
            .persist_delivery(&db, &scope, &[], &[], &[ROOM.into()], || true)
            .unwrap();
        pass.claim_message_repairs(&db, &scope, "").unwrap();
    };
    withdraw();
    let (turn, ()) = tokio::join!(reader.message_turn(&mgr, &pass, &scope, 0), async {
        let held = server.request(rpc::GET_HISTORY, head_request()).await;
        withdraw();
        let head = p::GetHistoryResponse {
            messages: vec![body(8, 10)],
            ..terminal()
        };
        held.send(Outcome::Payload(head.encode_to_vec())).unwrap();
    });
    assert!(turn.is_err());
    assert!(db.message_repairs_pending(OWNER, &scope).unwrap());
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    let (turn, ()) = tokio::join!(reader.message_turn(&mgr, &pass, &scope, 0), async {
        let held = server.request(rpc::GET_HISTORY, head_request()).await;
        db.capture_dialog_scope(OWNER)
            .unwrap()
            .commit_message_updates(&db, &scope, &[], &[ROOM.into()], || true)
            .unwrap();
        pass.claim_message_repairs(&db, &scope, "").unwrap();
        held.send(Outcome::Payload(terminal().encode_to_vec()))
            .unwrap();
    });
    assert!(turn.is_err());
    let proof = pass
        .message_access_read(&db, &scope, ROOM)
        .unwrap()
        .unwrap();
    assert!(pass
        .finish_hidden_access(&db, &scope, &proof, || false)
        .is_err());
    assert!(db.message_repairs_pending(OWNER, &scope).unwrap());
    assert!(pass.next(&db, 0).unwrap().is_some());
    for result in [
        Outcome::Payload(terminal().encode_to_vec()),
        refusal(ErrorCode::NotFound),
    ] {
        withdraw();
        let (turn, ()) = tokio::join!(reader.message_turn(&mgr, &pass, &scope, 0), async {
            server
                .request(rpc::GET_HISTORY, head_request())
                .await
                .send(result)
                .unwrap();
        });
        assert!(turn.unwrap());
        assert!(!db.message_repairs_pending(OWNER, &scope).unwrap());
        assert!(pass.next(&db, i64::MAX).unwrap().is_none());
        assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(&b"cut"[..])
        );
    }
    server.close(c).await;
}

fn seed(db: &Storage, id: i64) {
    let scope = db.capture_message_scope(OWNER, ROOM).unwrap();
    let ops = crate::cache_projector::project_message_to_ops(ROOM, &body(id, 1)).unwrap();
    db.hydrate_messages_fenced(OWNER, ROOM, &ops, &scope)
        .unwrap();
}

async fn edit(c: &Client) {
    c.messages()
        .edit_message(p::EditMessageRequest {
            target: target(),
            message_id: 8,
            message: Some("updated".into()),
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn send_notification(host: &syntra_net::tcp::HostHandle, name: &str, value: impl Message) {
    host.host
        .notify(
            prost_types::Any {
                type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
                value: value.encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
}

async fn notify(c: &Client, host: &syntra_net::tcp::HostHandle, name: &str, value: impl Message) {
    let mgr = c.live_mgr().await.unwrap();
    let before = mgr.cloud_hints.load(Ordering::SeqCst);
    send_notification(host, name, value).await;
    timeout(PAGE_TIME, async {
        while mgr.cloud_hints.load(Ordering::SeqCst) == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn access() -> p::ConversationAccessChanged {
    p::ConversationAccessChanged { target: target() }
}

#[tokio::test]
async fn dm_sender_is_checked_for_reply_and_live_disclosures() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let key = "target:user:7";
    let dm = |id, from_id| p::Message {
        target: Some(parse_target_key(key).unwrap()),
        from_id,
        ..body(id, 1)
    };
    let entries = [dm(1, 8), dm(2, 42)]
        .into_iter()
        .map(|message| p::Update {
            change: Some(Change::MessageEdited(p::MessageEdited {
                message: Some(message),
            })),
        })
        .collect();
    let (c, host, _) = fixture(db.clone(), entries, Arc::default()).await;
    edit(&c).await;
    assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [2]);
    // The valid notification is a barrier for the preceding rejected one.
    let add = |message| p::MessageAdded {
        message: Some(message),
    };
    send_notification(&host, "MessageAdded", add(dm(3, 8))).await;
    notify(&c, &host, "MessageAdded", add(dm(4, 7))).await;
    assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [2, 4]);
    c.close().await;
    host.close().await;
}

fn removal(id: i64) -> p::MessagesRemoved {
    p::MessagesRemoved {
        target: target(),
        removals: vec![p::MessageRemoval {
            message_id: id,
            scope: 1,
            message_revision: None,
        }],
    }
}

#[tokio::test]
async fn busy_cache_allows_handshake_but_queued_bodies_only_request_repair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    seed(&db, 5);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db.clone(),
    );
    c.set_principal_user_id(42).await;
    let pass = Pass {
        principal: OWNER.into(),
        incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
        id: 1,
    };
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    let store = db.clone();
    let writer = tokio::task::spawn_blocking(move || pass.begin(&store));
    timeout(Duration::from_secs(2), async {
        while db.try_capture_live_message_scope(OWNER).unwrap().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let connect = c.connect();
    tokio::pin!(connect);
    let host = timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = &mut connect => panic!("installed before cache binding: {result:?}"),
            host = crate::session_review_tests::accept_returning(&listener) => host,
        }
    })
    .await
    .unwrap();
    host.host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.MessageAdded".into(),
                value: p::MessageAdded {
                    message: Some(body(7, 99)),
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    sql.execute_batch("ROLLBACK").unwrap();
    writer.await.unwrap().unwrap();
    timeout(PAGE_TIME, connect).await.unwrap().unwrap();
    let deployment = c.recipient_deployment().await.unwrap();
    let mgr = c.live_mgr().await.unwrap();
    timeout(PAGE_TIME, async {
        while mgr.cloud_hints.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [5]);
    notify(&c, &host, "MessagesRemoved", removal(5)).await;
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    notify(&c, &host, "ConversationAccessChanged", access()).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_access_alone_purges_and_old_socket_cannot_supply_restored_bodies() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, 7);
    db.save_journal(OWNER, ROOM, 31).unwrap();
    let (c, host, reads) = connected(db.clone()).await;
    notify(&c, &host, "ConversationAccessChanged", access()).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(31));
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while !db.stream_state(OWNER, ROOM).unwrap().valid {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().contains(&8));
    let add = p::MessageAdded {
        message: Some(body(7, 99)),
    };
    notify(&c, &host, "MessageAdded", add).await;
    assert!(!db.cached_message_ids(OWNER, ROOM).unwrap().contains(&7));
    let edit = p::MessageEdited {
        message: Some(body(7, 100)),
    };
    notify(&c, &host, "MessageEdited", edit).await;
    assert!(!db.cached_message_ids(OWNER, ROOM).unwrap().contains(&7));
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_access_alone_is_target_scoped_and_fences_inflight_reads() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, 7);
    let held = db.capture_message_scope(OWNER, ROOM).unwrap();
    let reply = vec![p::Update {
        change: Some(Change::ConversationAccessChanged(access())),
    }];
    let (c, host, reads) = fixture(db.clone(), reply, Arc::default()).await;
    edit(&c).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(db.stream_state("user:43", ROOM).unwrap().valid);
    let ops = crate::cache_projector::project_message_to_ops(ROOM, &body(7, 2)).unwrap();
    assert!(db
        .hydrate_messages_fenced(OWNER, ROOM, &ops, &held)
        .is_err());
    assert!(db.save_journal(OWNER, ROOM, 70).is_err());
    let mut other = body(4, 1);
    let room = "target:room:8";
    other.target = Some(parse_target_key(room).unwrap());
    notify(
        &c,
        &host,
        "MessageAdded",
        p::MessageAdded {
            message: Some(other),
        },
    )
    .await;
    assert_eq!(db.cached_message_ids(OWNER, room).unwrap(), [4]);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_typed_reply_cannot_suppress_access_or_terminal_removal() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, 7);
    let mut entries = vec![mixed()[0].clone(); 101];
    entries.push(p::Update {
        change: Some(Change::ConversationAccessChanged(access())),
    });
    entries.push(p::Update {
        change: Some(Change::MessagesRemoved(removal(5))),
    });
    let edits = Arc::new(AtomicUsize::new(0));
    let (c, host, _) = fixture(db.clone(), entries, edits.clone()).await;
    edit(&c).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while !db.cached_message_ids(OWNER, ROOM).unwrap().contains(&6) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!db.cached_message_ids(OWNER, ROOM).unwrap().contains(&5));
    assert_eq!(edits.load(Ordering::SeqCst), 1);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_deletion_during_rebuild_survives_revalidation() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, _) = connected(db.clone()).await;
    db.mark_rebuild(OWNER, ROOM).unwrap();
    notify(&c, &host, "MessagesRemoved", removal(7)).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    db.save_journal(OWNER, ROOM, 4).unwrap();
    seed(&db, 7);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_body_write_preserves_removals_and_repair_on_reopen_without_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    seed(&db, 5);
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("CREATE TRIGGER reject_body BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'reject'); END;").unwrap();
    let edits = Arc::new(AtomicUsize::new(0));
    let (c, host, _) = fixture(db.clone(), mixed(), edits.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    edit(&c).await;
    c.close().await;
    host.close().await;
    sql.execute_batch("DROP TRIGGER reject_body").unwrap();
    drop((c, db, sql));
    let db = open();
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    let (c, host, _) = fixture(db.clone(), mixed(), edits.clone()).await;
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [8]);
    assert_eq!(edits.load(Ordering::SeqCst), 1);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_primary_queue_hides_deletion_until_durable_retry_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    seed(&db, 5);
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("CREATE TRIGGER reject_queue BEFORE INSERT ON message_repairs_v1 BEGIN SELECT RAISE(ABORT,'reject'); END;").unwrap();
    let (c, host, _) = connected(db.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    notify(&c, &host, "MessagesRemoved", removal(5)).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    c.close().await;
    host.close().await;
    sql.execute_batch("DROP TRIGGER reject_queue").unwrap();
    drop((sql, c, db));
    let db = open();
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert!(!db.message_repairs_pending(OWNER, "other").unwrap());
    let (c, host, _) = connected(db.clone()).await;
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let ids = db.cached_message_ids(OWNER, ROOM).unwrap();
    assert!(ids.contains(&6) && ids.contains(&8) && !ids.contains(&5));
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_generation_cannot_quarantine_or_remove_in_replacement() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, _) = connected(db.clone()).await;
    let g = c.session_generation().unwrap();
    let old = c
        .for_application_scope(c.reconcile_epoch(), g.source_revision)
        .for_session_generation(g);
    let mgr = old.live_mgr().await.unwrap();
    let proof = old.live_message_scope(Some(42)).await.unwrap();
    c.close().await;
    host.close().await;
    let (c, host, _) = connected(db.clone()).await;
    seed(&db, 7);
    let changes = [
        Change::ConversationAccessChanged(access()),
        Change::MessagesRemoved(removal(7)),
    ]
    .map(|change| p::Update {
        change: Some(change),
    });
    timeout(PAGE_TIME, old.apply_message_updates(proof, &changes, &mgr))
        .await
        .unwrap();
    assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [7]);
    assert!(!db
        .message_repairs_pending(OWNER, &c.recipient_deployment().await.unwrap())
        .unwrap());
    c.close().await;
    host.close().await;
}
