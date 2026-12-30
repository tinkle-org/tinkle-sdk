//! Only a covered, quiet installation can omit routine discovery.
use super::*;
use own_dialog_tests::{connected, Gateway};
use syntra_core::proto::rpc_result::Outcome;

const OWNER: &str = "user:42";

#[path = "foreground_traffic.rs"]
mod traffic;

#[path = "incremental_tests/history.rs"]
mod history;

#[tokio::test]
async fn missing_outgoing_watermark_is_pending_only_for_a_direct_dialog() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, mut s) = connected(db.clone()).await;
    let client = c.own_dialog_scope(42).await.unwrap();
    let generation = client.session_generation().unwrap();
    let mut scan = DialogScan::default();
    let (result, ()) = tokio::join!(
        client.load_dialogs_at_revision(&mut scan, 100, Some(0), generation.dialogs.revision()),
        async {
            let dialogs =
                [p::target::Kind::ChatId(7), p::target::Kind::UserId(8)].map(|kind| p::Dialog {
                    target: Some(p::Target { kind: Some(kind) }),
                    ..Default::default()
                });
            s.dialogs(None)
                .await
                .send(Outcome::Payload(
                    p::GetDialogsResponse {
                        dialogs: dialogs.into(),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
        }
    );
    result.unwrap();
    let rows = db.list_dialogs(OWNER, 2).unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row.read_state_pending, row.peer_kind == "user");
        assert_eq!(
            p::Dialog::decode(&*row.proto).unwrap().read_outbox_max_id,
            None
        );
    }
    s.close(c).await;
}

fn state(token: &'static [u8]) -> p::UpdateState {
    p::UpdateState {
        checkpoint: token.into(),
    }
}

async fn poll(s: &mut Gateway, token: &'static [u8]) -> tokio::sync::oneshot::Sender<Outcome> {
    s.request(
        LIST_UPDATES,
        p::ListUpdatesRequest {
            after_checkpoint: token.into(),
            limit: LIMIT,
        },
    )
    .await
}

fn caught_up(token: &'static [u8]) -> Outcome {
    Outcome::Payload(
        p::ListUpdatesResponse {
            result: Some(p::list_updates_response::Result::CaughtUp(state(token))),
        }
        .encode_to_vec(),
    )
}

async fn run(db: Arc<Storage>, mode: Mode, serve: impl AsyncFnOnce(&mut Gateway)) {
    run_as(db, 8, mode, serve).await;
}

async fn run_as(db: Arc<Storage>, handle: u8, mode: Mode, serve: impl AsyncFnOnce(&mut Gateway)) {
    let (c, mut s) = own_dialog_tests::connected_as(db, handle).await;
    let mut client = c.own_dialog_scope(42).await.unwrap();
    // Drive this pass inline; the separate config worker has its own demand tests.
    client.foreground_sync = tokio::sync::watch::channel(mode).0;
    let mgr = client.live_mgr().await.unwrap();
    let mut status = mgr.cloud_status.subscribe();
    let mut pass = Box::pin(client.cloud_pass(&mgr, OWNER.into(), (0, 0)));
    timeout(PAGE_TIME, async {
        tokio::select! {
            result = &mut pass => panic!("premature end of pass: {result:?}"),
            _ = async {
                serve(&mut s).await;
                let result = status.wait_for(|v| matches!(v.status, Status::CaughtUp | Status::Failed)).await.unwrap();
                assert_eq!(result.status, Status::CaughtUp);
            } => {}
        }
    }).await.unwrap();
    drop(pass);
    s.close(c).await;
}

#[tokio::test]
async fn offline_installations_reconcile_their_own_room_loss_without_sharing_progress() {
    use p::update::Change;
    use tinkle_sdk_schema::methods::messagesservice::GET_CHATS;
    let dir = tempfile::tempdir().unwrap();
    let open = |handle| {
        Arc::new(
            Storage::open(
                dir.path()
                    .join(format!("device-{handle}"))
                    .to_str()
                    .unwrap(),
            )
            .unwrap(),
        )
    };
    let source = p::Chat {
        chat_id: 7,
        chat_type: 1,
        owner_id: 42,
        title: "current".into(),
        ..Default::default()
    };
    let added = p::Update {
        change: Some(Change::ChatAdded(p::ChatAdded {
            chat: Some(p::Chat {
                title: "obsolete".into(),
                ..source.clone()
            }),
        })),
    };
    let removed = p::Update {
        change: Some(Change::ChatRemoved(p::ChatRemoved { chat_id: 7 })),
    };
    let devices = [
        (8, b"first".as_slice(), b"first-view".as_slice()),
        (9, b"second".as_slice(), b"second-view".as_slice()),
    ];
    for (handle, cut, view) in devices {
        run_as(open(handle), handle, Mode::Incremental, async |s| {
            s.request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
                .await
                .send(Outcome::Payload(
                    p::GetUpdateStateResponse {
                        state: Some(state(cut)),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            s.dialogs(None)
                .await
                .send(Outcome::Payload(vec![]))
                .unwrap();
            benefits_tests::empty_inventory(s).await;
            s.page(cut, view, vec![added.clone(), added.clone()]).await;
            s.request(GET_CHATS, p::GetChatsRequest { chat_ids: vec![7] })
                .await
                .send(Outcome::Payload(
                    p::GetChatsResponse {
                        chats: vec![source.clone()],
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
        })
        .await;
        assert_eq!(
            open(handle).get_chat(OWNER, 7).unwrap().unwrap().proto,
            source.encode_to_vec()
        );
    }
    // Neither socket saw the removal live. Acknowledging the first database
    // cannot consume the second device's original selector or alter its rows.
    for (handle, _, view) in devices {
        let db = open(handle);
        assert!(db.get_chat(OWNER, 7).unwrap().is_some());
        run_as(db.clone(), handle, Mode::Incremental, async |s| {
            s.page(view, b"removed", vec![removed.clone(), removed.clone()])
                .await;
        })
        .await;
        assert!(db.get_chat(OWNER, 7).unwrap().is_none());
        drop(db);
        let reopened = open(handle);
        assert!(reopened.get_chat(OWNER, 7).unwrap().is_none());
        let stale = crate::cache_projector::encode_chat_row(&source).unwrap();
        assert!(reopened.upsert_chat(OWNER, &stale).is_err());
        assert_eq!(reopened.load_journal(OWNER, "target:room:7").unwrap(), None);
    }
}

async fn build(db: Arc<Storage>) {
    run(db, Mode::Incremental, async |s| {
        let cut = s
            .request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
            .await;
        cut.send(Outcome::Payload(
            p::GetUpdateStateResponse {
                state: Some(state(b"cut")),
            }
            .encode_to_vec(),
        ))
        .unwrap();
        s.dialogs(None)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
        benefits_tests::empty_inventory(s).await;
        poll(s, b"cut").await.send(caught_up(b"settled")).unwrap();
    })
    .await;
}

#[tokio::test]
async fn covered_restart_polls_only_and_scan_mode_retires_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("coverage.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    build(open()).await;
    run(open(), Mode::Incremental, async |s| {
        poll(s, b"settled")
            .await
            .send(caught_up(b"advanced"))
            .unwrap();
    })
    .await;
    run(open(), Mode::Scan, async |s| {
        s.dialogs(None)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
    })
    .await;
    // Losing coverage requires discovery, never a new baseline over a saved position.
    run(open(), Mode::Incremental, async |s| {
        s.dialogs(None)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
        poll(s, b"advanced")
            .await
            .send(caught_up(b"advanced"))
            .unwrap();
    })
    .await;
}

#[tokio::test]
async fn covered_empty_room_retains_an_explicit_zero_journal_across_reopen() {
    use tinkle_sdk_schema::methods::messagesservice::{GET_HISTORY, LIST_MESSAGE_CHANGES};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty-room.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let target = Some(parse_target_key("target:room:1001").unwrap());
    run(open(), Mode::Incremental, async |s| {
        s.request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
            .await
            .send(Outcome::Payload(
                p::GetUpdateStateResponse {
                    state: Some(state(b"empty")),
                }
                .encode_to_vec(),
            ))
            .unwrap();
        s.dialogs(None)
            .await
            .send(Outcome::Payload(
                p::GetDialogsResponse {
                    dialogs: vec![p::Dialog {
                        target,
                        unread_mention_count: Some(0),
                        unread_reaction_count: Some(0),
                        ..Default::default()
                    }],
                    chats: vec![p::Chat {
                        chat_id: 1001,
                        owner_id: 2,
                        title: "Original group".into(),
                        participants_count: 2,
                        chat_type: p::ChatType::Group as i32,
                        ..Default::default()
                    }],
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        s.request(
            LIST_MESSAGE_CHANGES,
            p::ListMessageChangesRequest {
                target,
                after_accept_seq: 0,
                limit: tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT,
            },
        )
        .await
        .send(Outcome::Payload(
            p::ListMessageChangesResponse {
                last_accept_seq: 0,
                changes: Vec::new(),
                more_available: Some(false),
            }
            .encode_to_vec(),
        ))
        .unwrap();
        s.request(
            GET_HISTORY,
            p::GetHistoryRequest {
                target,
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .send(Outcome::Payload(
            p::GetHistoryResponse {
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .unwrap();
        benefits_tests::empty_inventory(s).await;
        poll(s, b"empty").await.send(caught_up(b"empty")).unwrap();
    })
    .await;
    let db = open();
    assert_eq!(db.load_journal(OWNER, "target:room:1001").unwrap(), Some(0));
    assert_eq!(
        db.history_coverage(OWNER, "target:room:1001").unwrap(),
        Some(true)
    );
    assert!(db.get_chat(OWNER, 1001).unwrap().is_some());
    assert!(db.own_dialog_proto(OWNER, "room", 1001).unwrap().is_some());
    assert!(!db.list_dialogs(OWNER, 1).unwrap()[0].read_state_pending);
    let sql = rusqlite::Connection::open(&path).unwrap();
    assert!(sql
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM dialog_coverage c
         JOIN recipient_discovery_v1 d USING(principal,source)
         JOIN history_pages h USING(principal)
         WHERE principal=? AND c.complete=1 AND c.active=0 AND d.armed_pass IS NULL
         AND h.scan=d.exhausted_pass AND h.newest IS NULL AND h.complete=1)",
            [OWNER],
            |r| r.get::<_, bool>(0),
        )
        .unwrap());
    drop(sql);
    run(db, Mode::Incremental, async |s| {
        poll(s, b"empty").await.send(caught_up(b"empty")).unwrap();
    })
    .await;
}

#[tokio::test]
async fn covered_room_restart_keeps_history_and_uses_only_the_saved_recipient_position() {
    use tinkle_sdk_schema::methods::messagesservice::{GET_HISTORY, LIST_MESSAGE_CHANGES};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("room.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let key = "target:room:7";
    let target = Some(parse_target_key(key).unwrap());
    run(open(), Mode::Incremental, async |s| {
        let cut = s
            .request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
            .await;
        cut.send(Outcome::Payload(
            p::GetUpdateStateResponse {
                state: Some(state(b"start")),
            }
            .encode_to_vec(),
        ))
        .unwrap();
        let head = p::Message {
            target,
            message_id: 17,
            from_id: 42,
            accept_seq: Some(1),
            date: Some(prost_types::Timestamp {
                seconds: 42,
                nanos: 0,
            }),
            body_revision: Some(1),
            message: "room".into(),
            ..Default::default()
        };
        s.dialogs(None)
            .await
            .send(Outcome::Payload(
                p::GetDialogsResponse {
                    dialogs: vec![p::Dialog {
                        target,
                        top_message: 17,
                        ..Default::default()
                    }],
                    messages: vec![head.clone()],
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        s.request(
            LIST_MESSAGE_CHANGES,
            p::ListMessageChangesRequest {
                target,
                after_accept_seq: 0,
                limit: tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT,
            },
        )
        .await
        .send(Outcome::Payload(
            p::ListMessageChangesResponse {
                last_accept_seq: 2,
                // A filtered horizon advances the journal without invalidating
                // the completed dialog scan as a tombstone would.
                changes: vec![],
                more_available: Some(false),
            }
            .encode_to_vec(),
        ))
        .unwrap();
        s.request(
            GET_HISTORY,
            p::GetHistoryRequest {
                target,
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .send(Outcome::Payload(
            p::GetHistoryResponse {
                count: 1,
                more_available: Some(false),
                messages: vec![head],
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .unwrap();
        benefits_tests::empty_inventory(s).await;
        poll(s, b"start").await.send(caught_up(b"covered")).unwrap();
    })
    .await;
    for (after, next) in [
        (b"covered".as_slice(), b"again".as_slice()),
        (b"again", b"end"),
    ] {
        let db = open();
        assert!(!db.list_dialogs(OWNER, 1).unwrap()[0].read_state_pending);
        let sql = rusqlite::Connection::open(&path).unwrap();
        assert!(sql
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM dialog_coverage WHERE principal=? AND complete)",
                [OWNER],
                |r| r.get::<_, bool>(0)
            )
            .unwrap());
        assert_eq!(db.load_journal(OWNER, key).unwrap(), Some(2));
        assert_eq!(db.history_coverage(OWNER, key).unwrap(), Some(true));
        run(db.clone(), Mode::Incremental, async |s| {
            poll(s, after).await.send(caught_up(next)).unwrap();
        })
        .await;
        assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [17]);
    }
    // One scope, not two repairs or a new dialog scan. The targeted
    // completion must itself survive a subsequent database reopen.
    run(open(), Mode::Incremental, async |s| {
        let hint = p::Update {
            change: Some(p::update::Change::HistoryChanged(p::HistoryChanged {
                target,
            })),
        };
        s.page(b"end", b"repair", vec![hint.clone(), hint]).await;
        s.request(
            LIST_MESSAGE_CHANGES,
            p::ListMessageChangesRequest {
                target,
                after_accept_seq: 2,
                limit: tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT,
            },
        )
        .await
        .send(Outcome::Payload(
            p::ListMessageChangesResponse {
                last_accept_seq: 3,
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .unwrap();
        s.request(
            GET_HISTORY,
            p::GetHistoryRequest {
                target,
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .send(Outcome::Payload(
            p::GetHistoryResponse {
                count: 1,
                more_available: Some(false),
                messages: vec![p::Message {
                    target,
                    message_id: 17,
                    from_id: 42,
                    accept_seq: Some(1),
                    date: Some(prost_types::Timestamp {
                        seconds: 42,
                        nanos: 0,
                    }),
                    body_revision: Some(2),
                    message: "edited".into(),
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .unwrap();
    })
    .await;
    let repaired = open();
    assert_eq!(repaired.load_journal(OWNER, key).unwrap(), Some(3));
    assert_eq!(repaired.history_coverage(OWNER, key).unwrap(), Some(true));
    run(repaired, Mode::Incremental, async |s| {
        poll(s, b"repair").await.send(caught_up(b"quiet")).unwrap();
    })
    .await;
}

#[tokio::test]
async fn explicit_reset_rebuilds_before_the_replacement_position_is_polled() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    build(db.clone()).await;
    let (c, mut s) = connected(db.clone()).await;
    let mut client = c.own_dialog_scope(42).await.unwrap();
    client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    let mgr = client.live_mgr().await.unwrap();
    let (result, ()) = timeout(PAGE_TIME, async {
        tokio::join!(client.cloud_pass(&mgr, OWNER.into(), (0, 0)), async {
            let reset = p::UpdateResetRequired {
                baseline: Some(state(b"replacement")),
            };
            poll(&mut s, b"settled")
                .await
                .send(Outcome::Payload(
                    p::ListUpdatesResponse {
                        result: Some(p::list_updates_response::Result::ResetRequired(reset)),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
        })
    })
    .await
    .unwrap();
    result.unwrap();
    assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
    s.close(c).await;
    run(db, Mode::Incremental, async |s| {
        s.dialogs(None)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
        benefits_tests::empty_inventory(s).await;
        poll(s, b"replacement")
            .await
            .send(caught_up(b"current"))
            .unwrap();
    })
    .await;
}

#[tokio::test]
async fn withdrawal_during_final_discovery_cannot_finish_build_or_issue_a_poll() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, mut s) = connected(db.clone()).await;
    let mut client = c.own_dialog_scope(42).await.unwrap();
    client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    let mgr = client.live_mgr().await.unwrap();
    let (result, ()) = timeout(PAGE_TIME, async {
        tokio::join!(client.cloud_pass(&mgr, OWNER.into(), (0, 0)), async {
            s.request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
                .await
                .send(Outcome::Payload(
                    p::GetUpdateStateResponse {
                        state: Some(state(b"building")),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            let held = s.dialogs(None).await;
            client.foreground_sync.send_replace(Mode::Scan);
            // A return to the same mode must not reauthorize the held pass.
            client.foreground_sync.send_replace(Mode::Incremental);
            held.send(Outcome::Payload(vec![])).unwrap();
        })
    })
    .await
    .unwrap();
    result.unwrap();
    assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
    s.close(c).await;
    run(db, Mode::Incremental, async |s| {
        s.dialogs(None)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
        benefits_tests::empty_inventory(s).await;
        poll(s, b"building")
            .await
            .send(caught_up(b"ready"))
            .unwrap();
    })
    .await;
}

#[tokio::test]
async fn withdrawing_incremental_admission_during_a_poll_keeps_the_prior_checkpoint() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    build(db.clone()).await;
    let (c, mut s) = connected(db.clone()).await;
    let mut client = c.own_dialog_scope(42).await.unwrap();
    client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    let mgr = client.live_mgr().await.unwrap();
    let (result, ()) = timeout(PAGE_TIME, async {
        tokio::join!(client.cloud_pass(&mgr, OWNER.into(), (0, 0)), async {
            let held = poll(&mut s, b"settled").await;
            client.foreground_sync.send_replace(Mode::Scan);
            client.session_generation().unwrap().dialogs.hint(&[]);
            held.send(caught_up(b"late")).unwrap();
        })
    })
    .await
    .unwrap();
    result.unwrap();
    assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
    s.close(c).await;
    run(db, Mode::Incremental, async |s| {
        s.dialogs(None)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
        poll(s, b"settled")
            .await
            .send(caught_up(b"current"))
            .unwrap();
    })
    .await;
}

#[tokio::test]
async fn withdrawn_admission_cannot_advance_a_partial_during_an_independent_read() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    build(db.clone()).await;
    let (c, mut s) = connected(db.clone()).await;
    let mut client = c.own_dialog_scope(42).await.unwrap();
    client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    let mgr = client.live_mgr().await.unwrap();
    let (result, ()) = timeout(PAGE_TIME, async {
        tokio::join!(client.cloud_pass(&mgr, OWNER.into(), (0, 0)), async {
            let change = p::update::Change::RecentReactionsChanged(p::RecentReactionsChanged {});
            let batch = p::UpdateBatch {
                updates: vec![p::Update {
                    change: Some(change),
                }],
                next_state: Some(state(b"unapplied")),
            };
            poll(&mut s, b"settled")
                .await
                .send(Outcome::Payload(
                    p::ListUpdatesResponse {
                        result: Some(p::list_updates_response::Result::Partial(batch)),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            let held = s
                .request(GET_RECENT_REACTIONS, p::GetRecentReactionsRequest {})
                .await;
            client.foreground_sync.send_replace(Mode::Scan);
            held.send(Outcome::Payload(vec![])).unwrap();
        })
    })
    .await
    .unwrap();
    result.unwrap();
    assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
    s.close(c).await;
    run(db, Mode::Incremental, async |s| {
        s.dialogs(None)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
        poll(s, b"settled")
            .await
            .send(caught_up(b"current"))
            .unwrap();
    })
    .await;
}
