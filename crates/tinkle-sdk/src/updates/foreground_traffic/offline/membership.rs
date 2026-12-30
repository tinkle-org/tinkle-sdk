//! A scan that omits a previously visible room is not a withdrawal receipt.
use super::*;
use tokio::sync::Barrier;

struct Installation {
    handle: u8,
    expired: &'static [u8],
    cut: &'static [u8],
    member: &'static [u8],
    lost: &'static [u8],
    restored: &'static [u8],
}

fn room() -> p::Chat {
    p::Chat {
        chat_id: 7,
        chat_type: 1,
        owner_id: 3,
        title: "member room".into(),
        ..Default::default()
    }
}

fn open(path: &Path) -> Arc<Storage> {
    Arc::new(Storage::open(path.to_str().unwrap()).unwrap())
}

fn list_complete(path: &Path) -> bool {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT complete FROM dialog_coverage WHERE principal=? AND active=0",
            [OWNER],
            |r| r.get(0),
        )
        .unwrap()
}

fn check_absent(db: &Storage) {
    assert!(db.get_chat(OWNER, 7).unwrap().is_none());
    assert!(db.local_dialog_heads(OWNER, 10).unwrap().is_empty());
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    let snapshot = db.capture_search_snapshot(OWNER).unwrap();
    for id in 11..=13 {
        assert!(db.search_reference(&snapshot, ROOM, id).unwrap().is_none());
    }
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), None);
    assert_eq!(db.file_refcount(OWNER, "", 912).unwrap(), 0);
    assert!(db.list_message_files(OWNER, ROOM, 12).unwrap().is_empty());
    assert!(db.own_dialog_proto(OWNER, "room", 7).unwrap().is_none());
}

async fn hidden(client: &Client) {
    assert!(client.local_dialogs(42, 10).await.unwrap().is_empty());
    assert!(client
        .local_history(42, ROOM.into(), 16)
        .await
        .unwrap()
        .is_empty());
    assert!(client
        .local_own_dialog(42, target(ROOM).unwrap())
        .await
        .unwrap()
        .is_none());
}

fn quarantined(path: &Path) -> bool {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=? AND target=?)",
            (OWNER, ROOM),
            |r| r.get(0),
        )
        .unwrap()
}

async fn member_scan(
    path: &Path,
    handle: u8,
    recipient: Option<&Installation>,
    together: &Barrier,
    restored: bool,
) {
    let mode = if recipient.is_some() {
        Mode::Incremental
    } else {
        Mode::Scan
    };
    let mut dialog = Original.dialog(ROOM);
    if restored {
        // The previous private draft was cleared while the member was away.
        dialog.draft_revision = Some(2);
        dialog.draft = None;
    }
    let after = if restored && recipient.is_some() {
        3
    } else {
        0
    };
    let active = open(path);
    run_as(active.clone(), handle, mode, async |s| {
        s.dialogs(None)
            .await
            .send(Outcome::Payload(
                p::GetDialogsResponse {
                    dialogs: vec![dialog.clone()],
                    messages: vec![body(13, 1)],
                    chats: vec![room()],
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        s.request(
            rpc::LIST_MESSAGE_CHANGES,
            p::ListMessageChangesRequest {
                target: target(ROOM),
                after_accept_seq: after,
                limit: tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT,
            },
        )
        .await
        .send(Outcome::Payload(Original.journal(ROOM, after)))
        .unwrap();
        if let Some(device) = recipient.filter(|_| restored) {
            // Refresh can poll while history is outstanding. A terminal poll
            // cannot itself discharge either the target or its history proof.
            poll(s, device.restored)
                .await
                .send(caught_up(device.restored))
                .unwrap();
        }
        let history = s
            .request(
                rpc::GET_HISTORY,
                p::GetHistoryRequest {
                    target: target(ROOM),
                    limit: 100,
                    ..Default::default()
                },
            )
            .await;
        // All participating builds must have a real outstanding history
        // request before any can finish. run_as bounds the entire pass.
        if let Some(device) = recipient {
            if restored {
                check_position(path, device.restored, Pending::Refresh as i64);
                assert_eq!(active.file_refcount(OWNER, "", 912).unwrap(), 0);
            } else {
                check_position(path, device.cut, Pending::Build as i64);
            }
        }
        together.wait().await;
        history
            .send(Outcome::Payload(
                p::GetHistoryResponse {
                    messages: Original.history(ROOM),
                    count: 3,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        if let Some(device) = recipient {
            if !restored {
                benefits_tests::empty_inventory(s).await;
            }
            let (after, next) = if restored {
                (device.restored, device.restored)
            } else {
                (device.cut, device.member)
            };
            poll(s, after).await.send(caught_up(next)).unwrap();
        }
    })
    .await;
    drop(active);
    let db = open(path);
    assert!(list_complete(path));
    assert!(ready(&rusqlite::Connection::open(path).unwrap()));
    assert!(!quarantined(path));
    Original.check_bodies(&db);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(3));
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), Some(true));
    assert!(db.get_chat(OWNER, 7).unwrap().unwrap().proto == room().encode_to_vec());
    let heads = db.local_dialog_heads(OWNER, 10).unwrap();
    assert_eq!(heads.len(), 1);
    assert!(heads[0].proto == dialog.encode_to_vec());
    let (client, peer) = own_dialog_tests::connected_as(db.clone(), handle).await;
    let local = client
        .local_own_dialog(42, target(ROOM).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(local.dialog == dialog);
    assert_eq!(
        client
            .local_history(42, ROOM.into(), 16)
            .await
            .unwrap()
            .len(),
        3
    );
    if recipient.is_some() {
        assert!(!db
            .message_repairs_pending(OWNER, &client.recipient_deployment().await.unwrap())
            .unwrap());
    }
    peer.close(client).await;
    if let Some(device) = recipient {
        check_position(
            path,
            if restored {
                device.restored
            } else {
                device.member
            },
            0,
        );
    }
}

async fn empty_list(s: &mut Gateway) {
    s.dialogs(None)
        .await
        .send(Outcome::Payload(vec![]))
        .unwrap();
}

// A reset and a withdrawal both end their pass before the required rebuild.
// Stop at this boundary and reopen rather than manufacturing pending work.
async fn interrupted_pass(
    path: &Path,
    device: &Installation,
    serve: impl AsyncFnOnce(&mut Gateway, &Storage, &SyncManager, &Client),
) -> String {
    let db = open(path);
    let (c, mut s) = own_dialog_tests::connected_as(db.clone(), device.handle).await;
    let mut reader = c.own_dialog_scope(42).await.unwrap();
    reader.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    let deployment = reader.recipient_deployment().await.unwrap();
    let mgr = reader.live_mgr().await.unwrap();
    let (result, ()) = timeout(PAGE_TIME, async {
        tokio::join!(
            Box::pin(reader.cloud_pass(&mgr, OWNER.into(), (0, 0))),
            serve(&mut s, &db, &mgr, &c)
        )
    })
    .await
    .unwrap();
    result.unwrap();
    assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
    s.close(c).await;
    deployment
}

async fn reset(s: &mut Gateway, after: &'static [u8], baseline: &'static [u8], mgr: &SyncManager) {
    let held = poll(s, after).await;
    assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
    let reset = p::UpdateResetRequired {
        baseline: Some(state(baseline)),
    };
    held.send(Outcome::Payload(
        p::ListUpdatesResponse {
            result: Some(p::list_updates_response::Result::ResetRequired(reset)),
        }
        .encode_to_vec(),
    ))
    .unwrap();
}

async fn start_reset(path: &Path, device: &Installation) {
    interrupted_pass(path, device, async |s, _, mgr, _| {
        s.request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
            .await
            .send(Outcome::Payload(
                p::GetUpdateStateResponse {
                    state: Some(state(device.expired)),
                }
                .encode_to_vec(),
            ))
            .unwrap();
        empty_list(s).await;
        benefits_tests::empty_inventory(s).await;
        reset(s, device.expired, device.cut, mgr).await;
    })
    .await;
    check_position(path, device.cut, Pending::Build as i64);
}

async fn withdraw(path: &Path, device: &Installation) {
    let changes = [
        Change::ChatRemoved(p::ChatRemoved { chat_id: 7 }),
        Change::ConversationAccessChanged(p::ConversationAccessChanged {
            target: target(ROOM),
        }),
        Change::DialogRemoved(p::DialogRemoved {
            target: target(ROOM),
        }),
        // The stale disclosure must not reauthorize the withdrawn conversation.
        Change::MessageAdded(p::MessageAdded {
            message: Some(body(12, 1)),
        }),
    ]
    .map(|change| p::Update {
        change: Some(change),
    });
    let deployment = interrupted_pass(path, device, async |s, db, mgr, client| {
        s.page(device.member, device.lost, changes.into()).await;
        let held = s
            .request(
                rpc::GET_HISTORY,
                p::GetHistoryRequest {
                    target: target(ROOM),
                    limit: 1,
                    ..Default::default()
                },
            )
            .await;
        check_absent(db);
        hidden(client).await;
        assert!(quarantined(path));
        check_position(path, device.member, 0);
        assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
        held.send(Outcome::Payload(
            p::GetHistoryResponse {
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .unwrap();
        empty_list(s).await; // explicit DialogRemoved recheck
    })
    .await;
    check_position(path, device.lost, Pending::Refresh as i64);

    // Restart before the required list refresh. No new cut or speculative
    // journal read is authorized for the hidden target.
    run_as(open(path), device.handle, Mode::Incremental, async |s| {
        empty_list(s).await;
        poll(s, device.lost)
            .await
            .send(caught_up(device.lost))
            .unwrap();
    })
    .await;
    check_position(path, device.lost, 0);
    assert!(list_complete(path));
    // The quarantine prevents quiet list reuse. A later cold start must
    // still resume at the committed loss, never at a fresh cut.
    run_as(open(path), device.handle, Mode::Incremental, async |s| {
        empty_list(s).await;
        poll(s, device.lost)
            .await
            .send(caught_up(device.lost))
            .unwrap();
    })
    .await;
    check_position(path, device.lost, 0);
    let reopened = open(path);
    check_absent(&reopened);
    assert!(quarantined(path));
    assert!(ready(&rusqlite::Connection::open(path).unwrap()));
    assert!(!reopened.stream_state(OWNER, ROOM).unwrap().valid);
    assert_eq!(reopened.load_journal(OWNER, ROOM).unwrap(), Some(3));
    assert!(!reopened
        .message_repairs_pending(OWNER, &deployment)
        .unwrap());
}

async fn rejoin(path: &Path, device: &Installation, grant: &Barrier) {
    interrupted_pass(path, device, async |s, db, mgr, client| {
        empty_list(s).await;
        // Membership changes only after both cold discoveries have missed it.
        grant.wait().await;
        let changes = [
            Change::ConversationAccessChanged(p::ConversationAccessChanged {
                target: target(ROOM),
            }),
            Change::ChatAdded(p::ChatAdded { chat: Some(room()) }),
            Change::MessageAdded(p::MessageAdded {
                message: Some(body(12, 1)),
            }),
        ]
        .map(|change| p::Update {
            change: Some(change),
        });
        s.page(device.lost, device.restored, changes.into()).await;
        let held = s
            .request(
                rpc::GET_HISTORY,
                p::GetHistoryRequest {
                    target: target(ROOM),
                    limit: 1,
                    ..Default::default()
                },
            )
            .await;
        hidden(client).await;
        check_absent(db);
        assert!(quarantined(path));
        check_position(path, device.lost, 0);
        assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
        held.send(Outcome::Payload(
            p::GetHistoryResponse {
                count: 3,
                messages: vec![body(13, 1)],
                more_available: Some(true),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .unwrap();
        // A history head does not grant access to the former room's metadata.
        let basic = s
            .request(rpc::GET_CHATS, p::GetChatsRequest { chat_ids: vec![7] })
            .await;
        assert!(db.get_chat(OWNER, 7).unwrap().is_none());
        check_position(path, device.lost, 0);
        basic
            .send(Outcome::Payload(
                p::GetChatsResponse {
                    chats: vec![room()],
                }
                .encode_to_vec(),
            ))
            .unwrap();
    })
    .await;
    let db = open(path);
    assert!(!quarantined(path));
    assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [13]);
    assert_eq!(db.file_refcount(OWNER, "", 912).unwrap(), 0);
    assert!(db.local_dialog_heads(OWNER, 10).unwrap().is_empty());
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), None);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(3));
    check_position(path, device.restored, Pending::Refresh as i64);
    let sql = rusqlite::Connection::open(path).unwrap();
    assert!(!ready(&sql));
    assert!(sql
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_targets_v1 WHERE principal=? AND target=?)",
            (OWNER, ROOM),
            |r| r.get::<_, bool>(0),
        )
        .unwrap());
}

fn installations() -> (Installation, Installation) {
    let first = Installation {
        handle: 12,
        expired: b"a-expired",
        cut: b"a-start",
        member: b"a-visible",
        lost: b"a-hidden",
        restored: b"a-rejoined",
    };
    let second = Installation {
        handle: 13,
        expired: b"b-expired",
        cut: b"b-start",
        member: b"b-visible",
        lost: b"b-hidden",
        restored: b"b-rejoined",
    };
    (first, second)
}

#[tokio::test]
async fn expired_populated_installations_rebuild_without_the_lost_room_or_private_draft() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("first.sqlite");
    let b = dir.path().join("second.sqlite");
    let (first, second) = installations();
    let together = Barrier::new(2);
    tokio::join!(
        Box::pin(start_reset(&a, &first)),
        Box::pin(start_reset(&b, &second))
    );
    tokio::join!(
        Box::pin(member_scan(
            &a,
            first.handle,
            Some(&first),
            &together,
            false
        )),
        Box::pin(member_scan(
            &b,
            second.handle,
            Some(&second),
            &together,
            false
        )),
    );

    // Neither installation received a withdrawal. The only available source
    // after the retention gap is a fresh empty list at each replacement cut.
    let oracle = dir.path().join("fresh.sqlite");
    run_as(open(&oracle), 11, Mode::Scan, empty_list).await;
    check_absent(&open(&oracle));
    assert!(list_complete(&oracle));
    for (path, device, cut) in [
        (&a, &first, b"a-reset".as_slice()),
        (&b, &second, b"b-reset"),
    ] {
        Original.check_bodies(&open(path));
        check_position(path, device.member, 0);
        let deployment = Box::pin(interrupted_pass(
            path,
            device,
            async |s, db, mgr, client| {
                let before = client
                    .local_own_dialog(42, target(ROOM).unwrap())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(before.dialog.draft.is_some());
                assert_eq!(db.list_message_files(OWNER, ROOM, 12).unwrap().len(), 1);
                reset(s, device.member, cut, mgr).await;
            },
        ))
        .await;
        check_position(path, cut, Pending::Build as i64);
        check_absent(&open(path));
        assert!(!ready(&rusqlite::Connection::open(path).unwrap()));
        assert!(!quarantined(path)); // reset evicts; it does not assert a target denial
        let (client, peer) = own_dialog_tests::connected_as(open(path), device.handle).await;
        hidden(&client).await;
        peer.close(client).await;
        run_as(open(path), device.handle, Mode::Incremental, async |s| {
            empty_list(s).await;
            check_position(path, cut, Pending::Build as i64);
            benefits_tests::empty_inventory(s).await;
            poll(s, cut).await.send(caught_up(device.lost)).unwrap();
        })
        .await;
        check_position(path, device.lost, 0);
        let db = open(path);
        check_absent(&db);
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(3));
        assert!(ready(&rusqlite::Connection::open(path).unwrap()));
        assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
    }
}

#[tokio::test]
async fn missed_membership_loss_matches_a_fresh_scan_but_retained_omission_is_not_proof() {
    let dir = tempfile::tempdir().unwrap();
    let retained = dir.path().join("retained.sqlite");
    let fresh = dir.path().join("fresh.sqlite");
    let a = dir.path().join("first.sqlite");
    let b = dir.path().join("second.sqlite");
    let (first, second) = installations();
    // The source adds the owner during a retention gap. Both original
    // recipient cuts expire, so the next reads must rebuild from new cuts.
    tokio::join!(
        Box::pin(run_as(open(&retained), 10, Mode::Scan, empty_list)),
        Box::pin(start_reset(&a, &first)),
        Box::pin(start_reset(&b, &second)),
    );
    let together = Barrier::new(3);
    tokio::join!(
        Box::pin(member_scan(&retained, 10, None, &together, false)),
        Box::pin(member_scan(
            &a,
            first.handle,
            Some(&first),
            &together,
            false
        )),
        Box::pin(member_scan(
            &b,
            second.handle,
            Some(&second),
            &together,
            false
        )),
    );
    // All sockets were closed when membership, history access and the dialog
    // disappeared. The current source discloses no room or message to user 42.
    run_as(open(&fresh), 11, Mode::Scan, empty_list).await;
    assert!(list_complete(&fresh));
    check_absent(&open(&fresh));
    run_as(open(&retained), 10, Mode::Scan, empty_list).await;
    // BLOCKED for retained discovery: scan exhaustion is not equivalence.
    // No explicit withdrawal reached this installation, so coverage must fail.
    assert!(!list_complete(&retained));
    assert!(!open(&retained)
        .local_dialog_heads(OWNER, 10)
        .unwrap()
        .is_empty());

    withdraw(&a, &first).await;
    check_position(&b, second.member, 0);
    Original.check_bodies(&open(&b));
    withdraw(&b, &second).await;
    let grant = Barrier::new(2);
    tokio::join!(
        Box::pin(rejoin(&a, &first, &grant)),
        Box::pin(rejoin(&b, &second, &grant)),
    );
    tokio::join!(
        Box::pin(member_scan(&fresh, 11, None, &together, true)),
        Box::pin(member_scan(&a, first.handle, Some(&first), &together, true)),
        Box::pin(member_scan(
            &b,
            second.handle,
            Some(&second),
            &together,
            true
        )),
    );
}
