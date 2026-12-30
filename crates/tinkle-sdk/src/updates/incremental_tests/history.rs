use super::*;
use tinkle_sdk_schema::methods::messagesservice::{GET_HISTORY, LIST_MESSAGE_CHANGES};

const FIRST: &str = "target:room:7";
const OTHER: &str = "target:room:8";
type Reply = tokio::sync::oneshot::Sender<Outcome>;

fn head(room: i64) -> p::Message {
    p::Message {
        target: Some(p::Target {
            kind: Some(p::target::Kind::ChatId(room)),
        }),
        message_id: 10 + room,
        from_id: 42,
        accept_seq: Some(1),
        date: Some(prost_types::Timestamp {
            seconds: 42,
            nanos: 0,
        }),
        body_revision: Some(1),
        message: "room".into(),
        ..Default::default()
    }
}

fn dialogs(rooms: &[i64]) -> Outcome {
    let messages: Vec<_> = rooms.iter().copied().map(head).collect();
    Outcome::Payload(
        p::GetDialogsResponse {
            dialogs: messages
                .iter()
                .map(|m| p::Dialog {
                    target: m.target,
                    top_message: m.message_id,
                    ..Default::default()
                })
                .collect(),
            messages,
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

async fn journal(s: &mut Gateway, room: i64, after: i64) -> Reply {
    s.request(
        LIST_MESSAGE_CHANGES,
        p::ListMessageChangesRequest {
            target: head(room).target,
            after_accept_seq: after,
            limit: tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT,
        },
    )
    .await
}

fn horizon(last_accept_seq: i64) -> Outcome {
    Outcome::Payload(
        p::ListMessageChangesResponse {
            last_accept_seq,
            more_available: Some(false),
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

async fn history(s: &mut Gateway, room: i64) -> Reply {
    s.request(
        GET_HISTORY,
        p::GetHistoryRequest {
            target: head(room).target,
            limit: 100,
            ..Default::default()
        },
    )
    .await
}

fn terminal(room: i64, count: i32) -> Outcome {
    Outcome::Payload(
        p::GetHistoryResponse {
            count,
            more_available: Some(false),
            messages: vec![head(room)],
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

async fn cover(db: Arc<Storage>) {
    run(db, Mode::Incremental, async |s| {
        s.request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
            .await
            .send(Outcome::Payload(
                p::GetUpdateStateResponse {
                    state: Some(state(b"cut")),
                }
                .encode_to_vec(),
            ))
            .unwrap();
        s.dialogs(None).await.send(dialogs(&[7, 8])).unwrap();
        for room in [7, 8] {
            journal(s, room, 0).await.send(horizon(2)).unwrap();
            history(s, room).await.send(terminal(room, 1)).unwrap();
        }
        benefits_tests::empty_inventory(s).await;
        poll(s, b"cut").await.send(caught_up(b"covered")).unwrap();
    })
    .await;
}

async fn duplicate_hint(s: &mut Gateway) {
    let hint = p::Update {
        change: Some(p::update::Change::HistoryChanged(p::HistoryChanged {
            target: head(7).target,
        })),
    };
    s.page(b"covered", b"repair", vec![hint.clone(), hint])
        .await;
}

fn assert_other_untouched(db: &Storage) {
    assert_eq!(db.load_journal(OWNER, OTHER).unwrap(), Some(2));
    assert_eq!(db.cached_message_ids(OWNER, OTHER).unwrap(), [18]);
    assert_eq!(db.history_coverage(OWNER, OTHER).unwrap(), Some(true));
}

fn dialog_change() -> p::Update {
    p::Update {
        change: Some(p::update::Change::DialogChanged(p::DialogChanged {
            target: head(7).target,
        })),
    }
}

#[tokio::test]
async fn duplicate_dialog_hints_recheck_unfiltered_placement_without_replaying_covered_histories() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("placement");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    cover(open()).await;
    let db = open();
    run(db.clone(), Mode::Incremental, async |s| {
        s.page(
            b"covered",
            b"changed",
            vec![dialog_change(), dialog_change()],
        )
        .await;
        let held = s.dialogs(None).await;
        let Outcome::Payload(payload) = dialogs(&[7, 8]) else {
            unreachable!()
        };
        let mut list = p::GetDialogsResponse::decode(payload.as_slice()).unwrap();
        list.dialogs[0].pinned = true;
        list.dialogs[0].space_id = 9;
        held.send(Outcome::Payload(list.encode_to_vec())).unwrap();
        // A second list read or any target request would fail this selector.
        let terminal = poll(s, b"changed").await;
        assert!(db
            .list_dialogs(OWNER, 2)
            .unwrap()
            .iter()
            .any(|d| d.peer_id == 7 && d.pinned));
        assert_other_untouched(&db);
        assert_eq!(db.load_journal(OWNER, FIRST).unwrap(), Some(2));
        assert_eq!(db.history_coverage(OWNER, FIRST).unwrap(), Some(true));
        terminal.send(caught_up(b"placed")).unwrap();
    })
    .await;
    drop(db);
    run(open(), Mode::Incremental, async |s| {
        poll(s, b"placed").await.send(caught_up(b"placed")).unwrap();
    })
    .await;
}

#[tokio::test]
async fn missing_or_moving_dialog_during_recheck_requires_discovery_and_never_prunes() {
    for continuation in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("moving");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        cover(open()).await;
        let db = open();
        let (c, mut peer) = connected(db.clone()).await;
        let mut client = c.own_dialog_scope(42).await.unwrap();
        client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
        let mgr = client.live_mgr().await.unwrap();
        let (result, ()) = timeout(PAGE_TIME, async {
            tokio::join!(client.cloud_pass(&mgr, OWNER.into(), (0, 0)), async {
                peer.page(b"covered", b"moving", vec![dialog_change()])
                    .await;
                let held = peer.dialogs(None).await;
                let Outcome::Payload(payload) = dialogs(&[8]) else {
                    unreachable!()
                };
                let mut list = p::GetDialogsResponse::decode(payload.as_slice()).unwrap();
                list.next_cursor = continuation.then(|| "later".into());
                held.send(Outcome::Payload(list.encode_to_vec())).unwrap();
            })
        })
        .await
        .unwrap();
        result.unwrap();
        assert_eq!(mgr.cloud_status.borrow().status, Status::CatchingUp);
        assert_eq!(db.local_dialog_heads(OWNER, 10).unwrap().len(), 2);
        assert_eq!(db.cached_message_ids(OWNER, FIRST).unwrap(), [17]);
        peer.close(c).await;
        drop((client, mgr, db));
        rediscover(open(), b"moving", 2, 2).await;
    }
}

#[tokio::test]
async fn interrupted_or_changed_placement_never_credits_the_old_history() {
    for fault in ["withdrawn", "interrupted", "denied", "head", "evicted"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("discovery");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        cover(open()).await;
        let db = open();
        let (c, mut peer) = connected(db.clone()).await;
        let mut client = c.own_dialog_scope(42).await.unwrap();
        client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
        let mgr = client.live_mgr().await.unwrap();
        let mut pass = Box::pin(client.cloud_pass(&mgr, OWNER.into(), (0, 0)));
        let held = timeout(PAGE_TIME, async {
            tokio::select! {
                done=&mut pass=>panic!("placement was not read: {done:?}"),
                reply=async {
                    peer.page(b"covered",b"refresh",vec![dialog_change()]).await;
                    peer.dialogs(None).await
                }=>reply,
            }
        })
        .await
        .unwrap();
        let sql = rusqlite::Connection::open(&path).unwrap();
        let pending = || {
            sql.query_row(
                "SELECT pending=2 AND checkpoint=? FROM recipient_updates_v1 WHERE principal=?",
                (b"refresh".as_slice(), OWNER),
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
        };
        assert!(pending());
        if fault == "interrupted" {
            drop(pass);
            let _ = held.send(dialogs(&[7, 8]));
        } else {
            if fault == "denied" {
                own_dialog_tests::deny(held);
            } else {
                let Outcome::Payload(wire) = dialogs(&[7, 8]) else {
                    unreachable!()
                };
                let mut list = p::GetDialogsResponse::decode(wire.as_slice()).unwrap();
                match fault {
                    "withdrawn" => {
                        client.foreground_sync.send_replace(Mode::Scan);
                        client.foreground_sync.send_replace(Mode::Incremental);
                        list.dialogs[0].pinned = true;
                    }
                    "head" => {
                        list.dialogs[0].top_message = 19;
                        list.messages[0].message_id = 19;
                        list.messages[0].accept_seq = Some(3);
                    }
                    "evicted" => {
                        db.remove_target(OWNER, OTHER).unwrap();
                    }
                    _ => unreachable!(),
                }
                held.send(Outcome::Payload(list.encode_to_vec())).unwrap();
            }
            let result = tokio::select! {
                result = timeout(PAGE_TIME, pass) => result.unwrap_or_else(|_| {
                    panic!("dialog recheck did not retire: {fault}; pending={}, denied={}", pending(), client.session_state.denied())
                }),
                (request, _) = peer.next() => panic!("unexpected request during {fault}: {}", request.method),
            };
            if fault == "denied" {
                assert!(client.session_state.denied());
                assert!(result.is_err());
            } else {
                result.unwrap();
            }
        }
        assert!(pending(), "released {fault} without discovery");
        assert_ne!(
            mgr.cloud_status.borrow().status,
            Status::CaughtUp,
            "{fault}"
        );
        if fault == "withdrawn" {
            assert!(!db.list_dialogs(OWNER, 2).unwrap().iter().any(|d| d.pinned));
        }
        peer.close(c).await;
        drop((client, mgr, db, sql));
        let db = open();
        let (c, mut peer) = connected(db.clone()).await;
        let mut client = c.own_dialog_scope(42).await.unwrap();
        client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
        let mgr = client.live_mgr().await.unwrap();
        let mut pass = Box::pin(client.cloud_pass(&mgr, OWNER.into(), (0, 0)));
        tokio::select! {
            done=&mut pass=>panic!("restart bypassed discovery: {done:?}"),
            reply=peer.dialogs(None)=>drop(reply),
        }
        drop(pass);
        peer.close(c).await;
    }
}

#[tokio::test]
async fn duplicate_history_hints_read_only_the_named_pair_of_lanes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bounded.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    cover(open()).await;
    run(open(), Mode::Incremental, async |s| {
        duplicate_hint(s).await;
        journal(s, 7, 2).await.send(horizon(3)).unwrap();
        history(s, 7).await.send(terminal(7, 1)).unwrap();
    })
    .await;
    let db = open();
    assert_other_untouched(&db);
    assert_eq!(db.load_journal(OWNER, FIRST).unwrap(), Some(3));
    assert_eq!(db.history_coverage(OWNER, FIRST).unwrap(), Some(true));
    run(db, Mode::Incremental, async |s| {
        poll(s, b"repair").await.send(caught_up(b"quiet")).unwrap();
    })
    .await;
}

// Advance only with an RPC held. The foreground loop is serial: each read
// must stay within its own budget while the pair crosses the poll deadline.
async fn hold() {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn quiet_poll_cannot_release_slow_history_with_an_unproven_boundary() {
    slow_repair(caught_up(b"repair"), b"repair").await;
}

#[tokio::test]
async fn filtered_progress_cannot_release_slow_history_with_an_unproven_boundary() {
    let partial = p::list_updates_response::Result::Partial(p::UpdateBatch {
        updates: vec![],
        next_state: Some(state(b"filtered")),
    });
    let response = p::ListUpdatesResponse {
        result: Some(partial),
    };
    slow_repair(Outcome::Payload(response.encode_to_vec()), b"filtered").await;
}

async fn slow_repair(intervening: Outcome, checkpoint: &'static [u8]) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("slow.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    cover(open()).await;
    let db = open();
    let (c, mut s) = connected(db.clone()).await;
    let mut client = c.own_dialog_scope(42).await.unwrap();
    client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    let mgr = client.live_mgr().await.unwrap();
    let mut status = mgr.cloud_status.subscribe();
    let (result, ()) = timeout(PAGE_TIME * 4, async {
        tokio::select! {
            bad = status.wait_for(|v| matches!(v.status, Status::CaughtUp | Status::Failed)) =>
                panic!("unfinished repair published {:?}", bad.unwrap().status),
            done = async {
                tokio::join!(client.cloud_pass(&mgr, OWNER.into(), (0, 0)), async {
                    duplicate_hint(&mut s).await;
                    let held = journal(&mut s, 7, 2).await;
                    hold().await;
                    held.send(horizon(3)).unwrap();
                    let held = history(&mut s, 7).await;
                    hold().await;
                    // The two held reads straddle the independent liveness tick.
                    s.request(crate::liveness::KEEP_ALIVE_METHOD, p::KeepAliveRequest { sequence: 1 })
                        .await.send(Outcome::Payload(p::KeepAliveResponse { sequence: 1 }.encode_to_vec())).unwrap();
                    // Neither messages nor an explicit more_available boundary.
                    held.send(Outcome::Payload(vec![])).unwrap();
                    let held = poll(&mut s, b"repair").await;
                    assert_ne!(db.history_coverage(OWNER, FIRST).unwrap(), Some(true));
                    hold().await;
                    held.send(intervening).unwrap();
                    // Explicit exhaustion drains the lane, but one row cannot
                    // certify the two reported members. Require Step::Rescan.
                    history(&mut s, 7).await.send(terminal(7, 2)).unwrap();
                })
            } => done,
        }
    })
    .await
    .unwrap();
    result.unwrap();
    assert_eq!(mgr.cloud_status.borrow().status, Status::CatchingUp);
    assert_other_untouched(&db);
    assert_ne!(db.history_coverage(OWNER, FIRST).unwrap(), Some(true));
    s.close(c).await;
    drop((client, mgr, db));

    // A new socket must discover both rooms, not simply poll the saved cut.
    rediscover(open(), checkpoint, 3, 2).await;
}

async fn rediscover(db: Arc<Storage>, checkpoint: &'static [u8], first: i64, other: i64) {
    run(db, Mode::Incremental, async |s| {
        s.dialogs(None).await.send(dialogs(&[7, 8])).unwrap();
        // The previously attempted target moves behind the untouched room
        // on a tie. A second hint before any lane runs keeps the first order.
        let [(a, x), (b, y)] = if first > other {
            [(8, other), (7, first)]
        } else {
            [(7, first), (8, other)]
        };
        journal(s, a, x).await.send(horizon(x + 1)).unwrap();
        // Refresh (unlike build) polls even while target work is pending.
        poll(s, checkpoint).await.send(caught_up(b"fresh")).unwrap();
        history(s, a).await.send(terminal(a, 1)).unwrap();
        journal(s, b, y).await.send(horizon(y + 1)).unwrap();
        history(s, b).await.send(terminal(b, 1)).unwrap();
        // A poll during the scan cannot attest the completed discovery.
        poll(s, b"fresh").await.send(caught_up(b"fresh")).unwrap();
    })
    .await;
}

#[tokio::test]
async fn second_invalidation_rejects_held_replacement_list_before_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replacement.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    cover(open()).await;
    let db = open();
    let (c, mut s) = connected(db.clone()).await;
    let mut client = c.own_dialog_scope(42).await.unwrap();
    client.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    let mgr = client.live_mgr().await.unwrap();
    let generation = client.session_generation().unwrap();
    generation.dialogs.hint(&[]);
    let hint = (0, generation.dialogs.revision());
    let (result, ()) = timeout(PAGE_TIME, async {
        tokio::join!(client.cloud_pass(&mgr, OWNER.into(), hint), async {
            let held = s.dialogs(None).await;
            generation.dialogs.hint(&[]);
            held.send(dialogs(&[9])).unwrap();
            // The recipient checkpoint is independent of the rejected list.
            poll(&mut s, b"covered")
                .await
                .send(caught_up(b"next"))
                .unwrap();
        })
    })
    .await
    .unwrap();
    result.unwrap();
    assert_eq!(mgr.cloud_status.borrow().status, Status::CatchingUp);
    assert_eq!(db.list_dialogs(OWNER, 3).unwrap().len(), 2);
    assert!(db
        .cached_message_ids(OWNER, "target:room:9")
        .unwrap()
        .is_empty());
    s.close(c).await;
    drop((generation, client, mgr, db));

    rediscover(open(), b"next", 2, 2).await;
    let db = open();
    for key in [FIRST, OTHER] {
        assert_eq!(db.history_coverage(OWNER, key).unwrap(), Some(true));
        assert_eq!(db.load_journal(OWNER, key).unwrap(), Some(3));
    }
    run(db, Mode::Incremental, async |s| {
        poll(s, b"fresh").await.send(caught_up(b"settled")).unwrap();
    })
    .await;
}
