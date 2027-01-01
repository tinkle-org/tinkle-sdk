use super::*;
use p::call_reference::Kind;
use tinkle_sdk_schema::methods::callsservice as rpc;

#[derive(Default)]
pub(super) struct Catalog {
    repeat: bool,
    deleted: bool,
    extended: bool,
}

fn reference(group: bool) -> p::CallReference {
    p::CallReference {
        kind: Some(if group {
            Kind::GroupCallId(17)
        } else {
            Kind::CallId(17)
        }),
    }
}

fn time(seconds: i64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds,
        nanos: 123_000_000,
    })
}

impl Catalog {
    pub(super) fn answer(&mut self, req: &RpcRequest) -> Option<Vec<u8>> {
        let bytes = req.payload.as_slice();
        Some(match req.method.as_str() {
            rpc::LIST_CALL_HISTORY => {
                let r = p::ListCallHistoryRequest::decode(bytes).unwrap();
                assert_eq!(r.page_size, Some(100));
                if self.extended {
                    let page: i64 = r.page_token.as_deref().unwrap_or("0").parse().unwrap();
                    let pages = if self.repeat { 32 } else { 11 };
                    assert!((0..pages).contains(&page));
                    return Some(
                        p::ListCallHistoryResponse {
                            entries: (0..100)
                                .map(|i| p::CallHistoryEntry {
                                    call: Some(p::CallReference {
                                        kind: Some(Kind::CallId((pages - page) * 100 - i)),
                                    }),
                                    target: Some(parse_target_key("target:user:73").unwrap()),
                                    direction: 1,
                                    media_kind: 1,
                                    created_at: time(100),
                                    ended: Some(p::CallEnded {
                                        ended_at: time(103),
                                        reason: 4,
                                        duration_seconds: None,
                                    }),
                                })
                                .collect(),
                            next_page_token: (page + 1 < pages).then(|| (page + 1).to_string()),
                        }
                        .encode_to_vec(),
                    );
                }
                let tail = match r.page_token.as_deref() {
                    None => false,
                    Some("held-history") => true,
                    _ => panic!("foreign continuation"),
                };
                // Leave an already deleted ID in a stale source response.
                let group = tail && !self.repeat;
                p::ListCallHistoryResponse {
                    entries: vec![p::CallHistoryEntry {
                        call: Some(reference(group)),
                        target: Some(
                            parse_target_key(if group {
                                "target:room:7"
                            } else {
                                "target:user:73"
                            })
                            .unwrap(),
                        ),
                        direction: if group { 3 } else { 1 },
                        media_kind: 1,
                        created_at: time(100),
                        ended: Some(p::CallEnded {
                            ended_at: time(103),
                            reason: if group { 1 } else { 4 },
                            duration_seconds: group.then_some(2),
                        }),
                    }],
                    next_page_token: (!tail).then(|| "held-history".into()),
                }
                .encode_to_vec()
            }
            rpc::LIST_ACTIVE_CALLS => {
                assert!(bytes.is_empty());
                if self.extended {
                    return Some(
                        p::ListActiveCallsResponse {
                            calls: (0..3)
                                .map(|i| p::Call {
                                    call_id: 2000 + i,
                                    caller_id: 73 + i,
                                    callee_id: 42,
                                    requested_media: 1,
                                    profile: 1,
                                    created_at: time(100),
                                    revision: 1,
                                    state: Some(p::call::State::Ringing(p::CallRinging {
                                        expires_at: time(if i == 1 { 200 } else { 4102444800 }),
                                        received_at: None,
                                    })),
                                    ..Default::default()
                                })
                                .collect(),
                        }
                        .encode_to_vec(),
                    );
                }
                p::ListActiveCallsResponse {
                    calls: vec![p::Call {
                        call_id: i64::MAX,
                        caller_id: 73,
                        callee_id: 42,
                        requested_media: 2,
                        profile: 1,
                        created_at: time(100),
                        revision: 4,
                        state: Some(p::call::State::Active(p::CallActive {
                            started_at: time(105),
                        })),
                        ..Default::default()
                    }],
                }
                .encode_to_vec()
            }
            rpc::SET_CALL_RATING => {
                let r = p::SetCallRatingRequest::decode(bytes).unwrap();
                assert_eq!((r.call, r.stars), (Some(reference(false)), 5));
                vec![]
            }
            rpc::SUBMIT_CALL_DIAGNOSTICS => {
                let r = p::SubmitCallDiagnosticsRequest::decode(bytes).unwrap();
                assert!(r.consent);
                assert_eq!(r.call, Some(reference(true)));
                assert_eq!(
                    r.diagnostics,
                    Some(p::CallDiagnostics {
                        packet_loss_per_mille: Some(0),
                        ..Default::default()
                    })
                );
                vec![]
            }
            rpc::DELETE_CALL_HISTORY => {
                let request = p::DeleteCallHistoryRequest::decode(bytes).unwrap();
                assert_eq!(request.calls, vec![reference(false)]);
                assert!(!self.deleted);
                self.deleted = true;
                p::DeleteCallHistoryResponse {
                    deleted: request.calls,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    }
}

#[tokio::test]
async fn recents_page_past_a_thousand_and_keep_all_live_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::with_plan(
        dir.path().join("extended").to_str().unwrap(),
        4102444800,
        None,
        Plan {
            calls: Some(Catalog {
                extended: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let before = f.plan.lock().unwrap().reads.clone();
    let page = f.client.local_call_page(22).await.unwrap();
    let rows = page.history.unwrap();
    assert_eq!((rows.len(), rows[0].id, rows[49].id), (50, 50, 1));
    assert_eq!(
        page.active
            .unwrap()
            .iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        [2000, 2002]
    );
    assert_eq!(f.plan.lock().unwrap().reads, before);
    f.stop().await;
}

#[tokio::test]
async fn truncated_history_never_claims_empty_or_blocks_live_invitations() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::with_plan(
        dir.path().join("bounded").to_str().unwrap(),
        4102444800,
        None,
        Plan {
            calls: Some(Catalog {
                extended: true,
                repeat: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
    timeout(WAIT, async {
        loop {
            if let Ok(lists) = f.client.local_call_page(1).await {
                assert!(lists.history.is_none());
                if lists.active.is_some_and(|rows| rows.len() == 2) {
                    break;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        f.plan
            .lock()
            .unwrap()
            .reads
            .iter()
            .filter(|m| *m == rpc::LIST_CALL_HISTORY)
            .count(),
        31
    );
    f.stop().await;
}

#[tokio::test]
async fn private_feedback_requires_visible_history_and_a_single_measured_opt_in() {
    use crate::call_history::{CallQuality, TerminalCall};
    let dir = tempfile::tempdir().unwrap();
    let f = open(dir.path().join("private").to_str().unwrap(), false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let direct = TerminalCall {
        group: false,
        id: 17,
    };
    let group = TerminalCall {
        group: true,
        id: 17,
    };
    let c = &f.client;
    let socket = c.session_generation().unwrap();
    let samples = &socket.call_visibility.quality;
    assert!(c.rate_call(42, direct, 0).await.is_err());
    assert!(c.rate_call(42, direct, 6).await.is_err());
    assert!(c.rate_call(43, direct, 5).await.is_err());
    c.rate_call(42, direct, 5).await.unwrap();
    assert!(!c.has_call_quality(group).await.unwrap());
    assert!(c.share_call_quality(42, group, true).await.is_err());
    assert!(samples.record(true, 17, CallQuality::default()).is_err());
    assert!(samples
        .record(
            true,
            17,
            CallQuality {
                jitter_ms: Some(60001),
                ..Default::default()
            }
        )
        .is_err());
    let quality = CallQuality {
        packet_loss_per_mille: Some(0),
        ..Default::default()
    };
    samples.record(false, 17, quality).unwrap();
    assert!(c.share_call_quality(42, direct, false).await.is_err());
    assert!(!c.has_call_quality(direct).await.unwrap());
    samples.record(true, 17, quality).unwrap();
    assert!(c.has_call_quality(group).await.unwrap());
    c.share_call_quality(42, group, true).await.unwrap();
    assert!(samples.record(true, 17, quality).is_err());
    assert!(c.share_call_quality(42, group, true).await.is_err());
    assert!(c.remove_call_entry(42, direct).await.unwrap());
    assert!(c.rate_call(42, direct, 5).await.is_err());
    assert!(c.has_call_quality(direct).await.is_err());
    for method in [
        rpc::SET_CALL_RATING,
        rpc::SUBMIT_CALL_DIAGNOSTICS,
        rpc::DELETE_CALL_HISTORY,
    ] {
        assert_eq!(
            f.plan
                .lock()
                .unwrap()
                .reads
                .iter()
                .filter(|m| *m == method)
                .count(),
            1
        );
    }
    f.stop().await;
}

async fn open(path: &str, repeat: bool) -> Fixture {
    Fixture::with_plan(
        path,
        4102444800,
        None,
        Plan {
            calls: Some(Catalog {
                repeat,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
}

#[tokio::test]
async fn protected_call_lists_reopen_without_connection_effects_or_resurrecting_a_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls");
    let path = path.to_str().unwrap();
    let f = open(path, false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let observer = f.client.subscribe_chat_revisions(42).await.unwrap();
    let first = observer.next().await.unwrap().unwrap();
    let initial = f.client.local_call_lists().await.unwrap();
    assert_eq!(initial.revision, first.revision);
    let past = initial.history.unwrap();
    assert_eq!(past.len(), 2);
    assert!(!past[0].group && past[1].group);
    assert_eq!((past[0].id, past[1].id), (17, 17));
    assert_eq!(past[0].event, "missed");
    assert_eq!(
        (past[0].ended_at_millis, past[0].duration_seconds),
        (103123, None)
    );
    let active = initial.active.unwrap();
    assert_eq!(active.len(), 1);
    assert!(active[0].video && active[0].incoming && active[0].relay_supported);
    assert_eq!((active[0].id, active[0].peer_id), (i64::MAX, 73));
    let methods = || {
        f.plan
            .lock()
            .unwrap()
            .reads
            .iter()
            .filter(|s| s.starts_with("/tinkle.v1.CallsService/"))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        methods(),
        [
            rpc::LIST_CALL_HISTORY,
            rpc::LIST_CALL_HISTORY,
            rpc::LIST_ACTIVE_CALLS,
            rpc::LIST_GROUP_CALL_INVITATIONS
        ]
    );
    let removed = f
        .client
        .calls()
        .delete_call_history(p::DeleteCallHistoryRequest {
            calls: vec![reference(false)],
        })
        .await
        .unwrap();
    assert_eq!(removed.deleted, vec![reference(false)]);
    assert!(
        timeout(WAIT, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .revision
            > first.revision
    );
    let remaining = f.client.local_call_lists().await.unwrap().history.unwrap();
    assert_eq!(remaining, [past[1].clone()]);
    observer.stop();
    assert!(methods().iter().all(|s| matches!(
        s.as_str(),
        rpc::LIST_CALL_HISTORY
            | rpc::LIST_ACTIVE_CALLS
            | rpc::DELETE_CALL_HISTORY
            | rpc::LIST_GROUP_CALL_INVITATIONS
    )));
    f.stop().await;
    let f = open(path, false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    assert_eq!(
        f.client.local_call_lists().await.unwrap().history,
        Some(remaining)
    );
    assert!(!f.plan.lock().unwrap().calls.as_ref().unwrap().deleted);
    f.stop().await;
}

#[tokio::test]
async fn duplicate_across_history_pages_does_not_commit_a_prefix_or_drive_an_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path().join("calls").to_str().unwrap(), true).await;
    f.wait(b"cut", 1, Status::Failed).await;
    let lists = f.client.local_call_lists().await.unwrap();
    assert!(lists.history.is_none() && lists.active.is_none());
    {
        let mut plan = f.plan.lock().unwrap();
        assert!(!plan.reads.iter().any(|s| s == rpc::LIST_ACTIVE_CALLS));
        plan.calls.as_mut().unwrap().repeat = false;
        plan.hold_account = Some(rpc::LIST_ACTIVE_CALLS);
    }
    f.client.request_sync(42).await.unwrap();
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::LIST_ACTIVE_CALLS);
    assert!(f.client.local_call_lists().await.unwrap().history.is_none());
    f.stop().await;
    drop(held);
}

#[tokio::test]
async fn unsupported_active_reader_preserves_ordinary_history_without_repeated_probes() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::with_plan(
        dir.path().join("optional").to_str().unwrap(),
        4102444800,
        None,
        Plan {
            calls: Some(Catalog::default()),
            ordinary: true,
            release_lists: true,
            hold_account: Some(rpc::LIST_ACTIVE_CALLS),
            ..Default::default()
        },
    )
    .await;
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::LIST_ACTIVE_CALLS);
    held.0
        .send(Outcome::Error(syntra_core::proto::RpcError {
            code: crate::ErrorCode::Unimplemented as i32,
            ..Default::default()
        }))
        .unwrap();
    for turn in 1..=2 {
        if turn == 2 {
            f.client.request_sync(42).await.unwrap();
        }
        timeout(WAIT, async {
            loop {
                let lists = f.client.local_call_lists().await;
                if f.client.cloud_sync_status().await == Status::CaughtUp
                    && lists.is_ok_and(|x| {
                        x.active.is_none() && x.history.is_some_and(|v| v.len() == 2)
                    })
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    {
        let plan = f.plan.lock().unwrap();
        assert_eq!(
            plan.reads
                .iter()
                .filter(|s| s.as_str() == rpc::LIST_ACTIVE_CALLS)
                .count(),
            1
        );
        assert!(plan.polls.is_empty() && plan.cuts == 0);
    }
    f.stop().await;
}

#[tokio::test]
async fn unavailable_removal_does_not_withdraw_the_other_kind_or_create_a_floor() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path().join("unavailable").to_str().unwrap(), false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    f.plan.lock().unwrap().hold_account = Some(rpc::DELETE_CALL_HISTORY);
    let c = f.client.background_clone();
    let remove = tokio::spawn(async move {
        c.remove_call_entry(
            42,
            crate::call_history::TerminalCall {
                group: true,
                id: 17,
            },
        )
        .await
    });
    let (request, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, rpc::DELETE_CALL_HISTORY);
    assert_eq!(
        p::DeleteCallHistoryRequest::decode(request.payload.as_slice())
            .unwrap()
            .calls,
        [reference(true)]
    );
    f.plan.lock().unwrap().hold_account = Some(rpc::LIST_CALL_HISTORY);
    reply
        .send(
            p::DeleteCallHistoryResponse {
                unavailable: vec![reference(true)],
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
    assert!(!remove.await.unwrap().unwrap());
    let rows = f.client.local_call_page(1).await.unwrap().history.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].group);
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM call_removed_v1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    f.stop().await;
}

#[tokio::test]
async fn rejected_diagnostics_and_held_rating_cannot_undo_deletion() {
    use crate::call_history::{CallQuality, TerminalCall};
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path().join("overlap").to_str().unwrap(), false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let call = TerminalCall {
        group: false,
        id: 17,
    };
    let socket = f.client.session_generation().unwrap();
    socket
        .call_visibility
        .quality
        .record(
            false,
            17,
            CallQuality {
                round_trip_ms: Some(25),
                ..Default::default()
            },
        )
        .unwrap();
    f.plan.lock().unwrap().hold_account = Some(rpc::SUBMIT_CALL_DIAGNOSTICS);
    let c = f.client.background_clone();
    let submitting = tokio::spawn(async move { c.share_call_quality(42, call, true).await });
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::SUBMIT_CALL_DIAGNOSTICS);
    held.0
        .send(Outcome::Error(syntra_core::proto::RpcError {
            code: crate::ErrorCode::InvalidArgument as i32,
            ..Default::default()
        }))
        .unwrap();
    assert!(submitting.await.unwrap().is_err());
    assert!(!f.client.has_call_quality(call).await.unwrap());
    f.plan.lock().unwrap().hold_account = Some(rpc::SET_CALL_RATING);
    let c = f.client.background_clone();
    let rating = tokio::spawn(async move { c.rate_call(42, call, 1).await });
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::SET_CALL_RATING);
    assert!(timeout(WAIT, f.client.remove_call_entry(42, call))
        .await
        .unwrap()
        .unwrap());
    held.send(vec![]).unwrap();
    assert!(rating.await.unwrap().is_err());
    assert!(f.client.has_call_quality(call).await.is_err());
    f.stop().await;
}

#[tokio::test]
async fn history_hint_withholds_only_history_and_restarts_without_a_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path().join("hint").to_str().unwrap(), false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    {
        // Let the current poll deliver the marker. An explicit sync would
        // also start a new display pass before reading recipient updates.
        let mut plan = f.plan.lock().unwrap();
        plan.hold_account = Some(rpc::LIST_CALL_HISTORY);
        plan.page = Some(batch(vec![Change::CallHistoryChanged(
            p::CallHistoryChanged {},
        )]));
    }
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::LIST_CALL_HISTORY);
    assert_eq!(
        p::ListCallHistoryRequest::decode(req.payload.as_slice())
            .unwrap()
            .page_token,
        None
    );
    let lists = f.client.local_call_lists().await.unwrap();
    assert!(f.plan.lock().unwrap().page.is_none());
    assert!(lists.history.is_none());
    assert_eq!(lists.active.unwrap().len(), 1);
    held.0
        .send(Outcome::Error(syntra_core::proto::RpcError {
            code: crate::ErrorCode::PermissionDenied as i32,
            ..Default::default()
        }))
        .unwrap();
    timeout(WAIT, async {
        while !f.client.session_state.denied() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(f.client.local_call_page(1).await.is_err());
    assert_eq!(f.progress(), (b"cut".to_vec(), 0, false));
    f.stop().await;
}

#[tokio::test]
async fn active_only_denial_does_not_delete_terminal_history() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path().join("denied").to_str().unwrap(), false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let lists = f.client.local_call_lists().await.unwrap();
    assert_eq!(lists.history.unwrap().len(), 2);
    assert_eq!(lists.active.unwrap().len(), 1);
    f.plan.lock().unwrap().hold_account = Some(rpc::LIST_ACTIVE_CALLS);
    f.client
        .session_generation()
        .unwrap()
        .call_visibility
        .refresh_lists();
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::LIST_ACTIVE_CALLS);
    held.0
        .send(Outcome::Error(syntra_core::proto::RpcError {
            code: crate::ErrorCode::PermissionDenied as i32,
            ..Default::default()
        }))
        .unwrap();
    timeout(WAIT,async {
        loop {
            if f.client.session_state.denied() && f.sql.query_row(
                "SELECT history_count=2 AND active_count IS NULL AND session IS NULL FROM call_lists_v1",
                [], |r|r.get::<_,bool>(0)
            ).unwrap() { break; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert!(f.client.local_call_lists().await.is_err());
    assert_eq!(f.progress(), (b"cut".to_vec(), 0, false));
    f.stop().await;
}

#[tokio::test]
async fn live_access_push_withdraws_group_without_recipient_progress() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path().join("live").to_str().unwrap(), false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_GROUP_CALL);
    let current = super::super::calls_tests::current();
    f.send(
        batch(vec![Change::GroupCallChanged(p::GroupCallChanged {
            group_call: current.group_call.clone(),
        })]),
        false,
        false,
    )
    .await;
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::GET_GROUP_CALL);
    held.send(current.encode_to_vec()).unwrap();
    f.wait(b"next", 0, Status::CaughtUp).await;
    let visible = || {
        f.sql
            .query_row(
                "SELECT count(value) FROM recipient_calls_v1 WHERE family=2 AND parent=7",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };
    assert_eq!(visible(), 2); // shared snapshot and owner reminder
    f.host
        .host
        .notify(
            prost_types::Any {
                type_url: tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),
                value: p::Update {
                    change: Some(Change::GroupCallAccessChanged(p::GroupCallAccessChanged {
                        group_call_id: 7,
                    })),
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    timeout(WAIT, async {
        while visible() != 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.progress(), (b"next".to_vec(), 0, false));
    assert_eq!(
        f.client
            .local_call_lists()
            .await
            .unwrap()
            .active
            .unwrap()
            .len(),
        1
    );
    f.stop().await;
}

#[tokio::test]
async fn presentation_refresh_and_disconnect_retire_only_the_original_active_lease() {
    let dir = tempfile::tempdir().unwrap();
    let f = open(dir.path().join("lease").to_str().unwrap(), false).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let g = f.client.session_generation().unwrap();
    g.call_visibility.observe(&[p::Update {
        change: Some(Change::CallPresentationChanged(
            p::CallPresentationChanged {
                call: Some(reference(false)),
                revision: 9,
            },
        )),
    }]);
    assert!(g.call_visibility.lists_pending());
    timeout(WAIT, async {
        while g.call_visibility.lists_pending() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let observer = f.client.subscribe_chat_revisions(42).await.unwrap();
    let first = observer.next().await.unwrap().unwrap();
    let old = f.client.local_call_lists().await.unwrap();
    assert_eq!(old.active.as_ref().unwrap().len(), 1);
    let call = crate::call_history::TerminalCall {
        group: true,
        id: 17,
    };
    g.call_visibility
        .quality
        .record(
            true,
            17,
            crate::call_history::CallQuality {
                jitter_ms: Some(0),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(f.client.has_call_quality(call).await.unwrap());
    f.client.session_state.network(g.clone(), false);
    let next = timeout(WAIT, observer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(next.revision > first.revision);
    let hidden = f.client.local_call_lists().await.unwrap();
    assert!(hidden.active.is_none());
    assert_eq!(hidden.history, old.history);
    assert!(!f.client.has_call_quality(call).await.unwrap());
    assert_eq!(
        f.client.local_call_page(1).await.unwrap().history,
        old.history
    );
    observer.stop();
    f.stop().await;
}
