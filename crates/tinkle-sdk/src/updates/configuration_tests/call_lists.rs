use super::*;
use p::call_reference::Kind;
use tinkle_sdk_schema::methods::callsservice as rpc;

#[derive(Default)]
pub(super) struct Catalog {
    repeat: bool,
    deleted: bool,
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
            rpc::LIST_ACTIVE_CALLS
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
        rpc::LIST_CALL_HISTORY | rpc::LIST_ACTIVE_CALLS | rpc::DELETE_CALL_HISTORY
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
    observer.stop();
    f.stop().await;
}
