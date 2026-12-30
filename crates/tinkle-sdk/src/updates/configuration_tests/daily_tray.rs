use super::*;
use tinkle_sdk_schema::methods::socialservice as rpc;

pub(in crate::client::cloud::updates) fn empty_tray(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
    let first = p::ListDailyFeedRequest {
        page_size: Some(100),
        page_token: None,
    };
    (method == rpc::LIST_DAILY_FEED && bytes == first.encode_to_vec()).then(Vec::new)
}

#[derive(Default)]
pub(super) struct Feed {
    duplicate: bool,
    hidden: bool,
    unseen: bool,
}

fn visible(user_id: i64, unseen: bool) -> p::DailyAvailability {
    p::DailyAvailability {
        user_id,
        has_active_dailies: true,
        has_unseen_dailies: unseen,
        next_expiry_at: Some(prost_types::Timestamp {
            seconds: 4_000_000_000,
            nanos: 123_000_000,
        }),
    }
}

#[tokio::test]
async fn unsupported_display_reader_never_disables_ordinary_reconciliation_or_reprobes() {
    use tinkle_sdk_schema::methods::{
        messagesservice::GET_DIALOGS, paymentsservice::LIST_PAYMENTS,
        stickersservice::GET_INSTALLED_PACKS,
    };
    let dir = tempfile::tempdir().unwrap();
    for (i, method) in [rpc::LIST_DAILY_FEED, GET_INSTALLED_PACKS, LIST_PAYMENTS]
        .into_iter()
        .enumerate()
    {
        let mut f = Fixture::with_plan(
            dir.path().join(i.to_string()).to_str().unwrap(),
            4_102_444_800,
            None,
            Plan {
                ordinary: true,
                release_lists: true,
                hold_account: Some(method),
                ..Default::default()
            },
        )
        .await;
        let (r, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(r.method, method);
        held.0
            .send(Outcome::Error(syntra_core::proto::RpcError {
                code: crate::ErrorCode::Unimplemented as i32,
                ..Default::default()
            }))
            .unwrap();
        for n in 1..=2 {
            if n == 2 {
                f.client.request_sync(42).await.unwrap();
            }
            timeout(WAIT, async {
                loop {
                    let passes = f
                        .plan
                        .lock()
                        .unwrap()
                        .reads
                        .iter()
                        .filter(|m| m.as_str() == GET_DIALOGS)
                        .count();
                    if passes >= n && f.client.cloud_sync_status().await == Status::CaughtUp {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
        {
            let plan = f.plan.lock().unwrap();
            assert_eq!(
                plan.reads.iter().filter(|m| m.as_str() == method).count(),
                1
            );
            assert!(plan.cuts == 0 && plan.polls.is_empty());
        }
        if method == rpc::LIST_DAILY_FEED {
            assert!(f.client.local_daily_tray().await.unwrap().authors.is_none());
        } else if method == LIST_PAYMENTS {
            assert!(f
                .client
                .local_billing_summary()
                .await
                .unwrap()
                .payments
                .is_none());
        } else {
            assert!(f
                .client
                .local_sticker_library()
                .await
                .unwrap()
                .installed
                .is_none());
        }
        f.stop().await;
    }
}

impl Feed {
    pub(super) fn answer(&self, req: &RpcRequest) -> Option<Vec<u8>> {
        match req.method.as_str() {
            rpc::LIST_DAILY_FEED => {
                let request = p::ListDailyFeedRequest::decode(&*req.payload).unwrap();
                assert_eq!(request.page_size, Some(100));
                let second = match request.page_token.as_deref() {
                    None => false,
                    Some("authors") => true,
                    _ => panic!("unexpected author continuation"),
                };
                let id = if !second || self.duplicate {
                    i64::MAX
                } else {
                    7
                };
                Some(
                    p::ListDailyFeedResponse {
                        authors: vec![visible(id, true)],
                        next_page_token: (!second).then(|| "authors".into()),
                    }
                    .encode_to_vec(),
                )
            }
            rpc::BATCH_GET_DAILY_AVAILABILITY => {
                let request = p::BatchGetDailyAvailabilityRequest::decode(&*req.payload).unwrap();
                assert_eq!(request.user_ids, [i64::MAX, 7]);
                let last = if self.hidden {
                    p::DailyAvailability {
                        user_id: 7,
                        ..Default::default()
                    }
                } else {
                    visible(7, self.unseen)
                };
                Some(
                    p::BatchGetDailyAvailabilityResponse {
                        availability: vec![visible(i64::MAX, true), last],
                    }
                    .encode_to_vec(),
                )
            }
            _ => None,
        }
    }
}

#[tokio::test]
async fn protected_tray_orders_all_authors_and_rechecks_visibility_before_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tray");
    let mut f = Fixture::with_plan(
        path.to_str().unwrap(),
        4102444800,
        Some((true, None)),
        Plan {
            tray: Some(Feed::default()),
            ..Default::default()
        },
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let count = || {
        f.plan
            .lock()
            .unwrap()
            .reads
            .iter()
            .filter(|s| s.starts_with("/tinkle.v1.SocialService/"))
            .count()
    };
    let before = count();
    let observation = f.client.subscribe_chat_revisions(42).await.unwrap();
    let first = observation.next().await.unwrap().unwrap();
    let tray = f.client.local_daily_tray().await.unwrap();
    assert_eq!(tray.revision, first.revision);
    let authors = tray.authors.unwrap();
    assert_eq!(authors.len(), 2);
    assert_eq!((authors[0].user_id, authors[1].user_id), (i64::MAX, 7));
    assert_eq!(authors[1].expires_at_millis, 4_000_000_000_123);
    assert!(authors[0].unseen && !authors[1].unseen);
    assert_eq!(count(), before);
    assert_eq!(before, 3);
    let g = f.client.session_generation().unwrap();
    let changed = p::Update {
        change: Some(Change::DailyAvailabilityChanged(
            p::DailyAvailabilityChanged { user_id: 7 },
        )),
    };
    f.plan.lock().unwrap().hold_account = Some(rpc::BATCH_GET_DAILY_AVAILABILITY);
    g.daily_changes(&[changed]);
    let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, rpc::BATCH_GET_DAILY_AVAILABILITY);
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    assert!(f.client.local_daily_tray().await.unwrap().authors.is_none());
    let withdrawn = timeout(WAIT, observation.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(withdrawn.revision > first.revision);
    {
        let mut plan = f.plan.lock().unwrap();
        plan.hold_account = None;
        plan.tray.as_mut().unwrap().unseen = true;
        held.send(plan.answer(&request).unwrap()).unwrap();
    }
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let fresh = f.client.local_daily_tray().await.unwrap();
    assert!(fresh.revision > withdrawn.revision && fresh.authors.unwrap()[1].unseen);
    f.client.session_state.network(g, false);
    timeout(WAIT, async {
        while f.client.local_daily_tray().await.unwrap().authors.is_some() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    observation.stop();
    f.stop().await;
}

#[tokio::test]
async fn malformed_or_withdrawn_tray_never_publishes_a_prefix() {
    let dir = tempfile::tempdir().unwrap();
    for duplicate in [true, false] {
        let path = dir
            .path()
            .join(if duplicate { "duplicate" } else { "hidden" });
        let f = Fixture::with_plan(
            path.to_str().unwrap(),
            4102444800,
            Some((true, None)),
            Plan {
                tray: Some(Feed {
                    duplicate,
                    hidden: !duplicate,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
        f.wait(b"cut", 1, Status::Failed).await;
        assert!(f.client.local_daily_tray().await.unwrap().authors.is_none());
        assert!(f.plan.lock().unwrap().polls.is_empty());
        assert_eq!(
            f.sql
                .query_row("SELECT count(*) FROM daily_badges_v1", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        f.stop().await;
    }
}
