use super::*;
use tinkle_sdk_schema::methods::socialservice as rpc;

pub(in crate::client::cloud::updates) fn empty_tray(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
    if matches!(
        method,
        rpc::LIST_POST_FEED | rpc::LIST_DAILY_ARCHIVE | rpc::LIST_POSTS | rpc::LIST_DAILIES
    ) {
        return Some(Vec::new());
    }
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
    fault: Option<&'static str>,
}

fn deadline() -> i64 {
    static END: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *END.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + 3600
    })
}
fn visible(user_id: i64, unseen: bool) -> p::DailyAvailability {
    p::DailyAvailability {
        user_id,
        has_active_dailies: true,
        has_unseen_dailies: unseen,
        next_expiry_at: Some(prost_types::Timestamp {
            seconds: deadline(),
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
    fn daily(&self, id: i64) -> p::Daily {
        let end = deadline() - if id == 42 { 7200 } else { 0 };
        let time = |seconds| {
            Some(prost_types::Timestamp {
                seconds,
                nanos: 123_000_000,
            })
        };
        p::Daily {
            daily_id: id,
            author_id: id,
            revision: 1,
            published_at: time(end - 86400),
            expires_at: time(end),
            seen: id == 7 && !self.unseen,
            media: Some(photo()),
            audience: (id == 42).then(|| p::SocialAudience {
                mode: 2,
                user_ids: vec![7, 8],
            }),
            ..Default::default()
        }
    }
    pub(super) fn answer(&self, req: &RpcRequest) -> Option<Vec<u8>> {
        match req.method.as_str() {
            rpc::LIST_DAILIES => {
                let r = p::ListDailiesRequest::decode(&*req.payload).unwrap();
                assert_eq!((r.page_size, r.page_token), (Some(100), None));
                Some(
                    p::ListDailiesResponse {
                        dailies: vec![self.daily(r.user_id)],
                        next_page_token: None,
                    }
                    .encode_to_vec(),
                )
            }
            rpc::LIST_DAILY_ARCHIVE => {
                let r = p::ListDailyArchiveRequest::decode(&*req.payload).unwrap();
                assert_eq!((r.page_size, r.page_token), (Some(100), None));
                Some(
                    p::ListDailyArchiveResponse {
                        dailies: vec![self.daily(42)],
                        next_page_token: None,
                    }
                    .encode_to_vec(),
                )
            }
            rpc::GET_DAILY => {
                let r = p::GetDailyRequest::decode(&*req.payload).unwrap();
                let mut daily = self.daily(r.daily_id);
                if self.fault == Some("audience") {
                    daily.audience = Some(p::SocialAudience {
                        mode: 2,
                        user_ids: vec![42],
                    });
                }
                Some(p::GetDailyResponse { daily: Some(daily) }.encode_to_vec())
            }
            rpc::LIST_POST_FEED => {
                let r = p::ListPostFeedRequest::decode(&*req.payload).unwrap();
                assert_eq!(r.page_size, Some(100));
                let second = r.page_token.is_some();
                if second {
                    assert_eq!(r.page_token.as_deref(), Some("posts"))
                }
                let duplicate = self.fault == Some("duplicate");
                Some(
                    p::ListPostFeedResponse {
                        posts: vec![post(if second && !duplicate { 7 } else { 8 })],
                        next_page_token: (!second || self.fault == Some("cycle"))
                            .then(|| "posts".into()),
                    }
                    .encode_to_vec(),
                )
            }
            rpc::LIST_POSTS => {
                let r = p::ListPostsRequest::decode(&*req.payload).unwrap();
                assert_eq!((r.page_size, r.page_token), (Some(100), None));
                Some(
                    p::ListPostsResponse {
                        posts: if r.user_id == 7 {
                            vec![post(9), post(8), post(7)]
                        } else {
                            vec![]
                        },
                        next_page_token: None,
                    }
                    .encode_to_vec(),
                )
            }
            rpc::GET_POST => {
                let r = p::GetPostRequest::decode(&*req.payload).unwrap();
                Some(
                    p::GetPostResponse {
                        post: Some(post(if self.fault == Some("identity") {
                            r.post_id + 1
                        } else {
                            r.post_id
                        })),
                    }
                    .encode_to_vec(),
                )
            }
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

fn photo() -> p::SocialMedia {
    p::SocialMedia {
        file_id: 999,
        kind: Some(p::social_media::Kind::Photo(p::ImageMetadata {
            width: 12,
            height: 8,
            format: 1,
            validation: Some(p::MediaValidation {
                profile: 2,
                version: 1,
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}
fn post(post_id: i64) -> p::Post {
    p::Post {
        post_id,
        author_id: 7,
        revision: u64::MAX,
        media: vec![photo()],
        published_at: Some(prost_types::Timestamp {
            seconds: 1700000000,
            nanos: 42,
        }),
        liked_by_me: true,
        like_count: u64::MAX,
        ..Default::default()
    }
}

#[tokio::test]
async fn mismatched_disclosures_and_repeated_continuations_cannot_publish_a_partial_page() {
    let dir = tempfile::tempdir().unwrap();
    for fault in ["audience", "identity", "duplicate", "cycle"] {
        let f = Fixture::with_plan(
            dir.path().join(fault).to_str().unwrap(),
            4102444800,
            Some((true, None)),
            Plan {
                tray: Some(Feed {
                    fault: Some(fault),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
        f.wait(b"cut", 1, Status::Failed).await;
        assert!(f.client.local_daily_tray().await.unwrap().authors.is_none());
        assert!(f
            .client
            .local_post_feed(None, 10)
            .await
            .unwrap()
            .total
            .is_none());
        assert_eq!(
            f.sql
                .query_row("SELECT count(*) FROM social_rows_v1", [], |r| r
                    .get::<_, usize>(0))
                .unwrap(),
            0
        );
        f.stop().await;
    }
}

#[tokio::test]
async fn social_pages_are_local_and_scoped_to_the_original_viewer() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::with_plan(
        dir.path().join("pages").to_str().unwrap(),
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
            .filter(|s| s.contains("SocialService"))
            .count()
    };
    let before = count();
    let daily = f.client.local_dailies(7, None, 1).await.unwrap();
    assert_eq!(daily.rows[0].seen, Some(true));
    assert_eq!(daily.rows[0].id, 7);
    let archive = f.client.local_daily_archive(None, 1).await.unwrap();
    assert_eq!(archive.rows[0].author_id, 42);
    assert_eq!(archive.rows[0].audience_users, [7, 8]);
    let profile = f.client.local_posts(7, None, 10).await.unwrap();
    assert_eq!(profile.total, Some(3));
    let feed = f.client.local_post_feed(None, 1).await.unwrap();
    assert_eq!(feed.total, Some(2));
    assert_eq!(feed.rows[0].id, 8);
    assert!(f.client.local_posts(7, feed.next.clone(), 1).await.is_err());
    let second = f.client.local_post_feed(feed.next, 1).await.unwrap();
    assert_eq!(second.rows[0].id, 7);
    assert_eq!(second.rows[0].likes, Some(u64::MAX));
    assert_eq!(second.rows[0].audience_mode, None);
    assert_eq!(count(), before);
    let g = f.client.session_generation().unwrap();
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_POST);
    let hint = p::Update {
        change: Some(Change::PostLikesChanged(p::PostLikesChanged { post_id: 7 })),
    };
    g.daily_changes(&[hint]);
    let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, rpc::GET_POST);
    assert!(f
        .client
        .local_post_feed(None, 1)
        .await
        .unwrap()
        .total
        .is_none());
    g.daily_changes(&[p::Update {
        change: Some(Change::ContactsChanged(Default::default())),
    }]);
    held.send(
        p::GetPostResponse {
            post: Some(post(8)),
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(f
        .client
        .local_daily_archive(None, 1)
        .await
        .unwrap()
        .total
        .is_none());
    f.stop().await;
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
            .filter(|s| {
                matches!(
                    s.as_str(),
                    rpc::LIST_DAILY_FEED | rpc::BATCH_GET_DAILY_AVAILABILITY
                )
            })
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
    assert_eq!(authors[1].expires_at_millis, deadline() * 1000 + 123);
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
