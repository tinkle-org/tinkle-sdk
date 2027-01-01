use super::*;
use crate::chats::analytics::{ChartState, ReportMetric, ReportQuery, ReportSubject::*};
use methods::analyticsservice::*;
use p::analytics_subject::Subject;
use prost_types::Timestamp;
use std::time::SystemTime;

fn stamp(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp { seconds, nanos: 0 })
}
fn period(start: i64, end: i64) -> Option<p::AnalyticsPeriod> {
    Some(p::AnalyticsPeriod {
        start: stamp(start),
        end: stamp(end),
    })
}
fn fresh() -> Option<p::AnalyticsFreshness> {
    Some(p::AnalyticsFreshness {
        generated_at: stamp(200000),
        data_through: stamp(160000),
    })
}
fn value(n: u64) -> Option<p::AnalyticsCount> {
    Some(p::AnalyticsCount {
        result: Some(p::analytics_count::Result::Value(n)),
    })
}
fn query() -> ReportQuery {
    ReportQuery {
        subject: Post,
        subject_id: i64::MAX,
        room_id: None,
        start_seconds: 0,
        end_seconds: 172800,
    }
}
fn subject(s: Subject) -> Option<p::AnalyticsSubject> {
    Some(p::AnalyticsSubject { subject: Some(s) })
}
async fn access(
    calls: &mut Calls,
    work: &mut (impl Future<Output = Result<(), TinkleError>> + Unpin),
    s: Subject,
    metrics: Vec<i32>,
) {
    reply(
        held(
            calls,
            work,
            GET_ANALYTICS_ACCESS,
            p::GetAnalyticsAccessRequest {
                subject: subject(s),
            },
        )
        .await,
        p::GetAnalyticsAccessResponse {
            metrics,
            granularities: vec![1],
            supported_period: None,
        },
    );
}

#[tokio::test]
async fn analytics_exact_subjects_summaries_and_offline_reopen() {
    let id = i64::MAX;
    let coverage = period(1234, 159999);
    let period = period(0, 172800);
    let freshness = fresh();
    let withheld = Some(p::AnalyticsCount {
        result: Some(p::analytics_count::Result::Withheld(())),
    });
    let message = p::AnalyticsMessageRef {
        target: Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChatId(42)),
        }),
        message_id: id,
    };
    let poll = p::AnalyticsMessageRef {
        target: Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChannelId(43)),
        }),
        message_id: id,
    };
    for (kind, room_id, s, metrics, path, request, response) in [
        (
            Group,
            None,
            Subject::GroupId(id),
            vec![2, 3],
            GET_GROUP_STATS,
            p::GetGroupStatsRequest {
                group_id: id,
                period,
            }
            .encode_to_vec(),
            p::GetGroupStatsResponse {
                coverage,
                freshness,
                stats: Some(p::GroupStats {
                    messages: value(0),
                    members: withheld,
                }),
            }
            .encode_to_vec(),
        ),
        (
            Channel,
            None,
            Subject::ChannelId(id),
            vec![1, 2],
            GET_CHANNEL_STATS,
            p::GetChannelStatsRequest {
                channel_id: id,
                period,
            }
            .encode_to_vec(),
            p::GetChannelStatsResponse {
                coverage,
                freshness,
                stats: Some(p::ChannelStats {
                    subscribers: value(u64::MAX),
                    messages: withheld,
                }),
            }
            .encode_to_vec(),
        ),
        (
            GroupMessage,
            Some(42),
            Subject::Message(message),
            vec![4],
            GET_MESSAGE_STATS,
            p::GetMessageStatsRequest {
                message: Some(message),
                period,
            }
            .encode_to_vec(),
            p::GetMessageStatsResponse {
                coverage,
                freshness,
                stats: Some(p::MessageStats {
                    reactions: value(0),
                }),
            }
            .encode_to_vec(),
        ),
        (
            ChannelPoll,
            Some(43),
            Subject::Poll(poll),
            vec![7],
            GET_POLL_STATS,
            p::GetPollStatsRequest {
                poll: Some(poll),
                period,
            }
            .encode_to_vec(),
            p::GetPollStatsResponse {
                coverage,
                freshness,
                stats: Some(p::PollStats { voters: value(0) }),
            }
            .encode_to_vec(),
        ),
        (
            Daily,
            None,
            Subject::DailyId(id),
            vec![5],
            GET_DAILY_STATS,
            p::GetDailyStatsRequest {
                daily_id: id,
                period,
            }
            .encode_to_vec(),
            p::GetDailyStatsResponse {
                coverage,
                freshness,
                stats: Some(p::DailyStats {
                    publications: value(0),
                }),
            }
            .encode_to_vec(),
        ),
        (
            Post,
            None,
            Subject::PostId(id),
            vec![6],
            GET_POST_STATS,
            p::GetPostStatsRequest {
                post_id: id,
                period,
            }
            .encode_to_vec(),
            p::GetPostStatsResponse {
                coverage,
                freshness,
                stats: Some(p::PostStats { likes: value(0) }),
            }
            .encode_to_vec(),
        ),
    ] {
        let (c, host, mut calls) = connect(Arc::new(Storage::open_in_memory().unwrap())).await;
        let q = ReportQuery {
            subject: kind,
            room_id,
            ..query()
        };
        assert!(c
            .local_analytics(42, q, None)
            .await
            .unwrap()
            .access
            .is_none());
        let mut work = Box::pin(c.request_analytics_summary(42, q));
        access(&mut calls, &mut work, s, metrics.clone()).await;
        let (req, tx) = tokio::select! {
            result = &mut work => panic!("{result:?}"),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(req.method, path);
        assert_eq!(req.payload, request);
        tx.send(Outcome::Payload(response)).unwrap();
        work.await.unwrap();
        let first = c.local_analytics(42, q, None).await.unwrap();
        assert_eq!(
            first.values[0].count,
            Some(if kind == Channel { u64::MAX } else { 0 })
        );
        if matches!(kind, Group | Channel) {
            assert_eq!(first.values[1].count, None)
        }
        assert_eq!(
            first
                .summary
                .as_ref()
                .unwrap()
                .coverage
                .unwrap()
                .start
                .seconds,
            1234
        );
        assert_eq!(first, c.local_analytics(42, q, None).await.unwrap());
        assert!(c.analytics_current(42, first.revision));
        assert!(!c.analytics_current(43, first.revision));
        assert!(c.local_analytics(43, q, None).await.is_err());
        let mut denied = Box::pin(c.request_analytics_summary(42, q));
        access(&mut calls, &mut denied, s, metrics).await;
        let (req, tx) = tokio::select! {
            result = &mut denied => panic!("{result:?}"),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(req.method, path);
        assert_eq!(req.payload, request);
        tx.send(Outcome::Error(RpcError {
            code: ErrorCode::PermissionDenied as i32,
            message: "hidden".into(),
        }))
        .unwrap();
        assert!(matches!(denied.await, Err(TinkleError::Sync(_))));
        assert!(!c.analytics_current(42, first.revision));
        assert!(c.local_analytics(42, q, None).await.is_err());
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn analytics_late_delivery_and_detached_observers_never_restore_a_grant() {
    use p::update::Change;
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let q = query();
    for change in [
        Change::ChatMembersChanged(Default::default()),
        Change::PollChanged(Default::default()),
        Change::MessageEdited(Default::default()),
        Change::DailyRemoved(Default::default()),
        Change::PostRemoved(Default::default()),
        Change::MyEntitlementsChanged(Default::default()),
        Change::ReconciliationRequired(Default::default()),
    ] {
        let mut work = Box::pin(c.request_analytics_access(42, q));
        access(&mut calls, &mut work, Subject::PostId(i64::MAX), vec![6]).await;
        work.await.unwrap();
        let held = c.local_analytics(42, q, None).await.unwrap();
        assert!(c.analytics_current(42, held.revision));
        let mut detached = Box::pin(c.local_analytics(42, q, Some(held.revision)));
        let mut active = Box::pin(c.local_analytics(42, q, Some(held.revision)));
        assert!(futures_util::poll!(&mut detached).is_pending());
        assert!(futures_util::poll!(&mut active).is_pending());
        drop(detached);
        let update = p::Update {
            change: Some(change),
        };
        c.session_generation().unwrap().profile_hint(&[update]);
        assert!(!c.analytics_current(42, held.revision));
        let empty = timeout(WAIT, active).await.unwrap().unwrap();
        assert!(empty.access.is_none() && empty.revision > held.revision);
        assert!(calls.is_empty());
    }
    let mut held_access = Box::pin(c.request_analytics_access(42, q));
    let request = p::GetAnalyticsAccessRequest {
        subject: subject(Subject::PostId(i64::MAX)),
    };
    let tx = held(&mut calls, &mut held_access, GET_ANALYTICS_ACCESS, request).await;
    db.clear_principal(OWNER).unwrap();
    reply(
        tx,
        p::GetAnalyticsAccessResponse {
            metrics: vec![6],
            ..Default::default()
        },
    );
    assert!(held_access.await.is_err());
    assert!(c
        .local_analytics(42, q, None)
        .await
        .unwrap()
        .access
        .is_none());
    c.close().await;
    host.close().await;
    let (reopened, host, calls) = connect(db).await;
    assert!(reopened
        .local_analytics(42, q, None)
        .await
        .unwrap()
        .access
        .is_none());
    assert!(calls.is_empty());
    reopened.close().await;
    host.close().await;
}

#[tokio::test]
async fn analytics_refused_unavailable_and_malformed_do_not_publish() {
    let (c, host, mut calls) = connect(Arc::new(Storage::open_in_memory().unwrap())).await;
    let q = query();
    let s = Subject::PostId(i64::MAX);
    for outcome in [
        Outcome::Payload(
            p::GetPostStatsResponse {
                coverage: period(0, 10),
                freshness: fresh(),
                stats: Some(p::PostStats { likes: value(4) }),
            }
            .encode_to_vec()
            .repeat(2),
        ),
        Outcome::Payload(
            p::GetPostStatsResponse {
                coverage: period(0, 10),
                freshness: fresh(),
                stats: None,
            }
            .encode_to_vec(),
        ),
        Outcome::Payload(
            p::GetPostStatsResponse {
                coverage: None,
                freshness: fresh(),
                stats: Some(p::PostStats { likes: value(0) }),
            }
            .encode_to_vec(),
        ),
        Outcome::Error(RpcError {
            code: ErrorCode::NotFound as i32,
            message: "private".into(),
        }),
        Outcome::Error(RpcError {
            code: ErrorCode::Unavailable as i32,
            message: "private".into(),
        }),
    ] {
        let mut work = Box::pin(c.request_analytics_summary(42, q));
        access(&mut calls, &mut work, s, vec![6]).await;
        let request = p::GetPostStatsRequest {
            post_id: i64::MAX,
            period: period(0, 172800),
        };
        held(&mut calls, &mut work, GET_POST_STATS, request)
            .await
            .send(outcome)
            .unwrap();
        assert!(!work.await.unwrap_err().to_string().contains("private"));
        assert!(c
            .local_analytics(42, q, None)
            .await
            .unwrap()
            .access
            .is_none());
    }
    let mut work = Box::pin(c.request_analytics_series(42, q, ReportMetric::Likes));
    access(&mut calls, &mut work, s, vec![6]).await;
    reply(
        held(&mut calls, &mut work, GET_ANALYTICS_SERIES, start()).await,
        pending(60),
    );
    work.await.unwrap();
    tokio::time::sleep(Duration::from_millis(1050)).await;
    let mut resume = Box::pin(c.resume_analytics_series(42, q, ReportMetric::Likes));
    reply(
        held(
            &mut calls,
            &mut resume,
            GET_ANALYTICS_ACCESS,
            p::GetAnalyticsAccessRequest {
                subject: subject(s),
            },
        )
        .await,
        p::GetAnalyticsAccessResponse::default(),
    );
    resume.await.unwrap();
    let denied = c.local_analytics(42, q, None).await.unwrap();
    assert!(denied.access.unwrap().metrics.is_empty() && denied.chart.is_none());
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

fn start() -> p::GetAnalyticsSeriesRequest {
    p::GetAnalyticsSeriesRequest {
        source: Some(p::get_analytics_series_request::Source::Query(
            p::AnalyticsSeriesQuery {
                subject: subject(Subject::PostId(i64::MAX)),
                period: period(0, 172800),
                metric: 6,
                granularity: Some(1),
            },
        )),
    }
}
fn pending(seconds: u64) -> p::GetAnalyticsSeriesResponse {
    p::GetAnalyticsSeriesResponse {
        freshness: None,
        result: Some(p::get_analytics_series_response::Result::Pending(
            p::AnalyticsPending {
                token: vec![0, 255].into(),
                expires_at: Some((SystemTime::now() + Duration::from_secs(seconds)).into()),
                retry_after_seconds: 1,
            },
        )),
    }
}

#[tokio::test]
async fn analytics_series_distinguishes_clipped_points_from_private_or_missing_coverage() {
    use p::get_analytics_series_response::Result as Chart;
    let (c, host, mut calls) = connect(Arc::new(Storage::open_in_memory().unwrap())).await;
    let q = query();
    let withheld = Some(p::AnalyticsCount {
        result: Some(p::analytics_count::Result::Withheld(())),
    });
    let series = Chart::Series(p::AnalyticsSeries {
        coverage: period(700, 150000),
        buckets: vec![
            p::AnalyticsBucket {
                period: period(700, 86400),
                count: value(0),
            },
            p::AnalyticsBucket {
                period: period(86400, 150000),
                count: withheld,
            },
        ],
    });
    for (result, expected) in [
        (series, ChartState::Ready),
        (Chart::Unavailable(1), ChartState::Withheld),
        (Chart::Unavailable(2), ChartState::NoCoverage),
    ] {
        let mut work = Box::pin(c.request_analytics_series(42, q, ReportMetric::Likes));
        access(&mut calls, &mut work, Subject::PostId(i64::MAX), vec![6]).await;
        let mut freshness = fresh();
        if expected == ChartState::Withheld {
            freshness.as_mut().unwrap().data_through = None;
        }
        reply(
            held(&mut calls, &mut work, GET_ANALYTICS_SERIES, start()).await,
            p::GetAnalyticsSeriesResponse {
                result: Some(result),
                freshness,
            },
        );
        work.await.unwrap();
        let chart = c.local_analytics(42, q, None).await.unwrap().chart.unwrap();
        assert_eq!(chart.state, expected);
        assert!(chart.timing.is_some() && chart.expires_at.is_none());
        if expected == ChartState::Ready {
            assert_eq!(chart.points[0].count, Some(0));
            assert_eq!(chart.points[1].count, None);
        } else {
            assert!(chart.points.is_empty());
        }
        assert!(c
            .resume_analytics_series(42, q, ReportMetric::Likes)
            .await
            .is_err());
        assert!(calls.is_empty());
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn analytics_resume_cancel_denial_and_withdrawal() {
    let (c, host, mut calls) = connect(Arc::new(Storage::open_in_memory().unwrap())).await;
    let q = query();
    let metric = ReportMetric::Likes;
    let s = Subject::PostId(i64::MAX);
    let mut work = Box::pin(c.request_analytics_series(42, q, metric));
    access(&mut calls, &mut work, s, vec![6]).await;
    reply(
        held(&mut calls, &mut work, GET_ANALYTICS_SERIES, start()).await,
        pending(60),
    );
    work.await.unwrap();
    assert_eq!(
        c.local_analytics(42, q, None)
            .await
            .unwrap()
            .chart
            .unwrap()
            .state,
        ChartState::Pending
    );
    assert!(c.resume_analytics_series(42, q, metric).await.is_err());
    assert!(calls.is_empty());
    tokio::time::sleep(Duration::from_millis(1050)).await;
    assert!(c
        .resume_analytics_series(42, q, ReportMetric::Messages)
        .await
        .is_err());
    let mut resume = Box::pin(c.resume_analytics_series(42, q, metric));
    access(&mut calls, &mut resume, s, vec![6]).await;
    let token = p::GetAnalyticsSeriesRequest {
        source: Some(p::get_analytics_series_request::Source::PendingToken(
            vec![0, 255].into(),
        )),
    };
    reply(
        held(&mut calls, &mut resume, GET_ANALYTICS_SERIES, token).await,
        pending(2),
    );
    resume.await.unwrap();
    tokio::time::sleep(Duration::from_millis(2050)).await;
    assert!(c.resume_analytics_series(42, q, metric).await.is_err());
    assert!(c
        .local_analytics(42, q, None)
        .await
        .unwrap()
        .chart
        .is_none());
    let mut work = Box::pin(c.request_analytics_series(42, q, metric));
    access(&mut calls, &mut work, s, vec![6]).await;
    let tx = held(&mut calls, &mut work, GET_ANALYTICS_SERIES, start()).await;
    drop(work);
    let _ = tx.send(Outcome::Payload(pending(60).encode_to_vec()));
    assert!(c
        .local_analytics(42, q, None)
        .await
        .unwrap()
        .chart
        .is_none());
    for code in [ErrorCode::NotFound, ErrorCode::PermissionDenied] {
        let (c, host, mut calls) = connect(Arc::new(Storage::open_in_memory().unwrap())).await;
        let mut work = Box::pin(c.request_analytics_access(42, q));
        held(
            &mut calls,
            &mut work,
            GET_ANALYTICS_ACCESS,
            p::GetAnalyticsAccessRequest {
                subject: subject(s),
            },
        )
        .await
        .send(Outcome::Error(RpcError {
            code: code as i32,
            message: "private".into(),
        }))
        .unwrap();
        assert!(matches!(work.await, Err(TinkleError::Sync(_))));
        if code == ErrorCode::PermissionDenied {
            assert!(c.local_analytics(42, q, None).await.is_err());
        } else {
            assert!(c
                .local_analytics(42, q, None)
                .await
                .unwrap()
                .access
                .is_none());
        }
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
    let mut work = Box::pin(c.request_analytics_summary(42, q));
    access(&mut calls, &mut work, s, vec![6]).await;
    let tx = held(
        &mut calls,
        &mut work,
        GET_POST_STATS,
        p::GetPostStatsRequest {
            post_id: i64::MAX,
            period: period(0, 172800),
        },
    )
    .await;
    c.session_generation()
        .unwrap()
        .activity
        .withdraw(&[p::Update {
            change: Some(p::update::Change::MyEntitlementsChanged(Default::default())),
        }]);
    reply(
        tx,
        p::GetPostStatsResponse {
            coverage: period(1, 5),
            freshness: fresh(),
            stats: Some(p::PostStats { likes: value(9) }),
        },
    );
    assert!(work.await.is_err());
    assert!(c
        .local_analytics(42, q, None)
        .await
        .unwrap()
        .access
        .is_none());
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}
