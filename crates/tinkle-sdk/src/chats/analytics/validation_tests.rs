use super::*;
use p::get_analytics_series_response::Result as Outcome;

fn query() -> ReportQuery {
    ReportQuery {
        subject: Group,
        subject_id: 42,
        room_id: None,
        start_seconds: 0,
        end_seconds: 2 * DAY,
    }
}
fn stamp(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp { seconds, nanos: 0 })
}
fn range(start: i64, end: i64) -> Option<p::AnalyticsPeriod> {
    Some(p::AnalyticsPeriod {
        start: stamp(start),
        end: stamp(end),
    })
}
fn freshness() -> Option<p::AnalyticsFreshness> {
    Some(p::AnalyticsFreshness {
        generated_at: stamp(3 * DAY),
        data_through: stamp(2 * DAY),
    })
}
fn bucket(start: i64, end: i64, n: Option<u64>) -> p::AnalyticsBucket {
    use p::analytics_count::Result::*;
    p::AnalyticsBucket {
        period: range(start, end),
        count: Some(p::AnalyticsCount {
            result: Some(n.map_or(Withheld(()), Value)),
        }),
    }
}

#[test]
fn analytics_access_is_sorted_distinct_and_subject_specific() {
    let q = query();
    for days in [1, 90] {
        assert!(ReportQuery {
            end_seconds: days * DAY,
            ..q
        }
        .validate()
        .is_ok())
    }
    for end_seconds in [0, -DAY, DAY + 1, 91 * DAY, i64::MAX] {
        assert!(ReportQuery { end_seconds, ..q }.validate().is_err())
    }
    for subject in [GroupPoll, GroupMessage, ChannelPoll, ChannelMessage] {
        assert!(ReportQuery { subject, ..q }.validate().is_err());
        assert!(ReportQuery {
            subject,
            room_id: Some(8),
            ..q
        }
        .validate()
        .is_ok());
    }
    assert!(ReportQuery {
        room_id: Some(8),
        ..q
    }
    .validate()
    .is_err());
    assert!(q.access(Default::default()).unwrap().metrics.is_empty());
    for metrics in [vec![0], vec![1], vec![3, 2], vec![2, 2], vec![2, 4], vec![]] {
        assert!(q
            .access(p::GetAnalyticsAccessResponse {
                metrics,
                granularities: vec![1],
                supported_period: None
            })
            .is_err())
    }
    assert!(q
        .access(p::GetAnalyticsAccessResponse {
            metrics: vec![2],
            granularities: vec![1, 1],
            supported_period: None
        })
        .is_err());
}

#[test]
fn analytics_clipped_days_are_contiguous_and_have_complete_outcomes() {
    let q = query();
    let coverage = range(5, DAY + 20);
    let ready = |buckets| p::GetAnalyticsSeriesResponse {
        result: Some(Outcome::Series(p::AnalyticsSeries { coverage, buckets })),
        freshness: freshness(),
    };
    let a = bucket(5, DAY, Some(0));
    let b = bucket(DAY, DAY + 20, None);
    let (chart, pending) = q.chart(Messages, None, ready(vec![a, b])).unwrap();
    assert!(pending.is_none());
    assert_eq!(chart.state, ChartState::Ready);
    assert_eq!(chart.points[0].count, Some(0));
    assert_eq!(chart.points[1].count, None);
    for rows in [
        vec![],
        vec![b, a],
        vec![a],
        vec![a, b, b],
        vec![a, bucket(DAY - 1, DAY + 20, None)],
        vec![a, bucket(DAY + 1, DAY + 20, None)],
        vec![bucket(5, DAY + 20, None)],
        vec![a, p::AnalyticsBucket { count: None, ..b }],
    ] {
        assert!(q.chart(Messages, None, ready(rows)).is_err());
    }
    let mut stale = ready(vec![a, b]);
    stale.freshness.as_mut().unwrap().data_through = stamp(DAY);
    assert!(q.chart(Messages, None, stale).is_err());
    assert!(q.timing(coverage, None).is_err());
    for (generated_at, data_through) in [
        (None, None),
        (stamp(2 * DAY), None),
        (stamp(DAY), stamp(2 * DAY)),
        (stamp(3 * DAY), stamp(DAY)),
    ] {
        assert!(q
            .timing(
                coverage,
                Some(p::AnalyticsFreshness {
                    generated_at,
                    data_through
                })
            )
            .is_err());
    }
    assert!(q.timing(range(-1, DAY), freshness()).is_err());
    assert!(q.timing(range(DAY, DAY), freshness()).is_err());
    assert!(count(Messages, None).is_err());
    assert!(count(Messages, Some(Default::default())).is_err());
    assert!(count(Publications, bucket(0, DAY, Some(2)).count).is_err());
}

#[test]
fn analytics_terminal_reasons_and_deferred_cutoff() {
    let q = query();
    for (reason, state) in [(1, ChartState::Withheld), (2, ChartState::NoCoverage)] {
        let mut response = p::GetAnalyticsSeriesResponse {
            result: Some(Outcome::Unavailable(reason)),
            freshness: freshness(),
        };
        if reason == 1 {
            assert!(q.chart(Members, None, response.clone()).is_err())
        }
        response.freshness.as_mut().unwrap().data_through = None;
        let (chart, token) = q.chart(Members, None, response).unwrap();
        assert_eq!(chart.state, state);
        assert!(token.is_none());
    }
    let pending = || Pending {
        token: Zeroizing::new(vec![1]),
        retry: Instant::now(),
        expiry: Instant::now() + Duration::from_secs(120),
        absolute: ReportTime {
            seconds: now().seconds + 120,
            nanos: 0,
        },
        cutoff: ReportTime {
            seconds: DAY,
            nanos: 0,
        },
    };
    let response = p::GetAnalyticsSeriesResponse {
        result: Some(Outcome::Unavailable(2)),
        freshness: freshness(),
    };
    assert!(q.chart(Members, Some(pending()), response).is_err());
    for (length, delay, expiry) in [
        (0, 1, 10),
        (257, 1, 10),
        (1, 0, 10),
        (1, 61, 120),
        (1, 1, 901),
        (1, 4, 3),
    ] {
        let response = p::GetAnalyticsSeriesResponse {
            result: Some(Outcome::Pending(p::AnalyticsPending {
                token: vec![1; length].into(),
                retry_after_seconds: delay,
                expires_at: stamp(now().seconds + expiry),
            })),
            freshness: None,
        };
        assert!(q.chart(Messages, None, response).is_err());
    }
}
