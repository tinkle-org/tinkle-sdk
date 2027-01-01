use super::*;
use std::time::{Duration, SystemTime};
use tinkle_sdk_schema::methods::analyticsservice::*;

pub(super) fn read(method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
    use get_analytics_series_request::Source;
    use get_analytics_series_response::Result;
    let subject = Some(AnalyticsSubject {
        subject: Some(analytics_subject::Subject::PostId(i64::MAX)),
    });
    let time = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
    let period = Some(AnalyticsPeriod {
        start: time(86400),
        end: time(172800),
    });
    let coverage = Some(AnalyticsPeriod {
        start: time(86500),
        end: time(170000),
    });
    let freshness = Some(AnalyticsFreshness {
        generated_at: time(180000),
        data_through: time(171000),
    });
    let likes = Some(AnalyticsCount {
        result: Some(analytics_count::Result::Value(u64::MAX)),
    });
    Some(match method {
        GET_ANALYTICS_ACCESS
            if GetAnalyticsAccessRequest::decode(bytes).ok()?.subject
                == Some(AnalyticsSubject {
                    subject: Some(analytics_subject::Subject::PostId(41)),
                }) =>
        {
            payload(GetAnalyticsAccessResponse::default())
        }
        GET_ANALYTICS_ACCESS
            if GetAnalyticsAccessRequest::decode(bytes).ok()?.subject == subject =>
        {
            payload(GetAnalyticsAccessResponse {
                metrics: vec![6],
                granularities: vec![1],
                supported_period: coverage,
            })
        }
        GET_POST_STATS
            if GetPostStatsRequest::decode(bytes).ok()?
                == (GetPostStatsRequest {
                    post_id: i64::MAX,
                    period,
                }) =>
        {
            payload(GetPostStatsResponse {
                coverage,
                freshness,
                stats: Some(PostStats { likes }),
            })
        }
        GET_ANALYTICS_SERIES => match GetAnalyticsSeriesRequest::decode(bytes).ok()?.source? {
            Source::Query(q)
                if q == (AnalyticsSeriesQuery {
                    subject,
                    period,
                    metric: 6,
                    granularity: Some(1),
                }) =>
            {
                payload(GetAnalyticsSeriesResponse {
                    result: Some(Result::Pending(AnalyticsPending {
                        token: vec![0, 255].into(),
                        retry_after_seconds: 1,
                        expires_at: Some((SystemTime::now() + Duration::from_secs(60)).into()),
                    })),
                    freshness: None,
                })
            }
            Source::PendingToken(token) if token.as_ref() == [0, 255] => {
                payload(GetAnalyticsSeriesResponse {
                    result: Some(Result::Series(AnalyticsSeries {
                        coverage,
                        buckets: vec![AnalyticsBucket {
                            period: coverage,
                            count: likes,
                        }],
                    })),
                    freshness,
                })
            }
            _ => return None,
        },
        _ => return None,
    })
}
