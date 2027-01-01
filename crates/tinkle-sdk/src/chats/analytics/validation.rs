use super::*;
use p::analytics_subject::Subject;
use ReportMetric::*;
use ReportSubject::*;

const DAY: i64 = 86_400;
#[cfg(test)]
#[path = "validation_tests.rs"]
mod tests;
pub(super) fn now() -> ReportTime {
    let t = Timestamp::from(SystemTime::now());
    ReportTime {
        seconds: t.seconds,
        nanos: t.nanos,
    }
}
fn time(t: Timestamp) -> Result<ReportTime> {
    if !(-62135596800..=253402300799).contains(&t.seconds) || !(0..1_000_000_000).contains(&t.nanos)
    {
        return Err(invalid());
    }
    Ok(ReportTime {
        seconds: t.seconds,
        nanos: t.nanos,
    })
}
fn interval(range: p::AnalyticsPeriod) -> Result<ReportInterval> {
    let start = time(range.start.ok_or_else(invalid)?)?;
    let end = time(range.end.ok_or_else(invalid)?)?;
    if start >= end {
        return Err(invalid());
    }
    Ok(ReportInterval { start, end })
}
fn count(metric: ReportMetric, c: Option<p::AnalyticsCount>) -> Result<Option<u64>> {
    use p::analytics_count::Result::*;
    match c.and_then(|c| c.result) {
        Some(Value(n)) if metric != Publications || n <= 1 => Ok(Some(n)),
        Some(Withheld(())) => Ok(None),
        _ => Err(invalid()),
    }
}
impl ReportMetric {
    fn wire(self) -> i32 {
        use p::AnalyticsMetric as M;
        (match self {
            Subscribers => M::Subscribers,
            Messages => M::Messages,
            Members => M::Members,
            Reactions => M::Reactions,
            Publications => M::Publications,
            Likes => M::Likes,
            Voters => M::Voters,
        }) as i32
    }
}
impl ReportQuery {
    pub(super) fn metrics(self) -> &'static [ReportMetric] {
        match self.subject {
            Channel => &[Subscribers, Messages],
            Group => &[Messages, Members],
            GroupMessage | ChannelMessage => &[Reactions],
            GroupPoll | ChannelPoll => &[Voters],
            Daily => &[Publications],
            Post => &[Likes],
        }
    }
    pub(super) fn subject_ref(self) -> Result<p::AnalyticsSubject> {
        use p::room_query_target::Room;
        let id = self.subject_id;
        if id <= 0 || self.room_id.is_some_and(|id| id <= 0) {
            return Err(invalid());
        }
        let subject = match (self.subject, self.room_id) {
            (Group, None) => Subject::GroupId(id),
            (Channel, None) => Subject::ChannelId(id),
            (Daily, None) => Subject::DailyId(id),
            (Post, None) => Subject::PostId(id),
            (kind @ (GroupMessage | ChannelMessage | GroupPoll | ChannelPoll), Some(room)) => {
                let target = if matches!(kind, GroupMessage | GroupPoll) {
                    Room::ChatId(room)
                } else {
                    Room::ChannelId(room)
                };
                let message = p::AnalyticsMessageRef {
                    target: Some(p::RoomQueryTarget { room: Some(target) }),
                    message_id: id,
                };
                if matches!(kind, GroupPoll | ChannelPoll) {
                    Subject::Poll(message)
                } else {
                    Subject::Message(message)
                }
            }
            _ => return Err(invalid()),
        };
        Ok(p::AnalyticsSubject {
            subject: Some(subject),
        })
    }
    pub(super) fn validate(self) -> Result<()> {
        self.subject_ref()?;
        if self.start_seconds < -62135596800
            || self.end_seconds > (now().seconds.div_euclid(DAY) + 1) * DAY
            || self.start_seconds % DAY != 0
            || self.end_seconds % DAY != 0
            || !self
                .end_seconds
                .checked_sub(self.start_seconds)
                .is_some_and(|n| (DAY..=90 * DAY).contains(&n))
        {
            return Err(invalid());
        }
        Ok(())
    }
    fn period(self) -> Option<p::AnalyticsPeriod> {
        Some(p::AnalyticsPeriod {
            start: Some(Timestamp {
                seconds: self.start_seconds,
                nanos: 0,
            }),
            end: Some(Timestamp {
                seconds: self.end_seconds,
                nanos: 0,
            }),
        })
    }
    pub(super) fn access(self, r: p::GetAnalyticsAccessResponse) -> Result<ReportAccess> {
        let metrics: Vec<_> = self
            .metrics()
            .iter()
            .copied()
            .filter(|m| r.metrics.contains(&m.wire()))
            .collect();
        if !metrics.iter().map(|m| m.wire()).eq(r.metrics)
            || (!r.granularities.is_empty()
                && r.granularities != [p::AnalyticsGranularity::Day as i32])
            || (metrics.is_empty() && (!r.granularities.is_empty() || r.supported_period.is_some()))
        {
            return Err(invalid());
        }
        Ok(ReportAccess {
            metrics,
            daily: !r.granularities.is_empty(),
            supported: r.supported_period.map(interval).transpose()?,
        })
    }
    fn timing(
        self,
        coverage: Option<p::AnalyticsPeriod>,
        fresh: Option<p::AnalyticsFreshness>,
    ) -> Result<ReportTiming> {
        let f = fresh.ok_or_else(invalid)?;
        let generated_at = time(f.generated_at.ok_or_else(invalid)?)?;
        let data_through = f.data_through.map(time).transpose()?;
        let coverage = coverage.map(interval).transpose()?;
        if generated_at > now()
            || data_through.is_some_and(|t| t > generated_at)
            || coverage.is_some_and(|c| {
                c.start.seconds < self.start_seconds
                    || c.end
                        > (ReportTime {
                            seconds: self.end_seconds,
                            nanos: 0,
                        })
                    || data_through.is_none_or(|t| c.end > t)
            })
        {
            return Err(invalid());
        }
        Ok(ReportTiming {
            coverage,
            generated_at,
            data_through,
        })
    }
    pub(super) async fn summary(
        self,
        c: &Client,
        subject: p::AnalyticsSubject,
    ) -> Result<(ReportTiming, Vec<ReportValue>)> {
        let api = c.analytics();
        let period = self.period();
        let (coverage, freshness, counts) = match subject.subject.ok_or_else(invalid)? {
            Subject::GroupId(group_id) => {
                let r = api
                    .get_group_stats(p::GetGroupStatsRequest { group_id, period })
                    .await?;
                let s = r.stats.ok_or_else(invalid)?;
                (r.coverage, r.freshness, vec![s.messages, s.members])
            }
            Subject::ChannelId(channel_id) => {
                let r = api
                    .get_channel_stats(p::GetChannelStatsRequest { channel_id, period })
                    .await?;
                let s = r.stats.ok_or_else(invalid)?;
                (r.coverage, r.freshness, vec![s.subscribers, s.messages])
            }
            Subject::Message(message) => {
                let r = api
                    .get_message_stats(p::GetMessageStatsRequest {
                        message: Some(message),
                        period,
                    })
                    .await?;
                (
                    r.coverage,
                    r.freshness,
                    vec![r.stats.ok_or_else(invalid)?.reactions],
                )
            }
            Subject::Poll(poll) => {
                let r = api
                    .get_poll_stats(p::GetPollStatsRequest {
                        poll: Some(poll),
                        period,
                    })
                    .await?;
                (
                    r.coverage,
                    r.freshness,
                    vec![r.stats.ok_or_else(invalid)?.voters],
                )
            }
            Subject::DailyId(daily_id) => {
                let r = api
                    .get_daily_stats(p::GetDailyStatsRequest { daily_id, period })
                    .await?;
                (
                    r.coverage,
                    r.freshness,
                    vec![r.stats.ok_or_else(invalid)?.publications],
                )
            }
            Subject::PostId(post_id) => {
                let r = api
                    .get_post_stats(p::GetPostStatsRequest { post_id, period })
                    .await?;
                (
                    r.coverage,
                    r.freshness,
                    vec![r.stats.ok_or_else(invalid)?.likes],
                )
            }
        };
        let timing = self.timing(coverage, freshness)?;
        let mut values = vec![];
        for (&metric, c) in self.metrics().iter().zip(counts) {
            let count = count(metric, c)?;
            if timing.coverage.is_none() && count.is_some() {
                return Err(invalid());
            }
            values.push(ReportValue { metric, count });
        }
        Ok((timing, values))
    }
    pub(super) async fn series(
        self,
        c: &Client,
        subject: p::AnalyticsSubject,
        metric: ReportMetric,
        prior: Option<Pending>,
    ) -> Result<(ReportChart, Option<Pending>)> {
        use p::get_analytics_series_request::Source;
        let source = match &prior {
            Some(p) => Source::PendingToken(p.token.to_vec().into()),
            None => Source::Query(p::AnalyticsSeriesQuery {
                subject: Some(subject),
                metric: metric.wire(),
                period: self.period(),
                granularity: Some(p::AnalyticsGranularity::Day as i32),
            }),
        };
        let r = c
            .analytics()
            .get_analytics_series(p::GetAnalyticsSeriesRequest {
                source: Some(source),
            })
            .await?;
        self.chart(metric, prior, r)
    }
    fn chart(
        self,
        metric: ReportMetric,
        prior: Option<Pending>,
        r: p::GetAnalyticsSeriesResponse,
    ) -> Result<(ReportChart, Option<Pending>)> {
        use p::get_analytics_series_response::Result::*;
        let current = now();
        let instant = Instant::now();
        if prior.as_ref().is_some_and(super::Pending::expired) {
            return Err(closed());
        }
        let mut chart = ReportChart {
            metric,
            state: ChartState::Pending,
            timing: None,
            points: vec![],
            retry_at: None,
            expires_at: None,
        };
        let timing = match r.result.ok_or_else(invalid)? {
            Pending(deferred) => {
                let end = time(deferred.expires_at.ok_or_else(invalid)?)?;
                let delay = i64::from(deferred.retry_after_seconds);
                let retry = ReportTime {
                    seconds: current.seconds + delay,
                    ..current
                };
                let cutoff = prior.as_ref().map_or(current, |p| p.cutoff);
                if r.freshness.is_some()
                    || !(1..=256).contains(&deferred.token.len())
                    || !(1..=60).contains(&delay)
                    || end <= retry
                    || end
                        > (ReportTime {
                            seconds: cutoff.seconds + 900,
                            ..cutoff
                        })
                {
                    return Err(invalid());
                }
                let remaining = (end.seconds - current.seconds) * 1_000_000_000
                    + i64::from(end.nanos - current.nanos);
                let expiry = instant + Duration::from_nanos(remaining as u64);
                chart.expires_at = Some(end);
                chart.retry_at = Some(retry);
                let pending = super::Pending {
                    token: Zeroizing::new(deferred.token.to_vec()),
                    retry: instant + Duration::from_secs(delay as u64),
                    expiry,
                    absolute: end,
                    cutoff,
                };
                return Ok((chart, Some(pending)));
            }
            Series(data) => {
                let timing = self.timing(data.coverage, r.freshness)?;
                let coverage = timing.coverage.ok_or_else(invalid)?;
                let mut cursor = coverage.start;
                let mut published = false;
                for bucket in data.buckets {
                    let interval = interval(bucket.period.ok_or_else(invalid)?)?;
                    let midnight = ReportTime {
                        seconds: (cursor.seconds.div_euclid(DAY) + 1) * DAY,
                        nanos: 0,
                    };
                    if interval.start != cursor || interval.end != midnight.min(coverage.end) {
                        return Err(invalid());
                    }
                    let count = count(metric, bucket.count)?;
                    if metric == Publications && count == Some(1) {
                        if published {
                            return Err(invalid());
                        }
                        published = true;
                    }
                    chart.points.push(ReportPoint { interval, count });
                    cursor = interval.end;
                }
                if cursor != coverage.end {
                    return Err(invalid());
                }
                chart.state = ChartState::Ready;
                timing
            }
            Unavailable(reason) => {
                use p::AnalyticsSeriesUnavailableReason as Reason;
                let timing = self.timing(None, r.freshness)?;
                chart.state = match Reason::try_from(reason) {
                    Ok(Reason::Withheld) if timing.data_through.is_none() => ChartState::Withheld,
                    Ok(Reason::NoCoverage) => ChartState::NoCoverage,
                    _ => return Err(invalid()),
                };
                timing
            }
        };
        // Pending conveys no watermark. The initial deferral is the latest
        // possible cutoff; exact equality is enforced by the token issuer.
        if prior.is_some_and(|p| timing.data_through.is_some_and(|t| t > p.cutoff)) {
            return Err(invalid());
        }
        chart.timing = Some(timing);
        Ok((chart, None))
    }
}
