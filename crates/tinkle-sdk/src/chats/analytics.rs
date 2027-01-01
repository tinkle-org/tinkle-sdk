//! Pull-only reports. No durable grant exists: keep a single bounded selection
//! on the admitted connection, fenced by the owner's SQLite revision.
use super::{closed, read_db, ChatScope, Client, LiveGeneration, TinkleError};
use prost_types::Timestamp;
use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};
use tinkle_sdk_schema::proto as p;
use tokio::{sync::watch, time::Instant};
use zeroize::Zeroizing;

mod validation;
use validation::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReportSubject {
    Group,
    Channel,
    GroupMessage,
    ChannelMessage,
    GroupPoll,
    ChannelPoll,
    Daily,
    Post,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReportMetric {
    Subscribers,
    Messages,
    Members,
    Reactions,
    Publications,
    Likes,
    Voters,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChartState {
    Pending,
    Ready,
    Withheld,
    NoCoverage,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReportQuery {
    pub subject: ReportSubject,
    pub subject_id: i64,
    pub room_id: Option<i64>,
    pub start_seconds: i64,
    pub end_seconds: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReportTime {
    pub seconds: i64,
    pub nanos: i32,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReportInterval {
    pub start: ReportTime,
    pub end: ReportTime,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportTiming {
    pub coverage: Option<ReportInterval>,
    pub generated_at: ReportTime,
    pub data_through: Option<ReportTime>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportValue {
    pub metric: ReportMetric,
    /// None means withheld. An unrequested metric has no row.
    pub count: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportPoint {
    pub interval: ReportInterval,
    pub count: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportChart {
    pub metric: ReportMetric,
    pub state: ChartState,
    pub timing: Option<ReportTiming>,
    pub points: Vec<ReportPoint>,
    pub retry_at: Option<ReportTime>,
    pub expires_at: Option<ReportTime>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportAccess {
    pub metrics: Vec<ReportMetric>,
    pub daily: bool,
    pub supported: Option<ReportInterval>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalAnalytics {
    pub revision: i64,
    pub access: Option<ReportAccess>,
    pub summary: Option<ReportTiming>,
    pub values: Vec<ReportValue>,
    pub chart: Option<ReportChart>,
}

type Result<T> = std::result::Result<T, TinkleError>;
fn invalid() -> TinkleError {
    TinkleError::Codec("invalid analytics report".into())
}

struct Pending {
    token: Zeroizing<Vec<u8>>,
    retry: Instant,
    expiry: Instant,
    absolute: ReportTime,
    cutoff: ReportTime,
}
impl Pending {
    fn expired(&self) -> bool {
        Instant::now() >= self.expiry || now() >= self.absolute
    }
}
#[derive(PartialEq, Eq)]
struct Fence {
    owner: i64,
    admission: (u64, u64, u64),
    cache: u64,
    revision: i64,
}
struct Entry {
    wake: watch::Receiver<()>,
    key: ReportQuery,
    fence: Fence,
    snapshot: LocalAnalytics,
    pending: Option<Pending>,
    retained: Instant,
}
#[derive(Default)]
struct State {
    revision: i64,
    entry: Option<Entry>,
}
fn next_revision() -> i64 {
    use std::sync::atomic::{AtomicI64, Ordering};
    static REVISION: AtomicI64 = AtomicI64::new(1);
    REVISION.fetch_add(1, Ordering::Relaxed)
}
#[derive(Default)]
pub(crate) struct Reports(watch::Sender<State>);
impl Reports {
    pub(crate) fn invalidate(&self) {
        self.0.send_modify(|s| {
            s.entry = None;
            s.revision = next_revision();
        });
    }

    // Expire even without a reader. A new selection or withdrawal wakes the
    // old timer; no task owns the client, the token or a socket.
    fn schedule_expiry(live: &Arc<LiveGeneration>, revision: i64, deadline: Instant) {
        let mut changes = live.activity.reports.0.subscribe();
        if changes.borrow().revision != revision {
            return;
        }
        let weak = Arc::downgrade(live);
        tokio::spawn(async move {
            tokio::select! {
                _ = changes.changed() => {},
                _ = tokio::time::sleep_until(deadline) => {
                    if let Some(live) = weak.upgrade() {
                        live.activity.reports.0.send_if_modified(|s| {
                            if s.revision != revision { return false }
                            s.entry = None;
                            s.revision = next_revision();
                            true
                        });
                    }
                }
            }
        });
    }
}

async fn fence(client: &Client, owner: i64, live: &Arc<LiveGeneration>) -> Result<Fence> {
    let scope = ChatScope::capture(
        client,
        owner,
        tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS,
    )?;
    let source = scope.check(client)?;
    let db = client.sqlite_storage().ok_or_else(closed)?;
    let principal = scope.principal.clone();
    let (cache, revision) = read_db(move || {
        let cache = db.cache_principal_incarnation(&principal)?;
        Ok((cache, db.chat_revision(&principal, cache, None)?))
    })
    .await?;
    if scope.check(client)? != source || !Arc::ptr_eq(live, &client.session_generation()?) {
        return Err(closed());
    }
    client
        .for_session_generation(live.clone())
        .check_read_owner(owner)?;
    Ok(Fence {
        owner,
        admission: scope.admission(),
        cache,
        revision: revision.ok_or_else(closed)?,
    })
}

enum Request {
    Access,
    Summary,
    Series(ReportMetric),
    Resume(ReportMetric),
}
impl Client {
    /// Final, non-I/O delivery check for a queued populated snapshot.
    pub fn analytics_current(&self, owner: i64, revision: i64) -> bool {
        let Ok(live) = self.session_generation() else {
            return false;
        };
        if self
            .for_session_generation(live.clone())
            .check_read_owner(owner)
            .is_err()
        {
            return false;
        }
        let state = live.activity.reports.0.borrow();
        state.revision == revision
            && state.entry.as_ref().is_some_and(|e| {
                e.fence.owner == owner
                    && self
                        .transfer_application_fence()
                        .is_ok_and(|(epoch, source)| {
                            (epoch, source) == (e.fence.admission.1, e.fence.admission.2)
                        })
                    && !e.expired()
                    && (e.snapshot.summary.is_none() || Instant::now() < e.retained)
                    && !e.wake.has_changed().unwrap_or(true)
            })
    }
    /// Local only. Supplying the last revision waits for a change, expiry or
    /// withdrawal. Each caller has its own cancellable waiter.
    pub async fn local_analytics(
        &self,
        owner: i64,
        query: ReportQuery,
        after: Option<i64>,
    ) -> Result<LocalAnalytics> {
        query.validate()?;
        let mut closed_scope = self.read_scope_closed.subscribe();
        let Ok(live) = self.session_generation() else {
            ChatScope::capture(
                self,
                owner,
                tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS,
            )?
            .check(self)?;
            return Ok(LocalAnalytics::default());
        };
        let reports = &live.activity.reports.0;
        let mut rx = reports.subscribe();
        let gone = self.owner_gone();
        let db = self.sqlite_storage().ok_or_else(closed)?;
        let mut wake = db.chat_wakes();
        loop {
            // Subscribe before checking the SQLite fence. An unrelated commit
            // may wake the waiter, but must not emit an unchanged revision.
            wake.borrow_and_update();
            let proof = fence(self, owner, &live).await?;
            reports.send_if_modified(|s| {
                let Some(e) = s.entry.as_mut() else {
                    return false;
                };
                if e.fence != proof || e.expired() {
                    s.entry = None;
                    s.revision = next_revision();
                    return true;
                }
                if !wake.has_changed().unwrap_or(true) {
                    e.wake = wake.clone();
                }
                false
            });
            {
                let state = rx.borrow_and_update();
                if after != Some(state.revision) {
                    let mut snapshot = state
                        .entry
                        .as_ref()
                        .filter(|e| e.key == query)
                        .map(|e| e.snapshot.clone())
                        .unwrap_or_default();
                    snapshot.revision = state.revision;
                    return Ok(snapshot);
                }
            }
            tokio::select! {
                biased;
                _ = closed_scope.changed() => return Err(closed()),
                _ = live.closed.cancelled() => return Err(closed()),
                _ = gone.cancelled() => return Err(closed()),
                result = rx.changed() => result.map_err(|_| closed())?,
                result = wake.changed() => result.map_err(|_| closed())?,
            }
        }
    }
    pub async fn request_analytics_access(&self, owner: i64, query: ReportQuery) -> Result<()> {
        self.report(owner, query, Request::Access).await
    }
    pub async fn request_analytics_summary(&self, owner: i64, query: ReportQuery) -> Result<()> {
        self.report(owner, query, Request::Summary).await
    }
    pub async fn request_analytics_series(
        &self,
        owner: i64,
        query: ReportQuery,
        metric: ReportMetric,
    ) -> Result<()> {
        self.report(owner, query, Request::Series(metric)).await
    }
    pub async fn resume_analytics_series(
        &self,
        owner: i64,
        query: ReportQuery,
        metric: ReportMetric,
    ) -> Result<()> {
        self.report(owner, query, Request::Resume(metric)).await
    }
    async fn report(&self, owner: i64, key: ReportQuery, request: Request) -> Result<()> {
        key.validate()?;
        if let Request::Series(metric) | Request::Resume(metric) = request {
            if !key.metrics().contains(&metric) {
                return Err(invalid());
            }
        }
        let live = self.session_generation()?;
        let (epoch, revision) = self.transfer_application_fence()?;
        let caller = self
            .for_application_scope(epoch, revision)
            .for_session_generation(live.clone());
        let reports = &live.activity.reports.0;
        let observed = reports.borrow().revision;
        let proof = fence(&caller, owner, &live).await?;
        let mut previous = None;
        let ticket = next_revision();
        // Retire before dispatch: cancellation, malformed replies and denial
        // cannot leave an earlier authorization visible or a token reusable.
        if !reports.send_if_modified(|s| {
            if s.revision != observed {
                return false;
            }
            if let Request::Resume(metric) = request {
                let Some(e) = s.entry.as_ref() else {
                    return false;
                };
                if e.key != key
                    || e.fence != proof
                    || e.expired()
                    || e.snapshot.chart.as_ref().is_none_or(|c| c.metric != metric)
                    || e.pending.as_ref().is_none_or(|p| Instant::now() < p.retry)
                {
                    return false;
                }
            }
            previous = s
                .entry
                .take()
                .filter(|e| e.key == key && e.fence == proof && !e.expired());
            s.revision = ticket;
            true
        }) {
            return Err(closed());
        }
        let subject = key.subject_ref()?;
        let access = match caller
            .analytics()
            .get_analytics_access(p::GetAnalyticsAccessRequest {
                subject: Some(subject),
            })
            .await
        {
            Ok(r) => key.access(r)?,
            Err(e) => return Err(sanitize(e)),
        };
        if fence(&caller, owner, &live).await? != proof || reports.borrow().revision != ticket {
            return Err(closed());
        }
        let mut entry = Entry {
            wake: caller.sqlite_storage().ok_or_else(closed)?.chat_wakes(),
            key,
            fence: proof,
            snapshot: LocalAnalytics::default(),
            pending: None,
            retained: Instant::now() + Duration::from_secs(60),
        };
        if !access.metrics.is_empty() {
            match request {
                Request::Access => {}
                Request::Summary => {
                    let (timing, mut values) =
                        key.summary(&caller, subject).await.map_err(sanitize)?;
                    values.retain(|v| access.metrics.contains(&v.metric));
                    entry.snapshot.summary = Some(timing);
                    entry.snapshot.values = values;
                }
                Request::Series(metric) | Request::Resume(metric) => {
                    if !access.daily || !access.metrics.contains(&metric) {
                        return Err(closed());
                    }
                    let prior = previous
                        .as_mut()
                        .filter(|e| e.snapshot.access.as_ref() == Some(&access));
                    let pending = if matches!(request, Request::Resume(_)) {
                        Some(
                            prior
                                .and_then(|e| e.pending.take())
                                .filter(|p| !p.expired())
                                .ok_or_else(closed)?,
                        )
                    } else {
                        None
                    };
                    let (chart, pending) = key
                        .series(&caller, subject, metric, pending)
                        .await
                        .map_err(sanitize)?;
                    if let Some(old) = previous.filter(|e| {
                        pending.is_none()
                            && e.snapshot.access.as_ref() == Some(&access)
                            && Instant::now() < e.retained
                    }) {
                        entry.snapshot.summary = old.snapshot.summary;
                        entry.snapshot.values = old.snapshot.values;
                        entry.retained = old.retained;
                    }
                    entry.snapshot.chart = Some(chart);
                    entry.pending = pending;
                }
            }
        }
        entry.snapshot.access = Some(access);
        let deadline = entry.pending.as_ref().map_or(entry.retained, |p| p.expiry);
        let published = next_revision();
        if fence(&caller, owner, &live).await? != entry.fence
            || !reports.send_if_modified(|s| {
                if s.revision != ticket || entry.expired() {
                    return false;
                }
                s.revision = published;
                s.entry = Some(entry);
                true
            })
        {
            return Err(closed());
        }
        Reports::schedule_expiry(&live, published, deadline);
        Ok(())
    }
}
impl Entry {
    fn expired(&self) -> bool {
        match &self.pending {
            Some(p) => p.expired(),
            None => Instant::now() >= self.retained,
        }
    }
}
fn denied(e: &TinkleError) -> bool {
    use syntra_core::ErrorCode;
    matches!(e.code(), ErrorCode::NotFound | ErrorCode::PermissionDenied)
}
fn sanitize(mut e: TinkleError) -> TinkleError {
    if let TinkleError::Syntra(syntra_core::error::SyntraError::Rpc { message, .. }) = &mut e {
        *message = "report request rejected".into();
    }
    if denied(&e) {
        closed()
    } else {
        e
    }
}
