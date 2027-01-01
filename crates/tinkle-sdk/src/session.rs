//! Queryable account lifecycle, distinct from connectivity notifications.

use crate::liveness::LiveGeneration;
use crate::{Client, TinkleError};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};
use syntra_runtime::CancelToken;
use tokio::sync::{mpsc, watch, Notify};

/// Current transport availability; loss alone says nothing about retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionNetwork {
    /// A live encrypted connection is available.
    Available,
    /// No usable connection is currently observed.
    Unavailable,
}

/// What this coordinator knows about its current authorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionAuthorization {
    /// No current authenticated Returning proof, or an account RPC was denied.
    Unknown,
    /// The current Returning channel authenticated successfully.
    Active,
    /// This coordinator has irreversibly fenced local authorization.
    SignedOut,
}

/// Retained local cleanup progress; separate from remote revocation confirmation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SessionCleanup {
    /// Local sign-out has not started.
    #[default]
    NotStarted,
    /// An independently owned cleanup attempt is running.
    Pending,
    /// Every required local step acknowledged completion.
    Complete,
    /// Local cleanup needs a retry; authorization remains fenced.
    Failed,
}

/// Account lifecycle query. No error code or network loss implies retirement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionStatus {
    /// Availability of the current foreground transport.
    pub network: SessionNetwork,
    /// Current authorization knowledge, including irreversible local sign-out.
    pub authorization: SessionAuthorization,
    /// Progress of acknowledged local cleanup.
    pub cleanup: SessionCleanup,
    /// All bound hosts support conditional writes and durable cleanup tombstones.
    /// Restart-safe completion requires this and cleanup == Complete.
    pub restart_safe_store: bool,
    /// Last independent enrollment observation; it never confirms a Logout invocation.
    pub enrollment_observation: crate::EnrollmentObservation,
}

/// Immutable first cause of this Client's irreversible authorization fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionSignOutReason {
    /// The host requested local sign-out.
    SelfLogout,
    /// Exact, current authority evidence permanently retired this enrollment.
    SessionRetired,
    /// Server confirmed deletion of this account on its bound Returning connection.
    AccountDeleted,
}

/// Retained account projection. None means no current review snapshot, not an empty list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionState {
    /// Monotonic local projection revision; it is not a server journal checkpoint.
    pub revision: u64,
    /// The same authoritative status returned by Client::session_status.
    pub status: SessionStatus,
    /// First sign-out cause, retained through cleanup failure and retries.
    pub reason: Option<SessionSignOutReason>,
    /// Complete GetSessions snapshot, never synthesized from a hint or confirmation reply.
    pub sessions: Option<Vec<tinkle_sdk_schema::proto::Session>>,
}

/// Retained authorization and local cleanup, without device-review data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionAuthorizationState {
    /// Current authorization knowledge. Unknown is not a sign-out.
    pub authorization: SessionAuthorization,
    /// First terminal cause, if one has been established.
    pub reason: Option<SessionSignOutReason>,
    /// Progress of local cleanup, independent of transport availability.
    pub cleanup: SessionCleanup,
}

impl From<&SessionState> for SessionAuthorizationState {
    fn from(state: &SessionState) -> Self {
        Self {
            authorization: state.status.authorization,
            reason: state.reason,
            cleanup: state.status.cleanup,
        }
    }
}

/// A latest-value observer that does not own the client or consume its device-review stream.
pub struct SessionAuthorizationSubscription {
    receiver: tokio::sync::Mutex<watch::Receiver<SessionAuthorizationState>>,
    stopped: CancelToken,
    closed: CancelToken,
    gone: CancelToken,
}

impl SessionAuthorizationSubscription {
    /// Read the initial/latest state or wait for a change. Slow readers may skip intermediate states.
    /// Closing the client or stopping this observer ends the stream, not account authorization.
    pub async fn next(&self) -> Option<SessionAuthorizationState> {
        let mut receiver = tokio::select! { biased;
            _ = self.ended() => return None,
            receiver = self.receiver.lock() => receiver,
        };
        tokio::select! { biased;
            _ = self.ended() => return None,
            result = receiver.changed() => result.ok()?,
        }
        let state = *receiver.borrow_and_update();
        Some(state)
    }

    /// Stop only this observer and wake pending reads.
    pub fn stop(&self) {
        self.stopped.cancel();
    }

    async fn ended(&self) {
        tokio::select! {
            _ = self.stopped.cancelled() => {},
            _ = self.closed.cancelled() => {},
            _ = self.gone.cancelled() => {},
        }
    }
}

/// Typed, bounded ingress to the sole serialized account reducer.
enum Transition {
    Network(Arc<LiveGeneration>, bool),
    Authentication(bool),
    Denial(Arc<LiveGeneration>),
    ReviewSourceRetired(u64),
    RecipientWithdrawal(Arc<LiveGeneration>),
    SignedOut(SessionSignOutReason),
    Cleanup(SessionCleanup),
    Store(bool),
    Observation(crate::EnrollmentObservation),
    Review(
        Arc<LiveGeneration>,
        u64,
        Vec<tinkle_sdk_schema::proto::Session>,
    ),
    Dirty(Option<Arc<LiveGeneration>>),
    CommandStarted(Arc<LiveGeneration>),
}

/// The caller may drop its future after the server has performed the command.
/// Leave a read due on the original account, never a second command.
pub(crate) struct CommandReview<'a> {
    caller: &'a Client,
    generation: &'a Arc<LiveGeneration>,
}

impl Drop for CommandReview<'_> {
    fn drop(&mut self) {
        if self.caller.transfer_application_fence().is_ok()
            && self.caller.session_state.active_on(self.generation)
        {
            self.caller
                .session_state
                .dirty(Some(self.generation.clone()));
        }
    }
}

/// Single latest-value mailbox: slow consumers coalesce revisions, never terminal state.
struct Mailbox {
    latest: Mutex<Option<SessionState>>,
    changed: Notify,
    stopped: CancelToken,
}

/// One application consumer, independent of Client ownership and network workers.
pub struct SessionStateSubscription {
    mailbox: Arc<Mailbox>,
    gone: CancelToken,
    next_lock: tokio::sync::Mutex<()>,
}

impl SessionStateSubscription {
    /// Await the initial/current snapshot or a newer revision. Cancellation consumes nothing.
    pub async fn next(&self) -> Option<SessionState> {
        let _single = tokio::select! { biased;
            _ = self.mailbox.stopped.cancelled() => return None,
            _ = self.gone.cancelled() => return None,
            guard = self.next_lock.lock() => guard,
        };
        loop {
            let changed = self.mailbox.changed.notified();
            if self.mailbox.stopped.is_cancelled() || self.gone.is_cancelled() {
                return None;
            }
            if let Some(state) = self
                .mailbox
                .latest
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            {
                return Some(state);
            }
            tokio::select! { biased;
                _ = self.mailbox.stopped.cancelled() => return None,
                _ = self.gone.cancelled() => return None,
                _ = changed => {},
            }
        }
    }

    /// Release the single-consumer slot immediately and unblock all pending next calls.
    pub fn stop(&self) {
        self.mailbox.stopped.cancel();
    }
}

impl Drop for SessionStateSubscription {
    /// Dropping a subscription has the same local effect as stop, never protocol cancellation.
    fn drop(&mut self) {
        self.stop();
    }
}

/// Client-lifetime MPSC owner. Its reducer never awaits I/O or a consumer.
/// Producers drain under one short lock so even a synchronous security fence is
/// immediately reflected in queries. There is no detached lifecycle task to self-join.
pub(crate) struct SessionCoordinator {
    tx: mpsc::Sender<Transition>,
    owner: Mutex<Reducer>,
    review_wake: Notify,
    review_task: Mutex<Option<crate::liveness::AbortTask>>,
}

/// Only this owner consumes ingress, assigns revisions, and registers consumers.
struct Reducer {
    denied: bool,
    rx: mpsc::Receiver<Transition>,
    state: SessionState,
    generation: Option<Arc<LiveGeneration>>,
    // Only the last call-authorized owner survives a socket loss; never carry call state forward.
    last_call_owner: Option<i64>,
    consumer: Weak<Mailbox>,
    authorization: watch::Sender<SessionAuthorizationState>,
    authorization_closed: CancelToken,
    dirty: bool,
    demand: u64,
    preference_epoch: u128,
}

impl SessionCoordinator {
    /// Fence older reads immediately, but don't issue a speculative pre-commit fetch.
    pub(crate) fn begin_command<'a>(
        &self,
        caller: &'a Client,
        generation: &'a Arc<LiveGeneration>,
    ) -> CommandReview<'a> {
        self.submit(Transition::CommandStarted(generation.clone()));
        CommandReview { caller, generation }
    }

    /// Allocate bounded ingress without requiring an entered async runtime at construction.
    pub(crate) fn new(signed_out: bool) -> Arc<Self> {
        let (tx, rx) = mpsc::channel(1);
        let authorization = if signed_out {
            SessionAuthorization::SignedOut
        } else {
            SessionAuthorization::Unknown
        };
        Arc::new(Self {
            tx,
            owner: Mutex::new(Reducer {
                denied: false,
                rx,
                state: SessionState {
                    revision: 0,
                    reason: None,
                    sessions: None,
                    status: SessionStatus {
                        network: SessionNetwork::Unavailable,
                        authorization,
                        cleanup: SessionCleanup::NotStarted,
                        restart_safe_store: false,
                        enrollment_observation: crate::EnrollmentObservation::NotObserved,
                    },
                },
                generation: None,
                last_call_owner: None,
                consumer: Weak::new(),
                authorization: watch::channel(SessionAuthorizationState {
                    authorization,
                    reason: None,
                    cleanup: SessionCleanup::NotStarted,
                })
                .0,
                authorization_closed: CancelToken::new(),
                dirty: false,
                demand: 0,
                preference_epoch: 0,
            }),
            review_wake: Notify::new(),
            review_task: Mutex::new(None),
        })
    }

    fn subscribe_authorization(&self, gone: CancelToken) -> SessionAuthorizationSubscription {
        let owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        let mut receiver = owner.authorization.subscribe();
        receiver.mark_changed();
        SessionAuthorizationSubscription {
            receiver: tokio::sync::Mutex::new(receiver),
            stopped: CancelToken::new(),
            closed: owner.authorization_closed.clone(),
            gone,
        }
    }

    /// Local readers recheck scope after authorization changes. This does not
    /// occupy the device review mailbox or request a review.
    pub(crate) fn authorization_changes(&self) -> watch::Receiver<SessionAuthorizationState> {
        self.owner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .authorization
            .subscribe()
    }

    /// Every producer uses the same bounded MPSC ingress and serialized drain.
    fn submit(&self, transition: Transition) {
        let mut owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        // The sole consumer drains before releasing the lock: capacity is always
        // available, with no allocation or async admission wait for security events.
        if let Err(error) = self.tx.try_send(transition) {
            // Preserve FIFO even if an already accepted producer filled ingress.
            while let Ok(accepted) = owner.rx.try_recv() {
                owner.apply(accepted);
            }
            owner.apply(error.into_inner());
        }
        while let Ok(transition) = owner.rx.try_recv() {
            owner.apply(transition);
        }
        drop(owner);
        self.review_wake.notify_one();
    }

    /// Snapshot and registration share the reducer lock; an update cannot fall between them.
    fn subscribe(&self, gone: CancelToken) -> Result<SessionStateSubscription, TinkleError> {
        let mut owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        if owner
            .consumer
            .upgrade()
            .is_some_and(|consumer| !consumer.stopped.is_cancelled())
        {
            return Err(TinkleError::Subscription(
                "session state already has an active consumer".into(),
            ));
        }
        let mailbox = Arc::new(Mailbox {
            latest: Mutex::new(Some(owner.state.clone())),
            changed: Notify::new(),
            stopped: CancelToken::new(),
        });
        owner.consumer = Arc::downgrade(&mailbox);
        Ok(SessionStateSubscription {
            mailbox,
            gone,
            next_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// Inspect retained state without network/storage access or a lifecycle queue wait.
    #[cfg(test)]
    fn snapshot(&self) -> SessionState {
        self.owner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .state
            .clone()
    }
    /// Status queries do not clone or allocate the retained review list.
    fn status(&self) -> SessionStatus {
        self.owner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .state
            .status
            .clone()
    }
    /// Lifecycle termination releases a foreign next waiter without destroying retained state.
    pub(crate) fn stop_consumer(&self) {
        let mut owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(consumer) = owner.consumer.upgrade() {
            consumer.stopped.cancel();
        }
        std::mem::take(&mut owner.authorization_closed).cancel();
    }
    /// Capture identity only, never credentials, for current-channel denial handling.
    pub(crate) fn generation(&self) -> Option<Arc<LiveGeneration>> {
        self.owner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generation
            .clone()
    }
    pub(crate) fn active_on(&self, generation: &Arc<LiveGeneration>) -> bool {
        let owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        owner.active_on(generation)
    }

    /// An accepted command can finish after transport loss, but not denial or replacement.
    pub(crate) fn accepts_command_reply(&self, generation: &Arc<LiveGeneration>) -> bool {
        let owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        owner.matches(generation) && !owner.denied && owner.state.reason.is_none()
    }

    pub(crate) fn review_current(&self, generation: &Arc<LiveGeneration>, demand: u64) -> bool {
        let owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        owner.active_on(generation) && owner.demand == demand && !owner.dirty
    }

    // An outstanding review makes the prior snapshot stale even before SQLite withdrawal.
    pub(crate) fn preference_epoch(&self, generation: &Arc<LiveGeneration>) -> Option<(u128, u64)> {
        let owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        owner
            .active_on(generation)
            .then_some((owner.preference_epoch, owner.demand))
    }

    /// Called once at socket installation, after the Returning proof becomes active.
    pub(crate) fn replaces_call_connection(
        &self,
        generation: &Arc<LiveGeneration>,
        user: i64,
    ) -> bool {
        let mut owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        if !owner.matches(generation)
            || owner.state.status.authorization != SessionAuthorization::Active
        {
            return false;
        }
        owner.last_call_owner.replace(user) == Some(user)
    }
    /// Update only a matching socket; delayed disconnects cannot retire a successor.
    pub(crate) fn network(&self, generation: Arc<LiveGeneration>, available: bool) {
        self.submit(Transition::Network(generation, available));
    }
    /// Withdraw authentication on denial; only connection establishment grants it.
    pub(crate) fn authentication(&self, known: bool) {
        self.submit(Transition::Authentication(known));
    }
    /// A late denial cannot withdraw a successor connection's authorization knowledge.
    pub(crate) fn denial(&self, generation: Arc<LiveGeneration>) {
        self.submit(Transition::Denial(generation));
    }
    /// A source can be withdrawn while the old transport is still draining.
    pub(crate) fn retire_review_source(&self, revision: u64) {
        self.submit(Transition::ReviewSourceRetired(revision));
    }
    /// Offline access must distinguish a known denial from ordinary disconnection.
    pub(crate) fn denied(&self) -> bool {
        self.owner.lock().unwrap_or_else(|e| e.into_inner()).denied
    }

    #[cfg(test)]
    pub(crate) fn authenticated(&self) -> bool {
        self.snapshot().status.authorization == SessionAuthorization::Active
    }
    /// Record the first fence cause before any cleanup await.
    pub(crate) fn signed_out(&self, reason: SessionSignOutReason) {
        self.submit(Transition::SignedOut(reason));
    }
    /// Publish independently owned cleanup progress, including failures and retries.
    pub(crate) fn cleanup(&self, status: SessionCleanup) {
        self.submit(Transition::Cleanup(status));
    }
    /// Publish the protected namespace's conditional-cleanup capability.
    pub(crate) fn store(&self, safe: bool) {
        self.submit(Transition::Store(safe));
    }
    /// Record negative-only evidence separately from cleanup and authorization.
    pub(crate) fn observation(&self, value: crate::EnrollmentObservation) {
        self.submit(Transition::Observation(value));
    }
    /// Coalesce hints; a hint received during a fetch leaves another fetch due.
    pub(crate) fn dirty(&self, generation: Option<Arc<LiveGeneration>>) {
        self.submit(Transition::Dirty(generation));
    }

    /// Slot 12 was withdrawn. Supersede the retained review and any in-flight
    /// reply before waking the same generation's review worker.
    pub(crate) fn withdraw_recipient(&self, generation: Arc<LiveGeneration>) {
        self.submit(Transition::RecipientWithdrawal(generation));
    }

    /// Start one supervised read worker. It never retains the host ownership anchor.
    pub(crate) fn start_review(self: &Arc<Self>, client: &Client) {
        let mut task = self.review_task.lock().unwrap_or_else(|e| e.into_inner());
        if task.is_some() {
            return;
        }
        let caller = client.background_clone();
        let gone = client.owner_gone();
        let coordinator = self.clone();
        *task = Some(crate::liveness::AbortTask::new(tokio::spawn(async move {
            tokio::select! { biased;
                _ = gone.cancelled() => {},
                _ = coordinator.review_loop(caller) => {},
            }
        })));
    }

    // Retry with a new preflight and read, never a reply captured before a missing fence.
    async fn retry_review(
        &self,
        generation: &Arc<LiveGeneration>,
        demand: u64,
        attempt: u32,
    ) -> bool {
        if attempt >= 3 {
            return false;
        }
        let delay = tokio::time::sleep(std::time::Duration::from_secs(2 << attempt));
        tokio::pin!(delay);
        loop {
            let wake = self.review_wake.notified();
            if !self.review_current(generation, demand) {
                return false;
            }
            tokio::select! {biased;
                _=generation.closed.cancelled()=>return false,
                _=&mut delay=>break,
                _=wake=>{},
            }
        }
        let mut owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        if !owner.active_on(generation) || owner.demand != demand || owner.dirty {
            return false;
        }
        owner.dirty = true;
        true
    }

    /// Fetch sequentially with bounded failure backoff. Generation closure cancels old read work.
    async fn review_loop(&self, client: Client) {
        let mut failures = 0u32;
        let mut retry: Option<(Arc<LiveGeneration>, u64, u32)> = None;
        loop {
            let wake = self.review_wake.notified();
            let fetch = {
                let mut owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
                if owner.dirty && owner.state.status.authorization == SessionAuthorization::Active {
                    let fetch = owner
                        .generation
                        .clone()
                        .filter(|g| owner.active_on(g))
                        .map(|g| (g, owner.demand));
                    if fetch.is_some() {
                        owner.dirty = false;
                    }
                    fetch
                } else {
                    None
                }
            };
            let Some((generation, demand)) = fetch else {
                wake.await;
                continue;
            };
            if generation.source_revision != client.retirement.revision() {
                continue;
            }
            let caller = client.for_session_generation(generation.clone());
            let attempt = retry
                .take()
                .filter(|(g, d, _)| Arc::ptr_eq(g, &generation) && *d == demand)
                .map_or(0, |(_, _, n)| n);
            let review = if let Some(profile) = generation.profile.get() {
                tokio::select! {biased;
                    _=generation.closed.cancelled()=>{failures=0;continue},
                    result=crate::preferences::begin_review(&caller,profile.owner)=>result.map(Some),
                }
            } else {
                Ok(None)
            };
            if !self.review_current(&generation, demand) {
                continue;
            }
            let account = caller.account();
            let result = tokio::select! { biased;
                _ = generation.closed.cancelled() => { failures = 0; continue; },
                result = account.get_sessions() => result,
            };
            match result {
                Ok(sessions) => {
                    failures = 0;
                    if !self.review_current(&generation, demand) {
                        continue;
                    }
                    let write = review.and_then(|r| r.map(|r| r.prepare(&sessions)).transpose());
                    self.submit(Transition::Review(generation.clone(), demand, sessions));
                    let result = match write {
                        Ok(None) => continue,
                        Ok(Some(write)) => tokio::select! {biased;
                            _=generation.closed.cancelled()=>continue,
                            result=write.commit(demand)=>result,
                        },
                        Err(error) => Err(error),
                    };
                    if let Err(error) = result {
                        if !self.review_current(&generation, demand) {
                            continue;
                        }
                        if !matches!(error, TinkleError::Codec(_) | TinkleError::SignedOut)
                            && self.retry_review(&generation, demand, attempt).await
                        {
                            retry = Some((generation, demand, attempt + 1));
                        } else if self.review_current(&generation, demand) {
                            tracing::warn!("session summary unavailable until next review");
                        }
                    }
                }
                Err(error) => {
                    if let Ok(Some(review)) = review {
                        tokio::select! {biased;
                            _=generation.closed.cancelled()=>{failures=0;continue},
                            result=review.reject(demand,&error)=>if result.is_err() && self.review_current(&generation,demand){
                                tracing::warn!("session summary withdrawal failed");
                            },
                        }
                    }
                    if !self.review_current(&generation, demand) {
                        continue;
                    }
                    self.dirty(Some(generation.clone()));
                    failures = failures.saturating_add(1);
                    let delay = std::time::Duration::from_secs((1u64 << failures.min(5)).min(30));
                    tokio::select! { biased;
                        _ = generation.closed.cancelled() => { failures = 0; },
                        _ = tokio::time::sleep(delay) => {},
                    }
                }
            }
        }
    }
}

impl Reducer {
    fn active_on(&self, generation: &Arc<LiveGeneration>) -> bool {
        self.matches(generation)
            && self.state.status.authorization == SessionAuthorization::Active
            && generation.returning
            && generation.open.load(Ordering::SeqCst)
            && !generation.retiring.load(Ordering::SeqCst)
    }
    /// Reduce one typed transition and replace the latest mailbox atomically with the snapshot.
    fn apply(&mut self, event: Transition) {
        let previous = self.state.clone();
        let prior = self.generation.clone();
        let prior_session = self.preference_epoch;
        let signed_out = self.state.status.authorization == SessionAuthorization::SignedOut;
        match event {
            Transition::Network(generation, true)
                if !signed_out && generation.open.load(Ordering::SeqCst) =>
            {
                self.generation = Some(generation);
                self.preference_epoch = rand::random();
                self.state.status.network = SessionNetwork::Available;
                self.state.status.authorization = SessionAuthorization::Unknown;
                self.state.sessions = None;
                self.dirty = true;
                self.demand = self.demand.saturating_add(1);
            }
            Transition::Network(generation, false) if self.matches(&generation) => {
                self.state.status.network = SessionNetwork::Unavailable;
                if !signed_out {
                    self.state.status.authorization = SessionAuthorization::Unknown;
                }
                self.state.sessions = None;
            }
            Transition::Authentication(known) if !signed_out => {
                self.state.status.authorization = if known
                    && self
                        .generation
                        .as_ref()
                        .is_some_and(|g| g.returning && g.open.load(Ordering::SeqCst))
                {
                    self.denied = false;
                    SessionAuthorization::Active
                } else {
                    SessionAuthorization::Unknown
                };
            }
            Transition::Denial(generation) if !signed_out && self.matches(&generation) => {
                self.denied = true;
                self.state.status.authorization = SessionAuthorization::Unknown;
                self.state.sessions = None;
                self.dirty = true;
                self.demand = self.demand.saturating_add(1);
            }
            Transition::ReviewSourceRetired(revision)
                if self
                    .generation
                    .as_ref()
                    .is_some_and(|g| g.source_revision == revision) =>
            {
                // Supersede both an in-flight reply and an unread mailbox snapshot.
                self.state.sessions = None;
                self.dirty = false;
                self.demand = self.demand.saturating_add(1);
            }
            Transition::SignedOut(reason) => {
                self.last_call_owner = None;
                self.state.reason.get_or_insert(reason);
                self.state.status.authorization = SessionAuthorization::SignedOut;
                self.state.status.network = SessionNetwork::Unavailable;
                self.state.sessions = None;
                self.dirty = false;
            }
            Transition::Cleanup(status) => self.state.status.cleanup = status,
            Transition::Store(safe) => self.state.status.restart_safe_store = safe,
            Transition::Observation(value) => self.state.status.enrollment_observation = value,
            Transition::CommandStarted(generation) if self.active_on(&generation) => {
                // Fold queued work into the guaranteed completion read. A later
                // live hint can still request an independent read during the call.
                self.dirty = false;
                self.demand = self.demand.saturating_add(1);
            }
            Transition::RecipientWithdrawal(generation)
                if !signed_out && self.matches(&generation) =>
            {
                self.state.sessions = None;
                self.dirty = true;
                self.demand = self.demand.saturating_add(1);
            }
            Transition::Dirty(generation)
                if !signed_out && generation.as_ref().is_none_or(|g| self.matches(g)) =>
            {
                self.dirty = true;
                self.demand = self.demand.saturating_add(1);
            }
            Transition::Review(generation, demand, sessions)
                if self.active_on(&generation) && self.demand == demand =>
            {
                // Newer demand owns scheduling, including a pending command's exit guard.
                self.state.sessions = Some(sessions);
            }
            _ => {}
        }
        if previous.status.authorization == SessionAuthorization::Active
            && (self.state.status.authorization != SessionAuthorization::Active
                || self.preference_epoch != prior_session)
        {
            if let Some(retired) = prior {
                retired.retire_displays(prior_session);
            }
        }
        if self.state != previous {
            self.state.revision = self.state.revision.saturating_add(1);
            let authorization = SessionAuthorizationState::from(&self.state);
            if authorization != SessionAuthorizationState::from(&previous) {
                self.authorization.send_replace(authorization);
            }
            if let Some(consumer) = self
                .consumer
                .upgrade()
                .filter(|c| !c.stopped.is_cancelled())
            {
                *consumer.latest.lock().unwrap_or_else(|e| e.into_inner()) =
                    Some(self.state.clone());
                consumer.changed.notify_one();
            }
        }
    }
    /// Arc identity fences wraparound and successor connections using the same enrollment.
    fn matches(&self, generation: &Arc<LiveGeneration>) -> bool {
        self.generation
            .as_ref()
            .is_some_and(|g| Arc::ptr_eq(g, generation))
    }
}

impl Client {
    /// Inspect the same serialized authoritative state delivered to the subscriber.
    pub async fn session_status(&self) -> SessionStatus {
        self.session_state.status()
    }

    /// Register one application consumer, atomically including the latest retained snapshot.
    pub async fn subscribe_session_state(&self) -> Result<SessionStateSubscription, TinkleError> {
        self.session_state.subscribe(self.owner_gone())
    }

    /// Observe current authorization and later changes without I/O or a second client.
    pub fn subscribe_authorization(&self) -> SessionAuthorizationSubscription {
        self.session_state
            .subscribe_authorization(self.owner_gone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Enter one synthetic Returning generation without constructing an authorization key.
    fn active(owner: &SessionCoordinator) -> Arc<LiveGeneration> {
        let generation = LiveGeneration::new(true, 0);
        owner.network(generation.clone(), true);
        owner.authentication(true);
        generation
    }

    #[tokio::test(start_paused = true)]
    async fn persistence_retry_preserves_review_and_yields_to_new_demand() {
        let owner = SessionCoordinator::new(false);
        let generation = active(&owner);
        let demand = owner.owner.lock().unwrap().demand;
        let start = tokio::time::Instant::now();
        for attempt in 0..=3 {
            owner.owner.lock().unwrap().dirty = false;
            owner.submit(Transition::Review(generation.clone(), demand, vec![]));
            assert_eq!(
                owner.retry_review(&generation, demand, attempt).await,
                attempt < 3
            );
            assert_eq!(owner.snapshot().sessions, Some(vec![]));
            let state = owner.owner.lock().unwrap();
            assert_eq!(state.demand, demand);
            assert_eq!(state.dirty, attempt < 3);
        }
        assert_eq!(start.elapsed().as_secs(), 14);
        let (scheduled, ()) = tokio::join!(owner.retry_review(&generation, demand, 0), async {
            owner.dirty(Some(generation.clone()))
        });
        assert!(!scheduled);
        assert_eq!(start.elapsed().as_secs(), 14);
        let replacement = active(&owner);
        let current = owner.owner.lock().unwrap().demand;
        owner.owner.lock().unwrap().dirty = false;
        assert!(!owner.retry_review(&generation, current, 0).await);
        assert!(owner.review_current(&replacement, current));
    }

    #[test]
    fn session_freshness_expires_at_demand_and_connection_boundaries() {
        let owner = SessionCoordinator::new(false);
        let first = active(&owner);
        let initial = owner.preference_epoch(&first).unwrap();
        owner.dirty(Some(first.clone()));
        let pending = owner.preference_epoch(&first).unwrap();
        assert_eq!(initial.0, pending.0);
        assert_ne!(initial.1, pending.1);
        owner.network(first.clone(), false);
        assert!(owner.preference_epoch(&first).is_none());
        let second = active(&owner);
        assert_ne!(initial.0, owner.preference_epoch(&second).unwrap().0);
        assert!(owner.preference_epoch(&first).is_none());
    }

    #[tokio::test]
    async fn authorization_observes_changes_without_consuming_the_review_stream() {
        let owner = SessionCoordinator::new(false);
        let review = owner.subscribe(CancelToken::new()).unwrap();
        let observation = owner.subscribe_authorization(CancelToken::new());
        assert_eq!(
            observation.next().await.unwrap().authorization,
            SessionAuthorization::Unknown
        );
        let generation = active(&owner);
        assert_eq!(
            observation.next().await.unwrap().authorization,
            SessionAuthorization::Active
        );
        let demand = owner.owner.lock().unwrap().demand;
        owner.submit(Transition::Review(
            generation.clone(),
            demand,
            vec![Default::default()],
        ));
        assert_eq!(review.next().await.unwrap().sessions.unwrap().len(), 1);
        let next = observation.next();
        tokio::pin!(next);
        assert!(futures_util::poll!(&mut next).is_pending());
        owner.denial(generation);
        let unavailable = next.await.unwrap();
        assert_eq!(unavailable.authorization, SessionAuthorization::Unknown);
        assert_eq!(unavailable.reason, None);

        owner.signed_out(SessionSignOutReason::SessionRetired);
        owner.cleanup(SessionCleanup::Failed);
        let terminal = observation.next().await.unwrap();
        assert_eq!(terminal.authorization, SessionAuthorization::SignedOut);
        assert_eq!(terminal.reason, Some(SessionSignOutReason::SessionRetired));
        assert_eq!(terminal.cleanup, SessionCleanup::Failed);
        assert_eq!(review.next().await.unwrap().reason, terminal.reason);
    }

    #[tokio::test]
    /// Concurrent producers have one monotonic owner; a slow consumer cannot delay a terminal cause.
    async fn concurrent_producers_retain_terminal_state_and_first_cause() {
        let coordinator = SessionCoordinator::new(false);
        let generation = active(&coordinator);
        let stream = coordinator.subscribe(CancelToken::new()).unwrap();
        let mut threads = Vec::new();
        for _ in 0..8 {
            let owner = coordinator.clone();
            let generation = generation.clone();
            threads.push(std::thread::spawn(move || {
                for _ in 0..100 {
                    owner.dirty(Some(generation.clone()));
                    owner.authentication(true);
                    owner.store(true);
                }
            }));
        }
        coordinator.signed_out(SessionSignOutReason::SessionRetired);
        coordinator.cleanup(SessionCleanup::Failed);
        for thread in threads {
            thread.join().unwrap();
        }
        coordinator.signed_out(SessionSignOutReason::SelfLogout);
        coordinator.cleanup(SessionCleanup::Pending);
        coordinator.cleanup(SessionCleanup::Complete);
        let state = stream.next().await.unwrap();
        assert_eq!(state, coordinator.snapshot());
        assert_eq!(state.reason, Some(SessionSignOutReason::SessionRetired));
        assert_eq!(state.status.authorization, SessionAuthorization::SignedOut);
        assert_eq!(state.status.cleanup, SessionCleanup::Complete);
        assert!(state.revision >= 5);
    }

    #[test]
    /// A hint during a fetch and a late old-generation response cannot replace fresh review state.
    fn dirty_fetch_and_generation_fences_preserve_snapshot() {
        let owner = SessionCoordinator::new(false);
        let first = active(&owner);
        let demand = owner.owner.lock().unwrap().demand;
        owner.dirty(Some(first.clone()));
        owner.submit(Transition::Review(first.clone(), demand, vec![]));
        assert!(owner.snapshot().sessions.is_none());
        assert!(owner.owner.lock().unwrap().dirty);
        let second = active(&owner);
        let current = owner.owner.lock().unwrap().demand;
        owner.submit(Transition::Review(second.clone(), current, vec![]));
        assert_eq!(owner.snapshot().sessions, Some(vec![]));
        let before = owner.snapshot();
        owner.denial(first.clone());
        owner.network(first.clone(), false);
        owner.submit(Transition::Review(first, current, vec![Default::default()]));
        assert_eq!(owner.snapshot(), before);
        owner.signed_out(SessionSignOutReason::SelfLogout);
        owner.submit(Transition::Review(
            second,
            current,
            vec![Default::default()],
        ));
        assert!(owner.snapshot().sessions.is_none());
        assert_eq!(
            owner.snapshot().status.authorization,
            SessionAuthorization::SignedOut
        );
    }

    #[tokio::test]
    async fn recipient_withdrawal_replaces_unread_review_and_fences_held_replies() {
        let owner = SessionCoordinator::new(false);
        let retired = active(&owner);
        let current = active(&owner);
        let demand = owner.owner.lock().unwrap().demand;
        owner.submit(Transition::Review(
            current.clone(),
            demand,
            vec![Default::default()],
        ));
        let stream = owner.subscribe(CancelToken::new()).unwrap();
        let before = owner.snapshot();
        owner.dirty(Some(current.clone()));
        assert_eq!(owner.snapshot(), before);
        let held = {
            let mut reducer = owner.owner.lock().unwrap();
            reducer.dirty = false;
            reducer.demand
        };
        owner.withdraw_recipient(retired);
        assert_eq!(owner.snapshot(), before);
        assert!(owner.review_current(&current, held));

        owner.withdraw_recipient(current.clone());
        owner.submit(Transition::Review(
            current.clone(),
            held,
            vec![Default::default()],
        ));
        let withdrawn = stream.next().await.unwrap();
        assert!(withdrawn.sessions.is_none());
        assert_eq!(withdrawn.status, before.status);
        assert!(withdrawn.revision > before.revision);
        stream.stop();
        let replacement = owner.subscribe(CancelToken::new()).unwrap();
        assert_eq!(replacement.next().await.unwrap(), withdrawn);
        let fresh = {
            let mut reducer = owner.owner.lock().unwrap();
            assert!(reducer.dirty);
            reducer.dirty = false;
            reducer.demand
        };
        assert!(fresh > held);
        owner.submit(Transition::Review(current, fresh, vec![]));
        assert_eq!(replacement.next().await.unwrap().sessions, Some(vec![]));
    }

    #[tokio::test]
    /// Denial withdraws the list, retains refresh demand, and fences reads begun before denial.
    async fn denial_invalidates_review_and_preserves_refresh_demand() {
        let owner = SessionCoordinator::new(false);
        let generation = active(&owner);
        let demand = owner.owner.lock().unwrap().demand;
        let sessions = vec![tinkle_sdk_schema::proto::Session {
            id: "78e5c289-656b-4428-a091-2dddf6828465".into(),
            ..Default::default()
        }];
        owner.submit(Transition::Review(
            generation.clone(),
            demand,
            sessions.clone(),
        ));
        let stream = owner.subscribe(CancelToken::new()).unwrap();
        let before = stream.next().await.unwrap();
        assert_eq!(before.sessions, Some(sessions.clone()));
        // Model the review worker having consumed the current fetch demand.
        owner.owner.lock().unwrap().dirty = false;

        owner.denial(generation.clone());
        let denied = stream.next().await.unwrap();
        assert_eq!(denied.status.authorization, SessionAuthorization::Unknown);
        assert!(denied.sessions.is_none());
        assert!(denied.revision > before.revision);
        assert_eq!(denied.status.network, SessionNetwork::Available);
        assert_eq!(denied.status.cleanup, SessionCleanup::NotStarted);
        assert_eq!(denied.reason, None);
        {
            let reducer = owner.owner.lock().unwrap();
            assert!(reducer.dirty);
            assert!(reducer.demand > demand);
        }
        owner.submit(Transition::Review(
            generation.clone(),
            demand,
            sessions.clone(),
        ));
        assert_eq!(owner.snapshot(), denied);
        owner.authentication(true);
        owner.submit(Transition::Review(
            generation.clone(),
            demand,
            sessions.clone(),
        ));
        assert!(owner.snapshot().sessions.is_none());
        let current = owner.owner.lock().unwrap().demand;
        owner.submit(Transition::Review(generation, current, sessions.clone()));
        assert_eq!(owner.snapshot().sessions, Some(sessions));
    }

    #[tokio::test]
    /// Saturated ingress and an unread consumer mailbox cannot lose final cleanup state.
    async fn full_ingress_drains_in_order_without_dropping_terminal_state() {
        let owner = SessionCoordinator::new(false);
        active(&owner);
        let stream = owner.subscribe(CancelToken::new()).unwrap();
        assert!(owner
            .tx
            .try_send(Transition::Cleanup(SessionCleanup::Pending))
            .is_ok());
        owner.cleanup(SessionCleanup::Complete);
        owner.signed_out(SessionSignOutReason::SessionRetired);
        let state = stream.next().await.unwrap();
        assert_eq!(state.status.cleanup, SessionCleanup::Complete);
        assert_eq!(state.status.authorization, SessionAuthorization::SignedOut);
        assert_eq!(state.reason, Some(SessionSignOutReason::SessionRetired));
    }
}
