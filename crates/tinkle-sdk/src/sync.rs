//! Reconciliation coordination + opaque notification hints + journal cursors.
//!
//! Sync reconciles per-conversation mutation journals with unary
//! `MessagesService/ListMessageChanges` pages and fetches bodies with unary
//! `MessagesService/GetMessages`.
//!
//! Unknown conversation notifications remain opaque hints. The application pump decodes exact
//! schema bindings, independently forwards eligible ephemeral reaction presentation, and marks
//! reconcile demand (single-flight per target). The supervisor (or `reconcile_now`) performs the
//! actual `ListMessageChanges` paging, validation (`validate_changes_page`),
//! projection (`cache_projector`), and atomic commit
//! (`apply_journal_page_fenced`).
//!
//! Persistent user application state lives here, outside the generic Syntra
//! core. Journal cursors persist through [`crate::CursorStore`] (and SQLite
//! when present).
//!
//! History-scope rule: principal changes fence via `generation` (stale pages
//! are dropped). Dropping one conversation's journal cursor via
//! `remove_target` makes its next reconcile start at 0; when the retained
//! journal skips past the dropped position, callers heal with a `GetHistory`
//! fallback instead of treating the skip as fatal (see
//! `Client::reconcile_target`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::{mpsc, Mutex};

use tinkle_sdk_schema::proto::Target;

/// Pre-authentication principal placeholder.
pub(crate) const UNKNOWN_PRINCIPAL: &str = "unknown";

pub(crate) const EVENT_CHANNEL_CAPACITY: usize = 1024;

/// Internal recovery signal from the reconcile pipeline to the connection
/// supervisor. Hints only (bounded `try_send`, never blocks the pump):
/// target states persist in the manager, and the supervisor tick sweep
/// over tracked + dirty keys retries demands whose enqueue dropped.
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
#[derive(Debug, Clone)]
pub(crate) enum RecoverySignal {
    /// Notification pump exited; the transport is presumed dead.
    PumpDead,
    /// Opaque hint arrived (or manual kick): reconcile this target.
    Demand { target_key: String },
    /// Durable checkpoint save failed; retry reconcile for the target.
    CheckpointFailed { target_key: String, accept_seq: i64 },
    /// Reconcile page run failed; reschedule with backoff.
    ReconcileFailed { target_key: String },
}

/// App-visible sync events.
#[derive(Debug, Clone)]
pub enum SyncEvent {
    /// Coalesced call read demand on the current authenticated channel; carries no object data.
    CallsChanged,
    /// Actor-private query demand, never an acceptance receipt or file grant.
    #[cfg(tinkle_async_actions)]
    SendStatusChanged(MediaHintEvent<tinkle_sdk_schema::proto::SendStatusChanged>),
    /// Source/version-scoped fetch demand, never patched into cached memberships from the hint.
    #[cfg(tinkle_async_actions)]
    ChatPhotoUpdateChanged(MediaHintEvent<tinkle_sdk_schema::proto::ChatPhotoUpdateChanged>),
    #[cfg(tinkle_async_actions)]
    ChannelPhotoUpdateChanged(MediaHintEvent<tinkle_sdk_schema::proto::ChannelPhotoUpdateChanged>),
    #[cfg(tinkle_async_actions)]
    ProfilePhotoUpdateChanged(MediaHintEvent<tinkle_sdk_schema::proto::ProfilePhotoUpdateChanged>),
    #[cfg(tinkle_async_actions)]
    AssetChangeChanged(MediaHintEvent<tinkle_sdk_schema::proto::AssetChangeChanged>),
    #[cfg(tinkle_async_actions)]
    ProfilePhotoRepresentationChanged(
        MediaHintEvent<tinkle_sdk_schema::proto::ProfilePhotoRepresentationChanged>,
    ),
    #[cfg(tinkle_async_actions)]
    ChatPhotoRepresentationChanged(
        MediaHintEvent<tinkle_sdk_schema::proto::ChatPhotoRepresentationChanged>,
    ),
    #[cfg(tinkle_async_actions)]
    StickerAssetRepresentationChanged(
        MediaHintEvent<tinkle_sdk_schema::proto::StickerAssetRepresentationChanged>,
    ),
    /// Ephemeral presentation only. Never hydrate a body or advance/replay a journal from this event.
    ReactionEffect(crate::ReactionEffectEvent),
    /// One journal page applied for a conversation.
    ConversationChanged {
        target_key: String,
        applied_accept_seq: i64,
    },
    /// Message bodies changed for a conversation (edits hydrated,
    /// deletions/revoked removed).
    MessagesChanged {
        target_key: String,
        message_ids: Vec<i64>,
    },
    /// One conversation removed from tracking via `unsubscribe` (also
    /// emitted by `SyncManager::untrack_targets`). Hosts drop cached rows.
    ConversationRemoved { target_key: String },
    /// One reconcile run failed (retryable demand persists in the manager
    /// and the supervisor tick sweep reschedules).
    ReconcileFailed { target_key: String, error: String },
    /// Durable checkpoint save failed. Memory remains at the previous
    /// cursor; the page must be re-applied after recovery.
    CheckpointFailed {
        target_key: String,
        accept_seq: i64,
        error: String,
    },
}

/// Ephemeral source-fenced hint. Its payload is fetch demand, never file membership authority.
#[cfg(tinkle_async_actions)]
#[derive(Debug, Clone)]
pub struct MediaHintEvent<T> {
    pub notification: T,
    pub(crate) principal: String,
    pub(crate) epoch: u64,
    pub(crate) source_revision: u64,
}

/// Coverage of the foreground account scan, independent of local revisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CloudSyncStatus {
    /// No verified current scan (including offline, manual or suspended).
    #[default]
    Unknown,
    Scanning,
    CatchingUp,
    /// At least one required read/commit failed and is awaiting retry.
    Failed,
    /// This live scan exhausted discovery and both lanes for every disclosed target.
    CaughtUp,
}

/// Single-flight state, not evidence of account-wide coverage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReconcileStatus {
    #[default]
    Idle,
    Reconciling,
    Failed,
}

#[derive(Debug, Default)]
struct PrincipalState {
    principal: String,
    /// Fencing generation: bumped on every scope reset (account switch,
    /// disconnect) so in-flight reconcile pages validated against a stale
    /// snapshot are dropped instead of applied. Mirrors the durable
    /// `stream_state.generation` in SQLite; the two meet in
    /// `apply_journal_page_fenced`.
    generation: u64,
    status: HashMap<String, ReconcileStatus>,
    in_flight: HashSet<Arc<str>>,
    /// Mid-run hints and demands that could not enter the bounded supervisor queue.
    dirty: HashSet<String>,
    signals: Option<mpsc::Sender<RecoverySignal>>,
}

impl PrincipalState {
    fn try_signal(&self, signal: RecoverySignal) -> bool {
        self.signals
            .as_ref()
            .is_none_or(|tx| tx.try_send(signal).is_ok())
    }
}

/// The waiter and any admitted checkpoint writer share one single-flight claim.
pub(crate) struct ReconcileClaim {
    mgr: Arc<SyncManager>,
    key: Arc<str>,
    pub(crate) generation: u64,
    outcome: std::sync::OnceLock<ReconcileStatus>,
}

impl ReconcileClaim {
    /// Record a normal completion; dropping an unfinished claim means cancellation.
    pub(crate) fn finish(self: Arc<Self>, failed: bool) {
        let _ = self.outcome.set(if failed {
            ReconcileStatus::Failed
        } else {
            ReconcileStatus::Idle
        });
    }
}

impl Drop for ReconcileClaim {
    fn drop(&mut self) {
        let mut state = self.mgr.state();
        let key = self.key.as_ref();
        // Untrack/re-track can replace a claim even within the same generation.
        if state.generation != self.generation
            || !state
                .in_flight
                .get(key)
                .is_some_and(|k| Arc::ptr_eq(k, &self.key))
        {
            return;
        }
        state.in_flight.remove(key);
        let outcome = self.outcome.get().copied();
        state
            .status
            .insert(key.into(), outcome.unwrap_or(ReconcileStatus::Failed));
        // Keep dirty demand for the tick sweep if the supervisor queue is full.
        if state.dirty.contains(key)
            && state.try_signal(RecoverySignal::Demand {
                target_key: key.into(),
            })
        {
            state.dirty.remove(key);
        }
        drop(state);
        if outcome.is_none() {
            let _ = self.mgr.event_tx.try_send(SyncEvent::ReconcileFailed {
                target_key: key.into(),
                error: "reconcile cancelled".into(),
            });
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ScanState {
    pub status: CloudSyncStatus,
    pub hint: (u64, u64),
    pub cache: Option<u64>,
    pub requested: bool,
}

/// Manages one principal's tracked conversations + reconcile states
/// (crate-internal; apps observe [`SyncEvent`] via [`crate::Client::next_event`]).
pub struct SyncManager {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) cloud_status: tokio::sync::watch::Sender<ScanState>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) cloud_admission: std::sync::Mutex<Option<crate::client::cloud::ScanAdmission>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) covered_hints: std::sync::Mutex<Option<(u64, u64)>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) cloud_hints: std::sync::atomic::AtomicU64,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) calls: Option<crate::call_updates::CallInbox>,
    // Claim transitions must be atomic even in Drop. Never hold across await or I/O.
    state: std::sync::Mutex<PrincipalState>,
    #[cfg(not(target_arch = "wasm32"))]
    sqlite: Mutex<Option<Arc<tinkle_sdk_storage::Storage>>>,
    /// Serializes durable checkpoint writes so concurrent reconciles for
    /// different targets never interleave a commit. Held only across the
    /// in-memory commit + store save; store I/O stays outside `state` so the
    /// notification pump is never blocked.
    checkpoint_save: Mutex<()>,
    event_tx: mpsc::Sender<SyncEvent>,
    event_rx: Mutex<mpsc::Receiver<SyncEvent>>,
    tracked: Mutex<HashMap<String, Target>>,
    /// Coalesced read demand survives a full app event queue; it carries no outcome or object data.
    #[cfg(tinkle_async_actions)]
    action_hint_revision: tokio::sync::watch::Sender<u64>,
}

impl SyncManager {
    #[cfg(test)]
    pub fn new(principal: impl Into<String>) -> Arc<Self> {
        Self::with_calls(principal, None)
    }

    pub(crate) fn with_calls(
        principal: impl Into<String>,
        #[cfg(not(target_arch = "wasm32"))] calls: Option<crate::call_updates::CallInbox>,
    ) -> Arc<Self> {
        let (tx, rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        Arc::new(Self {
            #[cfg(not(target_arch = "wasm32"))]
            cloud_status: Default::default(),
            #[cfg(not(target_arch = "wasm32"))]
            cloud_admission: Default::default(),
            #[cfg(not(target_arch = "wasm32"))]
            covered_hints: Default::default(),
            #[cfg(not(target_arch = "wasm32"))]
            cloud_hints: Default::default(),
            #[cfg(not(target_arch = "wasm32"))]
            calls,
            state: std::sync::Mutex::new(PrincipalState {
                principal: principal.into(),
                ..Default::default()
            }),
            #[cfg(not(target_arch = "wasm32"))]
            sqlite: Mutex::new(None),
            checkpoint_save: Mutex::new(()),
            event_tx: tx,
            event_rx: Mutex::new(rx),
            tracked: Mutex::new(HashMap::new()),
            #[cfg(tinkle_async_actions)]
            action_hint_revision: Default::default(),
        })
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn set_sqlite_storage(&self, storage: Arc<tinkle_sdk_storage::Storage>) {
        *self.sqlite.lock().await = Some(storage);
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn sqlite_clone(&self) -> Option<Arc<tinkle_sdk_storage::Storage>> {
        self.sqlite.lock().await.clone()
    }

    pub(crate) async fn checkpoint_save_lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.checkpoint_save.lock().await
    }

    fn state(&self) -> std::sync::MutexGuard<'_, PrincipalState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) async fn set_signal_tx(&self, tx: mpsc::Sender<RecoverySignal>) {
        self.state().signals = Some(tx);
    }

    /// Best-effort signal enqueue. Returns true when the signal was queued
    /// or when no supervisor channel is installed (manual path: nothing to
    /// retry via signals). Returns false when the channel is full or
    /// closed; callers must retain their demand marker so the supervisor
    /// tick sweep can retry.
    pub(crate) async fn emit_signal(&self, signal: RecoverySignal) -> bool {
        self.state().try_signal(signal)
    }

    pub(crate) async fn emit_event(&self, event: SyncEvent) {
        let _ = self.event_tx.try_send(event);
    }

    /// Record fetch demand before best-effort event delivery, never durable acceptance.
    #[cfg(tinkle_async_actions)]
    pub(crate) fn mark_action_hint(&self) {
        self.action_hint_revision
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }

    /// Read the connection-local demand counter around an authoritative query.
    #[cfg(tinkle_async_actions)]
    pub(crate) fn action_hint_revision(&self) -> u64 {
        *self.action_hint_revision.borrow()
    }

    #[cfg(all(tinkle_async_actions, not(target_arch = "wasm32")))]
    pub(crate) fn action_wakes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.action_hint_revision.subscribe()
    }

    /// Current fencing generation.
    #[cfg(test)]
    pub(crate) async fn generation(&self) -> u64 {
        self.state().generation
    }

    /// Generation fence: true while `principal` and `generation` still match
    /// the live scope. Pages failing this check are stale and must be
    /// dropped without effects.
    pub(crate) async fn check_fence(&self, principal: &str, generation: u64) -> bool {
        let state = self.state();
        state.principal == principal && state.generation == generation
    }

    /// Non-blocking event poll. Returns `None` when empty.
    pub async fn try_next_event(&self) -> Option<SyncEvent> {
        use futures_util::FutureExt;
        let mut rx = self.event_rx.lock().await;
        self.receive(&mut rx).now_or_never().flatten()
    }

    pub async fn next_event(&self) -> Option<SyncEvent> {
        let mut rx = self.event_rx.lock().await;
        self.receive(&mut rx).await
    }

    async fn receive(&self, rx: &mut mpsc::Receiver<SyncEvent>) -> Option<SyncEvent> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(calls) = &self.calls {
            return tokio::select! {
                event = rx.recv() => event,
                _ = calls.changed.notified() => Some(SyncEvent::CallsChanged),
            };
        }
        rx.recv().await
    }

    /// Track conversations (idempotent). Unknown targets start `Idle`.
    pub(crate) async fn track_targets(&self, targets: Vec<Target>) {
        use tinkle_sdk_schema::sync::target_key_for;
        let mut tracked = self.tracked.lock().await;
        let mut state = self.state();
        for t in targets {
            let kind = match &t.kind {
                Some(k) => k,
                None => continue,
            };
            let key = target_key_for(kind);
            tracked.insert(key.clone(), t);
            state.status.entry(key).or_insert(ReconcileStatus::Idle);
        }
    }

    pub(crate) async fn tracked_keys(&self) -> Vec<String> {
        self.tracked.lock().await.keys().cloned().collect()
    }

    /// Per-target reconcile status. Unknown targets report `None`.
    pub async fn target_status(&self, target_key: &str) -> Option<ReconcileStatus> {
        self.state().status.get(target_key).copied()
    }

    /// Publish a claim and its generation without a cancellation point in between.
    pub(crate) fn begin_reconcile(
        self: &Arc<Self>,
        target_key: &str,
    ) -> Option<Arc<ReconcileClaim>> {
        let mut state = self.state();
        let key: Arc<str> = target_key.into();
        if !state.in_flight.insert(key.clone()) {
            return None;
        }
        state
            .status
            .insert(target_key.into(), ReconcileStatus::Reconciling);
        Some(Arc::new(ReconcileClaim {
            mgr: self.clone(),
            key,
            generation: state.generation,
            outcome: Default::default(),
        }))
    }

    pub(crate) async fn is_reconciling(&self, target_key: &str) -> bool {
        self.state().in_flight.contains(target_key)
    }

    /// Snapshot of dirty (hint-during-run) markers. The supervisor tick
    /// uses it to retry demands whose `try_send` was dropped.
    pub(crate) async fn dirty_keys(&self) -> Vec<String> {
        self.state().dirty.iter().cloned().collect()
    }

    /// Untrack conversations and notify hosts so they can drop cached
    /// rows. Emits one `ConversationRemoved` per key (best-effort via the
    /// bounded event channel, like all `SyncEvent`s).
    pub(crate) async fn untrack_targets(&self, target_keys: &[String]) {
        {
            let mut tracked = self.tracked.lock().await;
            let mut state = self.state();
            for key in target_keys {
                tracked.remove(key);
                state.status.remove(key);
                state.in_flight.remove(key.as_str());
                state.dirty.remove(key);
            }
        }
        for key in target_keys {
            self.emit_event(SyncEvent::ConversationRemoved {
                target_key: key.clone(),
            })
            .await;
        }
    }

    /// Opaque notification hint: decode nothing. Each frame marks reconcile
    /// demand for every tracked target (single-flight: a hint for an
    /// already-reconciling target is recorded dirty instead of emitting a
    /// duplicate demand; claim release consumes it and re-demands).
    ///
    /// Best-effort: `Demand` signals use a bounded `try_send` and can drop
    /// under pressure. Dropped demands are retried by the supervisor tick
    /// sweep over tracked + dirty keys, so a change landing mid-run is
    /// eventually re-demanded rather than lost on the floor.
    pub(crate) async fn handle_hint(&self, _payload: &[u8]) {
        #[cfg(not(target_arch = "wasm32"))]
        self.cloud_hints
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.demand_tracked().await;
    }

    pub(crate) async fn demand_tracked(&self) {
        let keys = self.tracked_keys().await;
        self.demand_keys(keys);
    }

    pub(crate) async fn demand_named(&self, keys: impl IntoIterator<Item = String>) {
        let tracked = self.tracked.lock().await;
        let keys = keys
            .into_iter()
            .filter(|k| tracked.contains_key(k))
            .collect();
        drop(tracked);
        self.demand_keys(keys);
    }

    fn demand_keys(&self, keys: Vec<String>) {
        for key in keys {
            let mut state = self.state();
            if state.in_flight.contains(key.as_str())
                || !state.try_signal(RecoverySignal::Demand {
                    target_key: key.clone(),
                })
            {
                state.dirty.insert(key);
            }
        }
    }

    pub(crate) async fn set_principal(&self, principal: String) {
        let mut tracked = self.tracked.lock().await;
        let mut state = self.state();
        if state.principal == principal {
            return;
        }
        state.principal = principal;
        state.generation = state.generation.wrapping_add(1);
        tracked.clear();
        state.status.clear();
        state.in_flight.clear();
        state.dirty.clear();
    }

    pub(crate) async fn on_disconnect(&self) {
        let mut state = self.state();
        state.generation = state.generation.wrapping_add(1);
        state.in_flight.clear();
        // Keep tracked targets + last statuses so reconnect re-demands;
        // in-flight runs are fenced by the generation bump.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinkle_sdk_schema::proto::{target, Target};

    fn room_target(id: i64) -> Target {
        Target {
            kind: Some(target::Kind::ChatId(id)),
        }
    }

    /// Hold journal replies until the test cancels the waiter or admits a commit.
    async fn journal_peer(
        sqlite: bool,
    ) -> (
        crate::Client,
        syntra_net::tcp::HostHandle,
        Arc<tokio::sync::Notify>,
        Arc<tokio::sync::Notify>,
    ) {
        use crate::session_review_tests::support;
        use prost::Message;
        use syntra_core::proto::{frame::Body, rpc_result::Outcome, Frame, RpcResult};
        use tokio::sync::Notify;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = support::config(listener.local_addr().unwrap());
        let client = if sqlite {
            crate::Client::new_sqlite(
                config,
                support::source(),
                Arc::new(crate::Storage::open_in_memory().unwrap()),
            )
        } else {
            crate::Client::new(config, support::source(), crate::InMemoryCursorStore::new())
        };
        client.set_principal_user_id(42).await;
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let gates = (entered.clone(), release.clone());
        let accept = async {
            let (stream, _) = listener.accept().await.unwrap();
            support::accept(stream, move |request, _| {
                let (entered, release) = gates.clone();
                async move {
                    assert_eq!(
                        request.method,
                        tinkle_sdk_schema::methods::messagesservice::LIST_MESSAGE_CHANGES
                    );
                    entered.notify_one();
                    release.notified().await;
                    let page = tinkle_sdk_schema::proto::ListMessageChangesResponse {
                        last_accept_seq: 1,
                        more_available: Some(false),
                        changes: vec![],
                    };
                    Frame {
                        body: Some(Body::Result(RpcResult {
                            outcome: Some(Outcome::Payload(page.encode_to_vec())),
                        })),
                        ..Default::default()
                    }
                }
            })
            .await
            .unwrap()
        };
        let (connected, server) = tokio::join!(client.connect(), accept);
        connected.unwrap();
        (client, server, entered, release)
    }

    #[tokio::test]
    async fn dropping_pending_journal_read_allows_explicit_retry_on_same_manager() {
        use tokio::time::{timeout, Duration};

        let (client, server, entered, release) = journal_peer(false).await;
        let key = "target:room:7";
        let mgr = client.live_mgr().await.unwrap();
        let mut run = Box::pin(client.reconcile_target(key));
        tokio::select! {
            result = &mut run => panic!("journal returned early: {result:?}"),
            ready = timeout(Duration::from_secs(5), entered.notified()) => ready.unwrap(),
        }
        assert!(mgr.is_reconciling(key).await);
        drop(run);
        release.notify_waiters();
        assert_eq!(mgr.target_status(key).await, Some(ReconcileStatus::Failed));
        assert!(matches!(mgr.try_next_event().await,
            Some(SyncEvent::ReconcileFailed { target_key, .. }) if target_key == key));
        assert_eq!(client.target_cursor(key).await, None);
        release.notify_one();
        client.reconcile_target(key).await.unwrap();
        assert_eq!(client.target_cursor(key).await, Some(1));
        assert_eq!(mgr.target_status(key).await, Some(ReconcileStatus::Idle));
        client.close().await;
        server.close().await;
    }

    #[tokio::test]
    async fn cancelled_run_keeps_claim_until_admitted_writer_exits() {
        use tokio::time::{timeout, Duration};

        let (client, server, _, reply) = journal_peer(true).await;
        let key = "target:room:7";
        let mgr = client.live_mgr().await.unwrap();
        let (entered, release) = client.pause_cache_write();
        reply.notify_one();
        let mut run = Box::pin(client.reconcile_target(key));
        let budget = Duration::from_secs(5);
        tokio::select! {
            result = &mut run => panic!("writer never started: {result:?}"),
            started = timeout(budget, entered) => started.unwrap().unwrap(),
        }
        drop(run);
        assert!(mgr.begin_reconcile(key).is_none());
        release.send(()).unwrap();
        assert!(matches!(timeout(budget, mgr.next_event()).await.unwrap(),
            Some(SyncEvent::ReconcileFailed { target_key, .. }) if target_key == key));
        assert_eq!(client.target_cursor(key).await, Some(1));
        assert!(!mgr.is_reconciling(key).await);
        client.close().await;
        server.close().await;
    }

    #[tokio::test]
    async fn hint_demands_all_tracked_once() {
        let mgr = SyncManager::new("user:1");
        mgr.track_targets(vec![room_target(7), room_target(8)])
            .await;
        let (tx, mut rx) = mpsc::channel(16);
        mgr.set_signal_tx(tx).await;
        mgr.handle_hint(b"opaque").await;
        let mut got = [rx.try_recv().unwrap(), rx.try_recv().unwrap()];
        got.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert!(matches!(
            &got[0],
            RecoverySignal::Demand { target_key } if target_key == "target:room:7"
        ));
        assert!(matches!(
            &got[1],
            RecoverySignal::Demand { target_key } if target_key == "target:room:8"
        ));
        // Single-flight: reconciling targets are skipped.
        let _claim = mgr.begin_reconcile("target:room:7").unwrap();
        mgr.handle_hint(b"opaque").await;
        assert!(matches!(
            rx.try_recv().unwrap(),
            RecoverySignal::Demand { target_key } if target_key == "target:room:8"
        ));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn hint_during_reconcile_redemands_on_completion() {
        let mgr = SyncManager::new("user:1");
        mgr.track_targets(vec![room_target(7)]).await;
        let (tx, mut rx) = mpsc::channel(16);
        mgr.set_signal_tx(tx).await;
        let run = mgr.begin_reconcile("target:room:7").unwrap();
        // Hint during the run emits nothing yet, but is recorded.
        mgr.handle_hint(b"opaque").await;
        assert!(rx.try_recv().is_err());
        // Completion consumes the dirty flag and re-demands.
        run.finish(false);
        assert!(matches!(
            rx.try_recv().unwrap(),
            RecoverySignal::Demand { target_key } if target_key == "target:room:7"
        ));
        assert!(rx.try_recv().is_err());
        // A clean run emits no follow-up demand.
        mgr.begin_reconcile("target:room:7").unwrap().finish(false);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn single_flight_and_status() {
        let mgr = SyncManager::new("user:1");
        mgr.track_targets(vec![room_target(7)]).await;
        assert_eq!(
            mgr.target_status("target:room:7").await,
            Some(ReconcileStatus::Idle)
        );
        assert_eq!(mgr.target_status("target:room:9").await, None);
        let run = mgr.begin_reconcile("target:room:7").unwrap();
        assert!(mgr.begin_reconcile("target:room:7").is_none());
        assert_eq!(
            mgr.target_status("target:room:7").await,
            Some(ReconcileStatus::Reconciling)
        );
        run.finish(false);
        assert_eq!(
            mgr.target_status("target:room:7").await,
            Some(ReconcileStatus::Idle)
        );
        mgr.begin_reconcile("target:room:7").unwrap().finish(true);
        assert_eq!(
            mgr.target_status("target:room:7").await,
            Some(ReconcileStatus::Failed)
        );
    }

    #[tokio::test]
    async fn stale_end_is_noop_on_generation_mismatch() {
        let mgr = SyncManager::new("user:1");
        mgr.track_targets(vec![room_target(7)]).await;
        let stale = mgr.begin_reconcile("target:room:7").unwrap();
        // Scope reset clears in-flight and bumps generation.
        mgr.on_disconnect().await;
        // Fresh run starts after the reset.
        let fresh = mgr.begin_reconcile("target:room:7").unwrap();
        assert_ne!(stale.generation, fresh.generation);
        // Stale completion must not clear the fresh run nor set Failed.
        stale.finish(true);
        assert!(mgr.is_reconciling("target:room:7").await);
        assert_eq!(
            mgr.target_status("target:room:7").await,
            Some(ReconcileStatus::Reconciling)
        );
        fresh.finish(false);
        assert_eq!(
            mgr.target_status("target:room:7").await,
            Some(ReconcileStatus::Idle)
        );
    }

    #[tokio::test]
    async fn dirty_retained_when_signal_dropped() {
        let mgr = SyncManager::new("user:1");
        mgr.track_targets(vec![room_target(7)]).await;
        // No signal channel: full/closed channel simulated with capacity 0
        // is racy, so use a channel that is already full.
        let (tx, mut rx) = mpsc::channel(1);
        // Fill it so the next try_send fails.
        tx.try_send(RecoverySignal::PumpDead).unwrap();
        mgr.set_signal_tx(tx).await;
        let run = mgr.begin_reconcile("target:room:7").unwrap();
        mgr.handle_hint(b"opaque").await;
        assert_eq!(mgr.dirty_keys().await, vec!["target:room:7".to_string()]);
        run.finish(false);
        // Enqueue failed, so the marker must be retained for the tick sweep.
        assert_eq!(mgr.dirty_keys().await, vec!["target:room:7".to_string()]);
        // Drain to make room, then the next run's completion retries.
        let _ = rx.try_recv().unwrap();
        mgr.begin_reconcile("target:room:7").unwrap().finish(false);
        assert!(mgr.dirty_keys().await.is_empty());
    }

    #[tokio::test]
    async fn stale_drop_cannot_release_retracked_target_or_consume_its_hint() {
        let mgr = SyncManager::new("user:1");
        let key = "target:room:7";
        let (tx, mut rx) = mpsc::channel(1);
        mgr.set_signal_tx(tx).await;
        mgr.track_targets(vec![room_target(7)]).await;
        let stale = mgr.begin_reconcile(key).unwrap();
        mgr.untrack_targets(&[key.into()]).await;
        mgr.track_targets(vec![room_target(7)]).await;
        let run = mgr.begin_reconcile(key).unwrap();
        mgr.handle_hint(b"opaque").await;
        drop(stale);
        assert!(mgr.begin_reconcile(key).is_none());
        assert!(rx.try_recv().is_err());
        drop(run);
        assert_eq!(mgr.target_status(key).await, Some(ReconcileStatus::Failed));
        assert!(
            matches!(rx.try_recv(), Ok(RecoverySignal::Demand { target_key }) if target_key == key)
        );
        assert!(mgr.dirty_keys().await.is_empty());
    }

    #[tokio::test]
    async fn untrack_emits_conversation_removed() {
        let mgr = SyncManager::new("user:1");
        mgr.track_targets(vec![room_target(7)]).await;
        mgr.untrack_targets(&["target:room:7".to_string()]).await;
        assert!(mgr.tracked_keys().await.is_empty());
        assert_eq!(mgr.target_status("target:room:7").await, None);
        assert!(matches!(
            mgr.try_next_event().await,
            Some(SyncEvent::ConversationRemoved { target_key })
            if target_key == "target:room:7"
        ));
    }

    #[tokio::test]
    async fn set_principal_resets_and_bumps() {
        let mgr = SyncManager::new("user:1");
        mgr.track_targets(vec![room_target(7)]).await;
        let g0 = mgr.generation().await;
        mgr.set_principal("user:2".to_string()).await;
        assert_eq!(mgr.generation().await, g0.wrapping_add(1));
        assert!(mgr.tracked_keys().await.is_empty());
    }

    #[tokio::test]
    async fn fence_rejects_stale_scope() {
        let mgr = SyncManager::new("user:1");
        let g = mgr.generation().await;
        assert!(mgr.check_fence("user:1", g).await);
        assert!(!mgr.check_fence("user:2", g).await);
        mgr.set_principal("user:2".to_string()).await;
        assert!(!mgr.check_fence("user:1", g).await);
    }
}
