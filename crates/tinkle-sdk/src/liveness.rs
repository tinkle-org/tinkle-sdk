//! Native Returning-only application liveness. Core transport ping is independent.
//! Each owned task issues one observed KeepAlive at a time, never replays a
//! failed sequence, and delegates recovery to the existing client supervisor.
use crate::{Client, TinkleError};
use prost::Message;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;
use syntra_runtime::CancelToken;

pub(crate) const KEEP_ALIVE_METHOD: &str = "/tinkle.v1.ConnectionService/KeepAlive";
pub(crate) const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// One bounded join attempt. Syntra retains unfinished carrier/policy ownership in
/// the handle; neither an incomplete report nor an error permits another socket.
pub(crate) async fn transport_joined(handle: &mut syntra_net::tcp::ClientHandle) -> bool {
    handle.suspend();
    matches!(
        handle.shutdown_transport(Duration::from_secs(1)).await,
        Ok(syntra_net::TransportShutdown::Complete)
    )
}

/// Retain a pre-install/status handle through incomplete reports and cancelled join waiters.
pub(crate) async fn join_retained_transport(
    slot: &mut Option<syntra_net::tcp::ClientHandle>,
) -> bool {
    if let Some(handle) = slot.as_mut() {
        if !transport_joined(handle).await {
            return false;
        }
    }
    slot.take();
    true
}

/// Public Client clones own this anchor; background callers do not retain it.
/// Dropping the last host owner cancels background work instead of forming a
/// Client → Live → task → Client retention cycle.
#[derive(Default)]
pub(crate) struct ClientOwner {
    pub(crate) gone: CancelToken,
}
impl Drop for ClientOwner {
    /// Cancel background observers when the last host ownership anchor is released.
    fn drop(&mut self) {
        self.gone.cancel();
    }
}

/// Local identity of exactly one socket/Core generation, never a credential.
pub(crate) struct LiveGeneration {
    /// Socket-only admission and last issued endpoint. Never persisted.
    pub(crate) fresh_direct_call: std::sync::Mutex<Option<crate::direct_calls::Admission>>,
    pub(crate) direct_peer: std::sync::atomic::AtomicU64,
    pub(crate) direct_lane: std::sync::Mutex<std::sync::Weak<crate::direct_calls::signals::Lane>>,
    pub(crate) direct_terminal: tokio::sync::Mutex<()>,
    /// Journal version of the endpoint handed to the group media host on this socket.
    pub(crate) group_endpoint: std::sync::atomic::AtomicI64,
    pub(crate) joined_room: std::sync::Mutex<Option<crate::group_membership::JoinedDisplay>>,
    pub(crate) call_visibility: crate::call_updates::Visibility,
    display_runtime: std::sync::OnceLock<tokio::runtime::Handle>,
    pub(crate) daily_revision: std::sync::atomic::AtomicU64,
    pub(crate) daily_confirmed: std::sync::atomic::AtomicU64,
    pub(crate) daily_unsupported: AtomicBool,
    pub(crate) dialogs: crate::chats::DialogDemand,
    pub(crate) room_demand: crate::chats::RoomDemand,
    pub(crate) bot_demand: crate::chats::BotDemand,
    pub(crate) activity: crate::chats::LiveActivity,
    pub(crate) engagement_dispatch: Arc<tokio::sync::RwLock<()>>,
    pub(crate) channel_dispatch: Arc<tokio::sync::RwLock<()>>,
    /// Invalidates an overlapping private recents read, not a catalog revision.
    pub(crate) sticker_recents: std::sync::atomic::AtomicU64,
    /// Supersedes collection reads without turning a receipt into catalog state.
    pub(crate) sticker_catalog: std::sync::atomic::AtomicU64,
    /// Interrupt held downloads and active renderers independently of SQLite.
    pub(crate) sticker_viewers: tokio::sync::watch::Sender<()>,
    pub(crate) sticker_writer: Arc<tokio::sync::Mutex<()>>,
    pub(crate) sticker_confirmed: std::sync::atomic::AtomicU64,
    pub(crate) sticker_pending: AtomicBool,
    pub(crate) sticker_unsupported: AtomicBool,
    pub(crate) unavailable_pack_lists: std::sync::atomic::AtomicU8,
    pub(crate) sticker_requests: crate::chats::StickerRequests,
    /// Local overlap fence only. Bot replies carry no settings revision.
    pub(crate) bot_settings: std::sync::atomic::AtomicU64,
    /// Invalidates committed observations only when exact withdrawal is insufficient.
    pub(crate) bot_observations: std::sync::atomic::AtomicU64,
    pub(crate) bot_writers: std::sync::atomic::AtomicUsize,
    /// Local invalidation only. Never compare an inventory revision with a room revision.
    pub(crate) boost_changes: std::sync::atomic::AtomicU64,
    pub(crate) boost_writers: std::sync::atomic::AtomicUsize,
    pub(crate) inventory: std::sync::OnceLock<Arc<crate::boost_inventory::Scope>>,
    /// Odd while a private billing command is in flight. Hints advance by two.
    pub(crate) billing_changes: std::sync::atomic::AtomicU64,
    pub(crate) billing_supply: crate::billing::display::Supply,
    pub(crate) cloud: crate::cloud_config::RefreshState,
    pub(crate) account_updates: crate::account_sync::Demand,
    pub(crate) account_incarnation: std::sync::OnceLock<u64>,
    pub(crate) message_deployment: std::sync::OnceLock<String>,
    pub(crate) profile: std::sync::OnceLock<Arc<crate::client::self_profile::ProfileDemand>>,
    pub(crate) open: AtomicBool,
    /// Local lifecycle retirement must never masquerade as unexpected authenticated loss.
    pub(crate) retiring: AtomicBool,
    pub(crate) returning: bool,
    /// Local source/binding installation identity, distinct from the protocol enrollment epoch.
    pub(crate) source_revision: u64,
    pub(crate) closed: CancelToken,
    pub(crate) classified: AtomicBool,
    /// Sticky decision, retained even if observational teardown cancels this worker.
    pub(crate) terminal_failure: AtomicBool,
}
impl LiveGeneration {
    pub(crate) fn bind_display(&self) {
        self.display_runtime
            .get_or_init(tokio::runtime::Handle::current);
    }

    /// Retire exactly the previous display lease. Observers independently
    /// check for a missed retirement before serving their next revision.
    pub(crate) fn retire_displays(&self, session: u128) {
        self.call_visibility.retire_media();
        self.call_visibility.quality.retire();
        let (Some(runtime), Some(profile)) = (self.display_runtime.get(), self.profile.get())
        else {
            return;
        };
        let db = profile.db.clone();
        let principal = format!("user:{}", profile.owner);
        runtime.spawn_blocking(move || {
            let _ = db.retire_call_session(&principal, session);
            let _ = db.retire_daily_session(&principal, session);
            let _ = db.retire_billing_session(&principal, session);
            let _ = db.retire_community_session(&principal, session);
        });
    }

    pub(crate) fn daily_pending(&self) -> bool {
        self.profile.get().is_some()
            && self.daily_revision.load(Ordering::SeqCst)
                != self.daily_confirmed.load(Ordering::SeqCst)
    }

    pub(crate) fn invalidate_stickers(&self) {
        self.sticker_catalog.fetch_add(1, Ordering::SeqCst);
        self.sticker_viewers.send_replace(());
    }

    pub(crate) fn sticker_work_pending(&self) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        self.profile.get().is_some()
            && (self.sticker_pending.load(SeqCst)
                || self.sticker_catalog.load(SeqCst) != self.sticker_confirmed.load(SeqCst))
    }

    /// Allocate fresh open/closed fences with failure classification still pending.
    pub(crate) fn new(returning: bool, source_revision: u64) -> Arc<Self> {
        Arc::new(Self {
            fresh_direct_call: Default::default(),
            direct_peer: Default::default(),
            direct_lane: Default::default(),
            direct_terminal: Default::default(),
            group_endpoint: Default::default(),
            joined_room: Default::default(),
            call_visibility: Default::default(),
            display_runtime: Default::default(),
            daily_revision: Default::default(),
            daily_confirmed: Default::default(),
            daily_unsupported: Default::default(),
            dialogs: Default::default(),
            room_demand: Default::default(),
            bot_demand: Default::default(),
            activity: Default::default(),
            engagement_dispatch: Default::default(),
            channel_dispatch: Default::default(),
            sticker_recents: Default::default(),
            sticker_catalog: Default::default(),
            sticker_viewers: Default::default(),
            sticker_writer: Default::default(),
            sticker_confirmed: Default::default(),
            sticker_pending: Default::default(),
            sticker_unsupported: Default::default(),
            unavailable_pack_lists: Default::default(),
            sticker_requests: Default::default(),
            bot_settings: Default::default(),
            bot_observations: Default::default(),
            bot_writers: Default::default(),
            boost_changes: Default::default(),
            boost_writers: Default::default(),
            inventory: Default::default(),
            billing_changes: Default::default(),
            billing_supply: Default::default(),
            cloud: Default::default(),
            account_updates: Default::default(),
            account_incarnation: Default::default(),
            message_deployment: Default::default(),
            profile: Default::default(),
            open: AtomicBool::new(true),
            retiring: AtomicBool::new(false),
            returning,
            source_revision,
            closed: CancelToken::new(),
            classified: AtomicBool::new(false),
            terminal_failure: AtomicBool::new(false),
        })
    }

    /// Record terminal policy before any wake or await; a later carrier-loss result cannot undo it.
    pub(crate) fn record_failure(&self, error: &TinkleError) {
        if !matches!(error.recovery_decision(), crate::RecoveryDecision::Retry) {
            self.terminal_failure.store(true, Ordering::SeqCst);
        }
    }
}

/// Abort safety and joined explicit retirement for auxiliary connection tasks.
pub(crate) struct AbortTask(Option<tokio::task::JoinHandle<()>>);
impl AbortTask {
    /// Adopt an auxiliary task so dropping its owner cannot silently detach it.
    pub(crate) fn new(task: tokio::task::JoinHandle<()>) -> Self {
        Self(Some(task))
    }
    /// Abort and join while retaining the handle if the shutdown waiter is cancelled.
    pub(crate) async fn shutdown(&mut self) {
        if let Some(task) = self.0.as_mut() {
            task.abort();
            let _ = task.await;
        }
        self.0 = None;
    }
}
impl Drop for AbortTask {
    /// Abort any task that explicit shutdown has not yet joined.
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

/// Live-owned task. Explicit lifecycle retirement cancels and joins; Drop is
/// only a final abort safety net if the entire client owner is dropped.
pub(crate) struct LivenessTask {
    stop: CancelToken,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl LivenessTask {
    /// Run a selected failure under the same cancellable owner as the actual heartbeat loop.
    #[cfg(test)]
    pub(crate) fn spawn_failure(
        client: Client,
        generation: Arc<LiveGeneration>,
        error: TinkleError,
    ) -> Self {
        let stop = CancelToken::new();
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            tokio::select! { biased;
                _ = stopped.cancelled() => {},
                _ = client.fail_liveness(&generation, &error) => {},
            }
        });
        Self {
            stop,
            task: Some(task),
        }
    }
    /// Own one generation-bound loop, cancellable by lifecycle stop or loss of host ownership.
    pub(crate) fn spawn(
        client: Client,
        generation: Arc<LiveGeneration>,
        owner_gone: CancelToken,
    ) -> Self {
        let stop = CancelToken::new();
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stopped.cancelled() => {},
                _ = owner_gone.cancelled() => client.suspend_orphan(&generation).await,
                _ = run(client.clone(), generation.clone()) => {},
            }
        });
        Self {
            stop,
            task: Some(task),
        }
    }

    /// Cancel and join the local loop; this does not prove cancellation of a dispatched remote RPC.
    pub(crate) async fn shutdown(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.as_mut() {
            let _ = task.await;
        }
        self.task = None;
    }
}
impl Drop for LivenessTask {
    /// Cancel and abort as a final safety net when no lifecycle caller remains to join.
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Probe sequentially, deferring local admission barriers and retiring only the captured generation.
async fn run(client: Client, generation: Arc<LiveGeneration>) {
    let mut ticks = tokio::time::interval_at(
        tokio::time::Instant::now() + KEEP_ALIVE_INTERVAL,
        KEEP_ALIVE_INTERVAL,
    );
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut sequence = 0u64;
    loop {
        tokio::select! {
            biased;
            _ = generation.closed.cancelled() => {
                client.fail_liveness(&generation, &TinkleError::NetworkUnavailable).await;
                return;
            },
            _ = ticks.tick() => {},
        }
        if client.is_suspended().await {
            return;
        }
        if !generation.open.load(Ordering::SeqCst) {
            client
                .fail_liveness(&generation, &TinkleError::NetworkUnavailable)
                .await;
            return;
        }
        let Some(next) = sequence.checked_add(1) else {
            client
                .fail_liveness(
                    &generation,
                    &TinkleError::Configuration("KeepAlive sequence exhausted".into()),
                )
                .await;
            return;
        };
        sequence = next;
        let request = tinkle_sdk_schema::proto::KeepAliveRequest { sequence };
        // FIFO initialization admission does not spend the heartbeat RPC budget.
        // A restoration barrier defers admission; it is not transport failure.
        let Some(result) = client.call_keep_alive(request.encode_to_vec()).await else {
            continue;
        };
        let result = match result {
            Ok(bytes) => tinkle_sdk_schema::proto::KeepAliveResponse::decode(bytes.as_slice())
                .map_err(|_| TinkleError::Codec("invalid KeepAlive response".into()))
                .and_then(|response| {
                    if response.sequence == sequence {
                        Ok(())
                    } else {
                        Err(TinkleError::Codec("KeepAlive sequence mismatch".into()))
                    }
                }),
            Err(TinkleError::NotConnected(_)) => Err(TinkleError::NetworkUnavailable),
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            client.fail_liveness(&generation, &error).await;
            return;
        }
        if !generation.open.load(Ordering::SeqCst) {
            client
                .fail_liveness(&generation, &TinkleError::NetworkUnavailable)
                .await;
            return;
        }
    }
}
