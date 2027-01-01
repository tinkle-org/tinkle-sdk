//! One read-only account scan inside the existing native supervisor. Discovery and
//! target pages take turns; no reader, subscription or notification is required.
use super::*;
use crate::chats::DialogScan;
use crate::CloudSyncStatus as Status;
use std::time::Duration;
use tinkle_sdk_schema::{proto as p, sync::PageMore};
use tinkle_sdk_storage::{
    cloud::{Pass, Progress, Work},
    Storage, StorageError,
};
use tokio::time::{sleep, timeout, Instant};

#[path = "updates.rs"]
mod updates;
use updates::Step;
#[cfg(test)]
pub(crate) use updates::{empty_foreground_reply, empty_inventory_reply};

#[path = "boost_repair.rs"]
mod boost_repair;

#[path = "sync_status.rs"]
mod sync_status;
pub(super) use sync_status::Scope as SyncScope;
pub use sync_status::SyncStatusSubscription;

const PAGE_TIME: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_secs(5);

#[path = "cloud/admission.rs"]
mod admission;
pub(super) use admission::{admission_changed, Capability};

#[derive(Default, Clone, PartialEq, Eq)]
pub(super) enum Mode {
    #[default]
    Off,
    Scan,
    Deployment(Arc<Capability>),
    #[cfg(test)]
    Committed,
    #[cfg(test)]
    Incremental,
}

/// The proof published alongside a scan belongs to its original watch version.
#[derive(Clone)]
pub(crate) struct ScanAdmission {
    original: tokio::sync::watch::Receiver<Mode>,
    database: Option<Arc<str>>,
}

/// A single durable discovery claim can outlive its socket. Keep ownership of
/// any blocking retirement even if the waiting supervisor is cancelled.
pub(super) struct DiscoveryOwner {
    pass: Pass,
    deployment: String,
    admission: tokio::sync::watch::Receiver<Mode>,
    retiring: Option<tokio::task::JoinHandle<Result<(), StorageError>>>,
}

impl Client {
    /// Opt a native SQLite client into foreground account sync. Shares `start`'s
    /// single supervisor even when the application already started or connected it.
    pub async fn start_foreground_sync(&self) -> Result<(), TinkleError> {
        // No deployment authority is provisioned. Neither the host nor the peer
        // can supply a capability through foreground startup.
        self.start_cloud(Mode::foreground(None)).await
    }

    // No production admission until access reauthorization and all reducers are qualified.
    #[cfg(test)]
    pub(crate) async fn start_committed_sync(&self) -> Result<(), TinkleError> {
        self.start_cloud(Mode::Committed).await
    }

    async fn start_cloud(&self, mode: Mode) -> Result<(), TinkleError> {
        if self.sqlite.is_none() {
            return Err(TinkleError::Configuration(
                "foreground sync requires SQLite".into(),
            ));
        }
        self.start(Vec::new()).await?;
        let _connection = self.connect_lock.lock().await;
        // A manual Returning connection may already be installed. Future connections
        // take the same mode at installation; never install a second reader on this one.
        let owner = match &*self.trust_source.read().await {
            TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
            _ => None,
        };
        let mut live = self.live.write().await;
        if matches!(*self.foreground_sync.borrow(), Mode::Off | Mode::Scan) {
            if mode.requires_fresh_scan() {
                if let Some(live) = live.as_ref() {
                    live.sync_mgr.cloud_hints.fetch_add(1, Ordering::SeqCst);
                }
            }
            self.foreground_sync.send_if_modified(|current| {
                if *current == mode {
                    return false;
                }
                *current = mode;
                true
            });
        }
        if let (Some(live), Some(owner)) = (live.as_mut(), owner) {
            if live.cloud_task.is_none() {
                live.cloud_task = self.start_cloud_config(live.generation.clone(), owner);
            }
        }
        Ok(())
    }

    /// Whether the host opted this client into foreground account work.
    pub fn foreground_sync_enabled(&self) -> bool {
        *self.foreground_sync.borrow() != Mode::Off
    }

    pub(crate) async fn wait_foreground_sync(&self) {
        let mut mode = self.foreground_sync.subscribe();
        let _ = mode.wait_for(|mode| *mode != Mode::Off).await;
    }

    pub(super) fn check_cloud_generation(&self) -> Result<(), TinkleError> {
        self.transfer_application_fence()?;
        if self.pass_admission.as_ref().is_some_and(admission_changed)
            || self.is_locally_suspended()
            || !self
                .call_generation
                .as_ref()
                .is_some_and(|g| self.session_state.active_on(g))
        {
            return Err(TinkleError::Sync("foreground generation retired".into()));
        }
        Ok(())
    }

    /// Pin socket installation during the blocking commit, not during the network read.
    pub(super) fn cloud_commit_guard(
        &self,
    ) -> Result<tokio::sync::OwnedRwLockReadGuard<Option<Live>>, TinkleError> {
        let live = self
            .live
            .clone()
            .try_read_owned()
            .map_err(|_| TinkleError::Sync("connection changing".into()))?;
        self.check_cloud_generation()?;
        Ok(live)
    }

    /// Both the proof check and blocking action retain the client commit gate through cancellation.
    pub(crate) async fn cloud_db<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Storage) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, TinkleError> {
        let db = self
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("cloud cache missing".into()))?;
        let guard = self.checkpoint_save.clone().lock_owned().await;
        let caller = self.background_clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _socket = caller.cloud_commit_guard()?;
            f(&db)
                .map_err(|_| TinkleError::CursorStore("foreground page transaction failed".into()))
        })
        .await
        .map_err(|_| TinkleError::CursorStore("foreground page worker failed".into()))?
    }

    pub(super) async fn supervise_cloud(&self) {
        if self.sqlite.is_none() {
            std::future::pending::<()>().await;
        }
        loop {
            if self.retire_withdrawn_discovery().await.is_err() {
                sleep(RETRY).await;
                continue;
            }
            if !self.is_locally_suspended() {
                if let Ok(generation) = self.session_generation() {
                    let (epoch, revision) = (self.reconcile_epoch(), generation.source_revision);
                    let c = self
                        .for_session_generation(generation.clone())
                        .for_application_scope(epoch, revision);
                    if let Ok(owner) = c.check_owner_read(None) {
                        if !self.foreground_sync_enabled() {
                            tokio::select! {
                                biased;
                                _ = generation.closed.cancelled() => {},
                                _ = self.wait_foreground_sync() => continue,
                                _ = Box::pin(c.supervise_dialog_hints(&generation, owner)) => {},
                            }
                        } else if let Ok(mgr) = c.live_mgr().await {
                            let hint = (
                                mgr.cloud_hints.load(Ordering::SeqCst),
                                generation.dialogs.revision(),
                            );
                            if Box::pin(c.cloud_pass(&mgr, format!("user:{owner}"), hint))
                                .await
                                .is_err()
                            {
                                publish(&mgr, Status::Failed, hint);
                                if c.committed_sync_enabled() {
                                    tokio::select! { _ = generation.closed.cancelled() => {}, _ = sleep(RETRY) => {} }
                                }
                            }
                        }
                    }
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    // Ordinary supervised sessions repair hinted dialogs without opting into history scans.
    async fn supervise_dialog_hints(&self, generation: &Arc<LiveGeneration>, owner: i64) {
        let mut completed = 0;
        loop {
            generation.dialogs.changed_since(completed).await;
            let revision = generation.dialogs.revision();
            let result = self.repair_dialogs(generation, owner, revision).await;
            if result.is_ok() {
                completed = revision;
            } else if self.check_owner_read(Some(owner)).is_err() {
                return;
            } else {
                tokio::select! {
                    _ = generation.dialogs.changed_since(revision) => {},
                    _ = sleep(RETRY) => {},
                }
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    async fn repair_dialogs(
        &self,
        generation: &Arc<LiveGeneration>,
        owner: i64,
        revision: u64,
    ) -> Result<(), TinkleError> {
        self.check_owner_read(Some(owner))?;
        let principal = format!("user:{owner}");
        let p = principal.clone();
        let incarnation = self
            .cloud_db(move |db| db.principal_cache_incarnation(&p))
            .await?;
        timeout(
            PAGE_TIME,
            self.reconcile_dialog_removals(generation, &principal, incarnation),
        )
        .await
        .map_err(|_| TinkleError::Sync("dialog recheck timed out".into()))??;
        let mut scan = DialogScan::default();
        loop {
            self.check_cloud_generation()?;
            timeout(
                PAGE_TIME,
                self.load_dialogs_at_revision(&mut scan, 100, Some(incarnation), revision),
            )
            .await
            .map_err(|_| TinkleError::Sync("dialog page timed out".into()))??;
            if !scan.more() {
                return Ok(());
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    fn recipient_admission(&self) -> tokio::sync::watch::Receiver<Mode> {
        if let Some(original) = &self.pass_admission {
            return original.clone();
        }
        self.foreground_sync.subscribe()
    }

    /// No live-generation guard: the storage transaction compares both pass
    /// and cache incarnation. A superseding pass already owns its eligibility.
    pub(super) async fn retire_withdrawn_discovery(&self) -> Result<(), TinkleError> {
        let mut slot = self.discovery_owner.lock().await;
        let Some(owner) = slot.as_mut() else {
            return Ok(());
        };
        if !admission_changed(&owner.admission) {
            return Ok(());
        }
        let failed = || TinkleError::CursorStore("discovery retirement failed".into());
        if owner.retiring.is_none() {
            let db = self.sqlite_storage().ok_or_else(failed)?;
            let guard = self.checkpoint_save.clone().lock_owned().await;
            let pass = owner.pass.clone();
            let deployment = owner.deployment.clone();
            owner.retiring = Some(tokio::task::spawn_blocking(move || {
                let _guard = guard;
                pass.retire_incremental(&db, &deployment)
            }));
        }
        let result = owner.retiring.as_mut().ok_or_else(failed)?.await;
        owner.retiring = None;
        match result {
            Ok(Ok(()) | Err(StorageError::CacheScopeChanged)) => {
                *slot = None;
                Ok(())
            }
            _ => Err(failed()),
        }
    }

    async fn cloud_pass(
        &self,
        mgr: &Arc<SyncManager>,
        principal: String,
        hint: (u64, u64),
    ) -> Result<(), TinkleError> {
        self.retire_withdrawn_discovery().await?;
        let mut admission = self.recipient_admission();
        let mode = admission.borrow().clone();
        let needs_identity = matches!(mode, Mode::Deployment(_));
        let p = principal.clone();
        let (incarnation, mut database) = self
            .cloud_db(move |db| {
                let database = needs_identity
                    .then(|| db.authored_cache_identity().ok())
                    .flatten();
                Ok((
                    db.principal_cache_incarnation(&p)?,
                    database.map(Arc::<str>::from),
                ))
            })
            .await?;
        // A wipe can require a fresh pass on the same socket. Only a new
        // pass consumes demand; a wake during a page survives publication.
        mgr.cloud_status.send_replace(crate::sync::ScanState {
            status: Status::Scanning,
            hint,
            cache: Some(incarnation),
            requested: false,
        });
        let pass = Pass {
            principal,
            incarnation,
            id: rand::random(),
        };
        // Retire eligibility on *every* exit after withdrawal, including a
        // simultaneous hint, failed read or idle wake. Never recapture an
        // admission from a newer pass in a nested worker.
        let mut caller = self.background_clone();
        caller.pass_admission = Some(admission.clone());
        if !mode.matches_pass(self, &pass, database.as_deref().unwrap_or_default()) {
            caller.refuse_recipient_progress();
            admission = self.foreground_sync.subscribe();
            if *admission.borrow() != Mode::Scan {
                return Ok(());
            }
            database = None;
            caller.pass_admission = Some(admission.clone());
        }
        caller.pass_database = database.clone();
        *mgr.cloud_admission
            .lock()
            .map_err(|_| TinkleError::Sync("scan admission unavailable".into()))? =
            Some(ScanAdmission {
                original: admission.clone(),
                database,
            });
        let generation = self
            .call_generation
            .as_ref()
            .ok_or_else(|| TinkleError::Sync("missing scan owner".into()))?;
        let result = tokio::select! {
            biased;
            _ = generation.closed.cancelled() => Ok(()),
            result = Box::pin(caller.run_cloud_pass(mgr, pass, hint)) => result,
        };
        if admission_changed(&admission) {
            publish(mgr, Status::CatchingUp, hint);
            self.retire_withdrawn_discovery().await?;
            return Ok(());
        }
        result
    }

    async fn catalog_turn(
        &self,
        pass: &Pass,
        mut stickers: updates::StickerSweep,
    ) -> Result<(updates::StickerSweep, Status), TinkleError> {
        // Yield only the join, never a future queued on checkpoint_save.
        // Otherwise the next foreground reader could wait behind an unpolled
        // waiter. Dropping this pass also aborts its one outstanding turn.
        let caller = self.background_clone();
        let pass = pass.clone();
        let mut page = tokio::task::JoinSet::new();
        page.spawn(async move {
            let status = stickers.turn(&caller, &pass).await?;
            if status != Status::CatchingUp {
                stickers.serve(&caller, &pass).await;
            }
            Ok((stickers, status))
        });
        match page.join_next().await {
            Some(Ok(result)) => result,
            _ => Err(TinkleError::Sync("catalog worker interrupted".into())),
        }
    }

    async fn run_cloud_pass(
        &self,
        mgr: &Arc<SyncManager>,
        pass: Pass,
        mut hint: (u64, u64),
    ) -> Result<(), TinkleError> {
        let incarnation = pass.incarnation;
        let mut demand = mgr.cloud_status.subscribe();
        // Never probe an unqualified deployment. If enabled during an existing
        // scan, begin a fresh pass rather than crediting pre-cut reads.
        let committed = self.committed_sync_enabled();
        let generation = self
            .call_generation
            .as_ref()
            .ok_or_else(|| TinkleError::Sync("missing scan owner".into()))?;
        let admission = self.recipient_admission();
        let incremental = if committed && admission.borrow().incremental() {
            let q = pass.clone();
            let installation = self.recipient_deployment().await?;
            let caller = self.background_clone();
            let socket = generation.clone();
            let manager = mgr.clone();
            let original = admission.clone();
            let mut slot = self.discovery_owner.clone().lock_owned().await;
            self.cloud_db(move |db| {
                if slot
                    .as_ref()
                    .is_some_and(|old| admission_changed(&old.admission))
                {
                    return Err(StorageError::CacheScopeChanged);
                }
                let authorized = || {
                    caller.check_cloud_generation().is_ok()
                        && caller.incremental_sync_enabled()
                        && socket.dialogs.revision() == hint.1
                        && manager.cloud_hints.load(Ordering::SeqCst) == hint.0
                };
                // A hint counter is monotone for this socket. It does not
                // demand perpetual discovery once the exact revision settled.
                let covered = *manager
                    .covered_hints
                    .lock()
                    .map_err(|_| StorageError::CacheScopeChanged)?;
                let reuse = if hint != (0, 0) && covered != Some(hint) {
                    false
                } else {
                    let attempt = if let Some(database_id) = caller.pass_database.as_deref() {
                        let profile = socket
                            .profile
                            .get()
                            .ok_or(StorageError::CacheScopeChanged)?;
                        let account_digest = profile.account_digest();
                        q.begin_protected_incremental(
                            db,
                            &installation,
                            &caller.cloud_namespace,
                            &account_digest,
                            database_id,
                            authorized,
                        )
                    } else {
                        #[cfg(not(test))]
                        return Err(StorageError::CacheScopeChanged);
                        #[cfg(test)]
                        q.begin_incremental(db, &installation, &caller.cloud_namespace, authorized)
                    };
                    match attempt {
                        Ok(()) => true,
                        Err(StorageError::CacheScopeChanged) => false,
                        Err(e) => return Err(e),
                    }
                };
                if !reuse {
                    if admission_changed(&original) {
                        return Err(StorageError::CacheScopeChanged);
                    }
                    q.begin(db)?;
                }
                // Install the retirement owner in the same blocking worker that
                // rotates the pass, even if the socket disappears during commit.
                *slot = Some(DiscoveryOwner {
                    pass: q,
                    deployment: installation,
                    admission: original,
                    retiring: None,
                });
                Ok(reuse)
            })
            .await?
        } else {
            let q = pass.clone();
            self.cloud_db(move |db| q.begin(db)).await?;
            false
        };
        if admission_changed(&admission) || committed != self.committed_sync_enabled() {
            return Ok(());
        }
        let mut dialogs = hint.1;
        let mut removals_due = true;
        let mut recipient_after = if committed {
            self.begin_updates(&pass, mgr).await?
        } else {
            None
        };
        if !incremental && self.incremental_sync_enabled() {
            self.arm_rediscovery(&pass).await?;
        }
        let deployment = self.claim_message_repairs(&pass).await?;
        let mut repair_hint = hint.0;
        let mut repair_after = None;
        let mut updates = Step::Scan;
        let start = Instant::now();
        // A completed page with outstanding Help work already owns a
        // checkpoint-bound proof. Give the local scan its first turn before
        // a quiet poll can rotate that proof. A blocked scan still polls on
        // the normal retry deadline; a partial page continues immediately.
        let recovering_config = recipient_after.as_ref().is_some_and(|(pos, _)| {
            pos.checkpoint().is_some() && !pos.partial() && pos.demand().config
        });
        let mut update_due = if recovering_config {
            start + RETRY
        } else {
            start
        };
        let mut burst = 0;
        let now = || start.elapsed().as_millis() as i64;
        let mut discovery = (!incremental).then(DialogScan::default);
        let mut unread_after = Some(0);
        let mut boosts = boost_repair::Sweep::new(self.enrollment_trust().await.outbox_namespace());
        // Keep exactly one page on the pass. Yield the turn, not the request:
        // restarting a held page here would replay every private continuation.
        let catalog_turn = |stickers| Box::pin(self.catalog_turn(&pass, stickers));
        let mut catalog = catalog_turn(updates::StickerSweep::new(incremental));
        let mut call_lists = updates::CallListSweep::default();
        let mut group_calls = updates::GroupSweep::default();
        let mut dailies = updates::DailySweep::default();
        let mut ledger = updates::LedgerSweep::default();
        let mut rooms = updates::RoomSweep::default();
        let mut bots = updates::BotSweep::default();
        let mut retry = Instant::now();
        loop {
            self.check_cloud_generation()?;
            if committed != self.committed_sync_enabled() {
                return Ok(());
            }
            let revision = generation.dialogs.revision();
            if dialogs != revision {
                // Restart only discovery while targets are busy. Retain their queue and offsets.
                dialogs = revision;
                removals_due = true;
                discovery = Some(DialogScan::default());
                retry = Instant::now();
            }
            if removals_due && Instant::now() >= retry {
                removals_due = !matches!(
                    timeout(
                        PAGE_TIME,
                        self.reconcile_dialog_removals(generation, &pass.principal, incarnation),
                    )
                    .await,
                    Ok(Ok(()))
                );
                if removals_due {
                    retry = Instant::now() + RETRY;
                }
            }
            if let Some(scan) = &discovery {
                if Instant::now() >= retry {
                    let page = timeout(
                        PAGE_TIME,
                        self.cloud_discover(&pass, scan.clone(), dialogs, now()),
                    )
                    .await;
                    match page {
                        Ok(Ok(next)) => discovery = next,
                        Err(_) => retry = Instant::now() + RETRY,
                        Ok(Err(ref e))
                            if matches!(e.recovery_decision(), RecoveryDecision::Retry) =>
                        {
                            retry = Instant::now() + RETRY
                        }
                        Ok(Err(e)) if e.recovery_decision() == RecoveryDecision::Auth => {
                            return Err(e);
                        }
                        Ok(Err(_)) => {
                            discovery = Some(DialogScan::default());
                            retry = Instant::now() + RETRY;
                        }
                    }
                }
            }
            // Admission cannot wait for dialog exhaustion. Finish one key sweep
            // before consuming newer hints, interleaving a target turn per batch.
            let latest = mgr.cloud_hints.load(Ordering::SeqCst);
            if repair_after.is_none() && latest != repair_hint {
                repair_hint = latest;
                repair_after = Some(String::new());
            }
            if let Some(after) = repair_after.take() {
                let q = pass.clone();
                let scope = deployment.clone();
                repair_after = self
                    .cloud_db(move |db| q.claim_message_repairs(db, &scope, &after))
                    .await?;
            }
            // Give every range a turn before a new page can restart discovery.
            if let Some((pos, after)) = recipient_after.take() {
                recipient_after = self
                    .cloud_db(move |db| Ok(pos.admit_targets(db, &after)?.map(|next| (pos, next))))
                    .await?;
            }
            let ran_target = self.message_turn(mgr, &pass, &deployment, now()).await?;
            let boost_status = boosts.turn(self, &pass).await?;
            let sticker_status = match timeout(Duration::from_millis(25), &mut catalog).await {
                Ok(page) => {
                    let (next, status) = page?;
                    catalog = catalog_turn(next);
                    status
                }
                Err(_) => Status::CatchingUp,
            };
            let call_status = call_lists.turn(self, &pass).await?;
            let group_status = Box::pin(group_calls.turn(self, &pass)).await?;
            let daily_status = dailies.turn(self, &pass).await?;
            let ledger_status = ledger.turn(self, &pass).await?;
            let room_status = Box::pin(rooms.turn(self, &pass)).await?;
            let bot_status = Box::pin(bots.turn(self, &pass)).await?;
            let community = [room_status, bot_status, group_status];
            let q = pass.clone();
            let progress = self.cloud_db(move |db| q.progress(db)).await?;
            let admitting = repair_after.is_some() || recipient_after.is_some();
            let busy = admitting
                || community.contains(&Status::CatchingUp)
                || ran_target && progress != Progress::Complete
                || boost_status == Status::CatchingUp
                || ledger_status == Status::CatchingUp
                || sticker_status == Status::CatchingUp;
            let mut status = match progress {
                _ if generation.dialogs.revision() != dialogs => Status::CatchingUp,
                _ if removals_due || retry > Instant::now() => Status::Failed,
                Progress::Failed => Status::Failed,
                _ if committed && sticker_status == Status::Failed => Status::Failed,
                _ if sticker_status == Status::CatchingUp => Status::CatchingUp,
                _ if committed && call_status == Status::Failed => Status::Failed,
                _ if committed && daily_status == Status::Failed => Status::Failed,
                _ if committed && ledger_status == Status::Failed => Status::Failed,
                _ if committed && ledger_status == Status::CatchingUp => Status::CatchingUp,
                _ if discovery.is_some() || admitting => Status::Scanning,
                Progress::Complete => Status::CaughtUp,
                Progress::Unknown => Status::Unknown,
                Progress::More => Status::CatchingUp,
            };
            if admission_changed(&admission) {
                return Ok(());
            }
            if committed && recipient_after.is_none() {
                if Instant::now() >= update_due
                    || updates == Step::Scan && status == Status::CaughtUp
                {
                    updates = match self.update_step(&pass, status == Status::CaughtUp).await {
                        Ok(step) => step,
                        Err(error) if error.recovery_decision() == RecoveryDecision::Auth => {
                            return Err(error)
                        }
                        Err(_) => Step::Failed,
                    };
                    match updates {
                        Step::Dialogs(confirmed) => {
                            if confirmed != dialogs.wrapping_add(1)
                                || generation.dialogs.revision() != confirmed
                                || mgr.cloud_hints.load(Ordering::SeqCst) != hint.0
                            {
                                publish(mgr, Status::CatchingUp, hint);
                                return Ok(());
                            }
                            dialogs = confirmed;
                            hint.1 = confirmed;
                            generation.account_updates.repair(true, false);
                            // The new list is armed until a subsequent terminal
                            // poll. Bound back-to-back dialog pages as usual.
                            updates = Step::More;
                            if burst < 3 {
                                burst += 1;
                                update_due = Instant::now();
                            } else {
                                burst = 0;
                                update_due = Instant::now() + RETRY;
                            }
                        }
                        Step::Rescan => {
                            publish(mgr, Status::CatchingUp, hint);
                            return Ok(());
                        }
                        Step::More if burst < 3 => {
                            burst += 1;
                            update_due = Instant::now();
                        }
                        _ => {
                            burst = 0;
                            update_due = Instant::now() + RETRY;
                        }
                    }
                }
                status = match updates {
                    Step::More | Step::Scan if status == Status::CaughtUp => Status::CatchingUp,
                    Step::Failed => Status::Failed,
                    _ => status,
                };
            }
            if !busy
                && (generation.dialogs.revision() != dialogs
                    || discovery.is_none()
                        && (mgr.cloud_hints.load(Ordering::SeqCst) != hint.0 || dialogs != hint.1))
            {
                publish(mgr, Status::CatchingUp, hint);
                return Ok(());
            }
            if admission_changed(&admission) {
                return Ok(());
            }
            // Room repair affects reported readiness, not independent discovery
            // or completion of a recipient rebuild.
            let reported = match (status, boost_status) {
                // A bounded history miss cannot hold the entire account at
                // its initial cut, including independently verified invitations.
                (Status::CaughtUp, _) if call_lists.truncated => Status::Failed,
                (_, Status::Failed) => Status::Failed,
                (Status::CaughtUp, _) if community.contains(&Status::Failed) => Status::Failed,
                (Status::CaughtUp, _) if community.contains(&Status::CatchingUp) => {
                    Status::CatchingUp
                }
                // A recipient poll can enqueue display work after both turns.
                // That invalidates readiness, not recipient progress.
                (Status::CaughtUp, _)
                    if generation.profile.get().is_some()
                        && (generation.room_demand.pending_work()
                            || generation.bot_demand.serial.load(Ordering::SeqCst)
                                != generation.bot_demand.published.load(Ordering::SeqCst)) =>
                {
                    Status::CatchingUp
                }
                (Status::CaughtUp, _) if committed && self.protected_reads_pending(generation) => {
                    Status::CatchingUp
                }
                (Status::CaughtUp, _)
                    if committed && !updates::LedgerSweep::present(self, &pass).await? =>
                {
                    Status::CatchingUp
                }
                (Status::CaughtUp, _) if committed && generation.billing_pending() => {
                    Status::CatchingUp
                }
                (Status::CaughtUp, _)
                    if daily_status != Status::Failed && generation.daily_pending() =>
                {
                    Status::CatchingUp
                }
                (Status::CaughtUp, _)
                    if sticker_status != Status::Failed && generation.sticker_work_pending() =>
                {
                    Status::CatchingUp
                }
                (Status::CaughtUp, _)
                    if call_status != Status::Failed
                        && generation.profile.get().is_some()
                        && generation.call_visibility.lists_pending() =>
                {
                    Status::CatchingUp
                }
                (Status::CaughtUp, other) => other,
                _ => status,
            };
            if reported == Status::CaughtUp && self.incremental_sync_enabled() {
                *mgr.covered_hints
                    .lock()
                    .map_err(|_| TinkleError::Sync("scan evidence unavailable".into()))? =
                    Some(hint);
            }
            publish(mgr, reported, hint);
            // Backpressure even for a peer returning immediately with endless short pages.
            if busy
                || sticker_status != Status::Failed && generation.sticker_work_pending()
                || discovery.is_some() && retry <= Instant::now()
                || updates == Step::More && update_due <= Instant::now()
            {
                sleep(Duration::from_millis(25)).await;
            } else {
                tokio::select! {
                    _ = generation.sticker_requests.ready() => {},
                    _ = admission::wait_for_withdrawal(admission.clone()) => return Ok(()),
                    _ = async { let _ = demand.wait_for(|state| state.requested).await; } => {
                        publish(mgr, Status::CatchingUp, hint);
                        return Ok(());
                    }
                    _ = generation.dialogs.changed_since(dialogs) => {
                        publish(mgr, Status::CatchingUp, hint);
                        return Ok(());
                    }
                    _ = sleep(Duration::from_secs(1)) => {
                        // Cold list discovery yields to dialog, journal and history
                        // work. Ordinary start and local queries never enter this pass.
                        if let Some(after) = unread_after.filter(|_| status == Status::CaughtUp) {
                            unread_after = self.discover_unread(&pass, &deployment, after, dialogs).await?;
                        }
                    },
                }
            }
        }
    }

    async fn cloud_discover(
        &self,
        pass: &Pass,
        mut scan: DialogScan,
        revision: u64,
        now: i64,
    ) -> Result<Option<DialogScan>, TinkleError> {
        let first = !scan.more();
        let page = self
            .load_dialogs_at_revision(&mut scan, 100, Some(pass.incarnation), revision)
            .await?;
        let more = scan.more();
        let keys = page
            .dialogs
            .iter()
            .map(|d| {
                d.target
                    .as_ref()
                    .ok_or_else(|| TinkleError::Codec("missing dialog target".into()))
                    .and_then(target_key_of)
                    .map(|key| (key, d.space_id))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let pass = pass.clone();
        let source = self.enrollment_trust().await.outbox_namespace();
        let generation = self
            .bound_transfer_generation()
            .cloned()
            .ok_or_else(|| TinkleError::Sync("missing scan owner".into()))?;
        self.cloud_db(move |db| {
            generation
                .dialogs
                .with_revision(revision, || {
                    Ok(pass.discover_dialogs(db, &source, &keys, first, more, now))
                })
                .map_err(|_| StorageError::CacheScopeChanged)?
        })
        .await?;
        if !more {
            if let Some(generation) = self.bound_transfer_generation() {
                generation.account_updates.repair(true, false);
            }
        }
        Ok(more.then_some(scan))
    }

    async fn cloud_advance(
        &self,
        q: &Pass,
        w: &Work,
        progress: Progress,
        now: i64,
    ) -> Result<(), TinkleError> {
        let (q, w) = (q.clone(), w.clone());
        let due = next_due(progress, now);
        self.cloud_db(move |db| q.advance(db, &w, progress, w.offset, due, None))
            .await
    }

    /// A wipe between work selection and proof capture must not rebind the worker.
    pub(super) async fn capture_cloud_scope(
        &self,
        principal: &str,
        target: &str,
        incarnation: u64,
    ) -> Result<MessageIngestFence, TinkleError> {
        let fence = self.capture_message_scope(principal, target).await?;
        if fence.cache.incarnation() != incarnation {
            return Err(TinkleError::Sync("foreground cache changed".into()));
        }
        Ok(fence)
    }

    async fn cloud_journal(
        &self,
        mgr: &Arc<SyncManager>,
        q: &Pass,
        w: &Work,
        now: i64,
    ) -> Result<(), TinkleError> {
        let target = parse_target_key(&w.target)?;
        let Some(claim) = mgr.begin_reconcile(&w.target) else {
            return self.cloud_advance(q, w, Progress::More, now).await;
        };
        let read = reconcile_with_claim(
            &claim,
            Some(Instant::now() + PAGE_TIME),
            self.reconcile_target_inner(
                mgr,
                &q.principal,
                claim.generation,
                &w.target,
                target,
                Some(q.incarnation),
            ),
        )
        .await;
        claim.finish(!matches!(read, Ok(Ok(_))));
        let (count, more) =
            read.map_err(|_| TinkleError::Sync("journal page timed out".into()))??;
        self.cloud_advance(
            q,
            w,
            match more {
                PageMore::No => Progress::Complete,
                PageMore::Yes => Progress::More,
                PageMore::Unknown if count > 0 => Progress::More,
                PageMore::Unknown => Progress::Unknown,
            },
            now,
        )
        .await
    }

    async fn restart_history(&self, pass: &Pass, w: &Work, now: i64) -> Result<(), TinkleError> {
        let (pass, w) = (pass.clone(), w.clone());
        self.cloud_db(move |db| pass.restart_history(db, &w, next_due(Progress::Failed, now)))
            .await
    }

    pub(crate) async fn cloud_history(
        &self,
        pass: &Pass,
        w: &Work,
        now: i64,
    ) -> Result<(), TinkleError> {
        let target = parse_target_key(&w.target)?;
        let fence = self
            .capture_cloud_scope(&pass.principal, &w.target, pass.incarnation)
            .await?;
        if !w.history_scope_current(&fence.cache, &self.recipient_deployment().await?) {
            return self.restart_history(pass, w, now).await;
        }
        let page = match self
            .history_users(p::GetHistoryRequest {
                target: Some(target),
                limit: 100,
                offset_id: w.offset,
                ..Default::default()
            })
            .await
        {
            Ok(page) => page,
            Err(e) if w.offset.is_some() && rejected_offset(&e) => {
                return self.restart_history(pass, w, now).await;
            }
            Err(e) => return Err(e),
        };
        if page.messages.len() > 100
            || page
                .messages
                .iter()
                .any(|m| m.message_id <= 0 || m.target != Some(target))
        {
            return Err(TinkleError::Codec("invalid history page".into()));
        }
        let edge = page.offset_id_offset.or_else(|| {
            page.messages
                .iter()
                .min_by_key(|m| (m.accept_seq.unwrap_or(0), m.message_id))
                .map(|m| m.message_id)
        });
        let (progress, next) = match (page.more_available, edge) {
            (Some(false), _) => (Progress::Complete, None),
            (_, Some(id)) if w.accepts_offset(id) => (Progress::More, Some(id)),
            (None, None) => (Progress::Unknown, w.offset),
            _ => return self.restart_history(pass, w, now).await,
        };
        if page.count < 0 {
            return Err(TinkleError::Codec("invalid history membership".into()));
        }
        let owner = pass
            .principal
            .strip_prefix("user:")
            .and_then(|id| id.parse::<i64>().ok())
            .filter(|&id| id > 0)
            .ok_or(TinkleError::SignedOut)?;
        let ops = crate::chats::history_ops(
            owner,
            target,
            &w.target,
            &page.messages,
            &page.users,
            &page.chats,
        )?;
        fence.check(self)?;
        let explicit = match page.more_available {
            Some(false) => page.offset_id_offset.is_none(),
            Some(true) => page.offset_id_offset.is_some(),
            None => false,
        };
        let q = pass.clone();
        // Even an unversioned withheld item breaks coverage; it cannot prove an empty page.
        let complete_input = ops.messages.len() == page.messages.len();
        let w = w
            .clone()
            .with_history_report(page.count, explicit && complete_input);
        self.cloud_db(move |db| {
            q.advance(
                db,
                &w,
                progress,
                next,
                next_due(progress, now),
                Some((&ops, &fence.cache)),
            )
        })
        .await
    }
}

fn rejected_offset(error: &TinkleError) -> bool {
    use syntra_core::ErrorCode;
    if crate::services::rejected_history_continuation(error) {
        return true;
    }
    matches!(error, TinkleError::Syntra(syntra_core::SyntraError::Rpc { code, .. }) if matches!(
        code,
        ErrorCode::OutOfRange | ErrorCode::InvalidArgument | ErrorCode::FailedPrecondition | ErrorCode::NotFound
    ))
}

fn next_due(progress: Progress, now: i64) -> i64 {
    now + if matches!(progress, Progress::Failed | Progress::Unknown) {
        RETRY.as_millis() as i64
    } else {
        1
    }
}
fn publish(mgr: &SyncManager, status: Status, hint: (u64, u64)) {
    mgr.cloud_status.send_if_modified(|state| {
        let changed = (state.status, state.hint) != (status, hint);
        state.status = status;
        state.hint = hint;
        changed
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_review_tests::support;
    use prost::Message;
    use syntra_core::{
        proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
        secure_channel::{self, Secret32},
    };
    use tinkle_sdk_schema::methods::{accountservice, messagesservice as rpc};

    pub(super) async fn fixture(
        db: Arc<Storage>,
        respond: impl Fn(RpcRequest) -> Outcome + Send + Sync + 'static,
    ) -> (Client, syntra_net::tcp::HostHandle, String) {
        fixture_async(db, move |r| std::future::ready(respond(r))).await
    }

    async fn fixture_async<F: std::future::Future<Output = Outcome> + Send + 'static>(
        db: Arc<Storage>,
        respond: impl Fn(RpcRequest) -> F + Send + Sync + 'static,
    ) -> (Client, syntra_net::tcp::HostHandle, String) {
        struct Keys;
        impl secure_channel::KeyStore for Keys {
            fn lookup(
                &self,
                _: &secure_channel::Context,
            ) -> Result<Secret32, secure_channel::Error> {
                Ok(Secret32::new([9; 32]))
            }
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut security = support::server_security();
            security.mode = secure_channel::Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let socket = listener.accept().await.unwrap().0;
            support::accept_with_security(socket, security, move |r, _| {
                let reply = (r.method != accountservice::GET_SESSIONS).then(|| respond(r));
                async move {
                    let outcome = match reply {
                        Some(reply) => reply.await,
                        None => Outcome::Payload(vec![]),
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            })
            .await
            .unwrap()
        });
        let client = |epoch| {
            let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], epoch).unwrap();
            enrollment.active_user_id = Some(42);
            Client::new_sqlite(
                support::config(addr),
                TrustSource::Returning {
                    trust: support::trust(),
                    enrollment,
                },
                db.clone(),
            )
        };
        let old = client(1).recipient_deployment().await.unwrap();
        let c = client(2);
        c.set_principal_user_id(42).await;
        c.connect().await.unwrap();
        (c, server.await.unwrap(), old)
    }

    #[tokio::test]
    async fn reissue_hides_held_poll_and_disconnect_retires_only_discovery() {
        use tinkle_sdk_schema::methods::{connectionservice, updatesservice as updates_rpc};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.sqlite");
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let rows = rusqlite::Connection::open(path).unwrap();
        let eligible = || {
            rows.query_row(
                "SELECT EXISTS(SELECT 1 FROM recipient_discovery_v1
                 WHERE exhausted_pass IS NOT NULL AND armed_pass IS NULL)",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
        };
        let (tx, mut held) = mpsc::channel(1);
        let (mut c, host, _) = fixture_async(db.clone(), move |r| {
            let tx = tx.clone();
            async move {
                let state = |token: &'static [u8]| p::UpdateState {
                    checkpoint: token.into(),
                };
                let payload = match r.method.as_str() {
                    updates_rpc::GET_UPDATE_STATE => p::GetUpdateStateResponse {
                        state: Some(state(b"cut")),
                    }
                    .encode_to_vec(),
                    rpc::GET_DIALOGS => vec![],
                    connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                        sequence: p::KeepAliveRequest::decode(r.payload.as_slice())
                            .unwrap()
                            .sequence,
                    }
                    .encode_to_vec(),
                    updates_rpc::LIST_UPDATES => {
                        let req = p::ListUpdatesRequest::decode(r.payload.as_slice()).unwrap();
                        let next = if req.after_checkpoint.as_ref() == b"settled" {
                            let (release, wait) = oneshot::channel::<()>();
                            tx.try_send(release).unwrap();
                            let _ = wait.await;
                            state(b"late")
                        } else {
                            assert_eq!(req.after_checkpoint.as_ref(), b"cut");
                            state(b"settled")
                        };
                        p::ListUpdatesResponse {
                            result: Some(p::list_updates_response::Result::CaughtUp(next)),
                        }
                        .encode_to_vec()
                    }
                    _ => empty_inventory_reply(&r.method, &r.payload).unwrap(),
                };
                Outcome::Payload(payload)
            }
        })
        .await;
        c.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
        let caller = c.for_session_generation(c.session_generation().unwrap());
        let mgr = caller.live_mgr().await.unwrap();
        let deployment = caller.recipient_deployment().await.unwrap();
        let hint = (
            mgr.cloud_hints.load(Ordering::SeqCst),
            caller.call_generation.as_ref().unwrap().dialogs.revision(),
        );
        let (result, pass) = timeout(Duration::from_secs(18), async {
            tokio::join!(caller.cloud_pass(&mgr, "user:42".into(), hint), async {
                let held = held.recv().await.unwrap();
                let pass = c
                    .discovery_owner
                    .lock()
                    .await
                    .as_ref()
                    .unwrap()
                    .pass
                    .clone();
                let observer = c.subscribe_sync_status(42).await.unwrap();
                assert!(eligible());
                assert_eq!(observer.next().await.unwrap(), Some(Status::CaughtUp));
                c.foreground_sync.send_replace(Mode::Scan);
                c.foreground_sync.send_replace(Mode::Incremental);
                assert_eq!(c.cloud_sync_status().await, Status::CatchingUp);
                assert_eq!(observer.next().await.unwrap(), Some(Status::CatchingUp));
                c.suspend().await;
                drop(held);
                pass
            })
        })
        .await
        .unwrap();
        result.unwrap();
        assert!(!eligible());
        assert_eq!(
            pass.position(&db, &deployment).unwrap().checkpoint(),
            Some(b"settled".as_slice())
        );
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn reissued_committed_admission_cannot_install_a_held_cut() {
        use tinkle_sdk_schema::methods::updatesservice::GET_UPDATE_STATE;
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (mode, original) = tokio::sync::watch::channel(Mode::Committed);
        let control = mode.clone();
        let (mut c, host, _) = fixture(db.clone(), move |r| {
            assert_eq!(r.method, GET_UPDATE_STATE);
            control.send_replace(Mode::Scan);
            control.send_replace(Mode::Committed);
            Outcome::Payload(
                p::GetUpdateStateResponse {
                    state: Some(p::UpdateState {
                        checkpoint: b"withdrawn".as_slice().into(),
                    }),
                }
                .encode_to_vec(),
            )
        })
        .await;
        c.foreground_sync = mode;
        let caller = c.for_session_generation(c.session_generation().unwrap());
        let mgr = caller.live_mgr().await.unwrap();
        let principal = "user:42".to_string();
        timeout(
            PAGE_TIME,
            caller.cloud_pass(&mgr, principal.clone(), (0, 0)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(original.has_changed().unwrap());
        assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
        let next = Pass {
            incarnation: db.cache_principal_incarnation(&principal).unwrap(),
            principal,
            id: 1,
        };
        next.begin(&db).unwrap();
        let scope = caller.recipient_deployment().await.unwrap();
        assert!(next.position(&db, &scope).unwrap().checkpoint().is_none());
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn boost_move_reopens_into_foreground_reads_only() {
        use p::{apply_boosts_request::Assignment, room_query_target::Room};
        use tinkle_sdk_schema::methods::boostsservice as boosts;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("boost");
        let open = || Arc::new(Storage::open(file.to_str().unwrap()).unwrap());
        let old = p::RoomQueryTarget {
            room: Some(Room::ChannelId(7)),
        };
        let new = p::RoomQueryTarget {
            room: Some(Room::ChatId(7)),
        };
        let inventory = |revision, target| p::MyBoosts {
            revision,
            slot: Some(p::BoostSlot {
                expires_at: 4_102_444_800,
                target: Some(target),
            }),
        };
        let (client, host, _) = fixture(open(), move |r| match r.method.as_str() {
            boosts::GET_MY_BOOSTS => Outcome::Payload(
                p::GetMyBoostsResponse {
                    my_boosts: Some(inventory(7, old)),
                }
                .encode_to_vec(),
            ),
            boosts::APPLY_BOOSTS => {
                let req = p::ApplyBoostsRequest::decode(&*r.payload).unwrap();
                assert_eq!(req.expected_revision, 7);
                assert_eq!(req.assignment, Some(Assignment::Target(new)));
                Outcome::Payload(
                    p::ApplyBoostsResponse {
                        accepted_revision: 8,
                        my_boosts: Some(inventory(8, new)),
                        updates: vec![],
                        #[cfg(tinkle_boost_rejection)]
                        stale_first_execution: None,
                    }
                    .encode_to_vec(),
                )
            }
            _ => panic!("unexpected command traffic: {}", r.method),
        })
        .await;
        client
            .change_boost_assignment(42, 7, Assignment::Target(new))
            .await
            .unwrap();
        client.close().await;
        host.close().await;
        drop(client);

        let (tx, mut rooms) = tokio::sync::mpsc::channel(2);
        let (client, host, _) = fixture(open(), move |r| match r.method.as_str() {
            rpc::GET_DIALOGS => Outcome::Payload(p::GetDialogsResponse::default().encode_to_vec()),
            boosts::GET_BOOST_STATUS => {
                let req = p::GetBoostStatusRequest::decode(&*r.payload).unwrap();
                tx.try_send(req.target.unwrap()).unwrap();
                if req.target == Some(new) {
                    Outcome::Error(RpcError {
                        code: crate::ErrorCode::NotFound as i32,
                        ..Default::default()
                    })
                } else {
                    Outcome::Payload(
                        p::GetBoostStatusResponse {
                            revision: 2,
                            active_boost_count: 0,
                            shared_pin_limit: 7,
                        }
                        .encode_to_vec(),
                    )
                }
            }
            _ => panic!("unexpected recovery traffic: {}", r.method),
        })
        .await;
        let socket = client.session_generation().unwrap();
        let reader = client.for_session_generation(socket.clone());
        let mgr = reader.live_mgr().await.unwrap();
        let hint = (
            mgr.cloud_hints.load(Ordering::SeqCst),
            socket.dialogs.revision(),
        );
        let mut status = mgr.cloud_status.subscribe();
        timeout(PAGE_TIME, async {
            tokio::select! {
                result = reader.cloud_pass(&mgr, "user:42".into(), hint) => panic!("pass ended: {result:?}"),
                _ = async {
                    status.wait_for(|s| s.status == Status::CaughtUp).await.unwrap();
                    assert_eq!(rooms.try_recv().unwrap(), new);
                    assert_eq!(rooms.try_recv().unwrap(), old);
                    assert!(rooms.is_empty());
                } => {}
            }
        }).await.unwrap();
        client.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn history_retries_transient_offsets_but_restarts_rejections_and_cycles() {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let offsets = Arc::new(std::sync::Mutex::new(Vec::new()));
        let trace = offsets.clone();
        let (c, host, old) = fixture(db.clone(), move |r| {
            assert_eq!(r.method, rpc::GET_HISTORY);
            let req = p::GetHistoryRequest::decode(&*r.payload).unwrap();
            let mut log = trace.lock().unwrap();
            log.push(req.offset_id);
            match log.len() {
                2 | 3 => Outcome::Error(RpcError {
                    code: if log.len() == 2 { 14 } else { 11 },
                    ..Default::default()
                }),
                8 => Outcome::Payload(vec![0xff]), // unrelated codec failure
                n => Outcome::Payload(
                    p::GetHistoryResponse {
                        more_available: Some(n != 10),
                        offset_id_offset: match n {
                            5 => Some(20),
                            9 => req.offset_id, // immediate cycle rejected by get_history
                            10 => None,
                            _ => Some(10),
                        },
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ),
            }
        })
        .await;
        let scope = c.recipient_deployment().await.unwrap();
        assert_ne!(old, scope);
        let bound = c.for_session_generation(c.session_generation().unwrap());
        let mgr = bound.live_mgr().await.unwrap();
        let owner = "user:42";
        let target = "target:room:7";
        let begin = |id, deployment: &str| {
            let pass = Pass {
                principal: owner.into(),
                incarnation: db.cache_principal_incarnation(owner).unwrap(),
                id,
            };
            db.capture_dialog_scope(owner)
                .unwrap()
                .commit_message_updates(&db, deployment, &[], &[target.into()], || true)
                .unwrap();
            pass.begin(&db).unwrap();
            pass.claim_message_repairs(&db, deployment, "").unwrap();
            let journal = pass.next(&db, 0).unwrap().unwrap();
            pass.advance(&db, &journal, Progress::Complete, None, 0, None)
                .unwrap();
            pass
        };
        let first = begin(1, &old);
        let head = first
            .next(&db, 0)
            .unwrap()
            .unwrap()
            .with_repair_scope(old.clone());
        let proof = db.capture_message_scope(owner, target).unwrap();
        first
            .advance(
                &db,
                &head,
                Progress::More,
                Some(99),
                0,
                Some((&Default::default(), &proof)),
            )
            .unwrap();
        let current = begin(2, &scope);
        for turn in 0..10 {
            assert!(db.message_repairs_pending(owner, &scope).unwrap());
            assert!(bound
                .message_turn(&mgr, &current, &scope, turn * 6000)
                .await
                .unwrap());
            if turn == 8 {
                let due = next_due(Progress::Failed, turn * 6000);
                assert!(current.next(&db, due - 1).unwrap().is_none());
                assert_eq!(current.next(&db, due).unwrap().unwrap().offset, None);
            }
        }
        let a = Some(10);
        assert_eq!(
            *offsets.lock().unwrap(),
            [None, a, a, None, a, Some(20), None, a, a, None]
        );
        assert!(!db.message_repairs_pending(owner, &scope).unwrap());
        assert!(db.message_repairs_pending(owner, &old).unwrap());
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn failed_discovery_admits_late_unlisted_repairs_without_restarting_history() {
        const OWNER: &str = "user:42";
        let first = parse_target_key("target:room:7").unwrap();
        let late = parse_target_key("target:room:8").unwrap();
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (tx, mut calls) = tokio::sync::mpsc::channel(10);
        let discovery = Arc::new(tokio::sync::Notify::new());
        let failed = discovery.clone();
        let (c, host, _) = fixture(db.clone(), move |r| match r.method.as_str() {
            rpc::GET_DIALOGS => {
                failed.notify_one();
                Outcome::Error(RpcError {
                    code: 14,
                    ..Default::default()
                })
            }
            rpc::LIST_MESSAGE_CHANGES => {
                let req = p::ListMessageChangesRequest::decode(&*r.payload).unwrap();
                tx.try_send((req.target.unwrap(), false, None)).unwrap();
                Outcome::Payload(
                    p::ListMessageChangesResponse {
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
            rpc::GET_HISTORY => {
                let req = p::GetHistoryRequest::decode(&*r.payload).unwrap();
                tx.try_send((req.target.unwrap(), true, req.offset_id))
                    .unwrap();
                let more = req.target == Some(first) && req.offset_id.is_none();
                Outcome::Payload(
                    p::GetHistoryResponse {
                        more_available: Some(more),
                        offset_id_offset: more.then_some(17),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
            _ => panic!("unexpected RPC: {}", r.method),
        })
        .await;
        let g = c.session_generation().unwrap();
        let bound = c.for_session_generation(g.clone());
        let mgr = bound.live_mgr().await.unwrap();
        let scope = bound.recipient_deployment().await.unwrap();
        let demand = async |target| {
            let update = p::Update {
                change: Some(p::update::Change::HistoryChanged(p::HistoryChanged {
                    target: Some(target),
                })),
            };
            let proof = bound.message_update_scope().await.unwrap();
            bound.apply_message_updates(proof, &[update], &mgr).await;
            assert!(db.message_repairs_pending(OWNER, &scope).unwrap());
        };
        demand(first).await;
        let hint = (mgr.cloud_hints.load(Ordering::SeqCst), g.dialogs.revision());
        // Pause the pass at the first head request until the late demand is durable.
        let mut pass = Box::pin(bound.cloud_pass(&mgr, OWNER.into(), hint));
        timeout(PAGE_TIME, async {
            tokio::select! {
                result = &mut pass => panic!("pass ended: {result:?}"),
                _ = async {
                    discovery.notified().await;
                    assert_eq!(calls.recv().await.unwrap(), (first, false, None));
                    assert_eq!(calls.recv().await.unwrap(), (first, true, None));
                } => {}
            }
            assert_eq!(mgr.cloud_status.borrow().status, Status::Failed);
            for round in 0..2 {
                demand(late).await;
                tokio::select! {
                    result = &mut pass => panic!("pass ended: {result:?}"),
                    _ = async {
                        assert_eq!(calls.recv().await.unwrap(), (late, false, None));
                        assert_eq!(calls.recv().await.unwrap(), (late, true, None));
                        if round == 0 {
                            assert_eq!(calls.recv().await.unwrap(), (first, true, Some(17)));
                        }
                        while db.message_repairs_pending(OWNER, &scope).unwrap() {
                            tokio::task::yield_now().await;
                        }
                    } => {}
                }
            }
            assert_eq!(mgr.cloud_status.borrow().status, Status::Failed);
            assert!(calls.is_empty());
        })
        .await
        .unwrap();
        drop(pass);
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn repeated_recipient_refreshes_reach_unlisted_journal_and_history_tail() {
        use tinkle_sdk_schema::methods::updatesservice::LIST_UPDATES;
        use tinkle_sdk_storage::updates::{Applied, Pending, Transition};

        let db = Arc::new(Storage::open_in_memory().unwrap());
        let targets: Vec<_> = (1000..1101).map(|id| format!("target:room:{id}")).collect();
        let older_key = "target:room:7";
        let older = parse_target_key(older_key).unwrap();
        let first = parse_target_key(&targets[0]).unwrap();
        let tail = parse_target_key(&targets[100]).unwrap();
        let (tx, mut seen) = tokio::sync::mpsc::channel(4);
        let (c, host, _) = fixture(db.clone(), move |r| {
            if let Some(bytes) = empty_inventory_reply(&r.method, &r.payload) {
                return Outcome::Payload(bytes);
            }
            let bytes = match r.method.as_str() {
                rpc::GET_DIALOGS
                | tinkle_sdk_schema::methods::helpservice::GET_CONFIG
                | tinkle_sdk_schema::methods::helpservice::GET_APP_CONFIG => vec![],
                tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                    sequence: p::KeepAliveRequest::decode(&*r.payload).unwrap().sequence,
                }
                .encode_to_vec(),
                rpc::LIST_MESSAGE_CHANGES => {
                    let req = p::ListMessageChangesRequest::decode(&*r.payload).unwrap();
                    if req.target == Some(tail) {
                        tx.try_send(false).unwrap();
                    }
                    p::ListMessageChangesResponse {
                        last_accept_seq: if req.target == Some(older) { -1 } else { 0 },
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                rpc::GET_HISTORY => {
                    let req = p::GetHistoryRequest::decode(&*r.payload).unwrap();
                    if req.target == Some(tail) {
                        tx.try_send(true).unwrap();
                    }
                    if req.target == Some(older) {
                        return Outcome::Payload(vec![0xff]);
                    }
                    p::GetHistoryResponse {
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                LIST_UPDATES => {
                    let req = p::ListUpdatesRequest::decode(&*r.payload).unwrap();
                    let next = req.after_checkpoint[0] + 1;
                    p::ListUpdatesResponse {
                        result: Some(p::list_updates_response::Result::Partial(p::UpdateBatch {
                            updates: vec![p::Update {
                                change: Some(p::update::Change::HistoryChanged(
                                    p::HistoryChanged {
                                        target: Some(first),
                                    },
                                )),
                            }],
                            next_state: Some(p::UpdateState {
                                checkpoint: vec![next].into(),
                            }),
                        })),
                    }
                    .encode_to_vec()
                }
                _ => panic!("unexpected RPC: {}", r.method),
            };
            Outcome::Payload(bytes)
        })
        .await;
        let g = c.session_generation().unwrap();
        let bound = c.for_session_generation(g.clone());
        let mgr = bound.live_mgr().await.unwrap();
        let scope = bound.recipient_deployment().await.unwrap();
        let pass = Pass {
            principal: "user:42".into(),
            incarnation: db.cache_principal_incarnation("user:42").unwrap(),
            id: 1,
        };
        pass.begin(&db).unwrap();
        let position = || pass.position(&db, &scope).unwrap();
        for change in [Transition::Cut(&[0]), Transition::Scanned] {
            position().commit(&db, change, || true).unwrap();
        }
        for (i, batch) in targets.chunks(32).enumerate() {
            let applied = Applied {
                targets: batch.to_vec(),
                ..Default::default()
            };
            position()
                .commit(
                    &db,
                    Transition::Page {
                        next: &[i as u8 + 1],
                        partial: true,
                        applied: &applied,
                    },
                    || true,
                )
                .unwrap();
        }
        assert!(position().pending() == Pending::Refresh);
        db.capture_dialog_scope(&pass.principal)
            .unwrap()
            .commit_message_updates(&db, &scope, &[], &[older_key.into()], || true)
            .unwrap();
        pass.claim_message_repairs(&db, &scope, "").unwrap();
        c.foreground_sync.send_replace(Mode::Committed);
        timeout(Duration::from_secs(30), async {
            // Two turns per pass. The tail is eligible only in the second turn.
            for _ in 0..targets.len() + 2 {
                let hint = (mgr.cloud_hints.load(Ordering::SeqCst), g.dialogs.revision());
                bound
                    .cloud_pass(&mgr, pass.principal.clone(), hint)
                    .await
                    .unwrap();
                assert_ne!(c.cloud_sync_status().await, Status::CaughtUp);
                if seen.len() == 2 {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(!seen.try_recv().unwrap());
        assert!(seen.try_recv().unwrap());
        assert!(db.message_repairs_pending(&pass.principal, &scope).unwrap());
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn selected_cloud_pages_reject_a_wipe_before_scope_capture() {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let client = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            TrustSource::Bootstrap(support::trust()),
            db.clone(),
        );
        client.set_principal_user_id(42).await;
        let mgr = SyncManager::new("user:42");
        mgr.set_sqlite_storage(db.clone()).await;
        let pass = Pass {
            principal: "user:42".into(),
            incarnation: db.principal_cache_incarnation("user:42").unwrap(),
            id: 1,
        };
        pass.begin(&db).unwrap();
        pass.discover(&db, &["target:room:7".into()], 0).unwrap();
        let journal = pass.next(&db, 0).unwrap().unwrap();
        pass.advance(&db, &journal, Progress::More, None, 1, None)
            .unwrap();
        let history = pass.next(&db, 0).unwrap().unwrap();
        db.clear_principal(&pass.principal).unwrap();

        // Both paths must reject the new proof before attempting an RPC.
        assert!(matches!(
            client.cloud_journal(&mgr, &pass, &journal, 0).await,
            Err(TinkleError::Sync(reason)) if reason == "foreground cache changed"
        ));
        assert!(matches!(
            client.cloud_history(&pass, &history, 0).await,
            Err(TinkleError::Sync(reason)) if reason == "foreground cache changed"
        ));
    }
}
