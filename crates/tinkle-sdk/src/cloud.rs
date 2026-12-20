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

const PAGE_TIME: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_secs(5);

#[derive(Default, Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    #[default]
    Off,
    Scan,
    Committed,
}

impl Client {
    /// Opt a native SQLite client into foreground account sync. Shares `start`'s
    /// single supervisor even when the application already started or connected it.
    pub async fn start_foreground_sync(&self) -> Result<(), TinkleError> {
        self.start_cloud(Mode::Scan).await
    }

    // No production admission until access reauthorization and all reducers are qualified.
    #[cfg(test)]
    pub(crate) async fn start_committed_sync(&self) -> Result<(), TinkleError> {
        self.start_cloud(Mode::Committed).await
    }

    pub(crate) fn committed_sync_enabled(&self) -> bool {
        *self.foreground_sync.borrow() == Mode::Committed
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
        if !self.committed_sync_enabled() {
            if mode == Mode::Committed {
                if let Some(live) = live.as_ref() {
                    live.sync_mgr.cloud_hints.fetch_add(1, Ordering::SeqCst);
                }
            }
            self.foreground_sync.send_replace(mode);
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

    /// Current generation only. An idle journal or initialized local cache is not proof.
    pub async fn cloud_sync_status(&self) -> Status {
        let live = self.live.read().await;
        let Some(live) = live.as_ref() else {
            return Status::Unknown;
        };
        if !self.foreground_sync_enabled()
            || self.is_locally_suspended()
            || self.is_signed_out()
            || !self.session_state.active_on(&live.generation)
        {
            return Status::Unknown;
        }
        let mgr = &live.sync_mgr;
        let (status, hint) = *mgr.cloud_status.lock().unwrap_or_else(|e| e.into_inner());
        let current = (
            mgr.cloud_hints.load(Ordering::SeqCst),
            live.generation.dialogs.revision(),
        );
        if status == Status::CaughtUp && hint != current {
            Status::CatchingUp
        } else {
            status
        }
    }

    pub(super) fn check_cloud_generation(&self) -> Result<(), TinkleError> {
        self.transfer_application_fence()?;
        if self.is_locally_suspended()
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
                            let run = c.cloud_pass(&mgr, format!("user:{owner}"), hint);
                            tokio::select! {
                                _ = generation.closed.cancelled() => {},
                                result = Box::pin(run) => if result.is_err() {
                                    publish(&mgr, Status::Failed, hint);
                                    if c.committed_sync_enabled() {
                                        tokio::select! { _ = generation.closed.cancelled() => {}, _ = sleep(RETRY) => {} }
                                    }
                                },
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

    async fn cloud_pass(
        &self,
        mgr: &Arc<SyncManager>,
        principal: String,
        hint: (u64, u64),
    ) -> Result<(), TinkleError> {
        publish(mgr, Status::Scanning, hint);
        let p = principal.clone();
        let incarnation = self
            .cloud_db(move |db| db.principal_cache_incarnation(&p))
            .await?;
        let pass = Pass {
            principal,
            incarnation,
            id: rand::random(),
        };
        let q = pass.clone();
        self.cloud_db(move |db| q.begin(db)).await?;
        // Never probe an unqualified deployment. If enabled during an existing
        // scan, begin a fresh pass rather than crediting pre-cut reads.
        let committed = self.committed_sync_enabled();
        let generation = self
            .call_generation
            .as_ref()
            .ok_or_else(|| TinkleError::Sync("missing scan owner".into()))?;
        let mut dialogs = hint.1;
        let mut removals_due = true;
        if committed {
            self.begin_updates(&pass, mgr).await?;
        }
        let deployment = self.claim_message_repairs(&pass).await?;
        let mut repair_hint = hint.0;
        let mut repair_after = None;
        let mut updates = Step::Scan;
        let mut update_due = Instant::now();
        let mut burst = 0;
        let start = Instant::now();
        let now = || start.elapsed().as_millis() as i64;
        let mut discovery = Some(DialogScan::default());
        let mut unread_after = Some(0);
        let mut retry = Instant::now();
        loop {
            self.check_cloud_generation()?;
            if !committed && self.committed_sync_enabled() {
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
            let ran_target = self.message_turn(mgr, &pass, &deployment, now()).await?;
            let q = pass.clone();
            let progress = self.cloud_db(move |db| q.progress(db)).await?;
            let busy = repair_after.is_some() || ran_target && progress != Progress::Complete;
            let mut status = match progress {
                _ if generation.dialogs.revision() != dialogs => Status::CatchingUp,
                _ if removals_due || retry > Instant::now() => Status::Failed,
                Progress::Failed => Status::Failed,
                _ if discovery.is_some() || repair_after.is_some() => Status::Scanning,
                Progress::Complete => Status::CaughtUp,
                Progress::Unknown => Status::Unknown,
                Progress::More => Status::CatchingUp,
            };
            if committed {
                if Instant::now() >= update_due
                    || updates == Step::Scan && status == Status::CaughtUp
                {
                    updates = self
                        .update_step(&pass, status == Status::CaughtUp)
                        .await
                        .unwrap_or(Step::Failed);
                    match updates {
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
            publish(mgr, status, hint);
            // Backpressure even for a peer returning immediately with endless short pages.
            if busy
                || discovery.is_some() && retry <= Instant::now()
                || updates == Step::More && update_due <= Instant::now()
            {
                sleep(Duration::from_millis(25)).await;
            } else {
                tokio::select! {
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
    *mgr.cloud_status.lock().unwrap_or_else(|e| e.into_inner()) = (status, hint);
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

    async fn fixture(
        db: Arc<Storage>,
        respond: impl Fn(RpcRequest) -> Outcome + Send + Sync + 'static,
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
                let outcome = match r.method.as_str() {
                    accountservice::GET_SESSIONS => Outcome::Payload(vec![]),
                    _ => respond(r),
                };
                async move {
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
            assert_eq!(mgr.cloud_status.lock().unwrap().0, Status::Failed);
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
            assert_eq!(mgr.cloud_status.lock().unwrap().0, Status::Failed);
            assert!(calls.is_empty());
        })
        .await
        .unwrap();
        drop(pass);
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
