//! One read-only account scan inside the existing native supervisor. Discovery and
//! target pages take turns; no foreground view, subscription or notification is required.
use super::*;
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
        if status == Status::CaughtUp && hint != mgr.cloud_hints.load(Ordering::SeqCst) {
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
        let mut mode = self.foreground_sync.subscribe();
        if mode.wait_for(|mode| *mode != Mode::Off).await.is_err() {
            return;
        }
        loop {
            if !self.is_locally_suspended() {
                if let Ok(generation) = self.session_generation() {
                    let (epoch, revision) = (self.reconcile_epoch(), generation.source_revision);
                    let c = self
                        .for_session_generation(generation.clone())
                        .for_application_scope(epoch, revision);
                    if let Ok(owner) = c.check_owner_read(None) {
                        if let Ok(mgr) = c.live_mgr().await {
                            let hint = mgr.cloud_hints.load(Ordering::SeqCst);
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

    async fn cloud_pass(
        &self,
        mgr: &Arc<SyncManager>,
        principal: String,
        hint: u64,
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
        let dialogs = generation.dialogs.revision();
        let mut removals_due = committed;
        if committed {
            self.begin_updates(&pass, mgr).await?;
        }
        let mut updates = Step::Scan;
        let mut update_due = Instant::now();
        let mut burst = 0;
        let start = Instant::now();
        let now = || start.elapsed().as_millis() as i64;
        let mut discovery = Some(None);
        let mut retry = Instant::now();
        let mut anchor = None;
        let (mut steps, mut span) = (0u64, 1u64);
        loop {
            self.check_cloud_generation()?;
            if !committed && self.committed_sync_enabled() {
                return Ok(());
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
            if let Some(cursor) = &discovery {
                if Instant::now() >= retry {
                    let page =
                        timeout(PAGE_TIME, self.cloud_discover(&pass, cursor.clone(), now())).await;
                    match page {
                        Ok(Ok(None)) => discovery = None,
                        Err(_) => retry = Instant::now() + RETRY,
                        Ok(Err(ref e))
                            if matches!(e.recovery_decision(), RecoveryDecision::Retry) =>
                        {
                            retry = Instant::now() + RETRY
                        }
                        Ok(Ok(Some(next)))
                            if Some(&next) != cursor.as_ref() && Some(&next) != anchor.as_ref() =>
                        {
                            steps += 1;
                            if steps == span {
                                anchor = Some(next.clone());
                                span = span.saturating_mul(2);
                                steps = 0;
                            }
                            discovery = Some(Some(next));
                        }
                        _ => {
                            discovery = Some(None);
                            anchor = None;
                            steps = 0;
                            span = 1;
                            retry = Instant::now() + RETRY;
                        }
                    }
                }
            }
            let q = pass.clone();
            let at = now();
            let work = self.cloud_db(move |db| q.next(db, at)).await?;
            let busy = work.is_some();
            if let Some(w) = work {
                let result = if w.history {
                    timeout(PAGE_TIME, self.cloud_history(&pass, &w, at))
                        .await
                        .ok()
                        .and_then(Result::ok)
                } else {
                    self.cloud_journal(mgr, &pass, &w, at).await.ok()
                };
                if result.is_none() {
                    self.cloud_advance(&pass, &w, Progress::Failed, at).await?;
                }
            }
            let q = pass.clone();
            let progress = self.cloud_db(move |db| q.progress(db)).await?;
            let mut status = match progress {
                _ if removals_due || retry > Instant::now() => Status::Failed,
                Progress::Failed => Status::Failed,
                _ if discovery.is_some() => Status::Scanning,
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
            if discovery.is_none()
                && !busy
                && (mgr.cloud_hints.load(Ordering::SeqCst) != hint
                    || committed && generation.dialogs.revision() != dialogs)
            {
                publish(mgr, Status::CatchingUp, hint);
                return Ok(());
            }
            publish(mgr, status, hint);
            // Backpressure even for a peer returning immediately with endless short pages.
            sleep(
                if busy
                    || discovery.is_some() && retry <= Instant::now()
                    || updates == Step::More && update_due <= Instant::now()
                {
                    Duration::from_millis(25)
                } else {
                    Duration::from_secs(1)
                },
            )
            .await;
        }
    }

    async fn cloud_discover(
        &self,
        pass: &Pass,
        cursor: Option<String>,
        now: i64,
    ) -> Result<Option<String>, TinkleError> {
        let page = self
            .load_dialogs_scoped(
                p::GetDialogsRequest {
                    cursor,
                    limit: Some(100),
                    hash: 0,
                    ..Default::default()
                },
                Some(pass.incarnation),
            )
            .await?;
        let keys = page
            .dialogs
            .iter()
            .map(|d| {
                d.target
                    .as_ref()
                    .ok_or_else(|| TinkleError::Codec("missing dialog target".into()))
                    .and_then(target_key_of)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let pass = pass.clone();
        self.cloud_db(move |db| pass.discover(db, &keys, now))
            .await?;
        Ok(page.next_cursor.filter(|s| !s.is_empty()))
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
        let Some(g) = mgr.begin_reconcile(&w.target).await else {
            return self.cloud_advance(q, w, Progress::More, now).await;
        };
        let read = reconcile_with_deadline(
            Instant::now() + PAGE_TIME,
            self.reconcile_target_inner(
                mgr,
                &q.principal,
                g,
                &w.target,
                target,
                Some(q.incarnation),
            ),
        )
        .await;
        mgr.end_reconcile(&w.target, g, !matches!(read, Ok(Ok(_))))
            .await;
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

    async fn cloud_history(&self, pass: &Pass, w: &Work, now: i64) -> Result<(), TinkleError> {
        let target = parse_target_key(&w.target)?;
        let fence = self
            .capture_cloud_scope(&pass.principal, &w.target, pass.incarnation)
            .await?;
        let page = self
            .messages()
            .get_history(p::GetHistoryRequest {
                target: Some(target),
                limit: 100,
                offset_id: w.offset,
                ..Default::default()
            })
            .await?;
        if page.messages.len() > 100
            || page
                .messages
                .iter()
                .any(|m| m.message_id <= 0 || m.target.is_some_and(|t| t != target))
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
            (_, Some(id)) if id > 0 && Some(id) != w.offset => (Progress::More, Some(id)),
            (None, _) => (Progress::Unknown, w.offset),
            _ => return Err(TinkleError::Codec("stalled history offset".into())),
        };
        let mut ops = crate::cache_projector::project_messages_to_ops(
            &w.target,
            &page.messages,
            &HashSet::new(),
        )
        .map_err(TinkleError::Codec)?;
        crate::cache_projector::merge_ops(
            &mut ops,
            crate::cache_projector::project_entities_to_ops(&page.users, &page.chats),
        )
        .map_err(TinkleError::Codec)?;
        crate::cache_projector::rebase_file_origins(&mut ops, &w.target);
        fence.check(self)?;
        let (q, w) = (pass.clone(), w.clone());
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

fn next_due(progress: Progress, now: i64) -> i64 {
    now + if matches!(progress, Progress::Failed | Progress::Unknown) {
        RETRY.as_millis() as i64
    } else {
        1
    }
}
fn publish(mgr: &SyncManager, status: Status, hint: u64) {
    *mgr.cloud_status.lock().unwrap_or_else(|e| e.into_inner()) = (status, hint);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_review_tests::support;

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
