//! Only disclosed messages and explicit removals are cache evidence. Both
//! notification and reply delivery are independent of recipient progress.
use super::*;
use p::update::Change;
use tinkle_sdk_storage::DialogCacheFence;

pub(super) fn valid_marker(x: &p::MessageChanged) -> bool {
    #[cfg(tinkle_async_actions)]
    if (x.change_kind() == p::TargetChangeKind::Representation)
        != x.representation_revision.is_some()
        || x.representation_revision == Some(0)
    {
        return false;
    }
    true
}

impl Page {
    pub(super) fn pin_target(hint: &p::MessagePinsChanged) -> Result<String, TinkleError> {
        let mut seen = HashSet::new();
        if hint.thread_root_id.is_some_and(|id| id <= 0)
            || hint.message_ids.len() > tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST
            || hint
                .message_ids
                .iter()
                .any(|&id| id <= 0 || !seen.insert(id))
        {
            return Err(invalid());
        }
        key(hint.target)
    }

    pub(super) fn disclosure(&mut self, body: Option<p::Message>) -> Result<(), TinkleError> {
        let m = body.ok_or_else(invalid)?;
        let target = key(m.target)?;
        let ops = self.body_ops(&target, &m)?;
        self.applied.messages.push((target, ops));
        self.applied.refresh = true;
        Ok(())
    }

    pub(super) fn repair(&mut self, target: String) {
        if !self.applied.targets.contains(&target) {
            self.applied.targets.push(target);
        }
    }
}

impl Client {
    /// Before foreground discovery starts, run only explicitly requested targets.
    /// The foreground owner takes over the same queue, never a second reader.
    pub(in crate::client) async fn supervise_message_repairs(&self) {
        if self.sqlite_storage().is_some() {
            while !self.foreground_sync_enabled() {
                if let Ok(generation) = self.session_generation() {
                    let reader = self
                        .for_application_scope(self.reconcile_epoch(), generation.source_revision)
                        .for_session_generation(generation.clone());
                    tokio::select! {
                        biased;
                        _ = self.wait_foreground_sync() => break,
                        _ = generation.closed.cancelled() => {},
                        _ = Box::pin(reader.repair_messages()) => {},
                    }
                }
                sleep(Duration::from_millis(500)).await;
            }
        }
        std::future::pending::<()>().await;
    }

    async fn repair_messages(&self) -> Result<(), TinkleError> {
        let owner = self.check_owner_read(None)?;
        let mgr = self.live_mgr().await?;
        let principal = format!("user:{owner}");
        let scope = self.recipient_deployment().await?;
        let mut completed = None;
        loop {
            let hint = mgr.cloud_hints.load(Ordering::SeqCst);
            if completed != Some(hint) {
                let p = principal.clone();
                let deployment = scope.clone();
                let pass = self
                    .cloud_db(move |db| {
                        if !db.message_repairs_pending(&p, &deployment)? {
                            return Ok(None);
                        }
                        let pass = Pass {
                            incarnation: db.cache_principal_incarnation(&p)?,
                            principal: p,
                            id: rand::random(),
                        };
                        pass.begin(db)?;
                        Ok(Some(pass))
                    })
                    .await?;
                if let Some(pass) = pass {
                    self.claim_message_repairs(&pass).await?;
                    let start = Instant::now();
                    loop {
                        let now = start.elapsed().as_millis() as i64;
                        if !self.message_turn(&mgr, &pass, &scope, now).await? {
                            let q = pass.clone();
                            if self.cloud_db(move |db| q.progress(db)).await? == Progress::Complete
                                || mgr.cloud_hints.load(Ordering::SeqCst) != hint
                            {
                                break;
                            }
                            sleep(Duration::from_millis(500)).await;
                        } else {
                            sleep(Duration::from_millis(25)).await;
                        }
                    }
                }
                completed = Some(hint);
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    pub(in crate::client::cloud) async fn message_turn(
        &self,
        mgr: &Arc<SyncManager>,
        pass: &Pass,
        deployment: &str,
        at: i64,
    ) -> Result<bool, TinkleError> {
        let q = pass.clone();
        let Some(w) = self.cloud_db(move |db| q.next(db, at)).await? else {
            return Ok(false);
        };
        let q = pass.clone();
        let scope = deployment.to_owned();
        let target = w.target.clone();
        let access = self
            .cloud_db(move |db| q.message_access_read(db, &scope, &target))
            .await?;
        if let Some(proof) = access {
            let mut page = Page::new(pass.principal.clone());
            page.access.push(w.target.clone());
            if matches!(
                timeout(PAGE_TIME, self.restore_history_heads(&mut page)).await,
                Ok(Ok(()))
            ) {
                let (_, head) = page.applied.restored.pop().ok_or_else(invalid)?;
                let q = pass.clone();
                let scope = deployment.to_owned();
                let caller = self.background_clone();
                self.cloud_db(move |db| {
                    q.restore_message_access(db, &scope, &proof, &head, || {
                        caller
                            .check_owner_read(None)
                            .is_ok_and(|id| q.principal == format!("user:{id}"))
                    })
                })
                .await?;
            } else {
                self.cloud_advance(pass, &w, Progress::Failed, at).await?;
            }
            return Ok(true);
        }
        let w = w.with_repair_scope(deployment.into());
        let ok = if w.history {
            matches!(
                timeout(PAGE_TIME, self.cloud_history(pass, &w, at)).await,
                Ok(Ok(()))
            )
        } else {
            self.cloud_journal(mgr, pass, &w, at).await.is_ok()
        };
        if !ok {
            self.cloud_advance(pass, &w, Progress::Failed, at).await?;
        }
        Ok(true)
    }

    pub(in crate::client) async fn live_message_scope(
        &self,
        owner: Option<i64>,
    ) -> Result<Option<(i64, DialogCacheFence)>, TinkleError> {
        let (Some(db), Some(owner)) = (self.sqlite_storage(), owner) else {
            return Ok(None);
        };
        let proof = tokio::task::spawn_blocking(move || {
            db.try_capture_live_message_scope(&format!("user:{owner}"))
        })
        .await
        .map_err(|_| invalid())?
        .map_err(|_| TinkleError::CursorStore("message admission unavailable".into()))?;
        Ok(proof.map(|proof| (owner, proof)))
    }

    pub(in crate::client::cloud) async fn claim_message_repairs(
        &self,
        pass: &Pass,
    ) -> Result<String, TinkleError> {
        let deployment = self.recipient_deployment().await?;
        let mut after = String::new();
        loop {
            let q = pass.clone();
            let scope = deployment.clone();
            let next = self
                .cloud_db(move |db| q.claim_message_repairs(db, &scope, &after))
                .await?;
            let Some(next) = next else {
                return Ok(deployment);
            };
            after = next;
        }
    }

    pub(crate) async fn message_update_scope(
        &self,
    ) -> Result<Option<(i64, DialogCacheFence)>, TinkleError> {
        let Some(db) = self.sqlite_storage() else {
            return Ok(None);
        };
        let principal = self.principal.read().await.clone();
        let Some(owner) = principal.strip_prefix("user:").and_then(|s| s.parse().ok()) else {
            return Ok(None);
        };
        let proof = tokio::task::spawn_blocking(move || db.capture_dialog_scope(&principal))
            .await
            .map_err(|_| invalid())?
            .map_err(|_| TinkleError::CursorStore("message admission unavailable".into()))?;
        Ok(Some((owner, proof)))
    }

    pub(crate) async fn apply_message_updates(
        &self,
        proof: Option<(i64, DialogCacheFence)>,
        entries: &[p::Update],
        mgr: &SyncManager,
    ) {
        let Some((owner, proof)) = proof else { return };
        let _ = self.engagement_hints(owner, &proof, entries).await;
        let unread = entries
            .iter()
            .filter_map(Self::unread_hint)
            .collect::<HashSet<_>>();
        let mut page = Page::new(format!("user:{owner}"));
        // Withdrawal and terminal facts have their own budget. A body can be
        // skipped in favour of a read; a negative cannot be skipped with it.
        for entry in entries {
            if let Some(Change::MessagePinsChanged(hint)) = &entry.change {
                if let Ok(target) = Page::pin_target(hint) {
                    page.repair(target);
                }
            }
            if let Some(Change::ConversationAccessChanged(x)) = &entry.change {
                if let Ok(target) = key(x.target) {
                    if !page.access.contains(&target) {
                        page.access.push(target);
                    }
                }
            }
        }
        for entry in entries {
            if let Some(change @ Change::MessagesRemoved(x)) = &entry.change {
                if x.removals.len() <= 100 {
                    let _ = page.project(change.clone(), &self.cloud_namespace);
                }
            }
        }
        let mut overflow = page.access.len() > 100 || page.applied.messages.len() > 100;
        let mut budget = 2 * 1024 * 1024;
        for entry in entries {
            let Some(change) = &entry.change else {
                continue;
            };
            if !matches!(
                change,
                Change::MessageAdded(_)
                    | Change::MessageEdited(_)
                    | Change::MessageReactionsChanged(_)
                    | Change::PollChanged(_)
                    | Change::HistoryChanged(_)
                    | Change::MessageChanged(_)
            ) {
                continue;
            }
            let size = entry.encoded_len();
            if size > budget || page.applied.messages.len() + page.applied.targets.len() >= 100 {
                overflow = true;
            }
            if overflow {
                let target = match change {
                    Change::MessageAdded(x) => x.message.as_ref().and_then(|m| m.target),
                    Change::MessageEdited(x) => x.message.as_ref().and_then(|m| m.target),
                    Change::MessageReactionsChanged(x) => x.message.as_ref().and_then(|m| m.target),
                    Change::PollChanged(x) => x.message.as_ref().and_then(|m| m.target),
                    Change::HistoryChanged(x) => x.target,
                    Change::MessageChanged(x) => x.target,
                    _ => None,
                };
                if let Ok(target) = key(target) {
                    page.repair(target);
                }
                continue;
            }
            budget -= size;
            // A malformed sibling is not authority and must not suppress a valid removal.
            if page.project(change.clone(), &self.cloud_namespace).is_err() {
                continue;
            }
        }
        let mut applied = page.applied;
        if overflow {
            applied.messages.retain(|(target, ops)| {
                if ops.messages.is_empty() {
                    return true;
                }
                applied.targets.push(target.clone());
                false
            });
        }
        let messages_pending =
            !applied.messages.is_empty() || !applied.targets.is_empty() || !page.access.is_empty();
        if !messages_pending && unread.is_empty() {
            return;
        }
        let Ok(deployment) = self.recipient_deployment().await else {
            return;
        };
        let mut messages = applied.messages.into_iter();
        let mut targets = applied.targets.into_iter();
        let mut access = page.access.into_iter();
        let mut unread = unread.into_iter();
        let mut exact = applied.exact.into_iter();
        while messages.len() + targets.len() + access.len() + unread.len() + exact.len() > 0 {
            let messages = messages.by_ref().take(100).collect::<Vec<_>>();
            let targets = targets.by_ref().take(100).collect::<Vec<_>>();
            let access = access.by_ref().take(100).collect::<Vec<_>>();
            let unread = unread.by_ref().take(100).collect::<Vec<_>>();
            let exact = exact.by_ref().take(100).collect::<Vec<_>>();
            let batch = Arc::new((messages, targets, access, unread, exact));
            let mut delay = Duration::from_millis(10);
            loop {
                let caller = self.background_clone();
                let batch = batch.clone();
                let fence = proof.clone();
                let scope = deployment.clone();
                let result = self
                    .cloud_db(move |db| {
                        let (messages, targets, denied, unread, exact) = batch.as_ref();
                        fence.persist_message_delivery(
                            db,
                            &scope,
                            messages,
                            targets,
                            denied,
                            unread,
                            exact,
                            || caller.check_owner_read(Some(owner)).is_ok(),
                        )
                    })
                    .await;
                if result.is_ok() {
                    break;
                }
                // Both durable paths failed. Apply backpressure while this
                // generation is admitted, retaining the original proof.
                match self.check_owner_read(Some(owner)) {
                    Ok(_) | Err(TinkleError::SecureStore) => {}
                    Err(_) => return,
                }
                if self
                    .message_incarnation_changed(owner, proof.incarnation())
                    .await
                {
                    return;
                }
                sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(1));
            }
        }
        if messages_pending {
            mgr.cloud_hints.fetch_add(1, Ordering::SeqCst);
        }
    }

    async fn message_incarnation_changed(&self, owner: i64, expected: u64) -> bool {
        self.cloud_db(move |db| db.cache_principal_incarnation(&format!("user:{owner}")))
            .await
            .is_ok_and(|actual| actual != expected)
    }
}
