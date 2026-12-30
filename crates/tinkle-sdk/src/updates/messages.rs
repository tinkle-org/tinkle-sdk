//! Only disclosed messages and explicit removals are cache evidence. Both
//! notification and reply delivery are independent of recipient progress.
use super::*;
use p::update::Change;
use tinkle_sdk_schema::methods::messagesservice::GET_MESSAGES;
use tinkle_sdk_storage::DialogCacheFence;

#[cfg(test)]
#[path = "process_death_tests.rs"]
mod process_death;

impl Page {
    pub(super) fn pin_target(hint: &p::MessagePinsChanged) -> Result<String, TinkleError> {
        if !crate::response_updates::valid_pins(hint) {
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
    /// Shared by recipient pages and deferred room markers. A refusal is not
    /// an empty disclosure; only a validated reply can establish omissions.
    pub(super) async fn exact_messages(
        &self,
        owner: i64,
        key: &str,
        ids: &[i64],
        budget: usize,
    ) -> Result<(tinkle_sdk_storage::CacheOps, Vec<i64>, usize), TinkleError> {
        let target = parse_target_key(key)?;
        let request = p::GetMessagesRequest {
            target: Some(target),
            message_ids: ids.to_vec(),
        };
        self.check_owner_read(Some(owner))?;
        self.cache_read_admission(GET_MESSAGES, &format!("user:{owner}"))?;
        let wire = self.update_rpc(GET_MESSAGES, &request).await?;
        let remaining = budget.checked_sub(wire.len()).ok_or_else(invalid)?;
        crate::service_catalog::mutation_response::exact_fields(
            ".tinkle.v1.GetMessagesResponse",
            &wire,
        )?;
        let reply = p::GetMessagesResponse::decode(&*wire).map_err(|_| invalid())?;
        let mut missing = ids.to_vec();
        for m in &reply.messages {
            let index = missing
                .iter()
                .position(|id| *id == m.message_id)
                .ok_or_else(invalid)?;
            missing.remove(index);
            if !matches!(m.body_revision, Some(1..))
                || !crate::chats::engagement::valid_engagement(m)
            {
                return Err(invalid());
            }
        }
        let ops = crate::chats::history_ops(owner, target, key, &reply.messages, &[], &[])?;
        Ok((ops, missing, remaining))
    }

    /// Coalesce chat pins and non-channel markers by conversation. The journal
    /// still owns mutations; an exact omission only retires the old disclosure.
    pub(super) async fn refresh_message_selectors(
        &self,
        page: &mut Page,
        mut pos: Position,
        owner: i64,
        mut chats: std::collections::BTreeMap<String, std::collections::BTreeSet<i64>>,
    ) -> Result<Position, TinkleError> {
        use tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST;

        let mut groups = HashSet::new();
        let mut channels = HashSet::new();
        for (key, id) in std::mem::take(&mut page.applied.exact) {
            if page.access.contains(&key) {
                continue;
            }
            if let Some(p::target::Kind::ChatId(room)) = parse_target_key(&key)?.kind {
                // Unknown rooms retain the existing durable channel obligation.
                if !groups.contains(&room) && !channels.contains(&room) {
                    let group = self
                        .cloud_db(move |db| {
                            Ok(db
                                .get_chat(&format!("user:{owner}"), room)?
                                .as_ref()
                                .and_then(crate::chats::is_channel)
                                == Some(false))
                        })
                        .await?;
                    if group {
                        groups.insert(room);
                    } else {
                        channels.insert(room);
                    }
                }
                if channels.contains(&room) {
                    page.applied.exact.push((key, id));
                    continue;
                }
            }
            chats.entry(key).or_default().insert(id);
        }
        let mut budget = 2 * 1024 * 1024;
        for (key, ids) in chats {
            let target = parse_target_key(&key)?;
            if target.kind == Some(p::target::Kind::UserId(owner)) {
                return Err(invalid());
            }
            page.repair(key.clone());
            if page.access.contains(&key) {
                continue;
            }
            let ids: Vec<_> = ids.into_iter().collect();
            for batch in ids.chunks(MAX_MESSAGE_IDS_PER_REQUEST) {
                let (ops, missing, remaining) =
                    self.exact_messages(owner, &key, batch, budget).await?;
                budget = remaining;
                let disclosed = missing.len() != batch.len();
                if !missing.is_empty() {
                    // Do not publish an earlier positive sibling after a current miss.
                    page.applied.messages.retain(|(t, ops)| {
                        t != &key || !ops.messages.iter().any(|m| missing.contains(&m.message_id))
                    });
                    let caller = self.background_clone();
                    let scope = key.clone();
                    pos = self
                        .cloud_db(move |db| {
                            pos.withhold_exact_messages(db, &scope, &missing, || {
                                caller.check_owner_read(Some(owner)).is_ok()
                            })
                        })
                        .await?;
                }
                if disclosed {
                    page.applied.messages.push((key.clone(), ops));
                }
            }
        }
        Ok(pos)
    }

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
                let q = pass.clone();
                let scope = deployment.to_owned();
                let caller = self.background_clone();
                self.cloud_db(move |db| {
                    let current = || {
                        caller
                            .check_owner_read(None)
                            .is_ok_and(|id| q.principal == format!("user:{id}"))
                    };
                    match (
                        page.applied.restored.as_slice(),
                        page.applied.hidden.as_slice(),
                    ) {
                        ([(target, head)], []) if target == &w.target => {
                            q.restore_message_access(db, &scope, &proof, head, current)
                        }
                        ([], [target]) if target == &w.target => {
                            q.finish_hidden_access(db, &scope, &proof, current)
                        }
                        _ => Err(StorageError::CacheScopeChanged),
                    }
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

    /// Only confirmed removals and access withdrawals can outlive the receiving socket.
    #[cfg(tinkle_async_actions)]
    pub(in crate::client) async fn persist_reply_withdrawals(
        &self,
        owner: i64,
        proof: &DialogCacheFence,
        entries: &[p::Update],
    ) -> Result<(), TinkleError> {
        let generation = self.bound_transfer_generation().ok_or_else(invalid)?;
        let db = self.sqlite_storage().ok_or_else(invalid)?;
        if generation
            .account_incarnation
            .get()
            .is_some_and(|&n| n != proof.incarnation())
            || generation
                .profile
                .get()
                .is_some_and(|p| p.owner != owner || !Arc::ptr_eq(&p.db, &db))
        {
            return Err(crate::cache_read::closed());
        }
        for chunk in entries.chunks(100) {
            let mut page = Page::new(format!("user:{owner}"));
            let mut rooms = Vec::new();
            for entry in chunk {
                if let Some(Change::ChatRemoved(v)) = &entry.change {
                    if v.chat_id > 0 {
                        rooms.push(v.chat_id);
                    }
                    continue;
                }
                if let Some(
                    change @ (Change::MessagesRemoved(_) | Change::ConversationAccessChanged(_)),
                ) = &entry.change
                {
                    // Invalid selectors are not authority, even on an otherwise valid reply.
                    let _ = page.project(change.clone(), &self.cloud_namespace);
                }
            }
            if page.applied.messages.is_empty() && page.access.is_empty() && rooms.is_empty() {
                continue;
            }
            // A live ChatRemoved can precede the first command on this socket.
            // Its captured entity fence does not require a message repair destination.
            let scope = if page.applied.messages.is_empty() && page.access.is_empty() {
                None
            } else {
                Some(generation.message_deployment.get().ok_or_else(invalid)?)
            };
            let pending = Arc::new((page.applied.messages, page.access, rooms));
            let mut delay = Duration::from_millis(10);
            loop {
                let guard = self.checkpoint_save.clone().lock_owned().await;
                let db = db.clone();
                let fence = proof.clone().for_message_repair();
                let deployment = scope.cloned();
                let generation = generation.clone();
                let caller = self.background_clone();
                let work = pending.clone();
                let result = tokio::task::spawn_blocking(move || {
                    let _guard = guard;
                    let current = || {
                        generation.profile.get().map_or_else(
                            // A Returning client may have no protected provider. Its
                            // admitted negative still belongs to the original source,
                            // principal and cache, not to the lifetime of the socket.
                            || {
                                generation.returning
                                    && !caller.authorization.is_signed_out()
                                    && caller.retirement.revision() == generation.source_revision
                            },
                            |p| {
                                !p.revoked.is_cancelled()
                                    && caller.retirement.current().is_some_and(|b| {
                                        b.profile.get().is_some_and(|active| Arc::ptr_eq(active, p))
                                    })
                            },
                        )
                    };
                    if !current() {
                        return Err(StorageError::CacheScopeChanged);
                    }
                    if !work.2.is_empty() {
                        fence.withdraw_reply_chats(&db, &work.2, current)?;
                    }
                    if let Some(deployment) = deployment {
                        fence.persist_message_withdrawals(
                            &db,
                            &deployment,
                            &work.0,
                            &work.1,
                            current,
                        )?;
                    }
                    Ok(())
                })
                .await
                .map_err(|_| invalid())?;
                match result {
                    Ok(()) => break,
                    Err(StorageError::CacheScopeChanged) => return Err(crate::cache_read::closed()),
                    Err(_) => {
                        // No durable guard yet; keep admission bounded until storage recovers.
                        sleep(delay).await;
                        delay = (delay * 2).min(Duration::from_secs(1));
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn apply_message_updates(
        &self,
        proof: Option<(i64, DialogCacheFence)>,
        entries: &[p::Update],
        mgr: &SyncManager,
    ) {
        let Some((owner, proof)) = proof else { return };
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
        let mut projections = HashSet::new();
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
            ) {
                continue;
            }
            let size = entry.encoded_len();
            // Charge identical projections once, never conflating different bodies at one revision.
            if !overflow && size <= 2 * 1024 * 1024 && !projections.insert(entry.encode_to_vec()) {
                continue;
            }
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
        drop(projections);
        // Keep only selectors, not marker presentations. Bound dedup across
        // storage batches by the reply decoder's maximum sibling count.
        const MAX_MARKERS: usize = 4096;
        let mut seen = HashSet::new();
        for entry in entries {
            let Some(Change::MessageChanged(m)) = &entry.change else {
                continue;
            };
            if !valid_marker(m) {
                continue;
            }
            let Ok(target) = key(m.target) else { continue };
            if seen.len() < MAX_MARKERS && seen.insert((target.clone(), m.message_id)) {
                page.applied.exact.push((target.clone(), m.message_id));
            }
            page.repair(target);
        }
        drop(seen);
        let mut applied = page.applied;
        if overflow {
            applied.messages.retain(|(target, ops)| {
                if ops.messages.is_empty() {
                    return true;
                }
                if !applied.targets.contains(target) {
                    applied.targets.push(target.clone());
                }
                false
            });
        }
        let messages_pending =
            !applied.messages.is_empty() || !applied.targets.is_empty() || !page.access.is_empty();
        if !messages_pending && unread.is_empty() {
            let _ = self.engagement_hints(owner, &proof, entries).await;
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
                // Neither queue accepted the batch. Keep backpressure and the
                // original proof even when the independent withdrawal survived.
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
        let _ = self.engagement_hints(owner, &proof, entries).await;
    }

    async fn message_incarnation_changed(&self, owner: i64, expected: u64) -> bool {
        self.cloud_db(move |db| db.cache_principal_incarnation(&format!("user:{owner}")))
            .await
            .is_ok_and(|actual| actual != expected)
    }
}
