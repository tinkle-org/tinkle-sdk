//! Session-owned list discovery. No consumer, subscription or cursor can start a read.
use super::*;
use p::update::Change;
use tinkle_sdk_schema::methods::messagesservice as rpc;
use tinkle_sdk_storage::{
    unread::{Kind, Repair, Request, Summary},
    DialogCacheFence,
};

pub(super) fn markers(target: String) -> Request {
    Request {
        target,
        root: None,
        kind: Kind::Markers,
    }
}
pub(super) fn mentions(target: String) -> Request {
    Request {
        target,
        root: None,
        kind: Kind::Mentions,
    }
}
pub(super) fn reactions(target: String) -> Request {
    Request {
        target,
        root: None,
        kind: Kind::Reactions,
    }
}

impl Client {
    pub(in crate::client::cloud) async fn discover_unread(
        &self,
        pass: &Pass,
        deployment: &str,
        after: i64,
        revision: u64,
    ) -> Result<Option<i64>, TinkleError> {
        let pass = pass.clone();
        let deployment = deployment.to_owned();
        let generation = self
            .bound_transfer_generation()
            .cloned()
            .ok_or_else(invalid)?;
        self.cloud_db(move |db| {
            generation
                .dialogs
                .with_revision(revision, || {
                    Ok(
                        db.discover_unread(&pass, &deployment, after, |target, bytes| {
                            let d = p::Dialog::decode(bytes).ok()?;
                            if key(d.target).ok()? != target
                                || crate::chats::validate_read_state(&d).is_err()
                            {
                                return None;
                            }
                            Some([d.unread_mention_count, d.unread_reaction_count])
                        }),
                    )
                })
                .map_err(|_| StorageError::CacheScopeChanged)?
        })
        .await
    }

    pub(crate) fn check_read_owner(&self, owner: i64) -> Result<(), TinkleError> {
        self.check_owner_read(Some(owner)).map(|_| ())
    }
    pub(in crate::client) fn unread_hint(update: &p::Update) -> Option<Request> {
        let (target, root, kind) = match update.change.as_ref()? {
            Change::ThreadChanged(x) => (x.target, Some(x.thread_root_id), Kind::Markers),
            Change::ReadStateChanged(x)
                if matches!(x.scope, 1 | 2)
                    && x.max_message_id >= 0
                    && Some(x.max_message_id) != x.thread_root_id
                    && x.unread_count.is_none_or(|v| v >= 0)
                    && (x.scope == 1
                        || matches!(
                            x.target.and_then(|t| t.kind),
                            Some(p::target::Kind::UserId(_))
                        )) =>
            {
                (x.target, x.thread_root_id, Kind::Markers)
            }
            Change::UnreadMentionsChanged(x) => (x.target, x.thread_root_id, Kind::Mentions),
            Change::UnreadReactionsChanged(x) => (x.target, x.thread_root_id, Kind::Reactions),
            _ => return None,
        };
        if root.is_some_and(|id| id <= 0) {
            return None;
        }
        Some(Request {
            target: key(target).ok()?,
            root,
            kind,
        })
    }

    pub(crate) async fn queue_read_repair(
        &self,
        owner: i64,
        deployment: &str,
        proof: DialogCacheFence,
        request: Request,
    ) -> Result<(), TinkleError> {
        let deployment = deployment.to_owned();
        let caller = self.background_clone();
        self.cloud_db(move |db| {
            proof.queue_unread(db, &deployment, &[request], || {
                caller.check_owner_read(Some(owner)).is_ok()
            })
        })
        .await
    }

    /// Single-flight alongside the other branches of Client::supervise. A closed
    /// generation drops the in-memory prefix; SQLite retains the original job.
    pub(in crate::client) async fn supervise_chat_lists(&self) {
        if self.sqlite_storage().is_none() {
            std::future::pending::<()>().await;
        }
        loop {
            if let Ok(generation) = self.session_generation() {
                let reader = self
                    .for_application_scope(self.reconcile_epoch(), generation.source_revision)
                    .for_session_generation(generation.clone());
                tokio::select! {
                    biased;
                    _ = generation.closed.cancelled()=>{},
                    _ = Box::pin(reader.run_unread(&generation))=>{},
                    _ = Box::pin(reader.run_participants())=>{},
                    _ = Box::pin(reader.run_engagement())=>{},
                    _ = Box::pin(reader.run_channel_repairs(&generation))=>{},
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    async fn run_unread(&self, generation: &Arc<LiveGeneration>) -> Result<(), TinkleError> {
        let owner = self.check_owner_read(None)?;
        let deployment = self.recipient_deployment().await?;
        let mut after = 0;
        let mut failed = false;
        let mut wakes = self.sqlite_storage().ok_or_else(invalid)?.chat_wakes();
        loop {
            self.check_owner_read(Some(owner))?;
            let scope = deployment.clone();
            let job = self
                .cloud_db(move |db| db.next_unread_repair(&format!("user:{owner}"), &scope, after))
                .await?;
            if let Some(job) = job {
                after = job.id();
                if job.request().kind == Kind::Markers && job.request().root.is_none() {
                    // Live delivery and commands already wake the dialog owner. A
                    // restarted session needs one wake, not repeated scans for an
                    // omitted dialog (omission cannot establish its removal).
                    if generation.dialogs.revision() == 0 && !self.foreground_sync_enabled() {
                        generation.dialogs.hint(&[]);
                    }
                } else if self.repair_unread(owner, job).await.is_err() {
                    failed = true;
                }
                sleep(Duration::from_millis(25)).await;
            } else {
                after = 0;
                if failed {
                    sleep(RETRY).await;
                } else {
                    // Subscribe before the first SELECT. An independent SQLite
                    // connection can still commit without waking this instance.
                    let _ = timeout(RETRY, wakes.changed()).await;
                }
                failed = false;
            }
        }
    }

    async fn repair_unread(&self, owner: i64, job: Repair) -> Result<(), TinkleError> {
        let (pages, summary, ids) = match self.fetch_unread(owner, job.request()).await {
            Err(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                code: syntra_core::ErrorCode::PermissionDenied,
                ..
            })) => return self.withdraw_denied_unread(owner, job).await,
            result => result?,
        };
        let caller = self.background_clone();
        self.cloud_db(move |db| {
            job.commit(db, &pages, summary, &ids, || {
                caller.check_owner_read(Some(owner)).is_ok()
            })
        })
        .await
    }

    /// The RPC reducer has already withdrawn ACTIVE. Hand off the negative before
    /// waiting for the commit gate: another list worker can end this supervisor turn.
    async fn withdraw_denied_unread(&self, owner: i64, job: Repair) -> Result<(), TinkleError> {
        let db = self.sqlite_storage().ok_or_else(invalid)?;
        let caller = self.background_clone();
        let socket = self
            .bound_transfer_generation()
            .cloned()
            .ok_or_else(invalid)?;
        let principal = format!("user:{owner}");
        let authority = self.authorization.generation()?;
        let withdrawal = tokio::spawn(async move {
            let gate = caller.checkpoint_save.clone().lock_owned().await;
            crate::cache_read::read_db(move || {
                let _gate = gate;
                job.denied(&db, || {
                    authority.check(&caller).is_ok()
                        && caller.transfer_application_fence().is_ok()
                        && caller.principal.try_read().is_ok_and(|p| *p == principal)
                        && caller.session_state.denied()
                        && caller
                            .session_state
                            .generation()
                            .is_some_and(|g| Arc::ptr_eq(&g, &socket))
                })
            })
            .await
        });
        withdrawal.await.map_err(|_| invalid())?
    }

    async fn fetch_unread(
        &self,
        owner: i64,
        req: &Request,
    ) -> Result<(Vec<tinkle_sdk_storage::CacheOps>, Option<Summary>, Vec<i64>), TinkleError> {
        let principal = format!("user:{owner}");
        let t = parse_target_key(&req.target)?;
        if t.kind == Some(p::target::Kind::UserId(owner)) {
            return Err(invalid());
        }
        let target = Some(t);
        let mut selectors = Vec::new();
        let mut expected = std::collections::HashMap::new();
        let mut ids = Vec::new();
        let mut budget = 32 * 1024 * 1024usize;
        let summary = if let Some(root) = req.root {
            self.cache_read_admission(rpc::LIST_THREAD_MESSAGES, &principal)?;
            let bytes = self
                .update_rpc(
                    rpc::LIST_THREAD_MESSAGES,
                    &p::ListThreadMessagesRequest {
                        target,
                        message_id: root,
                        limit: 32,
                        ..Default::default()
                    },
                )
                .await?;
            let page: p::ListThreadMessagesResponse = decode(&bytes, &[32, 200, 100, 1, 1, 1])?;
            let s = Summary {
                count: page.count,
                inbox: page.read_inbox_max_id,
                outbox: page.read_outbox_max_id,
            };
            if s.count < page.messages.len() as i32
                || s.outbox.is_some() && !matches!(t.kind, Some(p::target::Kind::UserId(_)))
            {
                return Err(invalid());
            }
            selectors.push(root);
            let mut prev = None;
            let mut seen = HashSet::new();
            for m in page.messages {
                let seq = validate(&m, t, owner, Some(root))?;
                if m.message_id == root
                    || !seen.insert(m.message_id)
                    || prev.is_some_and(|n| seq >= n)
                {
                    return Err(invalid());
                }
                prev = Some(seq);
                selectors.push(m.message_id);
                expected.insert(m.message_id, m);
            }
            for id in [s.inbox, s.outbox].into_iter().flatten() {
                if id < 0 || id == root {
                    return Err(invalid());
                }
                if id > 0 && !selectors.contains(&id) {
                    selectors.push(id);
                }
            }
            Some(s)
        } else {
            None
        };
        if req.kind != Kind::Markers {
            let mut total = None;
            let mut previous = None;
            loop {
                self.check_owner_read(Some(owner))?;
                let offset = ids.last().copied().unwrap_or(0);
                let wire = self
                    .unread_wire(&principal, t, req.root, req.kind, offset, 32)
                    .await?;
                budget = budget.checked_sub(wire.len()).ok_or_else(invalid)?;
                let (count, messages) = list(&wire, req.kind, 32)?;
                if !(0..=8192).contains(&count)
                    || summary.as_ref().is_some_and(|s| count > s.count)
                    || *total.get_or_insert(count) != count
                    || ids.len() + messages.len() > count as usize
                {
                    return Err(invalid());
                }
                if messages.is_empty() {
                    if ids.len() != count as usize {
                        return Err(invalid());
                    }
                    break;
                }
                for m in messages {
                    let seq = validate(&m, t, owner, req.root)?;
                    let id = m.message_id;
                    if Some(id) == req.root
                        || previous.is_some_and(|n| seq >= n)
                        || expected.get(&id).is_some_and(|old| old != &m)
                    {
                        return Err(invalid());
                    }
                    expected.insert(id, m);
                    previous = Some(seq);
                    ids.push(id);
                }
            }
        }
        // A list establishes membership, not authority to resurrect a stale body.
        let extra = selectors.len();
        for &id in &ids {
            if !selectors[..extra].contains(&id) {
                selectors.push(id);
            }
        }
        let mut pages = Vec::new();
        for batch in selectors.chunks(32) {
            self.check_owner_read(Some(owner))?;
            self.cache_read_admission(rpc::GET_MESSAGES, &principal)?;
            let bytes = self
                .update_rpc(
                    rpc::GET_MESSAGES,
                    &p::GetMessagesRequest {
                        target,
                        message_ids: batch.to_vec(),
                    },
                )
                .await?;
            budget = budget.checked_sub(bytes.len()).ok_or_else(invalid)?;
            let exact: p::GetMessagesResponse = decode(&bytes, &[batch.len() as i32, 200, 100])?;
            let mut pending: HashSet<_> = batch.iter().copied().collect();
            for m in &exact.messages {
                validate(m, t, owner, req.root)?;
                if !pending.remove(&m.message_id)
                    || expected
                        .remove(&m.message_id)
                        .is_some_and(|listed| &listed != m)
                {
                    return Err(invalid());
                }
            }
            if !pending.is_empty() {
                return Err(invalid());
            }
            let mut ops = crate::cache_projector::project_messages_to_ops(
                &req.target,
                &exact.messages,
                &HashSet::new(),
            )
            .map_err(|_| invalid())?;
            ops.dialogs.clear();
            pages.push(ops);
        }
        Ok((pages, summary, ids))
    }

    pub(super) async fn unread_wire(
        &self,
        principal: &str,
        t: p::Target,
        thread_root_id: Option<i64>,
        kind: Kind,
        offset_id: i64,
        limit: i32,
    ) -> Result<Vec<u8>, TinkleError> {
        let target = Some(t);
        match kind {
            Kind::Mentions => {
                self.cache_read_admission(rpc::GET_UNREAD_MENTIONS, principal)?;
                self.update_rpc(
                    rpc::GET_UNREAD_MENTIONS,
                    &p::GetUnreadMentionsRequest {
                        target,
                        thread_root_id,
                        offset_id,
                        limit,
                        ..Default::default()
                    },
                )
                .await
            }
            Kind::Reactions => {
                self.cache_read_admission(rpc::GET_UNREAD_REACTIONS, principal)?;
                self.update_rpc(
                    rpc::GET_UNREAD_REACTIONS,
                    &p::GetUnreadReactionsRequest {
                        target,
                        thread_root_id,
                        offset_id,
                        limit,
                        ..Default::default()
                    },
                )
                .await
            }
            Kind::Markers => Err(invalid()),
        }
    }
}

fn validate(
    m: &p::Message,
    t: p::Target,
    owner: i64,
    root: Option<i64>,
) -> Result<i64, TinkleError> {
    if m.target != Some(t)
        || m.from_id <= 0
        || m.message_id <= 0
        || !matches!(m.body_revision, Some(1..))
        || !crate::chats::visible_unread(owner, m, root)
    {
        return Err(invalid());
    }
    m.accept_seq.ok_or_else(invalid)
}

fn list(bytes: &[u8], kind: Kind, limit: i32) -> Result<(i32, Vec<p::Message>), TinkleError> {
    let limits = [limit, 200, 100, 1];
    match kind {
        Kind::Mentions => {
            let p: p::GetUnreadMentionsResponse = decode(bytes, &limits)?;
            Ok((p.count, p.messages))
        }
        Kind::Reactions => {
            let p: p::GetUnreadReactionsResponse = decode(bytes, &limits)?;
            Ok((p.count, p.messages))
        }
        Kind::Markers => Err(invalid()),
    }
}

fn decode<M: Message + Default>(bytes: &[u8], limits: &[i32]) -> Result<M, TinkleError> {
    use prost::encoding::{decode_key, skip_field};
    let mut left = limits.to_vec();
    let mut wire = bytes;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        let n = left.get_mut((tag - 1) as usize).ok_or_else(invalid)?;
        *n -= 1;
        if *n < 0 {
            return Err(invalid());
        }
        skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
    }
    M::decode(bytes).map_err(|_| invalid())
}
