//! Owner-relative, committed read state. Only explicit commands acknowledge anything.
use super::{
    peer,
    snapshots::{canonical, visible_for, Cache},
    Chat, ChatMessage, LocalCoverage, MessageThread,
};
use crate::TinkleError;
use std::sync::Arc;
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tinkle_sdk_storage::{
    unread::{Kind, Request},
    StorageError,
};

/// Zero denotes an empty watermark. Positive references are never sortable IDs;
/// a missing acceptance position means that the reference cannot be ordered locally.
#[derive(Default)]
pub struct LocalReadState {
    pub revision: i64,
    pub read_inbox_max_id: Option<i64>,
    pub read_inbox_accept_seq: Option<i64>,
    pub read_outbox_max_id: Option<i64>,
    pub read_outbox_accept_seq: Option<i64>,
    pub unread_count: Option<i32>,
    pub unread_mention_count: Option<i64>,
    pub unread_reaction_count: Option<i64>,
}

/// Membership, newest first. Unknown coverage never establishes an empty list.
pub struct LocalUnreadPage {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub total_count: Option<i64>,
    pub messages: Vec<ChatMessage>,
    pub older: Option<String>,
}

pub(crate) fn validate_read_state(d: &p::Dialog) -> Result<(), TinkleError> {
    if d.unread_count < 0
        || d.read_inbox_max_id < 0
        || d.read_outbox_max_id.is_some_and(|id| {
            id < 0
                || !matches!(
                    d.target.and_then(|t| t.kind),
                    Some(p::target::Kind::UserId(_))
                )
        })
        || d.unread_mention_count.is_some_and(|n| n < 0)
        || d.unread_reaction_count.is_some_and(|n| n < 0)
    {
        return Err(invalid());
    }
    Ok(())
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid read scope".into())
}

pub(crate) fn visible_unread(owner: i64, m: &p::Message, root: Option<i64>) -> bool {
    visible_for(&format!("user:{owner}"), m)
        && match root {
            None => true,
            Some(root) if root == m.message_id => {
                m.reply_to.as_ref().is_none_or(|h| h.thread_root_id == 0)
            }
            Some(root) => m.reply_to.as_ref().is_some_and(|h| {
                h.thread_root_id == root
                    && h.daily_id.is_none()
                    && h.reply_to_peer_id == 0
                    && h.reply_to_message_id >= 0
                    && h.reply_to_message_id != m.message_id
            }),
        }
}

fn body(
    cache: &mut Cache<'_>,
    req: &Request,
    t: p::Target,
    id: i64,
    owner: i64,
) -> Result<Option<p::Message>, StorageError> {
    let Some(row) =
        cache
            .db
            .local_message_candidate(cache.principal, &req.target, id, cache.remaining)?
    else {
        return Ok(None);
    };
    let Some(m) = cache.visible_message(t, id, row.sender_id, Some(row.accept_seq), &row.proto)?
    else {
        return Ok(None);
    };
    if let Some(root) = req.root {
        if !cache
            .db
            .matches_thread_candidate(cache.principal, &row, m.body_revision, root)?
        {
            return Ok(None);
        }
    }
    Ok(visible_unread(owner, &m, req.root).then_some(m))
}

impl Chat {
    fn read_request(&self, root: Option<i64>, kind: Kind) -> Request {
        Request {
            target: self.key.clone(),
            root,
            kind,
        }
    }

    async fn read_state(&self, root: Option<i64>) -> Result<LocalReadState, TinkleError> {
        self.scope.check(&self.client)?;
        let owner = self.scope.owner;
        let deployment = self.client.recipient_deployment().await?;
        let mut req = self.read_request(root, Kind::Markers);
        let t = canonical(&req.target)?;
        let (kind, id) = peer(t).ok_or_else(invalid)?;
        let method = if root.is_some() {
            rpc::LIST_THREAD_MESSAGES
        } else {
            rpc::GET_DIALOGS
        };
        let state = self
            .client
            .chat_snapshot(owner, method, move |cache, revision| {
                let mut state = LocalReadState {
                    revision,
                    ..Default::default()
                };
                if let Some(root) = root {
                    if body(cache, &req, t, root, owner)?.is_none() {
                        return Ok(state);
                    }
                    if let Some(summary) = cache
                        .db
                        .local_thread(cache.principal, &deployment, &req.target, root, None, 0)?
                        .and_then(|r| r.summary)
                    {
                        state.read_inbox_max_id = summary.inbox;
                        state.read_outbox_max_id = summary.outbox;
                    }
                    // ListThreadMessages.count counts all replies, not unread replies.
                } else {
                    if let Some(bytes) = cache.db.own_dialog_proto(cache.principal, &kind, id)? {
                        let dialog: p::Dialog = cache.decode(&bytes)?;
                        if dialog.target != Some(t) || validate_read_state(&dialog).is_err() {
                            return Err(StorageError::CacheScopeChanged);
                        }
                        state.read_inbox_max_id = Some(dialog.read_inbox_max_id);
                        state.read_outbox_max_id = dialog.read_outbox_max_id;
                        state.unread_count = Some(dialog.unread_count);
                        state.unread_mention_count = dialog.unread_mention_count;
                        state.unread_reaction_count = dialog.unread_reaction_count;
                    }
                }
                for (reference, seq) in [
                    (
                        &mut state.read_inbox_max_id,
                        &mut state.read_inbox_accept_seq,
                    ),
                    (
                        &mut state.read_outbox_max_id,
                        &mut state.read_outbox_accept_seq,
                    ),
                ] {
                    if let Some(id) = *reference {
                        if id == 0 {
                            *seq = Some(0);
                        } else if let Some(m) = body(cache, &req, t, id, owner)? {
                            *seq = m.accept_seq;
                        } else if root.is_some() {
                            *reference = None;
                        }
                    }
                }
                for (kind, count) in [
                    (Kind::Mentions, &mut state.unread_mention_count),
                    (Kind::Reactions, &mut state.unread_reaction_count),
                ] {
                    if count.is_none() {
                        req.kind = kind;
                        *count = cache
                            .db
                            .unread_page(cache.principal, &deployment, &req, None, 1)?
                            .map(|r| r.total);
                    }
                }
                Ok(state)
            })
            .await?;
        self.scope.check(&self.client)?;
        Ok(state)
    }

    async fn unread_page(
        &self,
        root: Option<i64>,
        kind: Kind,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalUnreadPage, TinkleError> {
        if !(1..=100).contains(&limit) {
            return Err(invalid());
        }
        self.scope.check(&self.client)?;
        let req = self.read_request(root, kind);
        let owner = self.scope.owner;
        let t = canonical(&req.target)?;
        let deployment = self.client.recipient_deployment().await?;
        let method = if kind == Kind::Mentions {
            rpc::GET_UNREAD_MENTIONS
        } else {
            rpc::GET_UNREAD_REACTIONS
        };
        let page = self
            .client
            .chat_snapshot(owner, method, move |cache, revision| {
                let binding = format!(
                    "unread:{deployment}:{}:{root:?}:{kind:?}:{revision}",
                    req.target
                );
                let before = cache
                    .pages
                    .resolve::<i64>(cursor.as_deref(), binding.as_bytes())?;
                let mut page = LocalUnreadPage {
                    revision,
                    coverage: LocalCoverage::Unknown,
                    total_count: None,
                    messages: Vec::new(),
                    older: None,
                };
                if let Some(root) = root {
                    if body(cache, &req, t, root, owner)?.is_none() {
                        return Ok(page);
                    }
                }
                let Some(rows) =
                    cache
                        .db
                        .unread_page(cache.principal, &deployment, &req, before, limit)?
                else {
                    return Ok(page);
                };
                page.coverage = LocalCoverage::Complete;
                page.total_count = Some(rows.total);
                for id in rows.ids {
                    if let Some(m) = body(cache, &req, t, id, owner)? {
                        page.messages.push(cache.project_message(&req.target, m)?);
                    } else {
                        page.coverage = LocalCoverage::Partial;
                        page.total_count = None;
                    }
                }
                page.older = rows
                    .older
                    .map(|seq| cache.pages.issue(binding.as_bytes(), seq))
                    .transpose()?;
                Ok(page)
            })
            .await?;
        self.scope.check(&self.client)?;
        Ok(page)
    }

    async fn acknowledge(
        &self,
        root: Option<i64>,
        kind: Kind,
        id: Option<i64>,
    ) -> Result<bool, TinkleError> {
        self.scope.check(&self.client)?;
        let owner = self.scope.owner;
        let t = canonical(&self.key)?;
        if t.kind == Some(p::target::Kind::UserId(owner))
            || id.is_some_and(|id| id <= 0 || Some(id) == root)
        {
            return Err(invalid());
        }
        let generation = self
            .client
            .bound_transfer_generation()
            .cloned()
            .map_or_else(|| self.client.session_generation(), Ok)?;
        let caller = self.client.for_session_generation(generation.clone());
        caller.check_read_owner(owner)?;
        let request = self.read_request(root, kind);
        let req = request.clone();
        let proof = caller
            .chat_snapshot(owner, rpc::GET_HISTORY, move |cache, _| {
                for selector in [root, id].into_iter().flatten() {
                    if body(cache, &req, t, selector, owner)?.is_none() {
                        return Err(StorageError::CacheScopeChanged);
                    }
                }
                cache.db.capture_dialog_scope(cache.principal)
            })
            .await?;
        self.scope.check(&caller)?;
        let (result, repair) = caller.dispatch_read(owner, request, id, proof).await?;
        // Denial withdraws ACTIVE and a lost reply can close the socket. Only a
        // sanitized failure may still be delivered on the original identity.
        if let Err(mut err) = result {
            self.scope.check_identity(&caller)?;
            if !caller
                .session_state
                .generation()
                .is_some_and(|current| Arc::ptr_eq(&current, &generation))
            {
                return Err(super::closed());
            }
            if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut err {
                message.clear();
            }
            return Err(err);
        }
        repair?;
        caller.check_read_owner(owner)?;
        self.scope.check(&caller)?;
        result
    }
}

impl crate::Client {
    /// Legacy commands have no local selector prerequisite. Keep the original
    /// owner and incarnation, and let the compatibility caller map the receipt.
    pub(crate) async fn legacy_read(
        &self,
        owner: i64,
        incarnation: Option<u64>,
        target: p::Target,
        command: crate::own_dialog::Command,
    ) -> Result<Result<bool, TinkleError>, TinkleError> {
        use crate::own_dialog::Command;
        let (kind, root, id) = match command {
            Command::History { message_id } => (Kind::Markers, None, Some(message_id)),
            Command::Thread { root, message_id } => (Kind::Markers, Some(root), Some(message_id)),
            Command::Mentions => (Kind::Mentions, None, None),
            Command::Reactions => (Kind::Reactions, None, None),
            _ => return Err(invalid()),
        };
        let (principal, proof) = self
            .message_update_scope()
            .await?
            .ok_or_else(super::closed)?;
        if principal != owner || Some(proof.incarnation()) != incarnation {
            return Err(super::closed());
        }
        let target = crate::client::target_key_of(&target)?;
        let (receipt, repair) = self
            .dispatch_read(owner, Request { target, root, kind }, id, proof)
            .await?;
        // A local finalization failure cannot change the legacy wire outcome.
        if repair.is_err() {
            tracing::warn!("read repair finalization failed");
        }
        Ok(receipt)
    }

    async fn dispatch_read(
        &self,
        owner: i64,
        request: Request,
        id: Option<i64>,
        proof: tinkle_sdk_storage::DialogCacheFence,
    ) -> Result<(Result<bool, TinkleError>, Result<(), TinkleError>), TinkleError> {
        use tokio::sync::{oneshot, Semaphore};
        static SLOTS: Semaphore = Semaphore::const_new(8);
        let permit = SLOTS.acquire().await.map_err(|_| super::closed())?;
        let generation = self
            .bound_transfer_generation()
            .cloned()
            .ok_or_else(super::closed)?;
        let t = canonical(&request.target)?;
        let (kind, root) = (request.kind, request.root);
        if t.kind == Some(p::target::Kind::UserId(owner))
            || root.is_some_and(|r| r <= 0)
            || id.is_some_and(|i| i <= 0 || Some(i) == root)
        {
            return Err(invalid());
        }
        self.check_read_owner(owner)?;
        let producer = self.account_producer()?;
        let authority = self.authorization.generation()?;
        let db = self.sqlite_storage().ok_or_else(super::closed)?;
        let deployment = self.recipient_deployment().await?;
        self.queue_read_repair(owner, &deployment, proof.clone(), request.clone())
            .await?;

        // The supervisor can consume the reservation before the writer commits.
        // Reassert even on drop or socket loss. Only a read selector crosses this
        // boundary; the original database, enrollment and wipe fence still apply.
        let (done, completion) = oneshot::channel::<()>();
        let socket = generation.clone();
        let incarnation = proof.incarnation();
        let caller = self.with_command_cache(owner, proof.clone(), None);
        let cache = db.clone();
        let finish = tokio::spawn(async move {
            let _keep = (permit, producer);
            tokio::select! {
                _ = completion => {},
                _ = socket.closed.cancelled() => {},
            }
            crate::cache_read::read_db(move || {
                proof.queue_unread(&db, &deployment, &[request], || authority.valid().is_ok())
            })
            .await?;
            socket.dialogs.hint(&[]);
            Ok::<_, TinkleError>(())
        });
        self.check_read_owner(owner)?;
        #[cfg(test)]
        if let Ok((entered, release)) = RESERVED.try_with(Clone::clone) {
            entered.notify_one();
            release.notified().await;
        }
        let api = caller.messages();
        let target = Some(t);
        let result = match (kind, root, id) {
            (Kind::Markers, None, Some(max_id)) => api
                .mark_history_read(p::MarkHistoryReadRequest { target, max_id })
                .await
                .map(|r| r.success),
            (Kind::Markers, Some(thread_root_id), Some(read_max_id)) => api
                .read_thread(p::ReadThreadRequest {
                    target,
                    thread_root_id,
                    read_max_id,
                })
                .await
                .map(|r| r.success),
            (Kind::Mentions, thread_root_id, None) => api
                .read_mentions(p::ReadMentionsRequest {
                    target,
                    thread_root_id,
                })
                .await
                .map(|r| r.success),
            (Kind::Reactions, thread_root_id, None) => api
                .read_reactions(p::ReadReactionsRequest {
                    target,
                    thread_root_id,
                })
                .await
                .map(|r| r.success),
            _ => return Err(invalid()),
        };
        drop(done);
        let repair = finish.await.unwrap_or_else(|_| Err(super::closed()));
        // Repair may have finished on socket closure. A wipe is not a best-effort
        // repair failure: neither caller may deliver into the replacement cache.
        let principal = format!("user:{owner}");
        let current = super::read_db(move || cache.cache_principal_incarnation(&principal)).await?;
        if current != incarnation {
            return Err(super::closed());
        }
        Ok((result, repair))
    }
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static RESERVED: (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
}

macro_rules! read_api {
    ($ty:ty, $this:ident, $chat:expr, $root:expr) => {
        impl $ty {
            /// Read only committed owner-relative markers and absolute counts.
            pub async fn local_read_state(&$this) -> Result<LocalReadState, TinkleError> {
                $chat.read_state($root).await
            }
            /// Page through the last committed mention membership without acknowledging it.
            pub async fn local_unread_mentions(
                &$this, cursor: Option<String>, limit: u32,
            ) -> Result<LocalUnreadPage, TinkleError> {
                $chat.unread_page($root, Kind::Mentions, cursor, limit).await
            }
            /// Page through the last committed reaction membership without acknowledging it.
            pub async fn local_unread_reactions(
                &$this, cursor: Option<String>, limit: u32,
            ) -> Result<LocalUnreadPage, TinkleError> {
                $chat.unread_page($root, Kind::Reactions, cursor, limit).await
            }
            /// Explicitly acknowledge through this visible reference. False means rejected.
            pub async fn read_through(&$this, message_id: i64) -> Result<bool, TinkleError> {
                $chat.acknowledge($root, Kind::Markers, Some(message_id)).await
            }
            /// Acknowledge only mentions in this scope.
            pub async fn acknowledge_mentions(&$this) -> Result<bool, TinkleError> {
                $chat.acknowledge($root, Kind::Mentions, None).await
            }
            /// Acknowledge only reactions in this scope.
            pub async fn acknowledge_reactions(&$this) -> Result<bool, TinkleError> {
                $chat.acknowledge($root, Kind::Reactions, None).await
            }
        }
    }
}
read_api!(Chat, self, self, None);
read_api!(MessageThread, self, self.chat, Some(self.root_id));
