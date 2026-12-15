//! Explicit, caller-owned reads. Select only disclosed identities, at the hydration revision.
use super::{
    closed, peer, read_db,
    revisions::ChatScope,
    snapshots::{canonical, displayable},
    Chat, ChatHistorySnapshot, ChatListSnapshot, DialogWindow, LiveGeneration,
};
use crate::{cache_projector as project, Client, SessionAuthorization, TinkleError};
use prost::Message;
use std::{
    collections::HashSet,
    future::Future,
    sync::{Arc, Weak},
};
use tinkle_sdk_schema::{
    methods::messagesservice as rpc, proto as p, sync::MAX_MESSAGE_IDS_PER_REQUEST,
};
use tinkle_sdk_storage::{CacheOps, DialogRow, LocalDialogHead, MessageCacheFence, StorageError};

#[cfg(test)]
mod tests;
mod wire;

/// Display-only draft. Formatted drafts have no plain text; no edit or clear authority.
pub struct ChatDraft {
    pub target_key: String,
    pub plain_text: Option<String>,
    pub reply_to_message_id: i64,
    pub date_seconds: Option<i64>,
    pub date_nanos: i32,
}

/// Newly disclosed peers in live list order. Absence never proves removal.
pub struct ChatListPage {
    pub owner: i64,
    pub snapshot: ChatListSnapshot,
    pub drafts: Vec<ChatDraft>,
    pub older: Option<Arc<OlderChats>>,
}

/// Visible rows in ascending acceptance order. Only Some(false) confirms exhaustion.
pub struct ChatHistoryPage {
    pub owner: i64,
    pub snapshot: ChatHistorySnapshot,
    pub total_count: i32,
    pub more_available: Option<bool>,
    pub older: Option<Arc<OlderMessages>>,
}

/// Visible matches in request order. Missing IDs disclose neither existence nor reason.
pub struct ChatMessageLookup {
    pub owner: i64,
    pub snapshot: ChatHistorySnapshot,
    pub missing_ids: Vec<i64>,
}

/// Opaque continuation for this client, admission, live list and cache incarnation only.
pub struct OlderChats {
    origin: Origin,
    revision: u64,
    window: DialogWindow,
}

/// Opaque continuation for this chat on the original connection only.
pub struct OlderMessages {
    origin: Origin,
    target: p::Target,
    generation: u64,
    offset: i64,
    visited: HashSet<i64>,
}

struct Origin {
    scope: Arc<ChatScope>,
    socket: Weak<LiveGeneration>,
    incarnation: u64,
}

struct Read {
    scope: Arc<ChatScope>,
    client: Client,
    socket: Arc<LiveGeneration>,
    dialog_revision: u64,
    method: &'static str,
    budget: syntra_runtime::elapsed::ElapsedDeadline,
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid chat page".into())
}

impl Read {
    fn capture(client: &Client, owner: i64, method: &'static str) -> Result<Self, TinkleError> {
        let scope = Arc::new(ChatScope::capture(client, owner, method)?);
        scope.check(client)?;
        let (epoch, revision) = client.transfer_application_fence()?;
        let socket = client.session_generation()?;
        if revision != socket.source_revision
            || client
                .bound_transfer_generation()
                .is_some_and(|g| !Arc::ptr_eq(g, &socket))
        {
            return Err(closed());
        }
        Ok(Self {
            scope,
            client: client
                .for_view_scope(epoch, revision)
                .for_session_generation(socket.clone()),
            dialog_revision: socket.dialogs.revision(),
            socket,
            method,
            budget: client.call_budget(30_000)?,
        })
    }

    fn origin(&self, incarnation: u64) -> Origin {
        Origin {
            scope: self.scope.clone(),
            socket: Arc::downgrade(&self.socket),
            incarnation,
        }
    }

    fn resume(&self, origin: &Origin, incarnation: u64) -> Result<(), TinkleError> {
        origin.scope.check(&self.client)?;
        if !origin.socket.ptr_eq(&Arc::downgrade(&self.socket)) || origin.incarnation != incarnation
        {
            return Err(closed());
        }
        Ok(())
    }

    fn check(&self) -> Result<(), TinkleError> {
        self.scope.check(&self.client)?;
        if !self.client.session_state.active_on(&self.socket)
            || (self.method == rpc::GET_DIALOGS
                && self.socket.dialogs.revision() != self.dialog_revision)
        {
            return Err(closed());
        }
        Ok(())
    }

    // Poll only under the captured admission, including when queued for InitConnect or SQLite.
    async fn run<T>(
        &self,
        work: impl Future<Output = Result<T, TinkleError>>,
    ) -> Result<T, TinkleError> {
        let auth = self.client.subscribe_authorization();
        let withdrawn = async {
            while let Some(state) = auth.next().await {
                if state.authorization != SessionAuthorization::Active {
                    break;
                }
            }
        };
        let mut work = std::pin::pin!(work);
        let checked = std::future::poll_fn(|cx| {
            self.check()?;
            work.as_mut().poll(cx)
        });
        let result = tokio::select! { biased;
            _ = self.socket.closed.cancelled() => Err(closed()),
            _ = withdrawn => Err(closed()),
            _ = self.budget.expired() => Err(TinkleError::Syntra(syntra_core::SyntraError::DeadlineExceeded("chat read expired".into()))),
            result = checked => result,
        };
        // A current denial withdraws ACTIVE and may schedule retirement in the same poll.
        if matches!(
            &result,
            Err(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                code: crate::ErrorCode::PermissionDenied | crate::ErrorCode::Unauthenticated,
                ..
            }))
        ) {
            self.scope.check_identity(&self.client)?;
        } else {
            self.scope.check(&self.client)?;
        }
        if !self
            .client
            .session_state
            .generation()
            .is_some_and(|g| Arc::ptr_eq(&g, &self.socket))
        {
            return Err(closed());
        }
        // Preserve the current RPC code, never peer text.
        let value = result.map_err(|mut error| {
            if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut error {
                *message = "chat read rejected".into();
            }
            error
        })?;
        self.check()?;
        Ok(value)
    }

    async fn fetch<T: Message + Default>(
        &self,
        request: &impl Message,
        limit: u32,
    ) -> Result<T, TinkleError> {
        self.check()?;
        let bytes = self
            .client
            .call_raw(
                self.method,
                request.encode_to_vec(),
                Client::remaining_timeout_ms(&self.budget)?,
            )
            .await?;
        self.check()?;
        wire::decode(self.method, limit, &bytes)
    }

    fn storage(&self) -> Result<Arc<crate::Storage>, TinkleError> {
        self.client
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("chat reads require SQLite".into()))
    }

    // The blocking worker retains both the checkpoint gate and socket guard on cancellation.
    async fn commit(
        &self,
        write: impl FnOnce(&crate::Storage, &str) -> Result<Option<i64>, StorageError> + Send + 'static,
    ) -> Result<i64, TinkleError> {
        let scope = self.scope.clone();
        let caller = self.client.background_clone();
        self.client
            .cloud_db(move |db| {
                scope
                    .check(&caller)
                    .map_err(|_| StorageError::CacheScopeChanged)?;
                write(db, &scope.principal)?.ok_or(StorageError::CacheScopeChanged)
            })
            .await
    }
}

impl Client {
    /// Load 1–100 chats for the displayed account. Start with None, then use the prior older handle.
    pub async fn load_chats(
        &self,
        owner: i64,
        before: Option<Arc<OlderChats>>,
        limit: u32,
    ) -> Result<ChatListPage, TinkleError> {
        if owner <= 0 || !(1..=100).contains(&limit) {
            return Err(TinkleError::Codec("invalid owner or chat limit".into()));
        }
        let read = Read::capture(self, owner, rpc::GET_DIALOGS)?;
        read.run(read.chats(before, limit)).await
    }
}

impl Read {
    async fn chats(
        &self,
        before: Option<Arc<OlderChats>>,
        limit: u32,
    ) -> Result<ChatListPage, TinkleError> {
        let owner = self.scope.owner;
        let db = self.storage()?;
        let principal = self.scope.principal.clone();
        let proof = read_db(move || db.capture_dialog_scope(&principal)).await?;
        let incarnation = proof.incarnation();
        let revision = self.dialog_revision;
        let mut window = if let Some(previous) = before {
            self.resume(&previous.origin, incarnation)?;
            if previous.revision != revision {
                return Err(closed());
            }
            previous.window.clone()
        } else {
            DialogWindow::default()
        };
        // Return an advancing handle even after ten filtered-empty or duplicate-only pages.
        let mut remaining = 10;
        let page = loop {
            let request = window.scan.request(limit as i32);
            if request
                .cursor
                .as_ref()
                .is_some_and(|s| s.len() > wire::MAX_CURSOR_BYTES)
            {
                return Err(invalid());
            }
            let mut page: p::GetDialogsResponse = self.fetch(&request, limit).await?;
            let more = window.scan.advance(&page)?;
            validate_dialogs(owner, &page)?;
            validate_entities(&page.users, &page.chats)?;
            page.dialogs
                .retain(|d| d.target.is_some_and(|t| window.targets.insert(t)));
            remaining -= 1;
            if !more || !page.dialogs.is_empty() || remaining == 0 {
                break page;
            }
        };
        let mut rows = Vec::new();
        let mut heads = Vec::new();
        let mut drafts = Vec::new();
        let mut previews = HashSet::new();
        let mut bodies = Vec::new();
        let mut pages = Vec::new();
        for d in page.dialogs {
            let target = d.target.ok_or_else(invalid)?;
            let (peer_kind, peer_id) = peer(target).ok_or_else(invalid)?;
            let key = crate::client::target_key_of(&target)?;
            let proto = d.encode_to_vec();
            let read_state_pending = d.read_outbox_max_id.is_none();
            rows.push(DialogRow {
                peer_kind,
                peer_id,
                top_message: d.top_message,
                unread_count: d.unread_count,
                read_inbox_max_id: d.read_inbox_max_id,
                read_outbox_max_id: d.read_outbox_max_id.unwrap_or(0),
                pinned: d.pinned,
                proto: proto.clone(),
                origin_stream: String::new(),
                read_state_pending,
            });
            if let Some(m) = page.messages.iter().find(|m| m.target == Some(target)) {
                if displayable(m) {
                    previews.insert(key.clone());
                }
                let ops = body_ops(&key, m)?;
                bodies.push((key.clone(), m.message_id));
                pages.push((key.clone(), ops));
            }
            if let Some(draft) = d.draft {
                drafts.push(ChatDraft {
                    target_key: key.clone(),
                    plain_text: draft.entities.is_empty().then_some(draft.message),
                    reply_to_message_id: draft.reply_to_message_id,
                    date_seconds: draft.date.map(|t| t.seconds),
                    date_nanos: draft.date.map_or(0, |t| t.nanos),
                });
            }
            heads.push(LocalDialogHead {
                target_key: key,
                top_message: d.top_message,
                read_state_pending,
                proto,
            });
        }
        let entities = project::project_entities_to_ops(&page.users, &page.chats);
        let socket = self.socket.clone();
        let committed = self
            .commit(move |db, principal| {
                socket
                    .dialogs
                    .with_revision(revision, || {
                        Ok(db
                            .dialog_hydration(principal, &rows, &bodies, &entities, &proof, &pages))
                    })
                    .map_err(|_| StorageError::CacheScopeChanged)?
                    .map(|stored| stored.revision)
            })
            .await?;
        // Authoritative rows were written verbatim. Never substitute the local list's first N.
        let expected = heads.len();
        let snapshot = self
            .client
            .chat_snapshot(owner, self.method, move |cache, revision| {
                if revision != committed {
                    return Err(StorageError::CacheScopeChanged);
                }
                Ok(ChatListSnapshot {
                    revision,
                    chats: cache.display_heads(heads, |key| previews.contains(key))?,
                    outbox: cache.outbox(None, limit)?,
                })
            })
            .await?;
        if snapshot.chats.len() != expected {
            return Err(closed());
        }
        Ok(ChatListPage {
            owner,
            snapshot,
            drafts,
            older: window.scan.more().then(|| {
                Arc::new(OlderChats {
                    origin: self.origin(incarnation),
                    revision,
                    window,
                })
            }),
        })
    }
}

fn validate_entities(users: &[p::User], chats: &[p::Chat]) -> Result<(), TinkleError> {
    let mut user_ids = HashSet::new();
    let mut room_ids = HashSet::new();
    for user in users {
        let id = crate::files::user_entity_id(user);
        if id <= 0 || !user_ids.insert(id) {
            return Err(invalid());
        }
    }
    for room in chats {
        if room.chat_id <= 0 || !room_ids.insert(room.chat_id) {
            return Err(invalid());
        }
    }
    Ok(())
}

fn validate_dialogs(owner: i64, page: &p::GetDialogsResponse) -> Result<(), TinkleError> {
    let mut heads = HashSet::new();
    for d in &page.dialogs {
        crate::services::validate_target(d.target.as_ref())?;
        if d.top_message < 0
            || d.unread_count < 0
            || d.read_inbox_max_id < 0
            || d.read_outbox_max_id.is_some_and(|v| v < 0)
            || d.unread_mention_count.is_some_and(|v| v < 0)
            || d.unread_reaction_count.is_some_and(|v| v < 0)
            || d.draft_dialog_id.is_some_and(|id| id <= 0)
            || d.draft_revision.is_some_and(|revision| revision < 0)
            || d.draft_dialog_id.is_some() != d.draft_revision.is_some()
            || d.draft.as_ref().is_some_and(|v| v.reply_to_message_id < 0)
            || !heads.insert(d.target)
        {
            return Err(invalid());
        }
    }
    for m in &page.messages {
        validate_message(owner, m)?;
        if !heads.remove(&m.target)
            || !page
                .dialogs
                .iter()
                .any(|d| d.target == m.target && d.top_message == m.message_id)
        {
            return Err(invalid());
        }
    }
    Ok(())
}

fn validate_message(owner: i64, m: &p::Message) -> Result<(), TinkleError> {
    if m.message_id <= 0
        || m.from_id <= 0
        || m.accept_seq.is_some_and(|v| v <= 0)
        || m.body_revision.is_some_and(|v| v <= 0)
        || m.album_id.is_some_and(|v| v <= 0)
        || matches!(m.target.and_then(|t| t.kind), Some(p::target::Kind::UserId(id)) if m.from_id != owner && m.from_id != id)
    {
        return Err(invalid());
    }
    Ok(())
}

// Every reader shares these rows. Withhold before projecting text or file references, and
// evict superseded copies in the same transaction rather than merely filtering the result.
fn body_ops(key: &str, message: &p::Message) -> Result<CacheOps, TinkleError> {
    if !displayable(message) {
        let mut ops = CacheOps::default();
        if let Some(revision) = message.body_revision {
            ops.body_invalidations
                .push((key.to_owned(), message.message_id, revision));
        }
        return Ok(ops);
    }
    let mut ops = project::project_message_to_ops(key, message).map_err(|_| invalid())?;
    // An exact lookup or an older window is not evidence of dialog membership or a new head.
    ops.dialogs.clear();
    Ok(ops)
}

impl Chat {
    fn remote(&self, method: &'static str) -> Result<Read, TinkleError> {
        self.scope.check(&self.client)?;
        Read::capture(&self.client, self.scope.owner, method)
    }

    /// Fetch one older history window, starting with None for the newest 1–100 messages.
    pub async fn load_messages(
        &self,
        before: Option<Arc<OlderMessages>>,
        limit: u32,
    ) -> Result<ChatHistoryPage, TinkleError> {
        if !(1..=100).contains(&limit) {
            return Err(TinkleError::Codec("history limit must be 1..=100".into()));
        }
        let read = self.remote(rpc::GET_HISTORY)?;
        read.run(async {
            let (target, proof) = read.conversation(&self.key).await?;
            let mut visited = HashSet::new();
            let mut request = p::GetHistoryRequest {
                target: Some(target),
                limit: limit as i32,
                ..Default::default()
            };
            if let Some(previous) = before {
                read.resume(&previous.origin, proof.incarnation())?;
                if previous.target != target || previous.generation != proof.generation() {
                    return Err(closed());
                }
                request.offset_id = Some(previous.offset);
                visited.clone_from(&previous.visited);
            }
            let page: p::GetHistoryResponse = read.fetch(&request, limit).await?;
            let next = crate::services::history_anchor(&request, &page)?;
            if page.count < 0
                || page.offset_id_offset.is_some_and(|id| id <= 0)
                || next.is_some_and(|id| !visited.insert(id))
                || visited.len() > 4096
            {
                return Err(invalid());
            }
            let older = next.map(|offset| {
                Arc::new(OlderMessages {
                    origin: read.origin(proof.incarnation()),
                    target,
                    generation: proof.generation(),
                    offset,
                    visited,
                })
            });
            let mut snapshot = read
                .hydrate(
                    target,
                    proof,
                    p::GetMessagesResponse {
                        messages: page.messages,
                        users: page.users,
                        chats: page.chats,
                    },
                    limit,
                )
                .await?;
            snapshot.messages.sort_unstable_by_key(|m| m.accept_seq);
            Ok(ChatHistoryPage {
                owner: self.scope.owner,
                snapshot,
                total_count: page.count,
                more_available: page.more_available,
                older,
            })
        })
        .await
    }

    /// Fetch 1–100 distinct positive IDs. Never fill an omitted ID from a cached copy.
    pub async fn lookup_messages(
        &self,
        message_ids: Vec<i64>,
    ) -> Result<ChatMessageLookup, TinkleError> {
        if !(1..=MAX_MESSAGE_IDS_PER_REQUEST).contains(&message_ids.len())
            || message_ids.iter().any(|id| *id <= 0)
            || message_ids.iter().collect::<HashSet<_>>().len() != message_ids.len()
        {
            return Err(TinkleError::Codec("invalid message lookup".into()));
        }
        let read = self.remote(rpc::GET_MESSAGES)?;
        read.run(async {
            let (target, proof) = read.conversation(&self.key).await?;
            let limit = message_ids.len() as u32;
            let request = p::GetMessagesRequest {
                target: Some(target),
                message_ids,
            };
            let mut page: p::GetMessagesResponse = read.fetch(&request, limit).await?;
            let ids = request.message_ids;
            if page.messages.iter().any(|m| !ids.contains(&m.message_id)) {
                return Err(invalid());
            }
            page.messages
                .sort_unstable_by_key(|m| ids.iter().position(|id| *id == m.message_id));
            let snapshot = read.hydrate(target, proof, page, limit).await?;
            let missing_ids = ids
                .into_iter()
                .filter(|id| !snapshot.messages.iter().any(|m| m.message_id == *id))
                .collect();
            Ok(ChatMessageLookup {
                owner: self.scope.owner,
                snapshot,
                missing_ids,
            })
        })
        .await
    }
}

impl Read {
    async fn conversation(&self, key: &str) -> Result<(p::Target, MessageCacheFence), TinkleError> {
        let target = canonical(key)?;
        if target.kind == Some(p::target::Kind::UserId(self.scope.owner)) {
            return Err(TinkleError::Codec("direct chat requires a peer".into()));
        }
        let db = self.storage()?;
        let principal = self.scope.principal.clone();
        let key = key.to_owned();
        let proof = read_db(move || {
            let proof = db.capture_message_scope(&principal, &key)?;
            if !db.stream_state(&principal, &key)?.valid {
                return Err(StorageError::CacheScopeChanged);
            }
            Ok(proof)
        })
        .await?;
        Ok((target, proof))
    }

    async fn hydrate(
        &self,
        target: p::Target,
        proof: MessageCacheFence,
        page: p::GetMessagesResponse,
        limit: u32,
    ) -> Result<ChatHistorySnapshot, TinkleError> {
        let key = crate::client::target_key_of(&target)?;
        validate_entities(&page.users, &page.chats)?;
        let mut ids = HashSet::new();
        let mut positions = HashSet::new();
        for m in &page.messages {
            validate_message(self.scope.owner, m)?;
            if m.target != Some(target)
                || !ids.insert(m.message_id)
                || m.accept_seq.is_some_and(|seq| !positions.insert(seq))
            {
                return Err(invalid());
            }
        }
        let mut ops = CacheOps::default();
        for message in &page.messages {
            project::merge_ops(&mut ops, body_ops(&key, message)?).map_err(|_| invalid())?;
        }
        project::merge_ops(
            &mut ops,
            project::project_entities_to_ops(&page.users, &page.chats),
        )
        .map_err(|_| invalid())?;
        project::rebase_file_origins(&mut ops, &key);
        let selected: Vec<_> = page
            .messages
            .into_iter()
            .filter(displayable)
            .map(|m| (m.message_id, m.accept_seq))
            .collect();
        let conversation = key.clone();
        let committed = self
            .commit(move |db, principal| {
                db.history_hydration(principal, &conversation, &ops, &proof)
                    .map(|stored| stored.revision)
            })
            .await?;
        self.client
            .chat_snapshot(self.scope.owner, self.method, move |cache, revision| {
                if revision != committed {
                    return Err(StorageError::CacheScopeChanged);
                }
                let mut messages = Vec::new();
                for (id, seq) in selected {
                    if let Some(m) = cache.exact_message(&key, target, id)? {
                        if seq != Some(m.accept_seq) {
                            return Err(StorageError::CacheScopeChanged);
                        }
                        messages.push(m);
                    }
                }
                Ok(ChatHistorySnapshot {
                    revision,
                    outbox: cache.outbox(Some(&key), limit)?,
                    target_key: key,
                    messages,
                })
            })
            .await
    }
}
