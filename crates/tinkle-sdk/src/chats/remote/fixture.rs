//! Exercise scoped remote hydration and continuation fences over the encrypted fixture.
use super::*;
use crate::chats::{
    closed, peer, read_db, revisions::ChatScope, snapshots::canonical, Chat, ChatHistorySnapshot,
    ChatListSnapshot, DialogScan, LiveGeneration,
};
use crate::{Client, SessionAuthorization};
use std::{
    future::Future,
    sync::{Arc, Weak},
};
use tinkle_sdk_schema::sync::MAX_MESSAGE_IDS_PER_REQUEST;
use tinkle_sdk_storage::{DialogRow, LocalDialogHead, MessageCacheFence, StorageError};

#[derive(Clone, Default)]
struct DialogPagination {
    scan: DialogScan,
    targets: HashSet<p::Target>,
}

/// Newly disclosed peers in live list order. Absence never proves removal.
pub(super) struct ChatListPage {
    pub snapshot: ChatListSnapshot,
    pub drafts: Vec<Option<String>>,
    pub older: Option<Arc<OlderChats>>,
}

/// Visible rows in ascending acceptance order. Only Some(false) confirms exhaustion.
pub(super) struct ChatHistoryPage {
    pub snapshot: ChatHistorySnapshot,
    pub total_count: i32,
    pub more_available: Option<bool>,
    pub older: Option<Arc<OlderMessages>>,
}

/// Visible matches in request order. Missing IDs disclose neither existence nor reason.
pub(super) struct ChatMessageLookup {
    pub snapshot: ChatHistorySnapshot,
    pub missing_ids: Vec<i64>,
}

/// Opaque continuation for this client, admission, live list and cache incarnation only.
pub(super) struct OlderChats {
    origin: Origin,
    revision: u64,
    pagination: DialogPagination,
}

/// Opaque continuation for this chat on the original connection only.
pub(super) struct OlderMessages {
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
                .for_read_scope(epoch, revision)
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
    /// Load 1–100 chats for the active account. Start with None, then use the prior older handle.
    pub(super) async fn load_chats(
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
        let mut pagination = if let Some(previous) = before {
            self.resume(&previous.origin, incarnation)?;
            if previous.revision != revision {
                return Err(closed());
            }
            previous.pagination.clone()
        } else {
            DialogPagination::default()
        };
        // Return an advancing handle even after ten filtered-empty or duplicate-only pages.
        let mut remaining = 10;
        let page = loop {
            let request = pagination.scan.request(limit as i32);
            if request
                .cursor
                .as_ref()
                .is_some_and(|s| s.len() > wire::MAX_CURSOR_BYTES)
            {
                return Err(invalid());
            }
            let mut page: p::GetDialogsResponse = self.fetch(&request, limit).await?;
            let more = pagination.scan.advance(&page)?;
            validate_dialogs(owner, &page)?;
            validate_entities(&page.users, &page.chats)?;
            page.dialogs
                .retain(|d| d.target.is_some_and(|t| pagination.targets.insert(t)));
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
                if eligible_message(m) {
                    previews.insert(key.clone());
                }
                let ops = body_ops(&key, m)?;
                bodies.push((key.clone(), m.message_id));
                pages.push((key.clone(), ops));
            }
            if let Some(draft) = d.draft {
                drafts.push(draft.entities.is_empty().then_some(draft.message));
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
                    chats: cache.project_heads(heads, |key| previews.contains(key))?,
                    outbox: cache.outbox(None, limit)?,
                })
            })
            .await?;
        if snapshot.chats.len() != expected {
            return Err(closed());
        }
        Ok(ChatListPage {
            snapshot,
            drafts,
            older: pagination.scan.more().then(|| {
                Arc::new(OlderChats {
                    origin: self.origin(incarnation),
                    revision,
                    pagination,
                })
            }),
        })
    }
}

fn validate_dialogs(owner: i64, page: &p::GetDialogsResponse) -> Result<(), TinkleError> {
    let mut heads = HashSet::new();
    for d in &page.dialogs {
        crate::chats::validate_read_state(d)?;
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

impl Chat {
    fn remote(&self, method: &'static str) -> Result<Read, TinkleError> {
        self.scope.check(&self.client)?;
        Read::capture(&self.client, self.scope.owner, method)
    }

    /// Fetch one older history page, starting with None for the newest 1–100 messages.
    pub(super) async fn load_messages(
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
                snapshot,
                total_count: page.count,
                more_available: page.more_available,
                older,
            })
        })
        .await
    }

    /// Fetch 1–100 distinct positive IDs. Never fill an omitted ID from a cached copy.
    pub(super) async fn lookup_messages(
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
        let ops = history_ops(
            self.scope.owner,
            target,
            &key,
            &page.messages,
            &page.users,
            &page.chats,
        )?;
        let selected: Vec<_> = page
            .messages
            .into_iter()
            .filter(eligible_message)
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
