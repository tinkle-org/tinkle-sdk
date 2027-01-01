//! Transient, recipient-bound activity. No outbox, durable cursor or replay.
use super::{
    closed, peer, read_db, snapshots::canonical, Chat, ChatKind, LiveGeneration, MessageThread,
};
use crate::{CancelToken, Client, ErrorCode, SessionAuthorization, TinkleError};
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tinkle_sdk_schema::{activity, methods::messagesservice as rpc, proto as p};
use tinkle_sdk_storage::{DialogCacheFence, DialogFilter, StorageError};
use tokio::{
    sync::{watch, Mutex},
    time::{sleep, Instant},
};

mod sampling;
mod state;
use state::State;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChatActivityAction {
    Typing,
    RecordAudio,
    UploadPhoto,
    UploadDocument,
    RecordVideo,
    UploadVideo,
    RecordRound,
    UploadRound,
    ChooseSticker,
    Cancel,
}

impl ChatActivityAction {
    fn wire(self) -> p::TypingAction {
        use p::TypingAction as A;
        match self {
            Self::Typing => A::Typing,
            Self::RecordAudio => A::RecordAudio,
            Self::UploadPhoto => A::UploadPhoto,
            Self::UploadDocument => A::UploadDocument,
            Self::RecordVideo => A::RecordVideo,
            Self::UploadVideo => A::UploadVideo,
            Self::RecordRound => A::RecordRound,
            Self::UploadRound => A::UploadRound,
            Self::ChooseSticker => A::ChooseSticker,
            Self::Cancel => A::Cancel,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatActivity {
    pub actor_id: i64,
    pub action: ChatActivityAction,
    pub expires_at_seconds: i64,
    pub expires_at_nanos: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatActivitySnapshot {
    pub owner: i64,
    pub target_key: String,
    pub thread_root_id: Option<i64>,
    pub activities: Vec<ChatActivity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatOnlineCountSample {
    pub count: i32,
    pub sampled_at_seconds: i64,
    pub sampled_at_nanos: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatOnlineCountSnapshot {
    pub owner: i64,
    pub target_key: String,
    pub kind: ChatKind,
    pub sample: Option<ChatOnlineCountSample>,
}

#[derive(Default)]
pub(crate) struct LiveActivity {
    pub(crate) reports: super::analytics::Reports,
    pub(crate) boost_status: OnceLock<Arc<super::RoomStatuses>>,
    pub(crate) management_changes: std::sync::atomic::AtomicU64,
    boost_revisions: std::sync::Mutex<HashMap<tinkle_sdk_storage::boosts::Room, u64>>,
    // Never adopt another principal or a new cache on an existing socket.
    binding: OnceLock<(i64, u64, u64)>,
    state: watch::Sender<State>,
}

impl LiveActivity {
    pub(crate) fn bind(&self, owner: i64, epoch: u64, cache: u64) {
        let _ = self.binding.set((owner, epoch, cache));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Access {
    generation: u64,
    kind: ChatKind,
}

struct Scope {
    chat: Arc<Chat>,
    socket: Arc<LiveGeneration>,
    root: Option<i64>,
    access: Access,
}

impl Scope {
    async fn capture(
        chat: &Arc<Chat>,
        root: Option<i64>,
        online: bool,
    ) -> Result<Self, TinkleError> {
        chat.scope.check(&chat.client)?;
        let socket = chat.client.session_generation()?;
        if chat
            .client
            .bound_transfer_generation()
            .is_some_and(|g| !Arc::ptr_eq(g, &socket))
        {
            return Err(closed());
        }
        let (access, _) = chat.activity_access(&socket, root, online).await?;
        Ok(Self {
            chat: chat.clone(),
            socket,
            root,
            access,
        })
    }

    fn current(&self) -> bool {
        self.chat.scope.check(&self.chat.client).is_ok()
            && self.chat.client.session_state.active_on(&self.socket)
            && !self.socket.closed.is_cancelled()
            && self.socket.activity.state.borrow().allows(&self.chat.key)
    }

    async fn check(&self) -> Result<DialogCacheFence, TinkleError> {
        let online = self.access.kind != ChatKind::UnknownRoom;
        let (access, proof) = self
            .chat
            .activity_access(&self.socket, self.root, online)
            .await?;
        if access != self.access {
            return Err(closed());
        }
        Ok(proof)
    }

    async fn retired(&self) {
        let auth = self.chat.client.subscribe_authorization();
        let mut close = self.chat.client.read_scope_closed.subscribe();
        let mut wake = self.socket.activity.state.subscribe();
        loop {
            wake.borrow_and_update();
            if !self.current() {
                return;
            }
            tokio::select! {
                _ = self.socket.closed.cancelled() => return,
                _ = close.changed() => return,
                value = auth.next() => {
                    if !value.is_some_and(|s| s.authorization == SessionAuthorization::Active) {
                        return;
                    }
                },
                _ = wake.changed() => {},
            }
        }
    }
}

impl Chat {
    async fn activity_access(
        &self,
        socket: &Arc<LiveGeneration>,
        root: Option<i64>,
        online: bool,
    ) -> Result<(Access, DialogCacheFence), TinkleError> {
        let (owner, epoch, incarnation) =
            socket.activity.binding.get().copied().ok_or_else(closed)?;
        let db = self.client.sqlite_storage().ok_or_else(closed)?;
        let key = self.key.clone();
        let p = self.scope.principal.clone();
        let target = canonical(&key)?;
        let (_, id) = peer(target).ok_or_else(closed)?;
        let read = move || {
            let proof = db.capture_dialog_scope(&p)?;
            if proof.incarnation() != incarnation {
                return Err(StorageError::CacheScopeChanged);
            }
            if let Some(root) = root {
                db.capture_thread_scope(&p, &key, root)?;
            }
            let kind = if online {
                let page =
                    db.local_dialog_page(&p, "", DialogFilter::Peer("room", id), None, None, 1)?;
                if !page.heads.first().is_some_and(|h| {
                    h.target_key == key
                        && p::Dialog::decode(&*h.proto).is_ok_and(|d| d.target == Some(target))
                }) {
                    return Err(StorageError::CacheScopeChanged);
                }
                let room = db
                    .get_chat(&p, id)?
                    .and_then(|row| p::Chat::decode(&*row.proto).ok())
                    .filter(|c| c.chat_id == id)
                    .ok_or(StorageError::CacheScopeChanged)?;
                match room.chat_type() {
                    p::ChatType::Group => ChatKind::Group,
                    p::ChatType::Channel => ChatKind::Channel,
                    p::ChatType::Broadcast => ChatKind::Broadcast,
                    _ => return Err(StorageError::CacheScopeChanged),
                }
            } else {
                ChatKind::UnknownRoom
            };
            let stream = db.stream_state(&p, &key)?;
            if !stream.valid {
                return Err(StorageError::CacheScopeChanged);
            }
            let access = Access {
                generation: stream.generation,
                kind,
            };
            Ok((db.capture_dialog_scope(&p)? == proof).then_some((access, proof)))
        };
        let result = read_db(move || {
            // A concurrent unrelated chat commit is not a withdrawal.
            for _ in 0..3 {
                if let Some(access) = read()? {
                    return Ok(access);
                }
            }
            Err(StorageError::CacheScopeChanged)
        })
        .await?;
        self.scope.check(&self.client)?;
        if self.scope.owner != owner
            || self.client.transfer_application_fence()? != (epoch, socket.source_revision)
            || !self.client.session_state.active_on(socket)
            || socket.closed.is_cancelled()
            || !socket.activity.state.borrow().allows(&self.key)
        {
            return Err(closed());
        }
        Ok(result)
    }

    pub async fn send_activity(
        self: &Arc<Self>,
        action: ChatActivityAction,
    ) -> Result<bool, TinkleError> {
        self.send_scoped(None, action).await
    }

    async fn send_scoped(
        self: &Arc<Self>,
        root: Option<i64>,
        action: ChatActivityAction,
    ) -> Result<bool, TinkleError> {
        let budget = self.client.call_budget(5000)?;
        let scope = Scope::capture(self, root, false).await?;
        let caller = self.client.for_session_generation(scope.socket.clone());
        let request = p::SetTypingRequest {
            target: Some(canonical(&self.key)?),
            action: action.wire() as i32,
            thread_root_id: root,
        };
        let work = async {
            let result = caller
                .call_raw(
                    rpc::SET_TYPING,
                    request.encode_to_vec(),
                    Client::remaining_timeout_ms(&budget)?,
                )
                .await;
            self.scope.check_identity(&caller)?;
            let bytes = result.map_err(|mut error| {
                if denied(&error) {
                    scope.socket.activity.deny(&self.key);
                }
                if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) =
                    &mut error
                {
                    *message = "chat activity rejected".into();
                }
                error
            })?;
            scope.check().await?;
            Ok(activity::acknowledgement(&bytes)?)
        };
        tokio::select! { biased;
            _ = scope.retired() => Err(closed()),
            result = work => result,
        }
    }

    pub async fn observe_activity(
        self: &Arc<Self>,
    ) -> Result<ChatActivitySubscription, TinkleError> {
        self.observe_scoped(None).await
    }

    async fn observe_scoped(
        self: &Arc<Self>,
        root: Option<i64>,
    ) -> Result<ChatActivitySubscription, TinkleError> {
        Ok(ChatActivitySubscription(Observer::new(
            Scope::capture(self, root, false).await?,
        )?))
    }

    pub async fn observe_online_count(
        self: &Arc<Self>,
    ) -> Result<ChatOnlineCountSubscription, TinkleError> {
        if !matches!(canonical(&self.key)?.kind, Some(p::target::Kind::ChatId(_))) {
            return Err(TinkleError::Configuration("room required".into()));
        }
        Ok(ChatOnlineCountSubscription(Observer::new(
            Scope::capture(self, None, true).await?,
        )?))
    }
}

fn denied(error: &TinkleError) -> bool {
    matches!(
        error.code(),
        ErrorCode::NotFound | ErrorCode::PermissionDenied | ErrorCode::Unauthenticated
    )
}

impl MessageThread {
    pub async fn send_activity(&self, action: ChatActivityAction) -> Result<bool, TinkleError> {
        self.chat.send_scoped(Some(self.root_id), action).await
    }

    pub async fn observe_activity(&self) -> Result<ChatActivitySubscription, TinkleError> {
        self.chat.observe_scoped(Some(self.root_id)).await
    }
}

struct Observer<T> {
    scope: Scope,
    // Retain cache hints across the gap between returning and repolling.
    pulling: Mutex<watch::Receiver<()>>,
    delivered: std::sync::Mutex<Option<(T, DialogCacheFence)>>,
    stop: CancelToken,
}

impl<T: Clone + Eq> Observer<T> {
    fn new(scope: Scope) -> Result<Self, TinkleError> {
        let cache = scope.chat.client.sqlite_storage().ok_or_else(closed)?;
        Ok(Self {
            scope,
            pulling: Mutex::new(cache.chat_wakes()),
            delivered: Default::default(),
            stop: CancelToken::new(),
        })
    }

    fn is_current(&self, snapshot: &T, project: fn(&State, &Scope) -> (T, Duration)) -> bool {
        let scope = &self.scope;
        if self.stop.is_cancelled() || !scope.current() {
            return false;
        }
        // Never wait on a pending pull or a cache writer. Compare the original
        // disclosure proof, not a newly captured permission for a held callback.
        let Some(db) = scope.chat.client.sqlite_storage() else {
            return false;
        };
        let Ok(Some(current)) = db.try_capture_live_message_scope(&scope.chat.scope.principal)
        else {
            return false;
        };
        let Ok(last) = self.delivered.try_lock() else {
            return false;
        };
        let Some((value, proof)) = last.as_ref() else {
            return false;
        };
        // Only compare the cache identity and revisions, not the socket's body admission.
        if value != snapshot || current.for_message_repair() != *proof || !scope.current() {
            return false;
        }
        let state = scope.socket.activity.state.borrow();
        state.allows(&scope.chat.key)
            && project(&state, scope).0 == *snapshot
            && !self.stop.is_cancelled()
            && !scope.socket.closed.is_cancelled()
    }

    async fn next(
        &self,
        project: fn(&State, &Scope) -> (T, Duration),
    ) -> Result<Option<T>, TinkleError> {
        let scope = &self.scope;
        let mut cache = self
            .pulling
            .try_lock()
            .map_err(|_| TinkleError::Subscription("activity pull already pending".into()))?;
        let pull = async {
            let mut wake = scope.socket.activity.state.subscribe();
            // A caller can already be waiting for the next value while the last
            // callback is being delivered. Don't race that check with an identical read.
            let (initial, remaining) = project(&wake.borrow_and_update(), scope);
            let unchanged = self
                .delivered
                .lock()
                .map_err(|_| closed())?
                .as_ref()
                .is_some_and(|(last, _)| *last == initial);
            if unchanged && !cache.has_changed().unwrap_or(true) {
                tokio::select! {
                    _ = wake.changed() => {},
                    _ = cache.changed() => {},
                    _ = sleep(remaining.min(Duration::from_millis(500))) => {},
                }
            }
            loop {
                cache.borrow_and_update();
                let proof = scope.check().await?.for_message_repair();
                let (value, remaining) = project(&wake.borrow_and_update(), scope);
                if self.stop.is_cancelled() || !scope.current() {
                    return Ok(None);
                }
                if wake.has_changed().unwrap_or(true) || cache.has_changed().unwrap_or(true) {
                    continue;
                }
                {
                    let mut last = self.delivered.lock().map_err(|_| closed())?;
                    // A commit can invalidate a queued callback without changing its
                    // contents. Only a fully rechecked pull can replace its proof.
                    if last
                        .as_ref()
                        .is_none_or(|(v, p)| *v != value || *p != proof)
                    {
                        *last = Some((value.clone(), proof));
                        return Ok(Some(value));
                    }
                }
                tokio::select! {
                    _ = wake.changed() => {},
                    _ = cache.changed() => {},
                    _ = sleep(remaining.min(Duration::from_millis(500))) => {},
                }
            }
        };
        let result = tokio::select! { biased;
            _ = self.stop.cancelled() => Ok(None),
            _ = scope.retired() => Ok(None),
            result = pull => result,
        };
        match result {
            Err(TinkleError::Sync(_) | TinkleError::SignedOut) | Ok(None) => {
                self.stop.cancel();
                Ok(None)
            }
            other => other,
        }
    }
}

pub struct ChatActivitySubscription(Observer<ChatActivitySnapshot>);
pub struct ChatOnlineCountSubscription(Observer<ChatOnlineCountSnapshot>);

impl ChatActivitySubscription {
    /// Recheck a previously pulled snapshot immediately before delivery.
    pub fn is_current(&self, snapshot: &ChatActivitySnapshot) -> bool {
        self.0.is_current(snapshot, State::activities)
    }

    /// A complete replacement. None is terminal; discard the last snapshot.
    pub async fn next(&self) -> Result<Option<ChatActivitySnapshot>, TinkleError> {
        self.0.next(State::activities).await
    }

    pub fn stop(&self) {
        self.0.stop.cancel();
    }
}

impl ChatOnlineCountSubscription {
    /// Recheck a previously pulled snapshot immediately before delivery.
    pub fn is_current(&self, snapshot: &ChatOnlineCountSnapshot) -> bool {
        self.0.is_current(snapshot, State::online)
    }

    /// A missing sample is unknown. None instead ends this connection's observer.
    pub async fn next(&self) -> Result<Option<ChatOnlineCountSnapshot>, TinkleError> {
        self.0.next(State::online).await
    }

    pub fn stop(&self) {
        self.0.stop.cancel();
    }
}
