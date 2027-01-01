//! UniFFI client object: the entry point for foreign hosts.
//!
//! [`TinkleClient`] wraps [`tinkle_sdk::Client`]. All method params are
//! owned (`String`/`Vec`/records); no `&str`, no Syntra/prost types, and
//! no cancellation tokens cross the boundary. Dropping the foreign
//! future cancels the in-flight Rust future. Logout waiters detach from retained
//! cleanup; dropping one never cancels the independently owned cleanup task.
//!
//! Constructors consume a one-use Bootstrap TrustSourceFfi. Returning is installed
//! by explicit enrollment activation or validated ACTIVE secure-store restoration,
//! never by constructing a Returning TrustSourceFfi or automatic fallback.
//!
//! Lifecycle (supervised, demand-driven):
//! `new` → `connect` (or `start` for supervised) → `subscribe` →
//! `next_event` → `suspend`/`resume`/`reconnect` → `shutdown`/`stop`.
//! `start` establishes the session and owns automatic reconciliation from
//! there on. Reconciliation is per-target: notification hints and
//! reconnects drive `ListMessageChanges` journal pages per conversation,
//! `accept_seq` dedupes, and `GetMessages` hydrates bodies. There are no
//! replay cursors to acknowledge and no checkpoints to advance by hand:
//! progress is queryable via `target_cursor`/`target_status`/
//! `tracked_targets`, and `reconcile_now` triggers a reconciliation pass
//! on demand.

use prost::Message as _;
use std::sync::Arc;

use crate::{ClientConfigFfi, FfiCursorStore, FfiError};

/// One conversation interest for [`TinkleClient::subscribe`] /
/// [`TinkleClient::start`].
///
/// A record (not a tuple) because UniFFI has no tuple type.
/// `target_kind` is `"user"` for direct messages, `"room"`/`"chat"` for
/// group conversations; `target_id` must be positive.
#[derive(Debug, Clone, uniffi::Record)]
pub struct TargetSub {
    pub target_kind: String,
    pub target_id: i64,
}

/// Subscribe confirmation: the canonical keys of the tracked
/// conversations (`target:user:<id>` / `target:room:<id>`).
#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiSubscribeResponse {
    pub targets: Vec<String>,
}

/// Per-target reconciliation status (see `tinkle_sdk::ReconcileStatus`).
///
/// `None` from [`TinkleClient::target_status`] means untracked (never
/// subscribed or since removed); any returned variant is the live
/// per-target state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiReconcileStatus {
    Idle,
    Reconciling,
    Failed,
}

/// Coverage of the current ACTIVE account scan, independent of network reachability.
#[derive(Debug, Clone, Copy, uniffi::Enum)]
pub enum FfiCloudSyncStatus {
    Unknown,
    Scanning,
    CatchingUp,
    Failed,
    CaughtUp,
}

impl From<tinkle_sdk::CloudSyncStatus> for FfiCloudSyncStatus {
    fn from(status: tinkle_sdk::CloudSyncStatus) -> Self {
        use tinkle_sdk::CloudSyncStatus as S;
        match status {
            S::Unknown => Self::Unknown,
            S::Scanning => Self::Scanning,
            S::CatchingUp => Self::CatchingUp,
            S::Failed => Self::Failed,
            S::CaughtUp => Self::CaughtUp,
        }
    }
}

#[derive(uniffi::Object)]
pub struct SyncStatusSubscription {
    inner: tinkle_sdk::SyncStatusSubscription,
}

#[uniffi::export(async_runtime = "tokio")]
impl SyncStatusSubscription {
    pub async fn next(&self) -> Result<Option<FfiCloudSyncStatus>, FfiError> {
        Ok(self.inner.next().await?.map(Into::into))
    }

    pub fn stop(&self) {
        self.inner.stop();
    }
}

#[derive(Debug, Clone, Copy, uniffi::Enum)]
pub enum DirectMessageStart {
    NewConsumer,
    Resume,
}

#[derive(Debug, Clone, Copy, uniffi::Enum)]
pub enum FfiDirectMessageRecoveryState {
    Unavailable,
    Connecting,
    CatchingUp,
    Ready,
    Gap,
    Failed,
}

#[derive(Debug, Clone, Copy, uniffi::Record)]
pub struct FfiDirectMessageRecoveryStatus {
    pub state: FfiDirectMessageRecoveryState,
    // Local decision identifier, present only for a gap.
    pub gap_id: Option<i64>,
}

impl From<tinkle_sdk::DirectMessageRecoveryStatus> for FfiDirectMessageRecoveryStatus {
    fn from(status: tinkle_sdk::DirectMessageRecoveryStatus) -> Self {
        use tinkle_sdk::DirectMessageRecoveryState as S;
        use FfiDirectMessageRecoveryState as State;
        Self {
            state: match status.state {
                S::Unavailable => State::Unavailable,
                S::Connecting => State::Connecting,
                S::CatchingUp => State::CatchingUp,
                S::Ready => State::Ready,
                S::Gap => State::Gap,
                S::Failed => State::Failed,
            },
            gap_id: status.gap_id,
        }
    }
}

#[derive(uniffi::Object)]
pub struct DirectMessageRecoverySubscription {
    inner: tinkle_sdk::DirectMessageRecoverySubscription,
}

#[uniffi::export(async_runtime = "tokio")]
impl DirectMessageRecoverySubscription {
    pub async fn next(&self) -> Result<Option<FfiDirectMessageRecoveryStatus>, FfiError> {
        Ok(self.inner.next().await?.map(Into::into))
    }

    pub fn stop(&self) {
        self.inner.stop();
    }
}

impl From<tinkle_sdk::ReconcileStatus> for FfiReconcileStatus {
    fn from(s: tinkle_sdk::ReconcileStatus) -> Self {
        match s {
            tinkle_sdk::ReconcileStatus::Idle => Self::Idle,
            tinkle_sdk::ReconcileStatus::Reconciling => Self::Reconciling,
            tinkle_sdk::ReconcileStatus::Failed => Self::Failed,
        }
    }
}

/// Cache/network policy for [`TinkleClient::load_history`] and
/// [`TinkleClient::load_dialogs`].
///
/// History and dialogs live outside the reconciliation journal: neither
/// policy advances or resets any accept-seq position. `HydrateCache`
/// additionally upserts the authoritative snapshot into the shared
/// SQLite cache (users/chats, plus authoritative dialogs); `NetworkOnly`
/// returns the snapshot without touching the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiLoadPolicy {
    NetworkOnly,
    HydrateCache,
}

/// History page request (mirrors `GetHistoryRequest` without proto types).
#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiHistoryRequest {
    /// `"user"` for direct messages, `"room"`/`"chat"` for groups.
    pub target_kind: String,
    pub target_id: i64,
    pub limit: i32,
    pub offset_id: Option<i64>,
    pub add_offset: i32,
    pub max_id: Option<i64>,
    pub min_id: Option<i64>,
    pub offset_date: Option<i32>,
}

/// Dialog list request (mirrors `GetDialogsRequest` without proto types).
///
/// `offset_peer_id` keeps the numeric peer vocabulary: it is a raw target
/// id used together with `offset_date` for stable cursor pagination, not a
/// `Target` kind/id pair.
#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiDialogsRequest {
    pub limit: Option<i32>,
    pub offset_date: Option<i32>,
    pub offset_peer_id: Option<i64>,
    pub cursor: Option<String>,
    pub space_id: Option<i64>,
}

/// App-visible sync events.
///
/// Journal payloads cross as protobuf bytes where noted; hosts decode with
/// their own generated bindings. Reconciliation progress is queryable via
/// `target_cursor`/`target_status` instead of inferring it from events.
#[derive(Debug, Clone, uniffi::Enum)]
pub enum FfiSyncEvent {
    /// Source-fenced send status hint; query before resolving a pending send.
    #[cfg(tinkle_async_actions)]
    SendStatusChanged { payload: Vec<u8> },
    /// Exact owner-scoped photo hint, never a receipt.
    #[cfg(tinkle_async_actions)]
    ChatPhotoUpdateChanged { payload: Vec<u8> },
    #[cfg(tinkle_async_actions)]
    ChannelPhotoUpdateChanged { payload: Vec<u8> },
    #[cfg(tinkle_async_actions)]
    ProfilePhotoUpdateChanged { payload: Vec<u8> },
    #[cfg(tinkle_async_actions)]
    AssetChangeChanged { payload: Vec<u8> },
    #[cfg(tinkle_async_actions)]
    ProfilePhotoRepresentationChanged { payload: Vec<u8> },
    #[cfg(tinkle_async_actions)]
    ChatPhotoRepresentationChanged { payload: Vec<u8> },
    #[cfg(tinkle_async_actions)]
    StickerAssetRepresentationChanged { payload: Vec<u8> },
    /// One conversation reconciled forward: `applied_accept_seq` is the new
    /// per-target accept position. Refresh the conversation from the cache
    /// (or hydrate via `get_messages`).
    ConversationChanged {
        target_key: String,
        applied_accept_seq: i64,
    },
    /// Fresh bodies arrived for these message ids in one conversation
    /// (send reconciliation / hydration). Fetch via `get_messages` or read
    /// the cache.
    MessagesChanged {
        target_key: String,
        message_ids: Vec<i64>,
    },
    /// The conversation is gone (deleted/revoked scope). Drop cached rows.
    ConversationRemoved { target_key: String },
    /// Reconciliation for one conversation failed and is parked in `Failed`
    /// status; `error` is diagnostic. Retry via `reconcile_now`.
    ReconcileFailed { target_key: String, error: String },
    CheckpointFailed {
        target_key: String,
        accept_seq: i64,
        error: String,
    },
    /// Validated ephemeral `tinkle.v1.MessageChanged` protobuf, including original effect expiry.
    /// Recheck that deadline at delivery. Never hydrate, persist or replay from this event.
    ReactionEffect { payload: Vec<u8> },
}

impl From<tinkle_sdk::SyncEvent> for FfiSyncEvent {
    fn from(e: tinkle_sdk::SyncEvent) -> Self {
        match e {
            // Reserved non-target namespace. No message ids, journal position or call data.
            tinkle_sdk::SyncEvent::CallsChanged => Self::MessagesChanged {
                target_key: "calls:v1".into(),
                message_ids: vec![],
            },
            #[cfg(tinkle_async_actions)]
            tinkle_sdk::SyncEvent::SendStatusChanged(v) => Self::SendStatusChanged {
                payload: v.notification.encode_to_vec(),
            },
            #[cfg(tinkle_async_actions)]
            tinkle_sdk::SyncEvent::ChatPhotoUpdateChanged(v) => Self::ChatPhotoUpdateChanged {
                payload: v.notification.encode_to_vec(),
            },
            #[cfg(tinkle_async_actions)]
            tinkle_sdk::SyncEvent::ChannelPhotoUpdateChanged(v) => {
                Self::ChannelPhotoUpdateChanged {
                    payload: v.notification.encode_to_vec(),
                }
            }
            #[cfg(tinkle_async_actions)]
            tinkle_sdk::SyncEvent::ProfilePhotoUpdateChanged(v) => {
                Self::ProfilePhotoUpdateChanged {
                    payload: v.notification.encode_to_vec(),
                }
            }
            #[cfg(tinkle_async_actions)]
            tinkle_sdk::SyncEvent::AssetChangeChanged(v) => Self::AssetChangeChanged {
                payload: v.notification.encode_to_vec(),
            },
            #[cfg(tinkle_async_actions)]
            tinkle_sdk::SyncEvent::ProfilePhotoRepresentationChanged(v) => {
                Self::ProfilePhotoRepresentationChanged {
                    payload: v.notification.encode_to_vec(),
                }
            }
            #[cfg(tinkle_async_actions)]
            tinkle_sdk::SyncEvent::ChatPhotoRepresentationChanged(v) => {
                Self::ChatPhotoRepresentationChanged {
                    payload: v.notification.encode_to_vec(),
                }
            }
            #[cfg(tinkle_async_actions)]
            tinkle_sdk::SyncEvent::StickerAssetRepresentationChanged(v) => {
                Self::StickerAssetRepresentationChanged {
                    payload: v.notification.encode_to_vec(),
                }
            }
            tinkle_sdk::SyncEvent::ReactionEffect(effect) => Self::ReactionEffect {
                payload: effect.notification.encode_to_vec(),
            },
            tinkle_sdk::SyncEvent::ConversationChanged {
                target_key,
                applied_accept_seq,
            } => Self::ConversationChanged {
                target_key,
                applied_accept_seq,
            },
            tinkle_sdk::SyncEvent::MessagesChanged {
                target_key,
                message_ids,
            } => Self::MessagesChanged {
                target_key,
                message_ids,
            },
            tinkle_sdk::SyncEvent::ConversationRemoved { target_key } => {
                Self::ConversationRemoved { target_key }
            }
            tinkle_sdk::SyncEvent::ReconcileFailed { target_key, .. } => Self::ReconcileFailed {
                target_key,
                error: "reconciliation failed".into(),
            },
            tinkle_sdk::SyncEvent::CheckpointFailed {
                target_key,
                accept_seq,
                ..
            } => Self::CheckpointFailed {
                target_key,
                accept_seq,
                error: "checkpoint failed".into(),
            },
        }
    }
}

#[test]
fn sync_failures_keep_identity_without_forwarding_diagnostics() {
    let key = "target:room:7";
    let failure = tinkle_sdk::SyncEvent::ReconcileFailed {
        target_key: key.into(),
        error: "private server diagnostic".into(),
    };
    assert!(matches!(FfiSyncEvent::from(failure),
        FfiSyncEvent::ReconcileFailed { target_key, error }
        if target_key == key && error == "reconciliation failed"));
    let failure = tinkle_sdk::SyncEvent::CheckpointFailed {
        target_key: key.into(),
        accept_seq: 27,
        error: "/private/cache/path".into(),
    };
    assert!(matches!(FfiSyncEvent::from(failure),
        FfiSyncEvent::CheckpointFailed { target_key, accept_seq: 27, error }
        if target_key == key && error == "checkpoint failed"));
}

#[test]
fn call_invalidation_matches_mobile_event_encoding() {
    let mut bytes = Vec::new();
    <FfiSyncEvent as uniffi::Lower<crate::UniFfiTag>>::write(
        tinkle_sdk::SyncEvent::CallsChanged.into(),
        &mut bytes,
    );
    assert_eq!(bytes, b"\0\0\0\x0a\0\0\0\x08calls:v1\0\0\0\0");
}

/// UniFFI client object.
#[derive(uniffi::Object)]
pub struct TinkleClient {
    inner: tinkle_sdk::Client,
    pub(crate) billing: crate::billing::Registration,
}

impl TinkleClient {
    /// Borrow the same core coordinator used by every exported service adapter.
    pub(crate) fn core_client(&self) -> &tinkle_sdk::Client {
        &self.inner
    }
}

#[cfg(test)]
fn test_config() -> tinkle_sdk::ClientConfig {
    let info = tinkle_sdk::ClientInfo::new(
        "test".into(),
        "test".into(),
        "1".into(),
        "1".into(),
        "1".into(),
        Default::default(),
    )
    .unwrap();
    tinkle_sdk::ClientConfig::new("127.0.0.1", info)
}

#[cfg(test)]
fn test_trust() -> tinkle_sdk::ServerTrust {
    tinkle_sdk::ServerTrust {
        server_public_key: [7; 32],
        server_key_id: 1,
        scope: "test".into(),
    }
}

#[cfg(test)]
pub(crate) fn disconnected_test_client() -> TinkleClient {
    TinkleClient {
        billing: Default::default(),
        inner: tinkle_sdk::Client::new(
            test_config(),
            tinkle_sdk::TrustSource::Bootstrap(test_trust()),
            tinkle_sdk::InMemoryCursorStore::new(),
        ),
    }
}

#[cfg(all(test, tinkle_room_queries))]
#[tokio::test]
async fn room_query_adapters_reject_bad_bytes_and_validate_before_transport() {
    use tinkle_sdk_schema::proto as p;

    let client = disconnected_test_client();
    for bytes in [vec![], vec![0xff], vec![0; 262145]] {
        assert!(matches!(
            client.messages_get_room_members(bytes.clone()).await,
            Err(FfiError::Codec(_))
        ));
        assert!(matches!(
            client.messages_get_room_online_count(bytes).await,
            Err(FfiError::Codec(_))
        ));
    }
    let target = Some(p::RoomQueryTarget {
        room: Some(p::room_query_target::Room::ChannelId(i64::MAX)),
    });
    let request = p::GetRoomOnlineCountRequest { target }.encode_to_vec();
    assert!(matches!(
        client.messages_get_room_online_count(request).await,
        Err(FfiError::NotConnected)
    ));
}

/// Validate native route and metadata inputs through the shared FFI configuration adapter.
fn build_config(config: ClientConfigFfi) -> Result<tinkle_sdk::ClientConfig, FfiError> {
    crate::config::validated_core_config(config)
}

fn build_targets(
    targets: Vec<TargetSub>,
) -> Result<Vec<tinkle_sdk_schema::proto::Target>, FfiError> {
    targets
        .into_iter()
        .map(|t| {
            tinkle_sdk_schema::sync::target_from_parts(&t.target_kind, t.target_id)
                .map_err(|e| FfiError::Codec(e.to_string()))
        })
        .collect()
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Create a client with explicit Bootstrap channel trust;
    /// `store` is the foreign (or in-memory) durable cursor store.
    ///
    /// Consumes a one-use Bootstrap trust source. Returning requires enrollment
    /// activation or validated ACTIVE secure-store restoration.
    /// Invalid configuration fails fast.
    #[uniffi::constructor]
    pub fn new(
        config: ClientConfigFfi,
        trust_source: Arc<crate::TrustSourceFfi>,
        store: Arc<dyn FfiCursorStore>,
    ) -> Result<Arc<Self>, FfiError> {
        crate::runtime::init();
        let inner = tinkle_sdk::Client::new(
            build_config(config)?,
            trust_source.take()?,
            Arc::new(crate::store::FfiStoreAdapter(store)),
        );
        Ok(Arc::new(Self {
            inner,
            billing: Default::default(),
        }))
    }

    /// Create a client sharing one native SQLite file. Rust reconciles
    /// journals and commits cache + accept positions atomically, then emits
    /// `ConversationChanged`/`MessagesChanged` for consumers of the shared cache.
    ///
    /// Consumes a one-use Bootstrap trust source like [`Self::new`]. Returning
    /// requires activation or validated ACTIVE secure-store restoration.
    #[uniffi::constructor]
    pub fn new_sqlite(
        config: ClientConfigFfi,
        trust_source: Arc<crate::TrustSourceFfi>,
        storage: Arc<crate::sqlite::SqliteStorage>,
    ) -> Result<Arc<Self>, FfiError> {
        crate::runtime::init();
        let inner = tinkle_sdk::Client::new_sqlite(
            build_config(config)?,
            trust_source.take()?,
            storage.native_handle(),
        );
        Ok(Arc::new(Self {
            inner,
            billing: Default::default(),
        }))
    }

    /// Foreground connect: encrypted TCP + Syntra handshake to ACTIVE.
    pub async fn connect(&self) -> Result<(), FfiError> {
        self.inner.connect().await.map_err(FfiError::from)
    }

    /// Consume a one-use Bootstrap source and retire the current channel.
    /// This explicitly selects Bootstrap; Returning credentials require enrollment
    /// activation or validated ACTIVE secure-store restoration. A rejected
    /// Returning proof never triggers automatic downgrade to Bootstrap.
    ///
    /// The pin, server key ID, and scope must match the current source; a change
    /// is rejected. Use a new Client with a separate cache/cursor namespace for
    /// a different deployment.
    ///
    /// Successful raw Bootstrap replacement clears the application principal,
    /// tracked targets and in-memory pending catch-up. Durable resume
    /// jobs are not removed and may hydrate when the same principal is set again.
    /// Callers must establish the appropriate identity and register interests
    /// again before subscriptions can sync.
    pub async fn replace_trust_source(
        &self,
        source: Arc<crate::TrustSourceFfi>,
    ) -> Result<(), FfiError> {
        self.inner
            .replace_trust_source(source.take()?)
            .await
            .map_err(FfiError::from)
    }

    /// Supervised lifecycle: connect (if needed), subscribe, and start the
    /// reconciliation supervisor, which owns automatic re-reconciliation
    /// and reconnection from here on. The host only consumes `next_event()`;
    /// hints, dead transports, and per-target failures are handled inside
    /// the SDK and reported as events + target status.
    ///
    /// Idempotent: concurrent callers share the single supervisor and get
    /// the initial establishment result. Call `stop()` (or `shutdown()`)
    /// to shut down; `connect`/`subscribe`/`reconnect` remain as
    /// low-level primitives for manual control.
    pub async fn start(&self, targets: Vec<TargetSub>) -> Result<FfiSubscribeResponse, FfiError> {
        let core_targets = build_targets(targets)?;
        self.inner
            .start(core_targets)
            .await
            .map_err(FfiError::from)?;
        Ok(FfiSubscribeResponse {
            targets: self.inner.tracked_targets().await,
        })
    }

    /// Join the existing supervisor and opt into ACTIVE-account discovery and catch-up.
    pub async fn start_foreground_sync(&self) -> Result<(), FfiError> {
        self.inner
            .start_foreground_sync()
            .await
            .map_err(FfiError::from)
    }

    /// Read current account coverage without starting work or advancing any checkpoint.
    pub async fn cloud_sync_status(&self) -> FfiCloudSyncStatus {
        self.inner.cloud_sync_status().await.into()
    }

    /// Accept scan demand on the admitted client, without awaiting completion.
    pub async fn request_sync(&self, owner: i64) -> Result<(), FfiError> {
        Ok(self.inner.request_sync(owner).await?)
    }

    pub async fn subscribe_sync_status(
        &self,
        owner: i64,
    ) -> Result<Arc<SyncStatusSubscription>, FfiError> {
        Ok(Arc::new(SyncStatusSubscription {
            inner: self.inner.subscribe_sync_status(owner).await?,
        }))
    }

    /// Native opt-in after foreground sync. Use NewConsumer only with positive
    /// evidence that this enrollment has never consumed the stream.
    pub async fn start_direct_message_recovery(
        &self,
        owner: i64,
        start: DirectMessageStart,
    ) -> Result<(), FfiError> {
        let start = match start {
            DirectMessageStart::NewConsumer => tinkle_sdk::DirectMessageStart::NewConsumer,
            DirectMessageStart::Resume => tinkle_sdk::DirectMessageStart::Resume,
        };
        self.inner
            .start_direct_message_recovery(owner, start)
            .await
            .map_err(FfiError::from)
    }

    /// Observe incoming direct message recovery without starting it.
    pub async fn subscribe_direct_message_recovery(
        &self,
        owner: i64,
    ) -> Result<Arc<DirectMessageRecoverySubscription>, FfiError> {
        Ok(Arc::new(DirectMessageRecoverySubscription {
            inner: self.inner.subscribe_direct_message_recovery(owner).await?,
        }))
    }

    /// Success records the displayed gap decision, not recovery completion.
    pub async fn accept_direct_message_gap(&self, owner: i64, gap_id: i64) -> Result<(), FfiError> {
        Ok(self.inner.accept_direct_message_gap(owner, gap_id).await?)
    }

    /// Minimal write path end-to-end: send a text message to a conversation.
    /// Returns the server-assigned message id.
    ///
    /// `target_id` must be positive; `target_kind` is `"user"` for direct
    /// messages, `"room"`/`"chat"` for groups. `idempotency_key` must be nonzero
    /// (a signed 64-bit application key for idempotent retry).
    /// The server response must carry a message with a positive id;
    /// a missing or non-positive id is a codec error, never zero.
    pub async fn send_message(
        &self,
        target_kind: String,
        target_id: i64,
        text: String,
        idempotency_key: i64,
    ) -> Result<u64, FfiError> {
        use tinkle_sdk_schema::proto::SendMessageRequest;

        let target = tinkle_sdk_schema::sync::target_from_parts(&target_kind, target_id)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        if idempotency_key == 0 {
            return Err(FfiError::Codec(
                "idempotency_key must be nonzero".to_string(),
            ));
        }
        let req = SendMessageRequest {
            target: Some(target),
            message: text,
            idempotency_key,
            reply_to: None,
            silent: None,
            forwarding_restricted: None,
            clear_draft: None,
            clear_draft_dialog_id: None,
            clear_draft_revision: None,
            entities: Vec::new(),
            schedule_date: None,
        };
        let resp = self
            .inner
            .messages()
            .send_message(req)
            .await
            .map_err(FfiError::from)?;
        let id = resp
            .message
            .map(|m| m.message_id)
            .ok_or_else(|| FfiError::Codec("server omitted message in response".to_string()))?;
        if id <= 0 {
            return Err(FfiError::Codec(format!(
                "server returned bad message_id {id}"
            )));
        }
        u64::try_from(id)
            .map_err(|_| FfiError::Codec(format!("server returned bad message_id {id}")))
    }

    /// Subscribe with durable per-target reconciliation. Returns the
    /// confirmation (tracked conversation keys, not reconciliation
    /// completion: journals reconcile in the background and report via
    /// `next_event` + target status).
    pub async fn subscribe(
        &self,
        targets: Vec<TargetSub>,
    ) -> Result<FfiSubscribeResponse, FfiError> {
        let core_targets = build_targets(targets)?;
        self.inner
            .subscribe(core_targets)
            .await
            .map_err(FfiError::from)?;
        Ok(FfiSubscribeResponse {
            targets: self.inner.tracked_targets().await,
        })
    }

    /// Next sync app event. `None` when the client is closed.
    ///
    /// Reconciliation contract: `ConversationChanged`/`MessagesChanged`
    /// tell the host what to refresh (cache reads or `get_messages`
    /// hydration); `ReconcileFailed`/`CheckpointFailed` are per-target and
    /// recoverable via `reconcile_now` (target status stays `Failed` until
    /// then). There is nothing to acknowledge: positions advance inside the
    /// SDK as journals reconcile.
    pub async fn next_event(&self) -> Option<FfiSyncEvent> {
        self.inner.next_event().await.map(FfiSyncEvent::from)
    }

    /// Fetch message history. History lives outside the reconciliation
    /// journal: the fetch never advances or resets any accept position.
    /// Message bodies ARE cached: `HydrateCache` upserts authoritative
    /// users/chats into the shared SQLite cache and projects message
    /// bodies into message rows committed at the current journal cursor
    /// (the cursor itself is unchanged — history heals the cache without
    /// moving the journal).
    ///
    /// Returns the encoded `GetHistoryResponse` protobuf bytes; hosts
    /// decode with their own generated bindings. `NetworkOnly` returns
    /// bodies without touching the cache.
    pub async fn load_history(
        &self,
        request: FfiHistoryRequest,
        policy: FfiLoadPolicy,
    ) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = build_history_request(request)?;
        let resp = match policy {
            FfiLoadPolicy::NetworkOnly => self
                .inner
                .messages()
                .get_history(req)
                .await
                .map_err(FfiError::from)?,
            FfiLoadPolicy::HydrateCache => {
                self.inner.load_history(req).await.map_err(FfiError::from)?
            }
        };
        Ok(resp.encode_to_vec())
    }

    /// Fetch dialogs. Like [`Self::load_history`], the fetch never touches
    /// accept positions.
    ///
    /// Returns the encoded `GetDialogsResponse` protobuf bytes.
    /// `HydrateCache` also upserts authoritative users/chats plus
    /// authoritative dialog rows.
    pub async fn load_dialogs(
        &self,
        request: FfiDialogsRequest,
        policy: FfiLoadPolicy,
    ) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = build_dialogs_request(request)?;
        let resp = match policy {
            FfiLoadPolicy::NetworkOnly => self
                .inner
                .load_dialogs_network_only(req)
                .await
                .map_err(FfiError::from)?,
            FfiLoadPolicy::HydrateCache => {
                self.inner.load_dialogs(req).await.map_err(FfiError::from)?
            }
        };
        Ok(resp.encode_to_vec())
    }

    /// Fetch specific messages in one conversation (`GetMessages`).
    ///
    /// `target_kind` is `"user"`/`"room"`/`"chat"`; `message_ids` must be
    /// non-empty positive ids in the same conversation. Large batches are
    /// chunked to the protocol bound (`MAX_MESSAGE_IDS_PER_REQUEST`) and
    /// merged; messages the server cannot disclose are omitted, never
    /// errors. Bodies share the message's stable `accept_seq` token: when
    /// two copies disagree, keep the fresher by later `edit_date`.
    ///
    /// Returns the encoded `GetMessagesResponse` protobuf bytes; hosts
    /// decode with their own generated bindings.
    pub async fn get_messages(
        &self,
        target_kind: String,
        target_id: i64,
        message_ids: Vec<i64>,
    ) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;

        let target = tinkle_sdk_schema::sync::target_from_parts(&target_kind, target_id)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        if message_ids.is_empty() {
            return Err(FfiError::Codec("message_ids must not be empty".to_string()));
        }
        Ok(self
            .inner
            .get_messages(target, message_ids)
            .await?
            .encode_to_vec())
    }

    /// List retained conversation mutations strictly after one accept
    /// position (`ListMessageChanges`).
    ///
    /// `after_accept_seq` is the exclusive lower bound (zero requests
    /// everything retained); `limit` bounds one page (`0` selects the
    /// deployment default, `1..=500` otherwise). Changes ascend strictly by
    /// `accept_seq`; edited changes carry the current body while
    /// deleted/revoked changes carry identity and kind only.
    /// `more_available` reports continuation: `Some(true)` means request the
    /// next page from `last_accept_seq`; `Some(false)` confirms caught up;
    /// absent is unknown, never caught up.
    ///
    /// Returns the encoded `ListMessageChangesResponse` protobuf bytes; hosts
    /// decode with their own generated bindings.
    pub async fn list_message_changes(
        &self,
        target_kind: String,
        target_id: i64,
        after_accept_seq: i64,
        limit: i32,
    ) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;

        let target = tinkle_sdk_schema::sync::target_from_parts(&target_kind, target_id)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        if after_accept_seq < 0 {
            return Err(FfiError::Codec(
                "after_accept_seq must be non-negative".to_string(),
            ));
        }
        if !(0..=tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT).contains(&limit) {
            return Err(FfiError::Codec("limit must be 0..=500".to_string()));
        }
        let resp = self
            .inner
            .list_message_changes(target, after_accept_seq, limit)
            .await
            .map_err(FfiError::from)?;
        Ok(resp.encode_to_vec())
    }

    /// Files upload session: `BeginUpload` (Syntra primary, gRPC fallback).
    ///
    /// `request`/`response` are the encoded `BeginUploadRequest`/
    /// `BeginUploadResponse` protobuf bytes; hosts decode with their own
    /// generated bindings. Local validation failures surface as
    /// [`FfiError::Codec`].
    pub async fn files_begin_upload(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = tinkle_sdk_schema::proto::BeginUploadRequest::decode(&*request)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        let resp = self.inner.begin_upload(req).await.map_err(FfiError::from)?;
        Ok(resp.encode_to_vec())
    }

    /// Files upload: `UploadPart` (Syntra primary, gRPC fallback).
    ///
    /// Encoded `UploadPartRequest`/`UploadPartResponse` protobuf bytes.
    pub async fn files_upload_part(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = tinkle_sdk_schema::proto::UploadPartRequest::decode(&*request)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        let resp = self.inner.upload_part(req).await.map_err(FfiError::from)?;
        Ok(resp.encode_to_vec())
    }

    /// Files upload: `GetUploadStatus` (Syntra primary, gRPC fallback).
    ///
    /// Encoded `GetUploadStatusRequest`/`GetUploadStatusResponse` bytes.
    pub async fn files_get_upload_status(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = tinkle_sdk_schema::proto::GetUploadStatusRequest::decode(&*request)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        let resp = self
            .inner
            .get_upload_status(req)
            .await
            .map_err(FfiError::from)?;
        Ok(resp.encode_to_vec())
    }

    /// Files upload: `CompleteUpload` (Syntra primary, gRPC fallback).
    ///
    /// Encoded `CompleteUploadRequest`/`CompleteUploadResponse` bytes.
    pub async fn files_complete_upload(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = tinkle_sdk_schema::proto::CompleteUploadRequest::decode(&*request)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        let resp = self
            .inner
            .complete_upload(req)
            .await
            .map_err(FfiError::from)?;
        Ok(resp.encode_to_vec())
    }

    /// Files upload: `AbortUpload` (Syntra primary, gRPC fallback).
    ///
    /// Encoded `AbortUploadRequest`/`AbortUploadResponse` bytes.
    pub async fn files_abort_upload(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = tinkle_sdk_schema::proto::AbortUploadRequest::decode(&*request)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        let resp = self.inner.abort_upload(req).await.map_err(FfiError::from)?;
        Ok(resp.encode_to_vec())
    }

    /// Files download: `GetFileInfo` (Syntra primary, gRPC fallback).
    ///
    /// Encoded `GetFileInfoRequest`/`GetFileInfoResponse` bytes.
    pub async fn files_get_file_info(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = tinkle_sdk_schema::proto::GetFileInfoRequest::decode(&*request)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        let resp = self
            .inner
            .get_file_info(req)
            .await
            .map_err(FfiError::from)?;
        Ok(resp.encode_to_vec())
    }

    /// Files download: `DownloadPart` (Syntra primary, gRPC fallback).
    ///
    /// Encoded `DownloadPartRequest`/`DownloadPartResponse` bytes.
    pub async fn files_download_part(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        let req = tinkle_sdk_schema::proto::DownloadPartRequest::decode(&*request)
            .map_err(|e| FfiError::Codec(e.to_string()))?;
        let resp = self
            .inner
            .download_part(req)
            .await
            .map_err(FfiError::from)?;
        Ok(resp.encode_to_vec())
    }

    /// Rust-owned upload (bytes in, `FileInfo` bytes out).
    ///
    /// Minimal pass-through over [`tinkle_sdk::UploadManager`]: preserves the
    /// EXACT `BeginUploadRequest` (incl. `Option` presence) across idempotency
    /// retries, decides SOLELY on `BeginUploadResponse.status`, and verifies
    /// the commit. `sha256` is the optional client declaration (32 bytes);
    /// `None` preserves absence for idempotency. Returns the encoded
    /// `FileInfo` protobuf bytes; hosts decode with their own bindings.
    pub async fn files_upload_bytes(
        &self,
        idempotency_key: String,
        data: Vec<u8>,
        file_name: Option<String>,
        mime_type: Option<String>,
        sha256: Option<Vec<u8>>,
    ) -> Result<Vec<u8>, FfiError> {
        use prost::Message as _;
        if idempotency_key.is_empty() {
            return Err(FfiError::Codec(
                "idempotency_key must be non-empty".to_string(),
            ));
        }
        if let Some(sha) = sha256.as_ref() {
            if sha.len() != 32 {
                return Err(FfiError::Codec("sha256 must be 32 bytes".to_string()));
            }
        }
        let params = tinkle_sdk::UploadParams {
            #[cfg(tinkle_async_actions)]
            processing_intent: None,
            idempotency_key,
            file_name,
            mime_type,
            sha256,
        };
        let file = self
            .inner
            .upload_bytes(params, data)
            .await
            .map_err(FfiError::from)?;
        Ok(file.encode_to_vec())
    }

    /// Rust-owned download (file id in, bytes out).
    ///
    /// Minimal pass-through over [`tinkle_sdk::DownloadManager`]: verifies
    /// size + SHA-256 and joins in-flight downloads. Per-consumer cancel is
    /// cooperative via dropping the foreign future (no token crosses FFI);
    /// cancelling one consumer never cancels the shared download.
    pub async fn files_download_bytes(&self, file_id: i64) -> Result<Vec<u8>, FfiError> {
        if file_id <= 0 {
            return Err(FfiError::Codec("file_id must be positive".to_string()));
        }
        self.inner
            .download_bytes(file_id, None)
            .await
            .map_err(FfiError::from)
    }

    /// Trigger a reconciliation pass over the tracked conversations now
    /// (journal pages + hydration for anything behind). Notification hints
    /// and reconnects trigger this automatically; call it after the app
    /// returns to the foreground or after handling `ReconcileFailed`.
    pub async fn reconcile_now(&self) -> Result<(), FfiError> {
        self.inner.reconcile_now().await.map_err(FfiError::from)
    }

    /// Last applied accept position for a tracked conversation
    /// (`target:user:<id>` / `target:room:<id>`). `None` when untracked.
    /// Authoritative for progress: informational events may drop under
    /// pressure, positions do not.
    pub async fn target_cursor(&self, target_key: String) -> Option<i64> {
        self.inner.target_cursor(&target_key).await
    }

    /// Per-target reconciliation status. `None` when untracked (never
    /// subscribed or since removed). Poll this instead of inferring demand
    /// from events: `Reconciling` means a journal page run is in flight or
    /// demanded, `Failed` is parked until `reconcile_now`.
    pub async fn target_status(&self, target_key: String) -> Option<FfiReconcileStatus> {
        self.inner
            .target_status(&target_key)
            .await
            .map(FfiReconcileStatus::from)
    }

    /// Canonical keys of the tracked conversations.
    pub async fn tracked_targets(&self) -> Vec<String> {
        self.inner.tracked_targets().await
    }

    /// True while the transport is live (connection exists and its
    /// notification pump has not exited).
    pub async fn is_connected(&self) -> bool {
        self.inner.is_connected().await
    }

    /// True even if durable clearing failed. This Client cannot restore any
    /// credentials or reconnect after local logout; resolve clearing explicitly.
    pub fn is_signed_out(&self) -> bool {
        self.inner.is_signed_out()
    }

    /// Number of outstanding RPCs on the live connection (zero offline).
    /// Send-state query: a nonzero value after reconnect means results
    /// reported `UNAVAILABLE` with unknown outcome — retry only with the
    /// same `idempotency_key` and fresh correlation.
    pub async fn pending_len(&self) -> u64 {
        self.inner.pending_len().await as u64
    }

    /// Background suspension: graceful close, durable positions kept.
    pub async fn suspend(&self) {
        self.inner.suspend().await;
    }

    /// Clear suspension set by [`Self::suspend`]. The supervisor resumes
    /// reconnecting on its next tick; callers needing immediacy can
    /// `reconnect` directly.
    pub async fn resume(&self) {
        self.inner.resume().await;
    }

    /// True while [`Self::suspend`] is in effect.
    pub async fn is_suspended(&self) -> bool {
        self.inner.is_suspended().await
    }

    /// Reconnect + re-handshake + explicit resubscribe from tracked targets
    /// (network change / wake from push).
    pub async fn reconnect(&self) -> Result<(), FfiError> {
        self.inner.reconnect().await.map_err(FfiError::from)
    }

    /// Set the authenticated principal from a known user id.
    pub async fn set_principal_user_id(&self, user_id: i64) -> Result<(), FfiError> {
        if user_id <= 0 {
            return Err(FfiError::Codec("user_id must be positive".to_string()));
        }
        self.inner.set_principal_user_id(user_id).await;
        Ok(())
    }

    /// Stop the sync supervisor (if running) and tear down the connection.
    /// Idempotent. Supervised apps call this instead of `shutdown`;
    /// both tear down the transport, `stop` names the supervisor path.
    pub async fn stop(&self) {
        self.inner.stop().await;
    }

    /// Graceful shutdown: stop RPCs, tear down transport. Equivalent to
    /// [`Self::stop`].
    pub async fn shutdown(&self) {
        self.inner.close().await;
    }
}

fn build_history_request(
    req: FfiHistoryRequest,
) -> Result<tinkle_sdk_schema::proto::GetHistoryRequest, FfiError> {
    use tinkle_sdk_schema::proto::GetHistoryRequest;

    let target = tinkle_sdk_schema::sync::target_from_parts(&req.target_kind, req.target_id)
        .map_err(|e| FfiError::Codec(e.to_string()))?;
    if req.limit <= 0 || req.limit > 100 {
        return Err(FfiError::Codec("limit must be 1..=100".to_string()));
    }
    if let Some(id) = req.offset_id {
        if id <= 0 {
            return Err(FfiError::Codec("offset_id must be positive".to_string()));
        }
    }
    if let Some(id) = req.max_id {
        if id <= 0 {
            return Err(FfiError::Codec("max_id must be positive".to_string()));
        }
    }
    if let Some(id) = req.min_id {
        if id <= 0 {
            return Err(FfiError::Codec("min_id must be positive".to_string()));
        }
    }
    Ok(GetHistoryRequest {
        target: Some(target),
        offset_id: req.offset_id,
        offset_date: req.offset_date,
        add_offset: req.add_offset,
        limit: req.limit,
        max_id: req.max_id,
        min_id: req.min_id,
    })
}

fn build_dialogs_request(
    req: FfiDialogsRequest,
) -> Result<tinkle_sdk_schema::proto::GetDialogsRequest, FfiError> {
    use tinkle_sdk_schema::proto::GetDialogsRequest;

    if let Some(limit) = req.limit {
        if limit <= 0 || limit > 100 {
            return Err(FfiError::Codec("limit must be 1..=100".to_string()));
        }
    }
    if let Some(id) = req.offset_peer_id {
        if id <= 0 {
            return Err(FfiError::Codec(
                "offset_peer_id must be positive".to_string(),
            ));
        }
    }
    if let Some(cursor) = &req.cursor {
        if !cursor.is_empty() && (req.offset_date.is_some() || req.offset_peer_id.is_some()) {
            return Err(FfiError::Codec(
                "cursor is mutually exclusive with offset_date/offset_peer_id".to_string(),
            ));
        }
    }
    Ok(GetDialogsRequest {
        space_id: req.space_id,
        offset_date: req.offset_date,
        offset_peer_id: req.offset_peer_id,
        limit: req.limit,
        hash: 0,
        cursor: req.cursor,
    })
}

#[cfg(test)]
mod chat_read_tests {
    use super::*;

    async fn offline_owner() -> TinkleClient {
        use tinkle_sdk_schema::proto as p;

        let mut active = p::DeviceEnrollmentStatus {
            operation_id: "11111111-1111-4111-8111-111111111111".into(),
            session_id: "22222222-2222-4222-8222-222222222222".into(),
            handle: vec![8; 8].into(),
            enrollment_epoch: 1,
            account_auth_epoch: 1,
            user_id: 42,
            scope: p::DeviceKeyScope::Account as i32,
            state: p::DeviceEnrollmentState::Active as i32,
            expires_at: Some(Default::default()),
        };
        active.expires_at.as_mut().unwrap().seconds = 253_402_300_799;
        let source = tinkle_sdk::TrustSource::Returning {
            trust: test_trust(),
            enrollment: tinkle_sdk::Enrollment::from_active_status([9; 32], &active).unwrap(),
        };
        let db = Arc::new(tinkle_sdk::Storage::open_in_memory().unwrap());
        let client = TinkleClient {
            billing: Default::default(),
            inner: tinkle_sdk::Client::new_sqlite(test_config(), source, db),
        };
        client.set_principal_user_id(42).await.unwrap();
        client
    }

    #[tokio::test]
    async fn direct_message_recovery_requires_native_opt_in() {
        let client = offline_owner().await;
        let subscription = client.subscribe_direct_message_recovery(42).await.unwrap();
        assert!(matches!(
            subscription.next().await.unwrap(),
            Some(FfiDirectMessageRecoveryStatus {
                state: FfiDirectMessageRecoveryState::Unavailable,
                gap_id: None,
            })
        ));
        assert!(client
            .accept_direct_message_gap(42, i64::MAX)
            .await
            .is_err());
        subscription.stop();
        subscription.stop();
        assert!(subscription.next().await.unwrap().is_none());
        client.stop().await;
    }

    #[tokio::test]
    async fn sync_status_offline_handles_are_independent_and_errors_are_typed() {
        let client = offline_owner().await;
        assert!(matches!(
            client.request_sync(42).await,
            Err(FfiError::NotConnected)
        ));
        assert!(matches!(
            client.request_sync(43).await,
            Err(FfiError::Auth(_))
        ));
        assert!(matches!(
            client.subscribe_sync_status(0).await,
            Err(FfiError::Auth(_))
        ));
        let a = client.subscribe_sync_status(42).await.unwrap();
        let b = client.subscribe_sync_status(42).await.unwrap();
        a.stop();
        a.stop();
        assert!(a.next().await.unwrap().is_none());
        assert!(matches!(
            b.next().await.unwrap(),
            Some(FfiCloudSyncStatus::Unknown)
        ));
        client.stop().await;
        assert!(b.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn offline_help_miss_and_observers_are_scoped_to_one_admission() {
        let client = offline_owner().await;
        assert!(client.local_help(43, "en".into()).await.is_err());
        let first = client.subscribe_help_revisions(42).await.unwrap();
        let second = client.subscribe_help_revisions(42).await.unwrap();
        first.stop();
        assert!(first.next().await.unwrap().is_none());
        let row = client.local_help(42, "en".into()).await.unwrap();
        assert!(row.configuration.is_none() && row.terms.is_none());
        assert_eq!(second.next().await.unwrap(), Some(row.revision));
        client.stop().await;
        assert!(second.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn offline_chat_and_thread_misses_share_the_observed_revision_without_tracking() {
        use tokio::time::{timeout, Duration};

        let client = offline_owner().await;
        let revisions = client.subscribe_chat_revisions(42).await.unwrap();
        let initial = timeout(Duration::from_secs(5), revisions.next())
            .await
            .unwrap();
        let revision = initial.unwrap().unwrap().revision;
        let chat = client.chat(tinkle_sdk::ChatId::Room(7)).unwrap();
        assert!(chat.thread(0).is_err());
        let thread = chat.thread(i64::MAX).unwrap();
        let list = client.local_chat_page(None, None, 10).await.unwrap();
        let history = chat.local_message_page(None, 10).await.unwrap();
        let lookup = chat.local_messages_by_id(vec![7, 7]).await.unwrap();
        let replies = thread.local_messages(None, 10).await.unwrap();
        assert!(list.chats.is_empty() && history.messages.is_empty());
        assert!(matches!(lookup.messages.as_slice(), [None, None]));
        assert!(replies.root.is_none() && replies.replies.is_empty());
        assert_eq!(replies.coverage, crate::LocalCoverage::Unknown);
        assert!(replies.total_count.is_none() && replies.older.is_none());
        for observed in [
            list.revision,
            history.revision,
            lookup.revision,
            replies.revision,
            client.local_chats(10).await.unwrap().revision,
            chat.local_messages(10).await.unwrap().revision,
        ] {
            assert_eq!(observed, revision);
        }
        assert!(!client.is_connected().await);
        assert!(client.tracked_targets().await.is_empty());
        revisions.stop();
        let terminal = timeout(Duration::from_secs(5), revisions.next())
            .await
            .unwrap();
        assert!(terminal.unwrap().is_none());
    }

    #[test]
    fn dialog_cursor_preserves_space_and_excludes_legacy_offsets() {
        let mut input = FfiDialogsRequest {
            limit: Some(100),
            offset_date: None,
            offset_peer_id: None,
            cursor: Some("opaque+/=".into()),
            space_id: None,
        };
        for space in [None, Some(0), Some(i64::MAX)] {
            input.space_id = space;
            let request = build_dialogs_request(input.clone()).unwrap();
            assert_eq!(request.space_id, space);
            assert_eq!(request.cursor, input.cursor);
            assert_eq!(request.limit, Some(100));
        }
        for (date, peer) in [(Some(0), None), (None, Some(7))] {
            input.offset_date = date;
            input.offset_peer_id = peer;
            assert!(matches!(
                build_dialogs_request(input.clone()),
                Err(FfiError::Codec(_))
            ));
        }
    }

    #[test]
    fn history_preserves_signed_shift_and_wide_anchor() {
        let mut input = FfiHistoryRequest {
            target_kind: "room".into(),
            target_id: 7,
            limit: 1,
            offset_id: Some(i64::MAX),
            add_offset: -1,
            max_id: None,
            min_id: Some(1),
            offset_date: None,
        };
        let request = build_history_request(input.clone()).unwrap();
        assert_eq!(request.offset_id, Some(i64::MAX));
        assert_eq!(request.add_offset, -1);
        assert_eq!(request.max_id, None);
        assert_eq!(request.min_id, Some(1));
        for limit in [0, 101] {
            input.limit = limit;
            assert!(matches!(
                build_history_request(input.clone()),
                Err(FfiError::Codec(_))
            ));
        }
        input.limit = 100;
        input.offset_id = Some(0);
        assert!(matches!(
            build_history_request(input),
            Err(FfiError::Codec(_))
        ));
    }

    #[tokio::test]
    async fn lookup_rejects_invalid_later_chunk_before_first_dispatch() {
        let client = disconnected_test_client();
        let mut ids: Vec<_> = (1..=100).collect();
        ids.push(0);
        for invalid in [vec![], ids] {
            assert!(matches!(
                client.get_messages("user".into(), 7, invalid).await,
                Err(FfiError::Codec(_))
            ));
        }
        assert!(matches!(
            client.get_messages("user".into(), 7, vec![i64::MAX]).await,
            Err(FfiError::NotConnected)
        ));
    }
}
