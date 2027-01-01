//! `tinkle-sdk`: native Tinkle client runtime over encrypted Syntra TCP.
//!
//! Native platform adapters wrap this async core. Browser networking is
//! unsupported; portable schema checks live in `tinkle-sdk-web`. On wasm32
//! only cursor stores, errors, and portable type re-exports are available.
//!
//! Boundaries:
//! - `syntra-core` owns framing, handshake, correlation, errors.
//! - `syntra-net` owns encrypted TCP byte transport.
//! - `tinkle-sdk-schema` owns Tinkle payload schemas + journal validation.
//! - This crate owns connection lifecycle, typed RPC dispatch,
//!   reconcile coordination, journal cursors, reconnect, and backoff.
//!
//! Reconciliation model: per-conversation mutation journals
//! (`MessagesService/ListMessageChanges` pages validated by
//! `tinkle_sdk_schema::sync`, bodies fetched by `GetMessages` in chunks of at
//! most 100) commit atomically with their journal cursor via
//! `tinkle_sdk_storage::Storage::apply_journal_page_fenced`. Notification frames
//! can hint at per-target reconciliation but never advance a cursor.
//! History windows (`GetHistory.more_available`:
//! `Some(true)` more, `Some(false)` done, `None` legacy window-edge
//! heuristic) heal journal skips without moving the cursor.

#[cfg(not(target_arch = "wasm32"))]
mod account_revisions;
#[cfg(all(tinkle_async_actions, not(target_arch = "wasm32")))]
mod action_api;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod authorization;
#[cfg(not(target_arch = "wasm32"))]
pub mod billing;
#[cfg(not(target_arch = "wasm32"))]
mod boost_inventory;
#[cfg(not(target_arch = "wasm32"))]
pub mod bot_runtime;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod cache_projector;
#[cfg(not(target_arch = "wasm32"))]
mod cache_search;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod client;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod client_info;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod cloud_bootstrap;
#[cfg(not(target_arch = "wasm32"))]
pub mod cloud_config;
#[cfg(not(target_arch = "wasm32"))]
pub mod community;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod config;
#[cfg(not(target_arch = "wasm32"))]
pub mod contact_reads;
#[cfg(not(target_arch = "wasm32"))]
pub use account_revisions::*;
#[cfg(not(target_arch = "wasm32"))]
mod account_sync;
#[cfg(not(target_arch = "wasm32"))]
pub mod directory;
#[cfg(not(target_arch = "wasm32"))]
pub use directory::*;
#[cfg(not(target_arch = "wasm32"))]
pub mod preferences;
#[cfg(not(target_arch = "wasm32"))]
pub use preferences::*;
#[cfg(not(target_arch = "wasm32"))]
pub mod identity;
#[cfg(not(target_arch = "wasm32"))]
pub use identity::*;
#[cfg(not(target_arch = "wasm32"))]
mod cache_read;
#[cfg(not(target_arch = "wasm32"))]
pub mod chats;
pub(crate) mod cursor;
#[cfg(not(target_arch = "wasm32"))]
pub mod direct_calls;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod enrollment;
pub(crate) mod errors;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod files;
#[cfg(not(target_arch = "wasm32"))]
pub mod group_membership;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod liveness;
#[cfg(not(target_arch = "wasm32"))]
pub mod local_reads;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod logout;
#[cfg(not(target_arch = "wasm32"))]
pub mod media;
#[cfg(not(target_arch = "wasm32"))]
pub mod own_dialog;
#[cfg(all(tinkle_async_actions, not(target_arch = "wasm32")))]
pub mod photo_replacement;
#[cfg(not(target_arch = "wasm32"))]
pub mod presentations;
#[cfg(not(target_arch = "wasm32"))]
pub mod publications;
#[cfg(not(target_arch = "wasm32"))]
pub mod recent_reactions;
#[cfg(all(tinkle_async_actions, not(target_arch = "wasm32")))]
mod representation_refresh;
#[cfg(all(tinkle_async_actions, not(target_arch = "wasm32")))]
pub use action_api::Channels;
#[cfg(not(target_arch = "wasm32"))]
pub mod mobile_push;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod push;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod reconnect;
#[cfg(not(target_arch = "wasm32"))]
mod response_updates;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod retirement;
#[cfg(not(target_arch = "wasm32"))]
pub mod sending;
#[cfg(not(target_arch = "wasm32"))]
mod service_catalog;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod services;
#[cfg(not(target_arch = "wasm32"))]
pub use service_catalog::{Analytics, Boosts, Bots, Calls, Contacts, Help, Payments, Social};
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod session;
#[cfg(test)]
extern crate self as tinkle_sdk;
#[cfg(not(target_arch = "wasm32"))]
pub mod call_history;
#[cfg(not(target_arch = "wasm32"))]
pub mod call_media;
#[cfg(not(target_arch = "wasm32"))]
mod call_updates;
#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "../tests/support/push_enrollment.rs"]
mod push_enrollment;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod session_review_tests;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod sqlite_store;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod sync;
#[cfg(not(target_arch = "wasm32"))]
pub mod thread_messages;

#[cfg(not(target_arch = "wasm32"))]
pub use chats::{Chat, ChatId, MessageThread};
#[cfg(not(target_arch = "wasm32"))]
pub use client::cloud::SyncStatusSubscription;
#[cfg(not(target_arch = "wasm32"))]
pub use client::content_settings::{SensitiveContentOutcome, SensitiveContentPreference};
#[cfg(not(target_arch = "wasm32"))]
pub use client::incoming::{
    DirectMessageRecoveryState, DirectMessageRecoveryStatus, DirectMessageRecoverySubscription,
    DirectMessageStart,
};
#[cfg(not(target_arch = "wasm32"))]
pub use client::owner_photos::{OwnerPhoto, OwnerPhotoGallery};
#[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
pub use client::restricted;
#[cfg(not(target_arch = "wasm32"))]
pub use client::self_profile::{SelfProfile, SelfProfileSubscription};
#[cfg(not(target_arch = "wasm32"))]
pub use client::{BotRuntimeSession, Client, DeleteAccountOutcome, RevokeBotSessionOutcome};
#[cfg(not(target_arch = "wasm32"))]
pub use client_info::{ClientInfo, ClientOptions};
#[cfg(not(target_arch = "wasm32"))]
pub use config::{ClientConfig, Enrollment, ReconnectPolicy, ServerTrust, TrustSource};
pub use cursor::{CursorStore, InMemoryCursorStore};
#[cfg(not(target_arch = "wasm32"))]
pub use enrollment::{
    DurableOperation, EnrollmentNamespaceSnapshot, PersistedEnrollment, SecretBlob,
    SecureEnrollmentStore, SecureStoreError, SecureWrite, SignInAdmission, SignInDetails,
    SignInError, SignInOutcome,
};
pub use errors::{RecoveryDecision, TinkleError};
#[cfg(not(target_arch = "wasm32"))]
pub use files::{
    sha256, DownloadManager, FileManager, FileTransfer, LocalTransfers, MediaLease, MediaReference,
    TransferPhase, TransferSubscription, UploadManager, UploadParams,
    FALLBACK_MAX_DOWNLOAD_PART_BYTES, SHARED_FILE_SCOPE,
};
#[cfg(not(target_arch = "wasm32"))]
pub use push::{
    parse_push_payload, push_envelope_target_key, push_job_id, PushEnvelope, PushManager,
    PushOutcome, PushTokenKind, PUSH_ACCOUNT_JOB_KIND, PUSH_CLAIM_LEASE_SECS,
    PUSH_DEFAULT_BUDGET_SECS, PUSH_ENVELOPE_VERSION, PUSH_JOB_KIND, PUSH_MAX_MESSAGE_IDS,
};
#[cfg(not(target_arch = "wasm32"))]
pub use retirement::{
    EnrollmentObservation, RETIREMENT_OBSERVATION_BUDGET, RETIREMENT_OBSERVATION_INTERVAL,
};
#[cfg(not(target_arch = "wasm32"))]
pub use sending::{
    OutgoingJob, OutgoingJobSummary, OutgoingRequest, OutgoingState, PreparedAttachment, SendError,
    SendRetry, Sending,
};
#[cfg(not(target_arch = "wasm32"))]
pub use services::{Account, Auth, Files, Messages, Stickers, Users};
#[cfg(not(target_arch = "wasm32"))]
pub use session::{
    SessionAuthorization, SessionAuthorizationState, SessionAuthorizationSubscription,
    SessionCleanup, SessionNetwork, SessionSignOutReason, SessionState, SessionStateSubscription,
    SessionStatus,
};
#[cfg(not(target_arch = "wasm32"))]
pub use sqlite_store::SqliteCursorStore;
#[cfg(all(tinkle_async_actions, not(target_arch = "wasm32")))]
pub use sync::MediaHintEvent;
#[cfg(not(target_arch = "wasm32"))]
pub use sync::{CloudSyncStatus, ReconcileStatus, SyncEvent, SyncManager};
#[cfg(not(target_arch = "wasm32"))]
mod effects;
#[cfg(not(target_arch = "wasm32"))]
pub use effects::ReactionEffectEvent;
/// Re-exported error code for [`TinkleError::code`].
pub use syntra_core::error::ErrorCode;
/// Re-exported cancellation token.
pub use syntra_runtime::CancelToken;
/// Exact application reference authorizing a file read; an empty context is never a fallback.
pub use tinkle_sdk_schema::proto::FileAccessContext;
/// Re-exported native storage so public signatures naming `Storage`
/// resolve via `tinkle-sdk` without adding a direct `tinkle-sdk-storage`
/// dependency.
#[cfg(not(target_arch = "wasm32"))]
pub use tinkle_sdk_storage::Storage;
