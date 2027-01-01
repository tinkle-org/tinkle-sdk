//! `tinkle-sdk-ffi`: UniFFI C ABI bridge over `tinkle-sdk` for native hosts.
//!
//! This crate is a thin boundary adapter. It owns no protocol behavior:
//! framing, handshake, RPC correlation, sync validation, cursors, and
//! reconnect all live in `tinkle-sdk` (and below). The facade only maps
//! between FFI-safe types (owned `String`/`Vec`/records/enums) and the
//! async `tinkle_sdk::Client` API.
//!
//! Rules at this boundary:
//! - All method params are owned (`String`, `Vec`, records, `Arc<...>`).
//!   No `&str`, no borrowed slices.
//! - No Syntra, prost, or `tinkle-sdk-schema` types in exported signatures.
//!   (`tinkle-sdk-schema` is used internally to build the single write path.)
//! - No cancellation tokens cross FFI. Dropping the foreign future/suspend
//!   task cancels the Rust future, which is then dropped. Retained logout cleanup
//!   continues independently of its foreign waiter.
//! - Async methods run under Tokio (`async_runtime = "tokio"`); the host
//!   app must call `tinkle_sdk_ffi_init()` once at startup so `tinkle-sdk`'s
//!   background tasks (`tokio::spawn`) have a process-wide runtime.

uniffi::setup_scaffolding!();

mod account;
mod account_revisions;
mod analytics;
pub use account_revisions::*;
pub use analytics::*;
mod directory;
mod identity;
mod preferences;
pub use directory::*;
pub use identity::*;
pub use preferences::*;
pub mod billing;
pub mod call_media;
mod community;
pub mod contact_reads;
mod direct_calls;
pub mod group_membership;
pub use direct_calls::{
    DirectCallEndReason, DirectCallMedia, DirectCallMediaState, DirectCallState, DirectCallSummary,
    DirectFinish, DirectHostEffect, DirectIntentCommand, DirectMediaReport, DirectObservation,
    DirectSignalLane,
};
mod cloud_config;
mod help;
pub use cloud_config::CloudConfigSummary;
mod actions;
mod thumbnails;
pub use thumbnails::{
    chat_photo_source_with_thumbnail, media_source_with_thumbnail,
    profile_photo_source_with_thumbnail, sticker_asset_source_with_thumbnail,
    thumbnail_from_protobuf, FfiThumbnail, FfiThumbnailSource, FfiUploadedThumbnail,
};
#[cfg(tinkle_async_actions)]
mod attachments;
#[cfg(tinkle_async_actions)]
pub use attachments::{AlbumTarget, PreparedVisualMedia};
mod authored_sends;
pub mod own_dialog;
#[cfg(tinkle_async_actions)]
pub mod photo_replacement;
#[cfg(tinkle_async_actions)]
pub use photo_replacement::{
    ChatPhotoInput, ProfilePhotoFormat, ProfilePhotoInput, StickerAssetFormat, StickerAssetInput,
    StickerAssetKind, VisualActionCommand, VisualActionSummary,
};
pub mod publications;
mod social;
pub use publications::PublicationAudience;
pub mod recent_reactions;
mod schedules;
mod sending;
mod text;
pub mod thread_messages;
pub use authored_sends::{AuthoredSendInput, AuthoredSendSnapshot, AuthoredSendState};
pub use schedules::{ScheduleJobState, ScheduleSnapshot};
pub use text::{TextSendResult, TextSendState};
mod chats;
pub mod local_reads;
mod service_catalog;
mod services;
mod transfers;
mod video;
pub use account::AccountEnrollmentObservation;
pub use account::{
    AccountAuthorization, AccountAuthorizationState, AccountAuthorizationSubscription,
    AccountCleanup, AccountDeletion, AccountNetwork, AccountSession, AccountSignOutReason,
    AccountState, AccountStateSubscription, AccountStatus, OwnerPhotoGallery, SelfProfile,
    SelfProfileSubscription, SensitiveContentOutcome, SensitiveContentPreference,
};
pub use chats::activity::*;
#[cfg(tinkle_async_actions)]
pub use chats::attachments::{AttachmentSnapshot, AttachmentState};
pub use chats::bot_settings::*;
pub use chats::engagement::*;
pub use chats::rooms::*;
pub use chats::ChannelHistoryScope;
pub use chats::{
    AuthoredSubject, Chat, ChatHistorySnapshot, ChatListSnapshot, ChatOutboxSummary,
    ChatRevisionSubscription, LocalChatPage, LocalCoverage, LocalMessageLookup, LocalMessagePage,
    LocalMessageSearch, LocalThreadPage, MessageThread, PendingText,
};
pub use chats::{LocalReactorPage, LocalReadState, LocalUnreadPage, LocalVoterPage, Reactor};
pub use chats::{MessageContentEdit, MessageEntity, MessageEntityKind};
pub use chats::{MessageEdit, MessageMutationControl, MessagePinScope, MessagePins, RemovalMode};
pub use sending::{
    FfiMediaError, FfiOutgoingJob, FfiOutgoingJobSummary, FfiOutgoingState, FfiSendError,
    FfiSendRetry,
};
pub use transfers::{
    FfiMediaKind, FfiPreparedAttachment, FfiTransferCheckpoint, FfiTransferPhase,
    FfiTransferProgress, FfiUploadOptions, MediaLease, MediaReference, TransferControl,
    TransferSubscription,
};
pub use video::{
    FfiDecodedVideo, FfiDecodedVideoFrame, FfiPlatformVideoDecoder, FfiVideoDecodeLimits,
    FfiVideoEvidence, FfiVideoInput,
};
pub mod client;
pub mod config;
pub mod error;
mod mobile_push;
pub mod push;
pub use mobile_push::{PushHint, PushPlatform, PushRoute};
pub mod runtime;
pub mod sqlite;
pub mod store;

pub use client::{
    DirectMessageRecoverySubscription, DirectMessageStart, FfiCloudSyncStatus, FfiDialogsRequest,
    FfiDirectMessageRecoveryState, FfiDirectMessageRecoveryStatus, FfiHistoryRequest,
    FfiLoadPolicy, FfiReconcileStatus, FfiSubscribeResponse, FfiSyncEvent, SyncStatusSubscription,
    TargetSub, TinkleClient,
};
pub use config::{
    ClientConfigFfi, ClientInfoFfi, ClientOptionsFfi, ServerTrustFfi, TrustSourceFfi,
};
mod enrollment;
pub use enrollment::{
    CodeDelivery, EnrollmentOperation, EnrollmentSignInResult, EnrollmentStatus,
    FfiSecureEnrollmentStore, ProtectedEnrollmentNamespace, ProtectedEnrollmentRecord,
    SecureEnrollmentWrite, SignInAdmission, StoredEnrollment,
};
pub use error::FfiError;
pub use push::{
    parse_push_payload, push_recover_stale_jobs, push_target_key, FfiPushEnvelope, FfiPushOutcome,
};
pub use runtime::tinkle_sdk_ffi_init;
pub use sqlite::{FfiDialog, FfiMessage, SqliteStorage};
pub use store::{FfiCursorStore, InMemoryFfiStore};
