//! `tinkle-sdk-schema`: Tinkle v1 schema bindings above Syntra.
//!
//! Owns Tinkle semantics only: prost types for `tinkle.v1`, canonical
//! method identifiers (`/tinkle.v1.<Service>/<Method>`), and validation
//! for target-changes sync (per-conversation mutation pages, message
//! refetch batching, and notification bindings).
//! It never owns Syntra framing, handshake, or transport.

pub mod activity;
pub mod dialog_index;
pub mod direct_messages;
pub mod message_index;
pub mod methods;
pub mod proto;
#[cfg(tinkle_async_actions)]
pub mod representations;
#[cfg(tinkle_room_queries)]
pub mod room_queries;
mod rpc_catalog;
pub mod sync;
#[cfg(tinkle_async_actions)]
pub mod wire;

pub use sync::{
    accept_seq_decision, chunk_message_ids, fresher_body, target_from_parts, target_key_for,
    validate_changes_page, AcceptSeqDecision, PageMore, SyncError, ValidatedChangesPage,
    GET_HISTORY_METHOD, GET_MESSAGES_METHOD, LIST_MESSAGE_CHANGES_METHOD,
    MAX_MESSAGE_IDS_PER_REQUEST, MAX_TARGET_CHANGES_LIMIT,
};
