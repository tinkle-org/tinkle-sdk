//! Shared validation and projection for foreground history and channel repair.
use super::snapshots::eligible_message;
use crate::{cache_projector as project, TinkleError};
use prost::Message;
use std::collections::HashSet;
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tinkle_sdk_storage::CacheOps;

#[cfg(test)]
mod fixture;
#[cfg(test)]
mod tests;
mod wire;

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid chat page".into())
}

pub(crate) fn channel_page(
    limit: u32,
    bytes: &[u8],
) -> Result<p::GetChannelMessagesResponse, TinkleError> {
    wire::decode(
        tinkle_sdk_schema::methods::channelsservice::GET_CHANNEL_MESSAGES,
        limit,
        bytes,
    )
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
    if !eligible_message(message) {
        let mut ops = CacheOps::default();
        if let Some(revision) = message.body_revision {
            ops.body_invalidations
                .push((key.to_owned(), message.message_id, revision));
        }
        return Ok(ops);
    }
    let mut ops = project::project_message_to_ops(key, message).map_err(|_| invalid())?;
    // An exact lookup or an older page is not evidence of dialog membership or a new head.
    ops.dialogs.clear();
    Ok(ops)
}

/// Foreground history and channel repair must withdraw the same superseded bodies.
pub(crate) fn history_ops(
    owner: i64,
    target: p::Target,
    key: &str,
    messages: &[p::Message],
    users: &[p::User],
    chats: &[p::Chat],
) -> Result<CacheOps, TinkleError> {
    validate_entities(users, chats)?;
    let mut ids = HashSet::new();
    let mut positions = HashSet::new();
    let mut ops = CacheOps::default();
    for m in messages {
        validate_message(owner, m)?;
        if m.target != Some(target)
            || !ids.insert(m.message_id)
            || m.accept_seq.is_some_and(|seq| !positions.insert(seq))
        {
            return Err(invalid());
        }
        project::merge_ops(&mut ops, body_ops(key, m)?).map_err(|_| invalid())?;
    }
    project::merge_ops(&mut ops, project::project_entities_to_ops(users, chats))
        .map_err(|_| invalid())?;
    project::rebase_file_origins(&mut ops, key);
    Ok(ops)
}
