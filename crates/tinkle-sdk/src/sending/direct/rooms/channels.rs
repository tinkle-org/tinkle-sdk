//! Channel commands are single attempts, not evidence of a roster or current rights.
use super::*;
use tinkle_sdk_schema::methods::channelsservice as ch;

fn username(name: &str) -> bool {
    !name.is_empty()
        && !name
            .chars()
            .any(|c| c == '@' || c.is_whitespace() || c.is_control())
}

// No assignment disclosure exists on the published contract. Never infer
// ownership or activation from an availability check or management permission.
pub(crate) fn check_settings(id: i64, full: &p::ChannelFull) -> Result<(), TinkleError> {
    let chat = full.chat.as_ref().ok_or_else(invalid)?;
    if chat.chat_id != id
        || !matches!(
            chat.chat_type(),
            p::ChatType::Channel | p::ChatType::Broadcast
        )
        || full.participants_count < 0
        || full.admins_count < 0
        || full.banned_count < 0
        || full.slow_mode_seconds < 0
    {
        return Err(invalid());
    }
    #[cfg(tinkle_channel_usernames)]
    if let Some(snapshot) = &full.usernames {
        let mut seen = HashSet::new();
        if !full.can_set_username
            || snapshot.revision == 0
            || snapshot.assignments.iter().any(|item| {
                !username(&item.username)
                    || item.active.is_none()
                    || !seen.insert(item.username.to_ascii_lowercase())
            })
        {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<(Command, Vec<u8>), TinkleError> {
    macro_rules! parse {
        ($ty:ident, $r:ident, $valid:expr, $command:expr) => {{
            let $r = p::$ty::decode(bytes).map_err(|_| invalid())?;
            if !($valid) {
                return Err(invalid());
            }
            let encoded = $r.encode_to_vec();
            Ok(($command, encoded))
        }};
    }
    macro_rules! ack {
        ($ty:ident) => {
            ack!($ty, r, true)
        };
        ($ty:ident, $r:ident, $valid:expr) => {
            parse!(
                $ty,
                $r,
                $r.channel_id > 0 && ($valid),
                Command::Acknowledge(room($r.channel_id))
            )
        };
    }
    match method {
        ch::CREATE_CHANNEL => parse!(
            CreateChannelRequest,
            r,
            title(&r.title)
                && !r.about.contains('\0')
                && r.about.chars().count() <= 1000
                && r.ttl_period.is_none_or(|v| v >= 0),
            Command::CreateChannel(r)
        ),
        ch::EDIT_TITLE => ack!(EditTitleRequest, r, title(&r.title)),
        ch::UPDATE_USERNAME => ack!(
            ChannelsServiceUpdateUsernameRequest,
            r,
            username(&r.username)
        ),
        ch::TOGGLE_USERNAME => ack!(
            ChannelsServiceToggleUsernameRequest,
            r,
            username(&r.username)
        ),
        ch::GET_FULL_CHANNEL => parse!(
            GetFullChannelRequest,
            r,
            r.channel_id > 0,
            Command::Settings(r.channel_id)
        ),
        ch::TOGGLE_SLOW_MODE => ack!(ToggleSlowModeRequest, r, (0..=86400).contains(&r.seconds)),
        ch::TOGGLE_JOIN_REQUEST => ack!(ToggleJoinRequestRequest),
        ch::TOGGLE_PRE_HISTORY_HIDDEN => ack!(TogglePreHistoryHiddenRequest),
        ch::TOGGLE_PARTICIPANTS_HIDDEN => ack!(ToggleParticipantsHiddenRequest),
        ch::DELETE_CHANNEL => ack!(DeleteChannelRequest),
        ch::LEAVE_CHANNEL => ack!(LeaveChannelRequest),
        ch::HIDE_ALL_JOIN_REQUESTS => ack!(HideAllJoinRequestsRequest),
        ch::HIDE_JOIN_REQUEST => ack!(HideJoinRequestRequest, r, r.user_id > 0),
        ch::EDIT_ADMIN => ack!(EditAdminRequest, r, r.user_id > 0 && !r.rank.contains('\0')),
        ch::EDIT_BANNED => ack!(
            EditBannedRequest,
            r,
            r.user_id > 0
                && r.banned_rights
                    .and_then(|v| v.until_date)
                    .is_none_or(|v| (-62135596800..=253402300799).contains(&v.seconds))
        ),
        ch::JOIN_CHANNEL => parse!(
            JoinChannelRequest,
            r,
            r.channel_id > 0,
            Command::Join(r.channel_id)
        ),
        ch::INVITE_TO_CHANNEL => parse!(
            InviteToChannelRequest,
            r,
            r.channel_id > 0
                && (1..=100).contains(&r.user_ids.len())
                && r.user_ids.iter().all(|&id| id > 0)
                && r.user_ids.iter().collect::<HashSet<_>>().len() == r.user_ids.len(),
            Command::InviteChannel(r)
        ),
        ch::DELETE_PARTICIPANT_HISTORY => parse!(
            DeleteParticipantHistoryRequest,
            r,
            r.channel_id > 0 && r.user_id > 0,
            Command::ParticipantHistory(r.channel_id)
        ),
        _ => Err(invalid()),
    }
}

pub(super) fn check_chat(chat: &p::Chat, entries: &[p::Update]) -> Result<(), TinkleError> {
    if chat.chat_id <= 0
        || !matches!(
            chat.chat_type(),
            p::ChatType::Channel | p::ChatType::Broadcast
        )
        || !channel_metadata(chat)
        || chat
            .photo
            .as_ref()
            .is_some_and(|p| !actions::chat_photo::valid_representation(p))
        || withdrawn(room(chat.chat_id), entries)
    {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn create(
    req: &p::CreateChannelRequest,
    owner: i64,
    bytes: &[u8],
    entries: &[p::Update],
) -> Result<(), TinkleError> {
    let reply = p::CreateChannelResponse::decode(bytes).map_err(|_| invalid())?;
    let chat = reply.chat.ok_or_else(invalid)?;
    check_chat(&chat, entries)?;
    if chat.owner_id != owner
        || chat.title != req.title
        || chat.about != req.about
        || (chat.chat_type() == p::ChatType::Broadcast) != req.broadcast
    {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn invite(
    req: &p::InviteToChannelRequest,
    bytes: &[u8],
    entries: &[p::Update],
) -> Result<Vec<u8>, TinkleError> {
    let mut reply = p::InviteToChannelResponse::decode(bytes).map_err(|_| invalid())?;
    let invited = reply.invited_users.as_mut().ok_or_else(invalid)?;
    if invited.users.iter().any(|user| {
        !matches!(&user.user_type, Some(p::user::UserType::Data(data))
            if data.id > 0 && data.deleted != Some(true))
    }) {
        return Err(invalid());
    }
    // Roster hints request current reads, not a reversal of an accepted slot.
    // The direct owner withholds the full profiles separately in that case.
    invitees(
        &req.user_ids,
        &invited.missing_invitees,
        &mut invited.users,
        entries.iter().filter(|entry| !roster_hint(entry)),
    )?;
    if withdrawn(room(req.channel_id), entries) {
        invited.users.clear();
    }
    Ok(reply.encode_to_vec())
}

/// The enclosing request has no operation UUID. Do not turn the nested estimate
/// or processed count into selected message IDs, a checkpoint, or retry authority.
pub(super) fn history(bytes: &[u8], entries: &mut Vec<p::Update>) -> Result<(), TinkleError> {
    let reply = p::DeleteParticipantHistoryResponse::decode(bytes).map_err(|_| invalid())?;
    let affected = reply.affected.ok_or_else(invalid)?;
    if affected.offset < 0
        || affected.success && affected.completed.is_none()
        || !affected.operation_id.is_empty()
            && !tinkle_sdk_schema::sync::session_id(&affected.operation_id)
    {
        return Err(invalid());
    }
    if !affected.success {
        entries.retain(|entry| !positive(entry));
    }
    Ok(())
}
