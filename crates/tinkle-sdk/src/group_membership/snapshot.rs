//! Current shared state constrains a private lookup, but cannot prove a device joined.
use super::{invalid, p, TinkleError};
use p::{group_call::State, room_query_target::Room};

fn instant(t: prost_types::Timestamp) -> Result<(i64, i32), TinkleError> {
    crate::direct_calls::control::timestamp_ms(t).map_err(|_| invalid())?;
    Ok((t.seconds, t.nanos))
}

pub(super) fn validate(
    reply: p::GetGroupCallResponse,
    id: i64,
) -> Result<p::GroupCall, TinkleError> {
    let call = reply.group_call.ok_or_else(invalid)?;
    if call.group_call_id != id
        || !matches!(
            call.target.and_then(|t| t.room),
            Some(Room::ChatId(1..) | Room::ChannelId(1..))
        )
        || call.creator_user_id <= 0
        || call.revision == 0
        || call.participants_revision == 0
        || call.title.len() > 128
        || call.settings.is_none()
        || !matches!(call.media_kind, 1 | 2)
        || reply.last_participant_id < 0
        || reply.start_reminder_enabled
            && (reply.start_reminder_revision == 0
                || !matches!(call.state, Some(State::ScheduledFor(_))))
        || call.participant_count != 0 && !matches!(call.state, Some(State::StartedAt(_)))
    {
        return Err(invalid());
    }
    let at = match call.state.ok_or_else(invalid)? {
        State::ScheduledFor(t)
        | State::StartedAt(t)
        | State::CancelledAt(t)
        | State::EndedAt(t) => t,
    };
    if instant(at)? < instant(call.created_at.ok_or_else(invalid)?)? {
        return Err(invalid());
    }
    Ok(call)
}

pub(super) fn joined_after_start(call: &p::GroupCall, row: &p::GroupCallParticipant) -> bool {
    matches!((call.state, row.joined_at), (Some(State::StartedAt(start)), Some(joined))
        if instant(joined).is_ok_and(|at| at >= (start.seconds, start.nanos)))
}

/// Compare only successive reads of the same scheduled or live call.
pub(super) fn follows(before: &p::GroupCall, after: &p::GroupCall) -> bool {
    if before.revision == after.revision {
        return before == after;
    }
    before.revision < after.revision
        && before.group_call_id == after.group_call_id
        && before.target == after.target
        && before.creator_user_id == after.creator_user_id
        && before.created_at == after.created_at
        && before.media_kind == after.media_kind
        && before.participants_revision <= after.participants_revision
        && match (before.state, after.state) {
            (Some(State::ScheduledFor(a)), Some(State::ScheduledFor(b))) => a == b,
            (Some(State::ScheduledFor(_)), _) => true,
            (Some(State::StartedAt(a)), Some(State::StartedAt(b))) => a == b,
            _ => false,
        }
}
