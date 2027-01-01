use super::*;
use crate::direct_calls::control::timestamp_ms;
use p::{call::State, group_call::State as GroupState, room_query_target::Room};

fn time(t: Option<prost_types::Timestamp>) -> Result<(i64, i32), TinkleError> {
    let t = t.ok_or_else(invalid)?;
    timestamp_ms(t)?;
    Ok((t.seconds, t.nanos))
}

fn digest(m: &impl Message) -> [u8; 32] {
    Sha256::digest(Zeroizing::new(m.encode_to_vec()).as_slice()).into()
}

fn fact(scope: Scope, resource: Resource, revision: u64, value: u32, row: &impl Message) -> Fact {
    Fact {
        scope,
        resource,
        revision,
        roster_floor: 0,
        expires_ms: None,
        binding: [0; 32],
        digest: digest(row),
        terminal: false,
        value,
    }
}

pub(super) fn covers(old: Option<&Fact>, new: &Fact) -> Result<(), TinkleError> {
    if let Some(old) = old {
        if old.scope != new.scope
            || old.binding != new.binding
            || old.revision > new.revision
            || old.roster_floor > new.roster_floor
            || matches!(old.resource, Resource::Snapshot) && old.value > new.value
            || matches!(old.scope, Scope::Group(_))
                && matches!(old.resource, Resource::Snapshot)
                && old.value == 2
                && new.value == 4
            || (old.revision == new.revision || old.terminal) && old.digest != new.digest
        {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(super) fn merge(slot: &mut Option<Fact>, new: Fact) -> Result<(), TinkleError> {
    if let Some(old) = slot.as_ref() {
        if old.revision >= new.revision {
            return covers(Some(&new), old);
        }
        covers(Some(old), &new)?;
    }
    *slot = Some(new);
    Ok(())
}

pub(super) fn direct(mut c: p::Call, principal: &str) -> Result<Fact, TinkleError> {
    let created = time(c.created_at)?;
    if c.call_id <= 0
        || c.revision == 0
        || c.caller_id <= 0
        || c.callee_id <= 0
        || c.caller_id == c.callee_id
        || ![c.caller_id, c.callee_id]
            .iter()
            .any(|id| principal == format!("user:{id}"))
        || !matches!(c.requested_media, 1 | 2)
        || c.profile != 1
    {
        return Err(invalid());
    }
    let state = match c.state.ok_or_else(invalid)? {
        State::Ringing(r) if time(r.expires_at)? > created => {
            if let Some(received) = r.received_at {
                if !(created..time(r.expires_at)?).contains(&time(Some(received))?) {
                    return Err(invalid());
                }
            }
            1
        }
        State::Connecting(r) => {
            let accepted = time(r.accepted_at)?;
            if accepted < created || time(r.expires_at)? <= accepted {
                return Err(invalid());
            }
            2
        }
        State::Active(r) if time(r.started_at)? >= created => 3,
        State::Ended(r) => {
            if time(r.ended_at)? < created
                || p::CallEndReason::try_from(r.reason).is_err()
                || c.caller_media.is_some()
                || c.callee_media.is_some()
            {
                return Err(invalid());
            }
            4
        }
        _ => return Err(invalid()),
    };
    let mut f = fact(
        Scope::Direct(c.call_id),
        Resource::Snapshot,
        c.revision,
        state,
        &c,
    );
    f.expires_ms = match c.state {
        Some(State::Ringing(r)) => r.expires_at,
        Some(State::Connecting(r)) => r.expires_at,
        _ => None,
    }
    .map(timestamp_ms)
    .transpose()?;
    f.terminal = state == 4;
    c.revision = 0;
    c.state = None;
    c.caller_media = None;
    c.callee_media = None;
    f.binding = digest(&c);
    Ok(f)
}

pub(super) fn group(c: &p::GroupCall) -> Result<Fact, TinkleError> {
    let created = time(c.created_at)?;
    if c.group_call_id <= 0
        || c.revision == 0
        || c.creator_user_id <= 0
        || c.participants_revision == 0
        || c.title.len() > 128
        || c.settings.is_none()
        || !matches!(c.media_kind, 1 | 2)
        || !matches!(
            c.target.and_then(|v| v.room),
            Some(Room::ChatId(1..) | Room::ChannelId(1..))
        )
    {
        return Err(invalid());
    }
    let (state, at) = match c.state.ok_or_else(invalid)? {
        GroupState::ScheduledFor(t) => (1, t),
        GroupState::StartedAt(t) => (2, t),
        GroupState::EndedAt(t) => (3, t),
        GroupState::CancelledAt(t) => (4, t),
    };
    if time(Some(at))? < created || state != 2 && c.participant_count != 0 {
        return Err(invalid());
    }
    let mut f = fact(
        Scope::Group(c.group_call_id),
        Resource::Snapshot,
        c.revision,
        state,
        c,
    );
    f.roster_floor = c.participants_revision;
    f.terminal = state >= 3;
    f.binding = digest(&p::GroupCall {
        target: c.target,
        creator_user_id: c.creator_user_id,
        created_at: c.created_at,
        media_kind: c.media_kind,
        ..Default::default()
    });
    Ok(f)
}

pub(super) fn reminder(
    r: &p::GetGroupCallResponse,
    c: &p::GroupCall,
    minimum: u64,
) -> Result<Fact, TinkleError> {
    if r.last_participant_id < 0
        || r.start_reminder_revision < minimum
        || r.start_reminder_enabled
            && (r.start_reminder_revision == 0
                || !matches!(c.state, Some(GroupState::ScheduledFor(_))))
    {
        return Err(invalid());
    }
    Ok(fact(
        Scope::Group(c.group_call_id),
        Resource::Reminder,
        r.start_reminder_revision,
        r.start_reminder_enabled.into(),
        &p::GetGroupCallResponse {
            start_reminder_enabled: r.start_reminder_enabled,
            ..Default::default()
        },
    ))
}

pub(super) fn roster(
    c: &p::GroupCall,
    rows: &p::ListGroupCallParticipantsResponse,
    minimum: u64,
) -> Result<Fact, TinkleError> {
    let mut users = HashSet::new();
    let mut last = 0;
    if !rows.next_page_token.is_empty()
        || rows.participants_revision < minimum
        || rows.participants_revision != c.participants_revision
        || rows.participants.len() > 1000
        || rows.participants.len() != c.participant_count as usize
    {
        return Err(invalid());
    }
    for row in &rows.participants {
        let Some(GroupState::StartedAt(start)) = c.state else {
            return Err(invalid());
        };
        if row.group_call_id != c.group_call_id
            || row.participant_id <= last
            || row.user_id <= 0
            || !users.insert(row.user_id)
            || row.revision == 0
            || !matches!(row.role, 1..=4)
            || row.role == 4 && row.user_id != c.creator_user_id
            || row.restrictions.is_none()
            || time(row.joined_at)? < time(Some(start))?
        {
            return Err(invalid());
        }
        last = row.participant_id;
    }
    Ok(fact(
        Scope::Group(c.group_call_id),
        Resource::Roster,
        rows.participants_revision,
        c.participant_count,
        rows,
    ))
}

pub(super) fn invitation(
    mut i: p::GroupCallInvitation,
    principal: &str,
) -> Result<Fact, TinkleError> {
    if i.group_call_id <= 0
        || i.invitation_id <= 0
        || i.inviter_user_id <= 0
        || i.invitee_user_id == i.inviter_user_id
        || principal != format!("user:{}", i.invitee_user_id)
        || i.revision == 0
        || !matches!(i.state, 1..=5)
        || time(i.expires_at)? <= time(i.created_at)?
    {
        return Err(invalid());
    }
    let mut f = fact(
        Scope::Group(i.group_call_id),
        Resource::Invitation(i.invitation_id),
        i.revision,
        i.state as u32,
        &i,
    );
    f.terminal = i.state != 1;
    if !f.terminal {
        f.expires_ms = i.expires_at.map(timestamp_ms).transpose()?;
    }
    i.revision = 0;
    i.state = 0;
    f.binding = digest(&i);
    Ok(f)
}

pub(super) fn inbox(
    rows: p::ListGroupCallInvitationsResponse,
    principal: &str,
    mut wanted: BTreeMap<i64, Fact>,
    facts: &mut Vec<Fact>,
    rebuilding: bool,
) -> Result<(), TinkleError> {
    if !rows.next_page_token.is_empty() || rows.revision == 0 || rows.invitations.len() > 1000 {
        return Err(invalid());
    }
    let mut seen = HashSet::new();
    let mut pending = HashSet::new();
    let mut prior = None;
    for i in &rows.invitations {
        let f = invitation(*i, principal)?;
        let order = (time(i.created_at)?, i.invitation_id);
        if !seen.insert(i.invitation_id)
            || prior.is_some_and(|p| p <= order)
            || i.state == 1 && !pending.insert(i.group_call_id)
        {
            return Err(invalid());
        }
        prior = Some(order);
        let hint = wanted.remove(&i.invitation_id);
        covers(hint.as_ref(), &f)?;
        // A complete inbox can repair siblings only under independently
        // reauthorized groups. Omission is unknown, never a decision.
        if let Some(group) = facts
            .iter()
            .find(|v| v.scope == f.scope && matches!(v.resource, Resource::Snapshot))
        {
            if !f.terminal && group.terminal {
                return Err(invalid());
            }
            facts.push(f);
        } else if hint.is_some() {
            return Err(invalid());
        } else if rebuilding {
            // The independently refreshed group may be in a private reset
            // chunk. Storage intersects with the original selectors at release.
            facts.push(f);
        }
    }
    if !wanted.is_empty() {
        return Err(invalid());
    }
    facts.push(fact(
        Scope::Inbox,
        Resource::Snapshot,
        rows.revision,
        0,
        &rows,
    ));
    Ok(())
}

fn shares(
    kind: Kind,
    minimum: u64,
    rows: &p::ListCallPresentationsResponse,
) -> Result<Fact, TinkleError> {
    if rows.revision == 0 || rows.revision < minimum || rows.presentations.len() > 32 {
        return Err(invalid());
    }
    let mut ids = HashSet::new();
    let mut users = HashSet::new();
    for s in &rows.presentations {
        let id = &s.presentation_id;
        if s.call.and_then(|r| r.kind) != Some(kind)
            || !crate::enrollment::uuid(id)
            || id.bytes().any(|b| b.is_ascii_uppercase())
            || id.as_bytes()[14] != b'7'
            || !matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
            || !ids.insert(id)
            || !users.insert(s.presenter_user_id)
        {
            return Err(invalid());
        }
    }
    let scope = match kind {
        Kind::CallId(n) => Scope::Direct(n),
        Kind::GroupCallId(n) => Scope::Group(n),
    };
    Ok(fact(
        scope,
        Resource::Presentations,
        rows.revision,
        rows.presentations.len() as u32,
        rows,
    ))
}

pub(super) fn direct_shares(
    c: p::Call,
    rows: p::ListCallPresentationsResponse,
    minimum: u64,
) -> Result<Fact, TinkleError> {
    for s in &rows.presentations {
        let Some(State::Active(active)) = c.state else {
            return Err(invalid());
        };
        if c.requested_media != 2
            || s.participant_id.is_some()
            || ![c.caller_id, c.callee_id].contains(&s.presenter_user_id)
            || time(s.started_at)? < time(active.started_at)?
        {
            return Err(invalid());
        }
    }
    shares(Kind::CallId(c.call_id), minimum, &rows)
}

pub(super) fn group_shares(
    c: &p::GroupCall,
    roster: &p::ListGroupCallParticipantsResponse,
    rows: p::ListCallPresentationsResponse,
    minimum: u64,
) -> Result<Fact, TinkleError> {
    for s in &rows.presentations {
        let row = roster
            .participants
            .iter()
            .find(|r| {
                Some(r.participant_id) == s.participant_id && r.user_id == s.presenter_user_id
            })
            .ok_or_else(invalid)?;
        if c.media_kind != 2
            || !c.settings.is_some_and(|v| v.allow_presentation)
            || row.role == 1
            || row.restrictions.is_none_or(|r| r.presentation_restricted)
            || time(s.started_at)? < time(row.joined_at)?
        {
            return Err(invalid());
        }
    }
    shares(Kind::GroupCallId(c.group_call_id), minimum, &rows)
}

pub(super) fn history(rows: p::ListCallHistoryResponse, owner: i64) -> Result<Fact, TinkleError> {
    if rows.next_page_token.is_some()
        || rows.entries.len() > 3100
        || rows.entries.iter().any(|row| {
            row.ended
                .is_none_or(|end| p::CallEndReason::try_from(end.reason).is_err())
        })
    {
        return Err(invalid());
    }
    crate::call_updates::history_entries(&rows.entries, owner)?;
    Ok(fact(
        Scope::History,
        Resource::Snapshot,
        0,
        rows.entries.len() as u32,
        &rows,
    ))
}
