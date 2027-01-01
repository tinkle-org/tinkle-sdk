//! A call-control reply is not a roster, a permission grant or a media event.
use super::*;
use crate::{call_updates::Watch, direct_calls};
use p::{call_presentation_endpoint::Endpoint, call_reference::Kind, room_query_target::Room};
use std::collections::HashSet;
use tinkle_sdk_schema::methods::callsservice as c;

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid call control or receipt".into())
}

fn require(valid: bool) -> Result<(), TinkleError> {
    valid.then_some(()).ok_or_else(invalid)
}

fn session(value: Option<&p::GroupCallSession>) -> Result<&p::GroupCallSession, TinkleError> {
    value
        .filter(|s| {
            s.group_call_id > 0
                && s.participant_id > 0
                && s.generation > 0
                && (1..=128).contains(&s.session_id.len())
        })
        .ok_or_else(invalid)
}

fn reference(value: &p::CallReference) -> bool {
    matches!(value.kind, Some(Kind::CallId(1..) | Kind::GroupCallId(1..)))
}

pub(crate) fn mid(value: &str) -> bool {
    (1..=16).contains(&value.len())
        && value.bytes().all(|b| {
            matches!(b,
        b'!' | b'#'..=b'\'' | b'*' | b'+' | b'-' | b'.' | b'0'..=b'9' | b'A'..=b'Z' | b'^'..=b'~')
        })
}

pub(crate) async fn retained<R: prost::Message + Default>(
    caller: &Client,
    method: &str,
    original: &[u8],
) -> Result<R, TinkleError> {
    require(matches!(
        method,
        c::CREATE_GROUP_CALL | c::INVITE_GROUP_CALL_PARTICIPANTS | c::JOIN_GROUP_CALL
    ))?;
    let (_, receipt) = Box::pin(call(
        caller,
        command(method).ok_or_else(invalid)?,
        Payload::RetainedCall(original.to_vec()),
        30_000,
        &crate::CancelToken::new(),
        |bytes| R::decode(bytes).map_err(|_| invalid()),
    ))
    .await?;
    Ok(receipt)
}

fn key(value: &str, retained: bool) -> Result<u64, TinkleError> {
    // A retained key can outlive the first-use window. Only the server knows
    // whether a particular use is the first one.
    let created = direct_calls::timestamp(value)?;
    let age = direct_calls::millis()?
        .checked_sub(created)
        .ok_or_else(invalid)?;
    require(created > 0 && (retained || age < 86_400_000))?;
    Ok(created)
}

pub(super) enum Selection {
    Create(p::RoomQueryTarget, Option<prost_types::Timestamp>),
    Join(i64, i64),
    Leave(p::GroupCallSession),
    Restart(p::GroupCallSession),
    Active(p::GroupCallSession),
    DisablePresentation(i64),
    Invite(i64, Vec<i64>),
    Ack(i64),
    StartShare(Endpoint, String),
    StopShare(Endpoint, String),
    Shares(Kind),
    HistoryPage(p::ListCallHistoryRequest),
    History(Vec<p::CallReference>),
}

impl Selection {
    pub(super) fn decode(
        method: &str,
        bytes: &[u8],
        retained: bool,
    ) -> Result<(Self, Vec<u8>), TinkleError> {
        macro_rules! request {
            ($ty:ident, $r:ident, $selection:expr) => {{
                let $r = p::$ty::decode(bytes).map_err(|_| invalid())?;
                let encoded = $r.encode_to_vec();
                ($selection, encoded)
            }};
        }
        let ack = |id: i64| (id > 0).then_some(Self::Ack(id)).ok_or_else(invalid);
        let moderate = |s: Option<&p::GroupCallSession>, participant: i64| {
            let actor = session(s)?;
            require(participant > 0 && participant != actor.participant_id)?;
            Ok::<_, TinkleError>(Self::Active(actor.clone()))
        };
        Ok(match method {
            c::CREATE_GROUP_CALL => request!(CreateGroupCallRequest, r, {
                let room = r.target.ok_or_else(invalid)?;
                require(
                    matches!(room.room, Some(Room::ChatId(1..) | Room::ChannelId(1..)))
                        && r.title.len() <= 128,
                )?;
                let created = key(&r.idempotency_key, retained)?;
                if let Some(at) = r.scheduled_for {
                    let due = direct_calls::control::timestamp_ms(at)? as u64;
                    let base = if retained {
                        created
                    } else {
                        direct_calls::millis()?
                    };
                    require(due > base && due <= base + 365 * 86_400_000)?;
                }
                Self::Create(room, r.scheduled_for)
            }),
            c::JOIN_GROUP_CALL => request!(JoinGroupCallRequest, r, {
                key(&r.idempotency_key, retained)?;
                require(r.group_call_id > 0 && r.previous_participant_id >= 0)?;
                Self::Join(r.group_call_id, r.previous_participant_id)
            }),
            c::LEAVE_GROUP_CALL => request!(
                LeaveGroupCallRequest,
                r,
                Self::Leave(session(r.session.as_ref())?.clone())
            ),
            c::START_SCHEDULED_GROUP_CALL => {
                request!(StartScheduledGroupCallRequest, r, ack(r.group_call_id)?)
            }
            c::CANCEL_SCHEDULED_GROUP_CALL => {
                request!(CancelScheduledGroupCallRequest, r, ack(r.group_call_id)?)
            }
            c::SET_GROUP_CALL_START_REMINDER => {
                request!(SetGroupCallStartReminderRequest, r, ack(r.group_call_id)?)
            }
            c::INVITE_GROUP_CALL_PARTICIPANTS => request!(InviteGroupCallParticipantsRequest, r, {
                key(&r.idempotency_key, retained)?;
                let mut seen = HashSet::new();
                require(
                    r.group_call_id > 0
                        && (1..=50).contains(&r.user_ids.len())
                        && r.user_ids.iter().all(|&id| id > 0 && seen.insert(id)),
                )?;
                Self::Invite(r.group_call_id, r.user_ids)
            }),
            c::DECLINE_GROUP_CALL_INVITATION => request!(DeclineGroupCallInvitationRequest, r, {
                require(r.invitation_id > 0)?;
                ack(r.group_call_id)?
            }),
            c::REMOVE_GROUP_CALL_PARTICIPANT => request!(
                RemoveGroupCallParticipantRequest,
                r,
                moderate(r.session.as_ref(), r.participant_id)?
            ),
            c::SET_GROUP_CALL_TITLE => request!(SetGroupCallTitleRequest, r, {
                require(r.title.len() <= 128)?;
                ack(r.group_call_id)?
            }),
            c::UPDATE_GROUP_CALL_SETTINGS => request!(UpdateGroupCallSettingsRequest, r, {
                require(r.group_call_id > 0 && r.expected_revision > 0)?;
                if r.settings.ok_or_else(invalid)?.allow_presentation {
                    Self::Ack(r.group_call_id)
                } else {
                    Self::DisablePresentation(r.group_call_id)
                }
            }),
            c::SET_GROUP_CALL_PARTICIPANT_ROLE => {
                request!(SetGroupCallParticipantRoleRequest, r, {
                    require(matches!(r.role, 1..=3))?;
                    moderate(r.session.as_ref(), r.participant_id)?
                })
            }
            c::SET_GROUP_CALL_PARTICIPANT_RESTRICTIONS => {
                request!(SetGroupCallParticipantRestrictionsRequest, r, {
                    require(r.restrictions.is_some())?;
                    moderate(r.session.as_ref(), r.participant_id)?
                })
            }
            c::SET_GROUP_CALL_HAND_RAISED => request!(
                SetGroupCallHandRaisedRequest,
                r,
                Self::Active(session(r.session.as_ref())?.clone())
            ),
            c::RESTART_GROUP_CALL_CONNECTION => request!(RestartGroupCallConnectionRequest, r, {
                require(session(r.session.as_ref())?.generation < u64::MAX)?;
                Self::Restart(r.session.ok_or_else(invalid)?)
            }),
            c::SET_GROUP_CALL_MEDIA_STATE => request!(SetGroupCallMediaStateRequest, r, {
                let mut seen = HashSet::new();
                require(
                    r.sequence > 0
                        && r.published_mids.len() <= 4
                        && r.published_mids.iter().all(|v| mid(v) && seen.insert(v)),
                )?;
                Self::Active(session(r.session.as_ref())?.clone())
            }),
            c::START_CALL_PRESENTATION | c::STOP_CALL_PRESENTATION => {
                // Both commands use the same endpoint and share ID wire layout.
                request!(StartCallPresentationRequest, r, {
                    let endpoint = r.endpoint.and_then(|e| e.endpoint).ok_or_else(invalid)?;
                    match &endpoint {
                        Endpoint::Direct(s) => {
                            require(s.call_id > 0 && !s.session_id.is_empty() && s.generation > 0)?
                        }
                        Endpoint::Group(s) => {
                            session(Some(s))?;
                        }
                    }
                    // Share IDs have a lifetime, not the dial first-use window.
                    direct_calls::timestamp(&r.presentation_id)?;
                    if method == c::START_CALL_PRESENTATION {
                        Self::StartShare(endpoint, r.presentation_id)
                    } else {
                        Self::StopShare(endpoint, r.presentation_id)
                    }
                })
            }
            c::LIST_CALL_PRESENTATIONS => request!(ListCallPresentationsRequest, r, {
                let reference = r.call.filter(reference).ok_or_else(invalid)?;
                Self::Shares(reference.kind.ok_or_else(invalid)?)
            }),
            c::LIST_CALL_HISTORY => request!(ListCallHistoryRequest, r, {
                require(
                    r.page_size.is_none_or(|n| (1..=100).contains(&n))
                        && r.page_token.as_ref().is_none_or(|s| !s.is_empty()),
                )?;
                Self::HistoryPage(r)
            }),
            c::DELETE_CALL_HISTORY => request!(DeleteCallHistoryRequest, r, {
                require(
                    (1..=100).contains(&r.calls.len())
                        && r.calls
                            .iter()
                            .enumerate()
                            .all(|(i, v)| reference(v) && !r.calls[..i].contains(v)),
                )?;
                Self::History(r.calls)
            }),
            _ => return Err(invalid()),
        })
    }

    pub(super) fn admit(
        &self,
        caller: &Client,
        method: &str,
    ) -> Result<Option<Watch>, TinkleError> {
        let owner = caller.check_owner_read(None)?;
        let visibility = &caller
            .bound_transfer_generation()
            .ok_or_else(closed)?
            .call_visibility;
        use crate::call_updates::Scope;
        let watch = match self {
            Self::Create(..) => return Ok(None),
            Self::History(_) => visibility.watch(Scope::DeleteHistory),
            Self::HistoryPage(_) => visibility.watch(Scope::History),
            Self::Shares(call) => visibility.watch(Scope::Shares(*call)),
            Self::Leave(s) | Self::Restart(s) => visibility.watch(Scope::Retiring(s.clone())),
            Self::Active(s) => visibility.watch(Scope::Active(s.clone())),
            Self::StopShare(call, id) => visibility.watch(Scope::Stop(call.clone(), id.clone())),
            Self::StartShare(call, id) => visibility.watch(Scope::Share(call.clone(), id.clone())),
            Self::Ack(_) if method == c::CANCEL_SCHEDULED_GROUP_CALL => return Ok(None),
            Self::DisablePresentation(id) => {
                visibility.watch(Scope::PresentationBarrier(Kind::GroupCallId(*id)))
            }
            Self::Join(id, _) => visibility.watch(Scope::Joining(*id)),
            Self::Ack(id) => visibility.watch_group(*id),
            Self::Invite(id, users) => {
                require(!users.contains(&owner))?;
                visibility.watch(Scope::Review(*id))
            }
        };
        watch.check()?;
        Ok(Some(watch))
    }

    pub(super) fn validate(
        self,
        rpc: &MethodInfo,
        caller: &Client,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
    ) -> Result<Checked, TinkleError> {
        let result = if matches!(self, Self::Shares(_) | Self::HistoryPage(_)) {
            mutation_response::exact_fields(rpc.output_type, raw).map(|()| raw.to_vec())
        } else {
            mutation_response::action_receipt(rpc.path, raw, entries)
        };
        let receipt = result.and_then(|wire| {
            let owner = caller.check_owner_read(None)?;
            self.check_result(rpc.path, owner, &wire, entries)?;
            Ok(wire)
        });
        rooms::repair_body_hints(entries, receipt.is_ok());
        Ok(Checked {
            bytes: receipt?,
            positives: vec![],
            bodies: vec![],
        })
    }

    fn check_result(
        self,
        method: &str,
        owner: i64,
        bytes: &[u8],
        entries: &[p::Update],
    ) -> Result<(), TinkleError> {
        macro_rules! reply {
            ($ty:ident) => {
                p::$ty::decode(bytes).map_err(|_| invalid())?
            };
        }
        use p::group_call::State::*;
        let group_states = |id| {
            entries.iter().filter_map(move |u| match &u.change {
                Some(Change::GroupCallChanged(v)) => v
                    .group_call
                    .as_ref()
                    .filter(|g| g.group_call_id == id)
                    .and_then(|g| g.state),
                _ => None,
            })
        };
        match self {
            Self::Create(target, scheduled) => {
                let id = reply!(CreateGroupCallResponse).group_call_id;
                require(group_states(id).all(|state| match state {
                    ScheduledFor(t) => scheduled == Some(t),
                    CancelledAt(_) => scheduled.is_some(),
                    _ => true,
                }))?;
                require(
                    id > 0
                        && entries.iter().all(|entry| match &entry.change {
                            Some(Change::GroupCallChanged(v)) => {
                                v.group_call.as_ref().is_none_or(|c| {
                                    c.group_call_id != id
                                        || c.creator_user_id == owner && c.target == Some(target)
                                })
                            }
                            Some(Change::GroupCallAccessChanged(v)) => v.group_call_id != id,
                            _ => true,
                        }),
                )
            }
            Self::Join(call, previous) => {
                require(!group_states(call).any(|state| matches!(state, ScheduledFor(_))))?;
                let r = reply!(JoinGroupCallResponse);
                let s = session(r.session.as_ref())?;
                require(s.group_call_id == call && s.participant_id != previous)
            }
            Self::Invite(_, users) => {
                let ids = reply!(InviteGroupCallParticipantsResponse).invitation_ids;
                let mut seen = HashSet::new();
                require(ids.len() == users.len() && ids.iter().all(|&id| id > 0 && seen.insert(id)))
            }
            Self::Restart(old) => {
                require(
                    !group_states(old.group_call_id).any(|state| matches!(state, ScheduledFor(_))),
                )?;
                let c = reply!(RestartGroupCallConnectionResponse)
                    .connection
                    .ok_or_else(invalid)?;
                let s = session(c.session.as_ref())?;
                require(
                    s.group_call_id == old.group_call_id
                        && s.participant_id == old.participant_id
                        && s.session_id == old.session_id
                        && s.generation > old.generation,
                )?;
                direct_calls::check_relays(&p::CallConnection {
                    session: None,
                    relay_only: c.relay_only,
                    ice_servers: c.ice_servers,
                })
            }
            Self::StartShare(endpoint, id) => {
                let (call, participant) = match endpoint {
                    Endpoint::Direct(s) => (Kind::CallId(s.call_id), None),
                    Endpoint::Group(s) => {
                        require(
                            !group_states(s.group_call_id)
                                .any(|state| matches!(state, ScheduledFor(_))),
                        )?;
                        (Kind::GroupCallId(s.group_call_id), Some(s.participant_id))
                    }
                };
                let share = reply!(StartCallPresentationResponse)
                    .presentation
                    .ok_or_else(invalid)?;
                direct_calls::control::timestamp_ms(share.started_at.ok_or_else(invalid)?)?;
                require(
                    share.call.and_then(|r| r.kind) == Some(call)
                        && share.participant_id == participant
                        && share.presenter_user_id == owner
                        && share.presentation_id == id,
                )
            }
            Self::Shares(call) => {
                let r = reply!(ListCallPresentationsResponse);
                require(r.revision > 0 && r.presentations.len() <= 32)?;
                let mut ids = HashSet::new();
                let mut users = HashSet::new();
                for share in r.presentations {
                    direct_calls::control::timestamp_ms(share.started_at.ok_or_else(invalid)?)?;
                    direct_calls::timestamp(&share.presentation_id)?;
                    require(
                        share.call.and_then(|r| r.kind) == Some(call)
                            && share.presenter_user_id > 0
                            && matches!(
                                (call, share.participant_id),
                                (Kind::CallId(_), None) | (Kind::GroupCallId(_), Some(1..))
                            )
                            && ids.insert(share.presentation_id)
                            && users.insert(share.presenter_user_id),
                    )?;
                }
                Ok(())
            }
            Self::HistoryPage(request) => {
                let r = reply!(ListCallHistoryResponse);
                require(
                    r.entries.len() <= request.page_size.unwrap_or(50) as usize
                        && r.next_page_token.as_ref().is_none_or(|s| {
                            !s.is_empty()
                                && !r.entries.is_empty()
                                && Some(s) != request.page_token.as_ref()
                        }),
                )?;
                crate::call_updates::history_entries(&r.entries, owner)
            }
            Self::History(calls) => {
                let r = reply!(DeleteCallHistoryResponse);
                // Consume each ordered subsequence exactly once. An unavailable
                // reference never proves that a row existed or was removed.
                let mut deleted = r.deleted.iter().peekable();
                let mut unavailable = r.unavailable.iter().peekable();
                for call in &calls {
                    match (
                        deleted.peek() == Some(&call),
                        unavailable.peek() == Some(&call),
                    ) {
                        (true, false) => {
                            deleted.next();
                        }
                        (false, true) => {
                            unavailable.next();
                        }
                        _ => return Err(invalid()),
                    }
                }
                require(deleted.next().is_none() && unavailable.next().is_none())
            }
            Self::Ack(id) => require(
                bytes.is_empty()
                    && group_states(id).all(|state| match method {
                        c::CANCEL_SCHEDULED_GROUP_CALL => matches!(state, CancelledAt(_)),
                        c::START_SCHEDULED_GROUP_CALL => matches!(state, StartedAt(_) | EndedAt(_)),
                        _ => true,
                    }),
            ),
            Self::Active(_)
            | Self::Leave(_)
            | Self::StopShare(..)
            | Self::DisablePresentation(_) => require(bytes.is_empty()),
        }
    }
}
