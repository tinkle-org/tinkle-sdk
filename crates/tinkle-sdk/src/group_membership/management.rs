//! A room sheet is bound to one Returning generation and one observed journal revision.
//! Opening it never sends a command; only an explicit confirmation or recovery can do so.
//! The host must drain v1 writers and check the original protected slots. A present item
//! has no deployment provenance: keep it intact and use `LegacyCheck::Unknown`, including
//! on read errors. Never reconstruct a retry from displayed arguments or a room list.
use super::{valid_key, Coordinator};
use crate::TinkleError;
use prost::Message;
use std::time::{SystemTime, UNIX_EPOCH};
use tinkle_sdk_schema::proto::{self as p, room_query_target::Room};

const YEAR_MS: i64 = 365 * 86_400_000;

/// Only actions with durable ambiguity belong here. Cancel means confirmed cancel, not dismiss.
pub enum Command {
    Create {
        scheduled_ms: Option<i64>,
    },
    Invite {
        call: i64,
        revision: u64,
        user: i64,
    },
    Start {
        call: i64,
        revision: u64,
    },
    Cancel {
        call: i64,
        revision: u64,
    },
    /// Legacy selector retained for compatibility; new End commands are rejected locally.
    End {
        call: i64,
        revision: u64,
    },
}

/// Evidence from the drained legacy host writer. v1 slot names did not include server trust.
/// An absent room slot alone does not establish absence of the separate keyed invite slot.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LegacyCheck {
    Unknown,
    RoomSlotEmpty,
    RoomAndInviteSlotsEmpty { call: i64, user: i64 },
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Scheduled,
    Live,
    Cancelled,
    Ended,
    Invited(i64),
}

// v1 fixes the create title to empty and settings to omitted. Store the actual wire request,
// not a recipe using defaults of whatever version of the SDK next recovers the job.
#[derive(Clone, prost::Oneof)]
enum Request {
    #[prost(message, tag = "1")]
    Create(p::CreateGroupCallRequest),
    #[prost(message, tag = "2")]
    Invite(p::InviteGroupCallParticipantsRequest),
    #[prost(message, tag = "3")]
    Start(p::StartScheduledGroupCallRequest),
    #[prost(message, tag = "4")]
    Cancel(p::CancelScheduledGroupCallRequest),
    #[prost(message, tag = "8")]
    End(p::EndGroupCallRequest),
}
#[derive(Clone, Message)]
struct Evidence {
    #[prost(oneof = "Request", tags = "1,2,3,4,8")]
    request: Option<Request>,
    #[prost(int64, tag = "5")]
    created_ms: i64,
    #[prost(uint64, tag = "6")]
    shown_revision: u64,
    #[prost(int64, optional, tag = "7")]
    created_call: Option<i64>,
}

impl Evidence {
    fn validate(&self, room: Room, owner: i64) -> Result<(), TinkleError> {
        if !(1..1 << 48).contains(&self.created_ms) {
            return Err(invalid());
        }
        let key_matches = |k: &str| {
            valid_key(k)
                && k.starts_with(&format!(
                    "{:08x}-{:04x}-",
                    self.created_ms >> 16,
                    self.created_ms & 0xffff
                ))
        };
        let valid = match self.request.as_ref().ok_or_else(invalid)? {
            Request::Create(r) => {
                self.shown_revision == 0
                    && self.created_call.is_none_or(|id| id > 0)
                    && r.target.and_then(|t| t.room) == Some(room)
                    && r.title.is_empty()
                    && r.settings.is_none()
                    && key_matches(&r.idempotency_key)
                    && r.scheduled_for.is_none_or(|ts| {
                        let ms = i128::from(ts.seconds) * 1000 + i128::from(ts.nanos / 1_000_000);
                        (0..1_000_000_000).contains(&ts.nanos)
                            && ts.nanos % 1_000_000 == 0
                            && ms > i128::from(self.created_ms)
                            && ms <= i128::from(self.created_ms + YEAR_MS)
                    })
            }
            Request::Invite(r) => {
                self.created_call.is_none()
                    && self.shown_revision > 0
                    && r.group_call_id > 0
                    && matches!(r.user_ids.as_slice(),[id] if *id>0 && *id!=owner)
                    && key_matches(&r.idempotency_key)
            }
            Request::Start(r) => {
                self.created_call.is_none() && self.shown_revision > 0 && r.group_call_id > 0
            }
            Request::Cancel(r) => {
                self.created_call.is_none() && self.shown_revision > 0 && r.group_call_id > 0
            }
            Request::End(r) => {
                self.created_call.is_none() && self.shown_revision > 0 && r.group_call_id > 0
            }
        };
        if valid {
            Ok(())
        } else {
            Err(invalid())
        }
    }
}

/// Immutable display/confirmation handle. Do not reopen inside a retry callback.
pub struct Management {
    membership: Coordinator,
    room: Room,
    revision: i64,
    pending: Option<Evidence>,
    legacy: LegacyCheck,
}
fn invalid() -> TinkleError {
    TinkleError::Codec("invalid room call management evidence".into())
}
fn changed() -> TinkleError {
    TinkleError::Sync("room call management changed".into())
}
fn now_ms() -> Result<i64, TinkleError> {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid())?
        .as_millis();
    if !(1..1 << 48).contains(&n) {
        return Err(invalid());
    }
    Ok(n as i64)
}
impl Coordinator {
    /// `legacy` must be Unknown when the host cannot exclude an unresolved legacy writer
    /// for this operation. Old unscoped Keychain evidence must not be adopted by inference.
    pub async fn management(
        &self,
        room: i64,
        channel: bool,
        legacy: LegacyCheck,
    ) -> Result<Management, TinkleError> {
        if room <= 0 {
            return Err(invalid());
        }
        let (revision, bytes) = self.journal(move |j| j.management(channel, room)).await?;
        let pending = bytes
            .map(|b| {
                let e = Evidence::decode(b.as_slice()).map_err(|_| invalid())?;
                // Prost drops unknown fields. Never replay different bytes with the retained key.
                if e.encode_to_vec() != b {
                    return Err(invalid());
                }
                Ok(e)
            })
            .transpose()?;
        let room = if channel {
            Room::ChannelId(room)
        } else {
            Room::ChatId(room)
        };
        if let Some(e) = &pending {
            e.validate(room, self.owner)?;
        }
        Ok(Management {
            membership: self.clone(),
            room,
            revision,
            pending,
            legacy,
        })
    }
}
impl Management {
    /// Local observation only; a true value does not authorize replay.
    pub fn pending(&self) -> bool {
        self.pending.is_some()
    }
    fn target(&self) -> Option<p::RoomQueryTarget> {
        Some(p::RoomQueryTarget {
            room: Some(self.room),
        })
    }
    async fn replace(&self, rev: i64, e: Option<&Evidence>) -> Result<i64, TinkleError> {
        let bytes = e.map(Message::encode_to_vec);
        let (channel, id) = match self.room {
            Room::ChatId(id) => (false, id),
            Room::ChannelId(id) => (true, id),
        };
        self.membership
            .journal(move |j| j.replace_management(channel, id, rev, bytes))
            .await
    }
    async fn authorize(&self) -> Result<(), TinkleError> {
        self.membership.check()?;
        if self.legacy == LegacyCheck::Unknown {
            return Err(TinkleError::Sync(
                "legacy group management is query-only".into(),
            ));
        }
        let client = &self.membership.client;
        let owner = self.membership.owner;
        let allowed = match self.room {
            Room::ChatId(id) => {
                let reply = client
                    .messages()
                    .get_chats(p::GetChatsRequest { chat_ids: vec![id] })
                    .await?;
                reply.chats.iter().any(|c| {
                    c.chat_id == id && c.owner_id == owner && c.chat_type() == p::ChatType::Group
                })
            }
            Room::ChannelId(channel_id) => {
                let reply = client
                    .channels()
                    .get_participant(p::GetParticipantRequest {
                        channel_id,
                        user_id: owner,
                    })
                    .await?;
                reply.participant.is_some_and(|v| {
                    let granted = v.role()==p::ChannelParticipantRole::Owner || (v.role()==p::ChannelParticipantRole::Admin && v.admin_scopes.is_some_and(|a| a.manage_video_chats));
                    granted && matches!(v.user.and_then(|u|u.user_type), Some(p::user::UserType::Data(d)) if d.id==owner)
                })
            }
        };
        if !allowed {
            return Err(TinkleError::Sync("not a room call manager".into()));
        }
        self.membership.check()
    }
    async fn lookup(&self, id: i64) -> Result<(Outcome, u64), TinkleError> {
        if id <= 0 {
            return Err(invalid());
        }
        self.membership.check()?;
        let r = self
            .membership
            .client
            .calls()
            .get_group_call(p::GetGroupCallRequest { group_call_id: id })
            .await?;
        self.membership.check()?;
        let c = r
            .group_call
            .filter(|c| c.group_call_id == id && c.target == self.target() && c.revision > 0)
            .ok_or_else(invalid)?;
        use p::group_call::State::*;
        Ok((
            match c.state.ok_or_else(invalid)? {
                ScheduledFor(_) => Outcome::Scheduled,
                StartedAt(_) => Outcome::Live,
                CancelledAt(_) => Outcome::Cancelled,
                EndedAt(_) => Outcome::Ended,
            },
            c.revision,
        ))
    }
    /// Dispatch only against the room version the caller displayed. No implicit retry.
    pub async fn confirm(&self, command: Command) -> Result<Outcome, TinkleError> {
        // The backend ends the call when its last manager leaves; clients never stage End.
        if matches!(command, Command::End { .. }) {
            return Err(super::end_disabled());
        }
        let _writer = self.membership.writer()?;
        if self.pending() {
            return Err(changed());
        }
        self.authorize().await?;
        let now = now_ms()?;
        let key = || crate::direct_calls::new_key(now as u64);
        let (request, shown_revision) = match command {
            Command::Create { scheduled_ms } => {
                if scheduled_ms.is_some_and(|ms| !(now + 1..=now + YEAR_MS).contains(&ms)) {
                    return Err(invalid());
                }
                (
                    Request::Create(p::CreateGroupCallRequest {
                        target: self.target(),
                        scheduled_for: scheduled_ms.map(|ms| prost_types::Timestamp {
                            seconds: ms / 1000,
                            nanos: ((ms % 1000) * 1_000_000) as i32,
                        }),
                        idempotency_key: key(),
                        ..Default::default()
                    }),
                    0,
                )
            }
            Command::Invite {
                call,
                revision,
                user,
            } => {
                if self.legacy != (LegacyCheck::RoomAndInviteSlotsEmpty { call, user }) {
                    return Err(changed());
                }
                if user <= 0 || user == self.membership.owner || revision == 0 {
                    return Err(invalid());
                }
                let (state, rev) = self.lookup(call).await?;
                if !matches!(state, Outcome::Scheduled | Outcome::Live) || rev != revision {
                    return Err(changed());
                }
                (
                    Request::Invite(p::InviteGroupCallParticipantsRequest {
                        group_call_id: call,
                        user_ids: vec![user],
                        idempotency_key: key(),
                    }),
                    revision,
                )
            }
            Command::Start { call, revision } | Command::Cancel { call, revision } => {
                if revision == 0 {
                    return Err(invalid());
                }
                let (state, rev) = self.lookup(call).await?;
                if rev < revision {
                    return Err(changed());
                }
                if state != Outcome::Scheduled || rev != revision {
                    return Ok(state);
                }
                (
                    if matches!(command, Command::Start { .. }) {
                        Request::Start(p::StartScheduledGroupCallRequest {
                            group_call_id: call,
                        })
                    } else {
                        Request::Cancel(p::CancelScheduledGroupCallRequest {
                            group_call_id: call,
                        })
                    },
                    revision,
                )
            }
            Command::End { .. } => return Err(super::end_disabled()),
        };
        let e = Evidence {
            request: Some(request),
            created_ms: now,
            shown_revision,
            created_call: None,
        };
        let rev = self.replace(self.revision, Some(&e)).await?;
        self.resolve(e, rev, true).await
    }
    /// Claim exactly this displayed evidence. Unkeyed transitions are *never* reissued here.
    /// End recovery only reads GetGroupCall under current disclosure authority; only a
    /// matching, strictly newer Ended snapshot resolves it. Live is not proof of rollback.
    pub async fn recover(&self) -> Result<Outcome, TinkleError> {
        let _writer = self.membership.writer()?;
        let e = self.pending.clone().ok_or_else(changed)?;
        if !matches!(e.request, Some(Request::End(_))) {
            self.authorize().await?;
        }
        let rev = self.replace(self.revision, Some(&e)).await?;
        self.resolve(e, rev, false).await
    }

    // Only a definite rejection of the *first* keyed send rules out a prior remote commit.
    async fn keyed_reply<T>(
        &self,
        rev: i64,
        first: bool,
        result: Result<T, TinkleError>,
    ) -> Result<T, TinkleError> {
        if let Err(e @ TinkleError::Syntra(syntra_core::error::SyntraError::Rpc { .. })) = &result {
            if first && !e.is_unknown_outcome() {
                self.replace(rev, None).await?;
            }
        }
        result
    }
    async fn resolve(
        &self,
        mut e: Evidence,
        mut rev: i64,
        first: bool,
    ) -> Result<Outcome, TinkleError> {
        self.membership.check()?;
        let calls = self.membership.client.calls();
        let outcome = match e.request.as_ref().ok_or_else(invalid)? {
            Request::Create(r) => {
                let id = match e.created_call {
                    Some(id) => id,
                    None => {
                        let reply = calls.create_group_call(r.clone()).await;
                        let id = self.keyed_reply(rev, first, reply).await?.group_call_id;
                        if id <= 0 {
                            return Err(invalid());
                        }
                        e.created_call = Some(id);
                        rev = self.replace(rev, Some(&e)).await?;
                        id
                    }
                };
                self.lookup(id).await?.0
            }
            Request::Invite(r) => {
                if !first && self.lookup(r.group_call_id).await?.1 < e.shown_revision {
                    return Err(changed());
                }
                let reply = calls.invite_group_call_participants(r.clone()).await;
                let ids = self.keyed_reply(rev, first, reply).await?.invitation_ids;
                match ids.as_slice() {
                    [id] if *id > 0 => Outcome::Invited(*id),
                    _ => return Err(invalid()),
                }
            }
            Request::End(r) => {
                // Retained legacy evidence is query-only, regardless of the caller's path.
                let (state, current) = self.lookup(r.group_call_id).await?;
                // Even a successful command reply or a newer live snapshot cannot
                // clear uncertainty: an admitted End may still be executing remotely.
                if state != Outcome::Ended || current <= e.shown_revision {
                    return Err(changed());
                }
                Outcome::Ended
            }
            request => {
                let id = match request {
                    Request::Start(r) => {
                        if first {
                            let _ = calls.start_scheduled_group_call(*r).await;
                        }
                        r.group_call_id
                    }
                    Request::Cancel(r) => {
                        if first {
                            let _ = calls.cancel_scheduled_group_call(*r).await;
                        }
                        r.group_call_id
                    }
                    _ => return Err(invalid()),
                };
                let (state, current) = self.lookup(id).await?;
                if current < e.shown_revision
                    || (current == e.shown_revision && state != Outcome::Scheduled)
                {
                    return Err(changed());
                }
                state
            }
        };
        self.replace(rev, None).await?;
        Ok(outcome)
    }
}
