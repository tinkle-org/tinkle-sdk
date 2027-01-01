//! A room sheet is bound to one Returning generation and one observed journal revision.
//! Opening it never sends a command; only an explicit confirmation or recovery can do so.
//! The host must drain v1 writers and check the original protected slots. A present item
//! has no deployment provenance: keep it intact and use `LegacyCheck::Unknown`, including
//! on read errors. Never reconstruct a retry from caller arguments or a room list.
use super::{refused, snapshot, valid_key, CallScope, Coordinator, Watch};
use crate::{sending::direct::group_calls::retained, TinkleError};
use prost::Message;
use std::future::{poll_fn, Future};
use std::time::{SystemTime, UNIX_EPOCH};
use tinkle_sdk_schema::methods::{
    callsservice, channelsservice::GET_PARTICIPANT, messagesservice::GET_CHATS,
};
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
    fn call(&self) -> Option<i64> {
        match self.request.as_ref()? {
            Request::Create(_) => self.created_call,
            Request::Start(r) => Some(r.group_call_id),
            Request::Cancel(r) => Some(r.group_call_id),
            Request::Invite(r) => Some(r.group_call_id),
            Request::End(r) => Some(r.group_call_id),
        }
    }
    fn validate(&self, room: Room, owner: i64) -> Result<(), TinkleError> {
        if !(1..1 << 48).contains(&self.created_ms) {
            return Err(invalid());
        }
        let key_matches = |k: &str| {
            crate::direct_calls::timestamp(k).ok() == Some(self.created_ms as u64) && valid_key(k)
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
                    && (1..=50).contains(&r.user_ids.len())
                    && r.user_ids.iter().enumerate().all(|(index, &id)| {
                        id > 0 && id != owner && !r.user_ids[..index].contains(&id)
                    })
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

/// Immutable confirmation handle. Do not reopen inside a retry callback.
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
fn state(call: &p::GroupCall) -> Result<Outcome, TinkleError> {
    use p::group_call::State::*;
    Ok(match call.state.ok_or_else(invalid)? {
        ScheduledFor(_) => Outcome::Scheduled,
        StartedAt(_) => Outcome::Live,
        CancelledAt(_) => Outcome::Cancelled,
        EndedAt(_) => Outcome::Ended,
    })
}
fn visible(watch: &Option<Watch>) -> Result<(), TinkleError> {
    if let Some(watch) = watch {
        watch.check()?;
    }
    Ok(())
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
    /// Each input represents an independently drained legacy invite slot.
    /// Do not sort the recipients: the receipt has the same order.
    pub async fn invite_batch(
        &self,
        call: i64,
        revision: u64,
        slots: Vec<LegacyCheck>,
    ) -> Result<Vec<i64>, TinkleError> {
        let _writer = self.membership.writer()?;
        if self.pending() || self.legacy == LegacyCheck::Unknown || !(1..=50).contains(&slots.len())
        {
            return Err(changed());
        }
        let user_ids = slots
            .into_iter()
            .map(|slot| match slot {
                LegacyCheck::RoomAndInviteSlotsEmpty { call: id, user } if id == call => Ok(user),
                _ => Err(changed()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let now = now_ms()?;
        let evidence = Evidence {
            request: Some(Request::Invite(p::InviteGroupCallParticipantsRequest {
                group_call_id: call,
                user_ids,
                idempotency_key: crate::direct_calls::new_key(now as u64),
            })),
            created_ms: now,
            shown_revision: revision,
            created_call: None,
        };
        evidence.validate(self.room, self.membership.owner)?;
        self.dispatch_batch(evidence, true).await
    }

    pub async fn recover_invitations(&self) -> Result<Vec<i64>, TinkleError> {
        let _writer = self.membership.writer()?;
        self.dispatch_batch(self.pending.clone().ok_or_else(changed)?, false)
            .await
    }

    async fn dispatch_batch(&self, e: Evidence, first: bool) -> Result<Vec<i64>, TinkleError> {
        let Some(Request::Invite(r)) = &e.request else {
            return Err(changed());
        };
        let watch = Some(
            self.membership
                .generation
                .call_visibility
                .watch(CallScope::Review(r.group_call_id)),
        );
        self.authorize().await?;
        let call = self.lookup(r.group_call_id).await?;
        if call.revision < e.shown_revision
            || first
                && (call.revision != e.shown_revision
                    || !matches!(state(&call)?, Outcome::Scheduled | Outcome::Live))
        {
            return Err(changed());
        }
        let guard = self
            .membership
            .generation
            .call_visibility
            .watch_snapshot(&call);
        let rev = self.replace(self.revision, Some(&e), watch.clone()).await?;
        visible(&watch)?;
        guard.check()?;
        let result = if first {
            self.membership
                .client
                .calls()
                .invite_group_call_participants(r.clone())
                .await
        } else {
            retained::<p::InviteGroupCallParticipantsResponse>(
                &self.membership.client,
                callsservice::INVITE_GROUP_CALL_PARTICIPANTS,
                &r.encode_to_vec(),
            )
            .await
        };
        let ids = self.keyed_reply(rev, first, result).await?.invitation_ids;
        visible(&watch)?;
        self.authorize().await?;
        self.replace(rev, None, watch.clone()).await?;
        visible(&watch)?;
        Ok(ids)
    }
    /// Local observation only; a true value does not authorize replay.
    pub fn pending(&self) -> bool {
        self.pending.is_some()
    }
    fn target(&self) -> Option<p::RoomQueryTarget> {
        Some(p::RoomQueryTarget {
            room: Some(self.room),
        })
    }
    async fn replace(
        &self,
        rev: i64,
        e: Option<&Evidence>,
        watch: Option<Watch>,
    ) -> Result<i64, TinkleError> {
        let bytes = e.map(Message::encode_to_vec);
        let (channel, id) = match self.room {
            Room::ChatId(id) => (false, id),
            Room::ChannelId(id) => (true, id),
        };
        self.membership
            .journal(move |j| {
                visible(&watch).map_err(|_| tinkle_sdk_storage::StorageError::IntentConflict)?;
                j.replace_management(channel, id, rev, bytes)
            })
            .await
    }
    /// Inspect the complete original response before a nested decoder can
    /// combine duplicate fields into a manager grant. No user sidecar is published.
    async fn read_exact<T: Message + Default>(
        &self,
        method: &'static str,
        request: impl Message,
    ) -> Result<T, TinkleError> {
        let token = crate::CancelToken::new();
        let mut read = std::pin::pin!(self.membership.client.call_initialized(
            method,
            request.encode_to_vec(),
            30_000,
            &token,
        ));
        let bytes = poll_fn(|cx| {
            self.membership.check()?;
            read.as_mut().poll(cx)
        })
        .await?;
        self.membership.check()?;
        let rpc = tinkle_sdk_schema::methods::RPC_INVENTORY
            .iter()
            .find(|rpc| rpc.path == method)
            .ok_or_else(invalid)?;
        crate::service_catalog::mutation_response::exact_fields(rpc.output_type, &bytes)?;
        T::decode(bytes.as_slice()).map_err(|_| invalid())
    }

    async fn authorize(&self) -> Result<(), TinkleError> {
        self.membership.check()?;
        if self.legacy == LegacyCheck::Unknown {
            return Err(TinkleError::Sync(
                "legacy group management is query-only".into(),
            ));
        }
        self.check_manager().await
    }
    pub(super) async fn check_manager(&self) -> Result<(), TinkleError> {
        let owner = self.membership.owner;
        let allowed = match self.room {
            Room::ChatId(id) => {
                let reply: p::GetChatsResponse = self
                    .read_exact(GET_CHATS, p::GetChatsRequest { chat_ids: vec![id] })
                    .await?;
                matches!(reply.chats.as_slice(), [c] if c.chat_id == id
                    && c.owner_id == owner && c.chat_type() == p::ChatType::Group)
            }
            Room::ChannelId(channel_id) => {
                let reply: p::GetParticipantResponse = self
                    .read_exact(
                        GET_PARTICIPANT,
                        p::GetParticipantRequest {
                            channel_id,
                            user_id: owner,
                        },
                    )
                    .await?;
                reply.participant.is_some_and(|v| {
                    use p::ChannelParticipantRole::{Admin, Owner};
                    let granted = v.role() == Owner
                        || (v.role() == Admin
                            && v.admin_scopes.is_some_and(|a| a.manage_video_chats));
                    granted
                        && v.banned_rights.is_none()
                        && matches!(v.user.and_then(|u|u.user_type),
                            Some(p::user::UserType::Data(d)) if d.id == owner
                                && d.deleted != Some(true) && d.bot != Some(true))
                })
            }
        };
        if !allowed {
            return Err(TinkleError::Sync("not a room call manager".into()));
        }
        self.membership.check()
    }
    async fn lookup(&self, id: i64) -> Result<p::GroupCall, TinkleError> {
        if id <= 0 {
            return Err(invalid());
        }
        let (call, _) = self.membership.live(id).await?;
        if call.target != self.target() {
            return Err(invalid());
        }
        Ok(call)
    }
    /// Dispatch only against the room version the caller reviewed. No implicit retry.
    pub async fn confirm(&self, command: Command) -> Result<Outcome, TinkleError> {
        // Leave does not establish the outcome for other participants.
        if matches!(command, Command::End { .. }) {
            return Err(super::end_disabled());
        }
        let _writer = self.membership.writer()?;
        if self.pending() {
            return Err(changed());
        }
        let basis = self.membership.generation.call_visibility.group_epoch();
        let watch = match command {
            Command::Invite { call, .. }
            | Command::Start { call, .. }
            | Command::Cancel { call, .. } => {
                if call <= 0 {
                    return Err(invalid());
                }
                Some(self.membership.watch(call))
            }
            _ => None,
        };
        self.authorize().await?;
        visible(&watch)?;
        let mut observed = None;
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
                let current = self.lookup(call).await?;
                if !matches!(state(&current)?, Outcome::Scheduled | Outcome::Live)
                    || current.revision != revision
                {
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
                let current = self.lookup(call).await?;
                visible(&watch)?;
                if current.revision < revision {
                    return Err(changed());
                }
                if state(&current)? != Outcome::Scheduled || current.revision != revision {
                    return state(&current);
                }
                observed = Some(current);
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
        visible(&watch)?;
        let rev = self.replace(self.revision, Some(&e), watch.clone()).await?;
        if self.membership.generation.call_visibility.group_epoch() != basis {
            self.replace(rev, None, None).await?;
            return Err(changed());
        }
        self.resolve(e, rev, true, watch, observed).await
    }
    /// Claim exactly this handle's evidence. Unkeyed transitions are *never* reissued here.
    /// End recovery only reads GetGroupCall under current disclosure authority; only a
    /// matching, strictly newer Ended snapshot resolves it. Live is not proof of rollback.
    pub async fn recover(&self) -> Result<Outcome, TinkleError> {
        let _writer = self.membership.writer()?;
        let e = self.pending.clone().ok_or_else(changed)?;
        if matches!(&e.request,Some(Request::Invite(r)) if r.user_ids.len()!=1) {
            return Err(changed());
        }
        let watch = e.call().map(|id| {
            // An invitation can already be terminal on an exact replay.
            // Its original ID is still private and subject to current access.
            if matches!(e.request, Some(Request::Invite(_))) {
                self.membership
                    .generation
                    .call_visibility
                    .watch(CallScope::Review(id))
            } else {
                self.membership.watch(id)
            }
        });
        if !matches!(e.request, Some(Request::End(_))) {
            self.authorize().await?;
        }
        let rev = self.replace(self.revision, Some(&e), watch.clone()).await?;
        self.resolve(e, rev, false, watch, None).await
    }

    // Only a definite rejection of the *first* keyed send rules out a prior remote commit.
    async fn keyed_reply<T>(
        &self,
        rev: i64,
        first: bool,
        result: Result<T, TinkleError>,
    ) -> Result<T, TinkleError> {
        if let Err(e) = &result {
            if first && refused(e) && self.membership.check().is_ok() {
                self.replace(rev, None, None).await?;
            }
        }
        result
    }
    async fn resolve(
        &self,
        mut e: Evidence,
        mut rev: i64,
        first: bool,
        mut watch: Option<Watch>,
        observed: Option<p::GroupCall>,
    ) -> Result<Outcome, TinkleError> {
        self.membership.check()?;
        visible(&watch)?;
        let _repair = super::directory::RepairOnReturn(&self.membership);
        let calls = self.membership.client.calls();
        let outcome = match e.request.as_ref().ok_or_else(invalid)? {
            Request::Create(r) => {
                let id = match e.created_call {
                    Some(id) => id,
                    None => {
                        let reply = if first {
                            calls.create_group_call(r.clone()).await
                        } else {
                            retained::<p::CreateGroupCallResponse>(
                                &self.membership.client,
                                callsservice::CREATE_GROUP_CALL,
                                &r.encode_to_vec(),
                            )
                            .await
                        };
                        let id = self.keyed_reply(rev, first, reply).await?.group_call_id;
                        if id <= 0 {
                            return Err(invalid());
                        }
                        watch = Some(self.membership.watch(id));
                        e.created_call = Some(id);
                        // Retain the accepted ID even when disclosure is withdrawn.
                        rev = self.replace(rev, Some(&e), None).await?;
                        id
                    }
                };
                visible(&watch)?;
                let call = self.lookup(id).await?;
                if call.creator_user_id != self.membership.owner {
                    return Err(invalid());
                }
                // A scheduled call may already have started or terminated. An
                // immediate call cannot be scheduled or cancelled.
                match call.state {
                    Some(p::group_call::State::ScheduledFor(at)) if Some(at) != r.scheduled_for => {
                        return Err(invalid())
                    }
                    Some(p::group_call::State::CancelledAt(_)) if r.scheduled_for.is_none() => {
                        return Err(invalid())
                    }
                    _ => state(&call)?,
                }
            }
            Request::Invite(r) => {
                if !first && self.lookup(r.group_call_id).await?.revision < e.shown_revision {
                    return Err(changed());
                }
                visible(&watch)?;
                let reply = if first {
                    calls.invite_group_call_participants(r.clone()).await
                } else {
                    retained::<p::InviteGroupCallParticipantsResponse>(
                        &self.membership.client,
                        callsservice::INVITE_GROUP_CALL_PARTICIPANTS,
                        &r.encode_to_vec(),
                    )
                    .await
                };
                let ids = self.keyed_reply(rev, first, reply).await?.invitation_ids;
                match ids.as_slice() {
                    [id] if *id > 0 => Outcome::Invited(*id),
                    _ => return Err(invalid()),
                }
            }
            Request::End(r) => {
                // Retained legacy evidence is query-only, regardless of the caller's path.
                let current = self.lookup(r.group_call_id).await?;
                // Even a successful command reply or a newer live snapshot cannot
                // clear uncertainty: an admitted End may still be executing remotely.
                if state(&current)? != Outcome::Ended || current.revision <= e.shown_revision {
                    return Err(changed());
                }
                Outcome::Ended
            }
            request => {
                let id = e.call().ok_or_else(invalid)?;
                let result = match request {
                    Request::Start(r) if first => {
                        calls.start_scheduled_group_call(*r).await.map(|_| ())
                    }
                    Request::Cancel(r) if first => {
                        calls.cancel_scheduled_group_call(*r).await.map(|_| ())
                    }
                    Request::Start(_) | Request::Cancel(_) => Ok(()),
                    _ => return Err(invalid()),
                };
                if self.membership.check().is_err() {
                    result?;
                    return Err(changed());
                }
                // Cancel itself may invalidate the original watch. Require a
                // fresh read for the winner, never replay the transition.
                let read = self.membership.watch(id);
                let current = self.lookup(id).await?;
                let outcome = state(&current)?;
                if observed
                    .as_ref()
                    .is_some_and(|before| !snapshot::follows(before, &current))
                    || current.revision < e.shown_revision
                    || (current.revision == e.shown_revision && outcome != Outcome::Scheduled)
                    || (outcome == Outcome::Scheduled && !result.as_ref().is_err_and(refused))
                {
                    return Err(changed());
                }
                if matches!(outcome, Outcome::Cancelled | Outcome::Ended) {
                    watch = Some(read);
                }
                outcome
            }
        };
        visible(&watch)?;
        if !matches!(e.request, Some(Request::End(_))) {
            self.authorize().await?;
            visible(&watch)?;
        }
        self.replace(rev, None, watch.clone()).await?;
        visible(&watch)?;
        Ok(outcome)
    }
}
