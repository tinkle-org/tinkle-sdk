//! Desktop Rust hosts only. Opt in for the displayed account, present a fresh
//! prompt, then consume it on a deliberate user action. Drop it to dismiss.
//! Never persist or retry a confirmation, including after cancellation.

use super::{CallProgress, Client};
use crate::{group_membership::management::LegacyCheck, CancelToken, ErrorCode, TinkleError};
use prost::Message;
use std::sync::{atomic::Ordering, Arc};
use syntra_core::SyntraError;
use tinkle_sdk_schema::{
    methods::{callsservice::END_GROUP_CALL, helpservice::ACCEPT_TERMS_OF_SERVICE},
    proto::{self as p, group_call::State, room_query_target::Room as WireRoom},
};
use zeroize::Zeroizing;

/// A single attempt. `Err` from a confirmation means the mutation was not sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Outcome {
    /// The server acknowledged acceptance or a newer read verified termination.
    Confirmed,
    /// A definite server refusal, including a negative acceptance response.
    Rejected,
    /// The mutation may have committed. Reconcile by reading, never by resending.
    Uncertain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Room {
    Group(i64),
    Channel(i64),
}

/// Explicit consent to the version the host displayed, not to the latest version.
pub struct AcceptTerms<'a> {
    pub terms_id: &'a str,
}

/// Bound to one ACTIVE Returning connection. Reconnect requires new prompts.
pub struct RestrictedHost {
    client: Client,
    owner: i64,
}

pub struct PendingTerms<'a> {
    host: &'a RestrictedHost,
    terms: p::TermsOfService,
}

pub struct LiveCall<'a> {
    host: &'a RestrictedHost,
    room: Room,
    id: i64,
    revision: u64,
    title: String,
}

impl RestrictedHost {
    /// `expected_owner` is an assertion, not an authority or account selector.
    pub fn opt_in(client: &Client, expected_owner: i64) -> Result<Self, TinkleError> {
        let (epoch, source) = client.transfer_application_fence()?;
        let generation = client.session_generation()?;
        if client
            .bound_transfer_generation()
            .is_some_and(|g| !Arc::ptr_eq(g, &generation))
        {
            return Err(TinkleError::NotConnected("connection retired".into()));
        }
        let client = client
            .for_application_scope(epoch, source)
            .for_session_generation(generation);
        let owner = client.check_owner_read(Some(expected_owner))?;
        Ok(Self { client, owner })
    }

    fn check(&self) -> Result<(), TinkleError> {
        self.client.check_owner_read(Some(self.owner)).map(|_| ())
    }

    /// No pending document means there is nothing to accept.
    pub async fn pending_terms_of_service(&self) -> Result<Option<PendingTerms<'_>>, TinkleError> {
        self.check()?;
        let reply = self
            .client
            .help()
            .get_terms_of_service_update(p::GetTermsOfServiceUpdateRequest {})
            .await?;
        self.check()?;
        let Some(terms) = reply.pending else {
            return Ok(None);
        };
        let invalid = |c: char| c.is_control() || c.is_whitespace();
        let authority = terms
            .url
            .strip_prefix("https://")
            .and_then(|url| url.split(['/', '?', '#']).next());
        if terms.encoded_len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT
            || terms.id.is_empty()
            || terms.id.chars().any(invalid)
            || authority.is_none_or(|host| host.is_empty() || host.contains(['@', '\\']))
            || terms.url.chars().any(invalid)
            || terms.effective_date.trim().is_empty()
            || terms.effective_date.chars().any(char::is_control)
        {
            return Err(TinkleError::Codec("invalid pending terms".into()));
        }
        Ok(Some(PendingTerms { host: self, terms }))
    }

    /// Read the selected room's current management grant and live snapshot.
    /// Creating a call or holding a roster role is not management authority.
    pub async fn review_end_group_call(
        &self,
        room: Room,
        id: i64,
    ) -> Result<LiveCall<'_>, TinkleError> {
        if id <= 0 || !matches!(room, Room::Group(1..) | Room::Channel(1..)) {
            return Err(TinkleError::Configuration("invalid room or call ID".into()));
        }
        self.check()?;
        let allowed = match room {
            Room::Group(id) => {
                let reply = self
                    .client
                    .messages()
                    .get_chats(p::GetChatsRequest { chat_ids: vec![id] })
                    .await?;
                matches!(reply.chats.as_slice(), [chat] if chat.chat_id == id
                    && chat.chat_type() == p::ChatType::Group && chat.owner_id == self.owner)
            }
            Room::Channel(channel_id) => {
                let reply = self
                    .client
                    .channels()
                    .get_participant(p::GetParticipantRequest {
                        channel_id,
                        user_id: self.owner,
                    })
                    .await?;
                reply.participant.is_some_and(|member| {
                    use p::ChannelParticipantRole::{Admin, Owner};
                    let granted = member.role() == Owner
                        || (member.role() == Admin
                            && member.admin_scopes.is_some_and(|s| s.manage_video_chats));
                    granted
                        && member.banned_rights.is_none()
                        && matches!(member.user.and_then(|u| u.user_type),
                            Some(p::user::UserType::Data(u)) if u.id == self.owner
                                && u.deleted != Some(true) && u.bot != Some(true))
                })
            }
        };
        if !allowed {
            return Err(TinkleError::Configuration("not a room call manager".into()));
        }
        let call = self.lookup(room, id).await?;
        if !matches!(call.state, Some(State::StartedAt(_))) {
            return Err(TinkleError::Sync("group call is not live".into()));
        }
        Ok(LiveCall {
            host: self,
            room,
            id,
            revision: call.revision,
            title: call.title,
        })
    }

    async fn lookup(&self, room: Room, id: i64) -> Result<p::GroupCall, TinkleError> {
        self.check()?;
        let reply = self
            .client
            .calls()
            .get_group_call(p::GetGroupCallRequest { group_call_id: id })
            .await?;
        self.check()?;
        let target = match room {
            Room::Group(id) => WireRoom::ChatId(id),
            Room::Channel(id) => WireRoom::ChannelId(id),
        };
        reply
            .group_call
            .filter(|c| {
                c.group_call_id == id
                    && c.target.and_then(|t| t.room) == Some(target)
                    && c.revision > 0
                    && c.title.len() <= 128
            })
            .ok_or_else(|| TinkleError::Codec("invalid group call snapshot".into()))
    }

    // Use the private coordinator entrance, not the public raw or generated unary route.
    async fn submit(
        &self,
        method: &'static str,
        request: impl Message,
        evidence: impl AsyncFnOnce(Vec<u8>) -> Outcome,
    ) -> Result<Outcome, TinkleError> {
        let progress = CallProgress {
            expected_owner: Some(self.owner),
            ..Default::default()
        };
        let budget = self.client.call_budget(30_000)?;
        let result = self
            .client
            .call_initialized_with_budget(
                method,
                Zeroizing::new(request.encode_to_vec()),
                &budget,
                &CancelToken::new(),
                Some(&progress),
                None,
            )
            .await;
        match result {
            Err(e) if !progress.dispatched.load(Ordering::SeqCst) => Err(e),
            Err(e @ TinkleError::Syntra(SyntraError::Rpc { raw_code: None, .. }))
                if !e.is_unknown_outcome()
                    && matches!(
                        e.code(),
                        ErrorCode::PermissionDenied
                            | ErrorCode::Unauthenticated
                            | ErrorCode::NotFound
                            | ErrorCode::FailedPrecondition
                            | ErrorCode::InvalidArgument
                            | ErrorCode::Unimplemented
                    ) =>
            {
                Ok(Outcome::Rejected)
            }
            Ok(bytes) if self.check().is_ok() => Ok(evidence(bytes).await),
            _ => Ok(Outcome::Uncertain),
        }
    }
}

impl PendingTerms<'_> {
    pub fn id(&self) -> &str {
        &self.terms.id
    }

    /// Server-provided document location. Apply host navigation policy before opening.
    pub fn url(&self) -> &str {
        &self.terms.url
    }

    pub fn effective_date(&self) -> &str {
        &self.terms.effective_date
    }

    /// Only call on affirmative consent. Recheck the entire displayed document
    /// identity without trimming, normalizing or silently accepting a replacement.
    pub async fn accept_terms_of_service(
        self,
        consent: AcceptTerms<'_>,
    ) -> Result<Outcome, TinkleError> {
        if consent.terms_id != self.id()
            || !self
                .host
                .pending_terms_of_service()
                .await?
                .is_some_and(|p| p.terms == self.terms)
        {
            return Err(TinkleError::Sync("pending terms changed".into()));
        }
        self.host
            .submit(
                ACCEPT_TERMS_OF_SERVICE,
                p::AcceptTermsOfServiceRequest {
                    terms_id: self.terms.id,
                },
                async |bytes| match bytes.as_slice() {
                    // Only one unambiguous true or false; prost treats any nonzero as true.
                    [8, 1] => Outcome::Confirmed,
                    [] | [8, 0] => Outcome::Rejected,
                    _ => Outcome::Uncertain,
                },
            )
            .await
    }
}

impl LiveCall<'_> {
    pub fn room(&self) -> Room {
        self.room
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn title(&self) -> &str {
        &self.title
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// End for everyone, not Leave. Only invoke after explicit confirmation.
    /// No join, endpoint, or retained request is used to authorize this attempt.
    pub async fn confirm_end_group_call(self) -> Result<Outcome, TinkleError> {
        let client = &self.host.client;
        self.host.check()?;
        let _writer = client
            .group_writer
            .try_lock()
            .map_err(|_| TinkleError::Sync("group membership busy".into()))?;
        if client.sqlite_storage().is_some() {
            let (id, channel) = match self.room {
                Room::Group(id) => (id, false),
                Room::Channel(id) => (id, true),
            };
            let management = client
                .group_membership(self.host.owner)
                .await?
                .management(id, channel, LegacyCheck::Unknown)
                .await?;
            if management.pending() {
                return Err(TinkleError::Sync("unresolved room management".into()));
            }
        }
        let current = self.host.review_end_group_call(self.room, self.id).await?;
        if current.revision != self.revision || current.title != self.title {
            return Err(TinkleError::Sync("group call changed".into()));
        }
        self.host
            .submit(
                END_GROUP_CALL,
                p::EndGroupCallRequest {
                    group_call_id: self.id,
                },
                async |bytes| self.verify_end(&bytes).await,
            )
            .await
    }

    async fn verify_end(&self, bytes: &[u8]) -> Outcome {
        let Ok(reply) = p::EndGroupCallResponse::decode(bytes) else {
            return Outcome::Uncertain;
        };
        // Updates are read hints, not proof of termination.
        let client = &self.host.client;
        if let Ok(mgr) = client.live_mgr().await {
            if let (Some(calls), Ok((epoch, source))) =
                (&mgr.calls, client.transfer_application_fence())
            {
                calls.apply(&reply.updates, epoch, source);
            }
        }
        let Ok(call) = self.host.lookup(self.room, self.id).await else {
            return Outcome::Uncertain;
        };
        if call.revision > self.revision
            && matches!(call.state, Some(State::EndedAt(_)))
            && call.participant_count == 0
        {
            Outcome::Confirmed
        } else {
            Outcome::Uncertain
        }
    }
}
