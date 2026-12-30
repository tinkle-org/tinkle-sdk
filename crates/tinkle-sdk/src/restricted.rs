//! Desktop Rust hosts only. Opt in for the displayed account, present a fresh
//! prompt, then consume it on a deliberate user action. Drop it to dismiss.
//! Never persist or retry a confirmation, including after cancellation.

use super::{CallProgress, Client};
use crate::{
    cache_read::{closed, read_db},
    call_updates::Watch,
    direct_calls::control::timestamp_ms,
    group_membership::management::LegacyCheck,
    service_catalog::{mutation_response, route_domain_hints},
    services::preflight,
    CancelToken, ErrorCode, TinkleError,
};
use prost::Message;
use std::sync::{atomic::Ordering, Arc};
use syntra_core::SyntraError;
use tinkle_sdk_schema::{
    methods::{
        callsservice::END_GROUP_CALL, channelsservice::GET_PARTICIPANT,
        helpservice::ACCEPT_TERMS_OF_SERVICE, messagesservice::GET_CHATS, RPC_INVENTORY,
    },
    proto::{self as p, group_call::State, room_query_target::Room as WireRoom, update::Change},
};
use tinkle_sdk_storage::DialogCacheFence;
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
    snapshot: p::GroupCall,
    proof: Option<DialogCacheFence>,
    watch: Watch,
}

impl Room {
    fn id(self) -> i64 {
        match self {
            Self::Group(id) | Self::Channel(id) => id,
        }
    }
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
        let watch = self
            .client
            .bound_transfer_generation()
            .ok_or_else(closed)?
            .call_visibility
            .watch_group(id);
        watch.check()?;
        let budget = self.client.call_budget(30_000)?;
        let mut proof = preflight(
            &budget,
            &CancelToken::new(),
            self.client.capture_profile_reply_scope(self.owner),
        )
        .await?
        .map(|(_, proof)| proof);
        if let Some(proof) = &mut proof {
            proof.track_reply_room(room.id());
        }
        let allowed = match room {
            Room::Group(id) => {
                let reply: p::GetChatsResponse = self
                    .read_exact(GET_CHATS, p::GetChatsRequest { chat_ids: vec![id] })
                    .await?;
                matches!(reply.chats.as_slice(), [chat] if chat.chat_id == id
                    && chat.chat_type() == p::ChatType::Group && chat.owner_id == self.owner)
            }
            Room::Channel(channel_id) => {
                let reply: p::GetParticipantResponse = self
                    .read_exact(
                        GET_PARTICIPANT,
                        p::GetParticipantRequest {
                            channel_id,
                            user_id: self.owner,
                        },
                    )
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
        watch.check()?;
        let call = self.lookup(room, id).await?;
        if !matches!(call.state, Some(State::StartedAt(_))) {
            return Err(TinkleError::Sync("group call is not live".into()));
        }
        let review = LiveCall {
            host: self,
            room,
            id,
            snapshot: call,
            proof,
            watch,
        };
        review.check_room().await?;
        review.watch.check()?;
        Ok(review)
    }

    // Inspect the original room response before a decoder can merge two grants.
    async fn read_exact<T: Message + Default>(
        &self,
        method: &'static str,
        request: impl Message,
    ) -> Result<T, TinkleError> {
        let progress = CallProgress {
            expected_owner: Some(self.owner),
            ..Default::default()
        };
        let bytes = self
            .client
            .call_initialized_with_budget(
                method,
                Zeroizing::new(request.encode_to_vec()),
                &self.client.call_budget(30_000)?,
                &CancelToken::new(),
                Some(&progress),
                None,
            )
            .await?;
        self.check()?;
        let rpc = RPC_INVENTORY
            .iter()
            .find(|rpc| rpc.path == method)
            .ok_or_else(closed)?;
        mutation_response::exact_fields(rpc.output_type, &bytes)?;
        T::decode(bytes.as_slice()).map_err(|_| TinkleError::Codec("invalid call review".into()))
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
                !reply.start_reminder_enabled
                    && reply.last_participant_id >= 0
                    && c.group_call_id == id
                    && c.target.and_then(|t| t.room) == Some(target)
                    && valid_snapshot(c)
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

fn valid_snapshot(call: &p::GroupCall) -> bool {
    let Some(created) = call.created_at else {
        return false;
    };
    let at = match call.state {
        Some(State::StartedAt(t)) => t,
        Some(State::EndedAt(t)) if call.participant_count == 0 => t,
        _ => return false,
    };
    call.revision > 0
        && call.creator_user_id > 0
        && call.participants_revision > 0
        && call.title.len() <= 128
        && call.settings.is_some()
        && matches!(call.media_kind, 1 | 2)
        && timestamp_ms(created).is_ok()
        && timestamp_ms(at).is_ok()
        && (at.seconds, at.nanos) >= (created.seconds, created.nanos)
}

// A cancelled confirmation may leave a withdrawal worker, never an End worker.
struct Delivery {
    _permit: tokio::sync::OwnedSemaphorePermit,
    _producer: Option<super::self_profile::AccountProducer>,
    budget: syntra_runtime::elapsed::ElapsedDeadline,
}

impl LiveCall<'_> {
    pub fn room(&self) -> Room {
        self.room
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn title(&self) -> &str {
        &self.snapshot.title
    }

    pub fn revision(&self) -> u64 {
        self.snapshot.revision
    }

    async fn check_room(&self) -> Result<(), TinkleError> {
        let client = &self.host.client;
        if let Some(proof) = &self.proof {
            let generation = client.bound_transfer_generation().ok_or_else(closed)?;
            if generation
                .account_incarnation
                .get()
                .is_some_and(|&n| n != proof.incarnation())
            {
                return Err(closed());
            }
            if generation.profile.get().is_some() {
                super::self_profile::account_scope(client, self.host.owner).await?;
            }
            let proof = proof.clone();
            let room = self.room.id();
            let db = client.sqlite_storage().ok_or_else(closed)?;
            read_db(move || proof.check_reply_room(&db, room)).await?;
            client.cache_read_admission(GET_CHATS, &format!("user:{}", self.host.owner))?;
        }
        self.host.check()
    }

    /// End for everyone, not Leave. Only invoke after explicit confirmation.
    /// No join, endpoint, or retained request is used to authorize this attempt.
    pub async fn confirm_end_group_call(self) -> Result<Outcome, TinkleError> {
        let client = &self.host.client;
        self.watch.check()?;
        self.check_room().await?;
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
        if current.snapshot != self.snapshot {
            return Err(TinkleError::Sync("group call changed".into()));
        }
        self.check_room().await?;
        self.watch.check()?;
        let delivery = Delivery {
            _permit: client
                .photo_deliveries
                .clone()
                .try_acquire_owned()
                .map_err(|_| TinkleError::Sync("call delivery busy".into()))?,
            _producer: client.account_producer()?,
            budget: client.call_budget(30_000)?,
        };
        // A lost reply or dropped waiter cannot keep a second old prompt
        // (or a previously admitted private endpoint) usable.
        client
            .bound_transfer_generation()
            .ok_or_else(closed)?
            .call_visibility
            .revoke(p::call_reference::Kind::GroupCallId(self.id));
        self.host
            .submit(
                END_GROUP_CALL,
                p::EndGroupCallRequest {
                    group_call_id: self.id,
                },
                async |bytes| self.verify_end(&bytes, delivery).await,
            )
            .await
    }

    async fn verify_end(&self, bytes: &[u8], delivery: Delivery) -> Outcome {
        let mut entries = Vec::new();
        let receipt = mutation_response::action_receipt(END_GROUP_CALL, bytes, &mut entries);
        entries.retain(|u| {
            crate::response_updates::valid_action_sibling(self.host.owner, u)
                && !matches!(u.change, Some(Change::MessageAccepted(_)))
        });
        let Some(generation) = self.host.client.bound_transfer_generation() else {
            return Outcome::Uncertain;
        };
        generation.call_visibility.observe(&entries);
        // Never use prost's merged list as authority. The response has no
        // receipt fields, and a scalar in place of updates is not an empty ack.
        let valid = receipt.is_ok_and(|wire| wire.is_empty())
            && p::EndGroupCallResponse::decode(bytes).is_ok();
        let hints = entries
            .iter()
            .filter_map(|u| match &u.change {
                Some(Change::GroupCallChanged(v)) => {
                    v.group_call.as_ref().filter(|c| c.group_call_id == self.id)
                }
                _ => None,
            })
            .cloned()
            .collect::<Vec<_>>();
        let roster = entries
            .iter()
            .filter_map(|u| match &u.change {
                Some(Change::GroupCallParticipantsChanged(v)) if v.group_call_id == self.id => {
                    Some(v.participants_revision)
                }
                _ => None,
            })
            .max()
            .unwrap_or(0);
        if self.withdraw(entries, delivery).await.is_err()
            || !valid
            || self.check_room().await.is_err()
        {
            return Outcome::Uncertain;
        }
        // An End hint itself retires prior watches. This independent read must
        // not survive a subsequent access withdrawal.
        let read = generation.call_visibility.watch_group(self.id);
        let Ok(call) = self.host.lookup(self.room, self.id).await else {
            return Outcome::Uncertain;
        };
        if call.revision > self.revision()
            && matches!(call.state, Some(State::EndedAt(_)))
            && call.participant_count == 0
            && self.matches_end(&call)
            && call.participants_revision >= roster
            && hints
                .iter()
                .all(|hint| hint == &call || hint == &self.snapshot)
            && self.check_room().await.is_ok()
            && read.check().is_ok()
        {
            generation
                .call_visibility
                .revoke(p::call_reference::Kind::GroupCallId(self.id));
            Outcome::Confirmed
        } else {
            Outcome::Uncertain
        }
    }

    fn matches_end(&self, call: &p::GroupCall) -> bool {
        let (Some(State::StartedAt(start)), Some(State::EndedAt(end))) =
            (self.snapshot.state, call.state)
        else {
            return false;
        };
        call.creator_user_id == self.snapshot.creator_user_id
            && call.media_kind == self.snapshot.media_kind
            && call.created_at == self.snapshot.created_at
            && (end.seconds, end.nanos) >= (start.seconds, start.nanos)
            && call.participants_revision >= self.snapshot.participants_revision
            && (self.snapshot.participant_count == 0
                || call.participants_revision > self.snapshot.participants_revision)
    }

    async fn withdraw(
        &self,
        mut entries: Vec<p::Update>,
        delivery: Delivery,
    ) -> Result<(), TinkleError> {
        let client = &self.host.client;
        let generation = client.bound_transfer_generation().ok_or_else(closed)?;
        let Some(proof) = &self.proof else {
            return route_domain_hints(client, generation, &entries).await;
        };
        let proof = (self.host.owner, proof.clone());
        let negatives = client.retain_profile_reply_withdrawals(proof.0, &mut entries)?;
        if negatives.is_empty() {
            return Ok(());
        }
        let rooms = crate::response_updates::PhotoRooms {
            removed: negatives
                .iter()
                .filter(|u| matches!(u.change, Some(Change::ChatRemoved(_))))
                .cloned()
                .collect(),
            ..Default::default()
        };
        let barrier = client.guard_room_withdrawals(&negatives, Some(&rooms));
        let worker = client.background_clone();
        let budget = delivery.budget.clone();
        let task = tokio::spawn(async move {
            let keep = delivery;
            if rooms.removed.is_empty() {
                worker
                    .deliver_profile_reply_withdrawals(proof, &negatives, barrier)
                    .await
            } else {
                worker
                    .deliver_photo_room_reply(proof, &negatives, barrier, rooms, &keep.budget)
                    .await
            }
        });
        preflight(&budget, &generation.closed, async {
            task.await.map_err(|_| closed())?
        })
        .await
    }
}
