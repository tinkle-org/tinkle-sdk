//! A stable acceptance revision and the caller's current inventory are different facts.
use super::*;
use crate::liveness::LiveGeneration;
use p::{apply_boosts_request::Assignment, room_query_target::Room};
use std::time::{SystemTime, UNIX_EPOCH};
use tinkle_sdk_schema::methods::boostsservice as b;

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid boost selector or receipt".into())
}

fn valid_room(target: &p::RoomQueryTarget) -> bool {
    matches!(target.room, Some(Room::ChatId(1..) | Room::ChannelId(1..)))
}

pub(super) enum Selection {
    Apply(p::ApplyBoostsRequest),
    Inventory,
    Status(Option<p::RoomQueryTarget>),
    Configuration,
    Contributors(p::ListBoostsRequest),
    Contribution(Option<p::RoomQueryTarget>),
}

pub(super) struct Fence<'a> {
    generation: &'a LiveGeneration,
    read_at: Option<u64>,
    expires: Option<i64>,
    management: Option<u64>,
    observed: Option<(tinkle_sdk_storage::boosts::Room, u64)>,
    projecting: bool,
}

impl Fence<'_> {
    pub(super) async fn confirm_floor(&self) -> Result<(), TinkleError> {
        if let (false, Some((room, revision)), Some(scope)) = (
            self.projecting,
            self.observed,
            self.generation.activity.boost_status.get(),
        ) {
            scope.observe_direct(room, revision).await?;
        }
        Ok(())
    }

    fn observe(
        &mut self,
        target: Option<p::RoomQueryTarget>,
        revision: u64,
    ) -> Result<(), TinkleError> {
        let room = crate::chats::boost_selector(target).ok_or_else(invalid)?;
        self.observed = Some((room, revision));
        self.check()?;
        if !self.projecting {
            self.generation
                .activity
                .check_boost_revision(room, revision, true)?;
            if let Some(rooms) = self.generation.activity.boost_status.get() {
                rooms.changed(room, revision);
            }
        }
        Ok(())
    }

    pub(super) fn check(&self) -> Result<(), TinkleError> {
        if self.read_at.is_some_and(|before| {
            self.generation.boost_writers.load(Ordering::SeqCst) != 0
                || before != self.generation.boost_changes.load(Ordering::SeqCst)
        }) {
            return Err(TinkleError::Sync(
                "boost snapshot changed during read".into(),
            ));
        }
        if let Some((room, revision)) = self.observed {
            let activity = &self.generation.activity;
            if !self.projecting
                && activity
                    .boost_status
                    .get()
                    .is_some_and(|s| !s.accepts_direct(room, revision))
            {
                return Err(closed());
            }
            if self
                .management
                .is_some_and(|n| n != activity.management_changes.load(Ordering::SeqCst))
            {
                return Err(closed());
            }
            activity.check_boost_revision(room, revision, false)?;
        }
        if let Some(end) = self.expires {
            if end <= 0
                || !SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .is_ok_and(|now| now.as_secs() < end as u64)
            {
                return Err(TinkleError::Sync("boost slot expired".into()));
            }
        }
        Ok(())
    }
}

impl Drop for Fence<'_> {
    fn drop(&mut self) {
        if self.read_at.is_none() {
            // A lost reply may still have changed the old and new room. No
            // inventory, hint or membership is inferred from this local fence.
            self.generation.boost_changes.fetch_add(1, Ordering::SeqCst);
            self.generation.boost_writers.fetch_sub(1, Ordering::SeqCst);
            if let Some(rooms) = self.generation.activity.boost_status.get() {
                rooms.invalidate_all();
            }
            if let Some(scope) = self.generation.inventory.get() {
                scope.refresh();
            }
        }
    }
}

impl Selection {
    pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        match method {
            b::APPLY_BOOSTS => {
                let req = p::ApplyBoostsRequest::decode(bytes).map_err(|_| invalid())?;
                if !tinkle_sdk_schema::sync::session_id(&req.request_id)
                    || req.expected_revision == 0
                {
                    return Err(invalid());
                }
                match req.assignment {
                    Some(Assignment::Target(t)) if valid_room(&t) => (),
                    Some(Assignment::Release(())) => (),
                    _ => return Err(invalid()),
                };
                let encoded = req.encode_to_vec();
                Ok((Self::Apply(req), encoded))
            }
            b::GET_MY_BOOSTS if bytes.is_empty() => Ok((Self::Inventory, vec![])),
            b::GET_BOOST_CONFIGURATION if bytes.is_empty() => Ok((Self::Configuration, vec![])),
            b::LIST_BOOSTS => {
                let req = p::ListBoostsRequest::decode(bytes).map_err(|_| invalid())?;
                if !req.target.as_ref().is_some_and(valid_room) || req.page_size > 100 {
                    return Err(invalid());
                }
                let encoded = req.encode_to_vec();
                Ok((Self::Contributors(req), encoded))
            }
            b::GET_USER_BOOSTS => {
                let req = p::GetUserBoostsRequest::decode(bytes).map_err(|_| invalid())?;
                if !req.target.as_ref().is_some_and(valid_room) || req.user_id <= 0 {
                    return Err(invalid());
                }
                Ok((Self::Contribution(req.target), req.encode_to_vec()))
            }
            b::GET_BOOST_STATUS => {
                let req = p::GetBoostStatusRequest::decode(bytes).map_err(|_| invalid())?;
                if !req.target.as_ref().is_some_and(valid_room) {
                    return Err(invalid());
                }
                Ok((Self::Status(req.target), req.encode_to_vec()))
            }
            _ => Err(invalid()),
        }
    }

    pub(super) fn bind<'a>(&self, caller: &'a Client) -> Result<Fence<'a>, TinkleError> {
        caller.check_owner_read(None)?;
        let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
        let read_at = if matches!(self, Self::Apply(..)) {
            generation
                .boost_writers
                .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                .map_err(|_| TinkleError::Sync("boost assignment in progress".into()))?;
            None
        } else {
            Some(generation.boost_changes.load(Ordering::SeqCst))
        };
        let fence = Fence {
            generation,
            read_at,
            expires: None,
            management: matches!(self, Self::Contributors(_) | Self::Contribution(_)).then(|| {
                generation
                    .activity
                    .management_changes
                    .load(Ordering::SeqCst)
            }),
            observed: None,
            projecting: caller.boost_projection.is_some(),
        };
        fence.check()?;
        Ok(fence)
    }

    pub(super) fn validate(
        self,
        rpc: &MethodInfo,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
        fence: &mut Fence<'_>,
    ) -> Result<Checked, TinkleError> {
        let wire = match self {
            Self::Apply(..) => mutation_response::action_receipt(rpc.path, raw, entries),
            _ => mutation_response::exact_fields(rpc.output_type, raw).map(|()| raw.to_vec()),
        };
        let receipt = wire.and_then(|wire| {
            let inventory = match self {
                Self::Apply(request) => {
                    let reply = p::ApplyBoostsResponse::decode(&*wire).map_err(|_| invalid())?;
                    let expected = request.expected_revision;
                    #[cfg(tinkle_boost_rejection)]
                    if let Some(rejection) = &reply.stale_first_execution {
                        // Only the explicit negative outcome can release a lost
                        // command. Check the original envelope, not filtered siblings.
                        if rejection.request_id != request.request_id
                            || rejection.expected_revision != expected
                            || !mutation_response::sole_message(raw, 4)
                        {
                            return Err(invalid());
                        }
                        return Ok(wire);
                    }
                    let target = match request.assignment.ok_or_else(invalid)? {
                        Assignment::Target(target) => Some(target),
                        Assignment::Release(()) => None,
                    };
                    let current = reply.my_boosts.ok_or_else(invalid)?;
                    if reply.accepted_revision < expected
                        || current.revision < reply.accepted_revision
                    {
                        return Err(invalid());
                    }
                    // At acceptance the slot must exist, even on a release.
                    // Later expiry or a move must not undo the original receipt.
                    if current.revision == reply.accepted_revision
                        && current.slot.ok_or_else(invalid)?.target != target
                    {
                        return Err(invalid());
                    }
                    current
                }
                Self::Inventory => p::GetMyBoostsResponse::decode(&*wire)
                    .map_err(|_| invalid())?
                    .my_boosts
                    .ok_or_else(invalid)?,
                Self::Configuration => {
                    let reply =
                        p::GetBoostConfigurationResponse::decode(&*wire).map_err(|_| invalid())?;
                    if !(1..=5).contains(&reply.extra_shared_pins) {
                        return Err(invalid());
                    }
                    return Ok(wire);
                }
                Self::Contribution(target) => {
                    let reply = p::GetUserBoostsResponse::decode(&*wire).map_err(|_| invalid())?;
                    if reply.revision == 0 {
                        return Err(invalid());
                    }
                    fence.observe(target, reply.revision)?;
                    return Ok(wire);
                }
                Self::Contributors(mut req) => {
                    let page = p::ListBoostsResponse::decode(&*wire).map_err(|_| invalid())?;
                    let limit = if req.page_size == 0 {
                        50
                    } else {
                        req.page_size
                    };
                    if page.revision == 0
                        || page.user_ids.len() > limit as usize
                        || page.user_ids.first().is_some_and(|id| *id <= 0)
                        || page.user_ids.windows(2).any(|pair| pair[0] >= pair[1])
                        || (!page.next_page_token.is_empty()
                            && page.next_page_token == req.page_token)
                    {
                        return Err(invalid());
                    }
                    // Only return a continuation usable with the original room and page size.
                    req.page_token = page.next_page_token;
                    if req.encoded_len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
                        return Err(invalid());
                    }
                    fence.observe(req.target, page.revision)?;
                    return Ok(wire);
                }
                Self::Status(target) => {
                    let reply = p::GetBoostStatusResponse::decode(&*wire).map_err(|_| invalid())?;
                    if reply.revision == 0 || reply.shared_pin_limit == 0 {
                        return Err(invalid());
                    }
                    fence.observe(target, reply.revision)?;
                    return Ok(wire);
                }
            };
            if inventory.revision == 0 {
                return Err(invalid());
            }
            if let Some(slot) = inventory.slot {
                if !slot.target.as_ref().is_none_or(valid_room) || slot.expires_at <= 0 {
                    return Err(invalid());
                }
                fence.expires = Some(slot.expires_at);
                fence.check()?;
            }
            if fence.read_at.is_none() {
                if let Some(scope) = fence.generation.inventory.get() {
                    scope.invalidate(inventory.revision, 0);
                }
            }
            Ok(wire)
        });
        rooms::repair_body_hints(entries, receipt.is_ok());
        Ok(Checked {
            bytes: receipt?,
            positives: vec![],
            bodies: vec![],
        })
    }
}
