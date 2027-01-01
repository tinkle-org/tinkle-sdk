//! Single-attempt commands. No mutation replay.
use super::*;
use crate::{cache_read::closed, service_catalog::mutation_response, services::preflight};
use actions::Status;
use p::update::Change;
use tinkle_sdk_schema::methods::{messagesservice as m, MethodInfo, RPC_INVENTORY};

mod boosts;
pub(crate) mod bots;
mod calls;
pub(crate) mod group_calls;
mod payments;
pub(crate) mod rooms;
mod scheduled;
mod social;
pub(crate) mod stickers;
mod workforce;

/// Both public entry points select the same pinned command and request descriptor.
pub(crate) fn command(path: &str) -> Option<&'static MethodInfo> {
    if !matches!(path, m::SEND_MESSAGE | m::SEND_MEDIA | m::SEND_ALBUM)
        && !scheduled::owns(path)
        && !rooms::owns(path)
        && !tinkle_sdk_schema::methods::is_bot_setting(path)
        && !tinkle_sdk_schema::methods::is_boost_snapshot(path)
        && !tinkle_sdk_schema::methods::is_billing_operation(path)
        && !tinkle_sdk_schema::methods::is_direct_call_command(path)
        && !tinkle_sdk_schema::methods::is_call_control(path)
        && !crate::publications::owns(path)
        && !tinkle_sdk_schema::methods::is_social_edit(path)
        && !stickers::owns(path)
        && !workforce::owns(path)
    {
        return None;
    }
    RPC_INVENTORY.iter().find(|rpc| rpc.path == path)
}

/// Generic typed callers must still encode the declared request exactly.
/// Raw callers can supply other legal field orders and explicit defaults.
pub(crate) enum Payload {
    Typed(Vec<u8>),
    Raw(Vec<u8>),
    RetainedRoom(Vec<u8>),
    RetainedCall(Vec<u8>),
    Repair(Vec<u8>, Arc<std::sync::atomic::AtomicBool>),
}

enum Request {
    Send(Box<OutgoingRequest>, bool),
    Schedule(scheduled::Selection),
    Room(rooms::Command),
    Bot(bots::Selection),
    Boost(boosts::Selection),
    Billing(payments::Selection),
    Call(calls::Selection),
    Control(group_calls::Selection),
    Publication(crate::publications::Direct),
    Social(social::Edit),
    Sticker(stickers::Command),
    Workforce(workforce::Selection),
}

fn invalid() -> TinkleError {
    TinkleError::Codec("inconsistent send receipt".into())
}

fn check_status(
    status: &p::SendStatus,
    target: Option<p::Target>,
    keys: &[i64],
    messages: &[p::Message],
    identities: &[p::Update],
) -> Result<(), TinkleError> {
    status.validate().map_err(|_| invalid())?;
    if !actions::send_bound(status, target, keys) {
        return Err(invalid());
    }
    if !messages.is_empty()
        && (messages.len() != status.accepted.len()
            || messages.iter().zip(&status.accepted).any(|(body, slot)| {
                slot.message_id != Some(body.message_id) || slot.album_id != body.album_id
            }))
    {
        return Err(invalid());
    }
    for entry in identities {
        let Some(Change::MessageAccepted(a)) = &entry.change else {
            return Err(invalid());
        };
        if a.target != target
            || !status.accepted.iter().any(|slot| {
                slot.idempotency_key == a.idempotency_key && slot.message_id == Some(a.message_id)
            })
        {
            return Err(invalid());
        }
    }
    Ok(())
}

struct Checked {
    bytes: Vec<u8>,
    bodies: Vec<(i64, i64, Option<i64>)>,
    positives: Vec<p::Update>,
}

/// Only the method result and validated sender identities leave the reply owner.
/// Other updates are consumed internally, never decoded as a second result.
fn validate(
    request: &OutgoingRequest,
    principal: &str,
    file: bool,
    wire: &[u8],
    entries: &[p::Update],
) -> Result<Checked, TinkleError> {
    let mut identities = entries
        .iter()
        .filter(|entry| matches!(entry.change, Some(Change::MessageAccepted(_))))
        .cloned()
        .collect::<Vec<_>>();
    let (target, keys, schedule, mut messages, mut users, mut chats, status) = match request {
        OutgoingRequest::Text(r) => {
            let v = p::SendMessageResponse::decode(wire).map_err(|_| invalid())?;
            (
                r.target,
                vec![r.idempotency_key],
                r.schedule_date,
                v.message.into_iter().collect::<Vec<_>>(),
                v.users,
                v.chats,
                None,
            )
        }
        OutgoingRequest::Media(r) => {
            let v = p::SendMediaResponse::decode(wire).map_err(|_| invalid())?;
            (
                r.target,
                vec![r.idempotency_key],
                r.schedule_date,
                v.message.into_iter().collect(),
                v.users,
                v.chats,
                v.send_status,
            )
        }
        OutgoingRequest::Album(r) => {
            let v = p::SendAlbumResponse::decode(wire).map_err(|_| invalid())?;
            (
                r.target,
                r.items.iter().map(|i| i.idempotency_key).collect(),
                r.schedule_date,
                v.messages,
                v.users,
                v.chats,
                v.send_status,
            )
        }
    };
    if file != status.is_some()
        || schedule.is_some()
            && (!identities.is_empty()
                || matches!(request, OutgoingRequest::Text(_)) && !entries.is_empty())
    {
        return Err(invalid());
    }
    if let Some(s) = &status {
        check_status(s, target, &keys, &messages, &identities)?;
        // The complete status owns album order and per-slot disclosure.
        identities.clear();
    } else if let [key] = keys.as_slice() {
        receipt::identity(target, *key, schedule, messages.first(), &identities)
            .map_err(|_| invalid())?;
    }
    if messages.is_empty() {
        if !users.is_empty() || !chats.is_empty() {
            return Err(invalid());
        }
    } else {
        if !receipt::bodies(request, &messages, schedule)
            || messages.iter().any(|m| {
                m.ttl_period < 0
                    || !crate::chats::engagement::valid_engagement(m)
                    || tinkle_sdk_schema::representations::validate_message_representations(m)
                        .is_err()
                    || m.from_id < 0
                    || (m.from_id == 0
                        && m.scheduled_state != p::MessageScheduledState::Pending as i32)
            })
        {
            return Err(invalid());
        }
        if principal != crate::sync::UNKNOWN_PRINCIPAL {
            receipt::check_sender(principal, &messages).map_err(|_| invalid())?;
        }
    }
    let revoked = messages.iter().any(|m| receipt::revoked(m, entries));
    if revoked {
        messages.clear();
    }
    let bodies = messages
        .iter()
        // Pending jobs have no sequence: they must not match any accepted row.
        .map(|m| (m.message_id, m.accept_seq.unwrap_or(0), m.body_revision))
        .collect();
    let mut positives = vec![];
    if messages.is_empty()
        || messages[0].scheduled_state == p::MessageScheduledState::Pending as i32
    {
        users.clear();
        chats.clear();
    } else {
        let mut seen = std::collections::HashSet::new();
        if users.len() > 512
            || chats.len() > 512
            || users.iter().any(|u| {
                let id = crate::files::user_entity_id(u);
                id <= 0 || !seen.insert(id)
            })
        {
            return Err(invalid());
        }
        seen.clear();
        if chats
            .iter()
            .any(|c| c.chat_id <= 0 || !seen.insert(c.chat_id))
        {
            return Err(invalid());
        }
        for entry in entries {
            match &entry.change {
                Some(Change::UserChanged(v)) => {
                    users.retain(|u| crate::files::user_entity_id(u) != v.user_id)
                }
                Some(Change::PeerBlockChanged(v)) => {
                    users.retain(|u| crate::files::user_entity_id(u) != v.user_id)
                }
                Some(Change::ReconciliationRequired(_)) => {
                    users.clear();
                    chats.clear();
                }
                Some(Change::ChatRemoved(v)) => chats.retain(|c| c.chat_id != v.chat_id),
                _ => (),
            }
            let body = match &entry.change {
                Some(Change::MessageAdded(x)) => &x.message,
                Some(Change::MessageEdited(x)) => &x.message,
                Some(Change::MessageReactionsChanged(x)) => &x.message,
                Some(Change::PollChanged(x)) => &x.message,
                _ => continue,
            };
            let Some(body) = body else { continue };
            if let Some(original) = messages
                .iter()
                .find(|m| m.target == body.target && m.message_id == body.message_id)
            {
                if original != body {
                    return Err(invalid());
                }
                // Never hydrate a partial album or mint file access from a status echo.
                if file {
                    continue;
                }
            } else if body.album_id.is_some()
                && body.target == target
                && body.album_id == messages[0].album_id
            {
                return Err(invalid());
            }
            if !receipt::revoked(body, entries) {
                positives.push(entry.clone());
            }
        }
    }
    let bytes = match request {
        OutgoingRequest::Text(_) => p::SendMessageResponse {
            message: messages.pop(),
            users,
            chats,
            updates: identities,
        }
        .encode_to_vec(),
        OutgoingRequest::Media(_) => p::SendMediaResponse {
            message: messages.pop(),
            users,
            chats,
            updates: identities,
            send_status: status,
        }
        .encode_to_vec(),
        OutgoingRequest::Album(_) => p::SendAlbumResponse {
            messages,
            users,
            chats,
            updates: identities,
            send_status: status,
        }
        .encode_to_vec(),
    };
    Ok(Checked {
        bytes,
        positives,
        bodies,
    })
}

/// A cacheless host can have an ACTIVE enrollment without a cache principal.
/// Bind only this receipt to that enrollment; never install a cache identity.
fn sender(caller: &Client, principal: String) -> Result<String, TinkleError> {
    if !caller
        .bound_transfer_generation()
        .is_some_and(|g| g.returning)
    {
        return Ok(principal);
    }
    if principal == crate::sync::UNKNOWN_PRINCIPAL && caller.sqlite_storage().is_none() {
        let _install = caller.enrollment_lock.try_read().map_err(|_| closed())?;
        let source = caller.trust_source.try_read().map_err(|_| closed())?;
        let crate::TrustSource::Returning { enrollment, .. } = &*source else {
            return Err(closed());
        };
        if caller.owner_gone().is_cancelled() || caller.retirement.has_pending_loss() {
            return Err(closed());
        }
        let owner = enrollment
            .active_user_id
            .filter(|&id| id > 0)
            .ok_or_else(closed)?;
        return Ok(format!("user:{owner}"));
    }
    let owner = principal
        .strip_prefix("user:")
        .and_then(|s| s.parse().ok())
        .ok_or_else(closed)?;
    caller.check_read_owner(owner)?;
    Ok(principal)
}

/// The original scoped call owns withdrawal delivery even when the receipt fails.
pub(crate) async fn call<T>(
    client: &Client,
    command: &'static MethodInfo,
    payload: Payload,
    timeout_ms: u32,
    token: &crate::CancelToken,
    check: impl FnOnce(&[u8]) -> Result<T, TinkleError>,
) -> Result<(Vec<u8>, T), TinkleError> {
    let budget = client.call_budget(timeout_ms)?;
    let method = command.path;
    let channel = tinkle_sdk_schema::methods::is_channel_command(method);
    let sticker = stickers::owns(method);
    let bot = tinkle_sdk_schema::methods::is_bot_setting(method);
    let publication = crate::publications::owns(method);
    let edit = tinkle_sdk_schema::methods::is_social_edit(method);
    let boost = tinkle_sdk_schema::methods::is_boost_snapshot(method);
    let billing = tinkle_sdk_schema::methods::is_billing_operation(method);
    let direct_call = tinkle_sdk_schema::methods::is_direct_call_command(method);
    let control = tinkle_sdk_schema::methods::is_call_control(method);
    let workforce = workforce::owns(method);
    let tracked = channel
        || sticker
        || bot
        || publication
        || edit
        || boost
        || billing
        || direct_call
        || control
        || workforce;
    let scoped = rooms::owns(method) || tracked;
    let bad_request = || TinkleError::Codec("invalid message command".into());
    let retained_call = matches!(payload, Payload::RetainedCall(_));
    let mut handoff = None;
    let (payload, typed, retained) = match payload {
        Payload::Typed(bytes) => (bytes, true, false),
        Payload::RetainedRoom(bytes) if matches!(method, m::CREATE_CHAT | m::START_BOT) => {
            (bytes, true, true)
        }
        Payload::RetainedRoom(_) => return Err(bad_request()),
        Payload::RetainedCall(bytes) if control => (bytes, true, false),
        Payload::RetainedCall(_) => return Err(bad_request()),
        Payload::Repair(bytes, sent)
            if method
                == tinkle_sdk_schema::methods::callsservice::RESTART_GROUP_CALL_CONNECTION =>
        {
            handoff = Some(sent);
            (bytes, true, false)
        }
        Payload::Repair(..) => return Err(bad_request()),
        Payload::Raw(bytes) => {
            if bytes.len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
                return Err(bad_request());
            }
            // Bound the original wire and reject merged selectors before decoding.
            mutation_response::exact_fields(command.input_type, &bytes)
                .map_err(|_| bad_request())?;
            (bytes, false, false)
        }
    };
    let (request, target, encoded) = if scheduled::owns(method) {
        let (selection, target, encoded) = scheduled::Selection::decode(method, &payload)?;
        (Request::Schedule(selection), Some(target), encoded)
    } else if scoped {
        if payload.len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
            return Err(bad_request());
        }
        if typed {
            mutation_response::exact_fields(command.input_type, &payload)?;
        }
        if workforce {
            let (selection, encoded) = workforce::Selection::decode(method, &payload)?;
            (Request::Workforce(selection), None, encoded)
        } else if control {
            let (selection, encoded) =
                group_calls::Selection::decode(method, &payload, retained_call)?;
            (Request::Control(selection), None, encoded)
        } else if direct_call {
            let (selection, encoded) = calls::Selection::decode(method, &payload)?;
            (Request::Call(selection), None, encoded)
        } else if billing {
            let (selection, encoded) = payments::Selection::decode(method, &payload)?;
            (Request::Billing(selection), None, encoded)
        } else if boost {
            let (selection, encoded) = boosts::Selection::decode(method, &payload)?;
            (Request::Boost(selection), None, encoded)
        } else if edit {
            let (selection, encoded) = social::Edit::decode(method, &payload)?;
            (Request::Social(selection), None, encoded)
        } else if publication {
            let (selection, encoded) = crate::publications::Direct::decode(method, &payload)?;
            (Request::Publication(selection), None, encoded)
        } else if bot {
            let (selection, encoded) = bots::Selection::decode(method, &payload)?;
            (Request::Bot(selection), None, encoded)
        } else if sticker {
            let (request, encoded) = stickers::Command::decode(method, &payload)?;
            (Request::Sticker(request), None, encoded)
        } else {
            let (room, encoded) = rooms::Command::decode(method, &payload)?;
            let target = room.target();
            (Request::Room(room), target, encoded)
        }
    } else {
        let request = receipt::decode(method, &payload).map_err(|_| bad_request())?;
        let (_, target, encoded) = request.encode().map_err(|_| bad_request())?;
        let file = actions::is_send(method, &payload).map_err(|_| bad_request())?;
        (
            Request::Send(Box::new(request), file),
            Some(target),
            encoded,
        )
    };
    if typed && encoded != payload {
        return Err(bad_request());
    }
    let mut scope = preflight(&budget, token, client.message_read_scope(method)).await?;
    if let Some(sent) = handoff {
        scope.track_handoff(sent);
    }
    let caller = &scope.caller;
    let mut settings_epoch = if matches!(request, Request::Room(rooms::Command::Settings(_))) {
        let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
        Some(
            generation
                .activity
                .management_changes
                .load(Ordering::SeqCst),
        )
    } else {
        None
    };
    let check_settings = |expected| {
        if let Some(epoch) = expected {
            let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
            if generation
                .activity
                .management_changes
                .load(Ordering::SeqCst)
                != epoch
            {
                return Err(closed());
            }
        }
        Ok(())
    };
    let control_fence = match &request {
        Request::Control(selection) => selection.admit(caller, method)?,
        Request::Call(selection) => selection.presentation_fence(caller)?,
        _ => None,
    };
    let mut billing_fence = match &request {
        Request::Billing(selection) => Some(selection.bind(caller)?),
        _ => None,
    };
    let mut boost_fence = match &request {
        Request::Boost(selection) => Some(selection.bind(caller)?),
        _ => None,
    };
    let bot_fence = match &request {
        Request::Bot(selection) => Some(selection.bind(caller)?),
        _ => None,
    };
    if !matches!(request, Request::Send(..))
        && !caller
            .bound_transfer_generation()
            .is_some_and(|g| g.returning)
    {
        return Err(TinkleError::NotConnected(
            "command requires an authenticated Returning connection".into(),
        ));
    }
    scope
        .read(Box::pin(async {
            let (principal, mut ingress, manifests) = preflight(&budget, token, async {
                let principal = sender(caller, caller.principal().await)?;
                let users = match request {
                    Request::Send(..) => UserIngress::capture(caller).await?,
                    Request::Call(ref selection) => {
                        selection.admit(caller)?;
                        None
                    }
                    Request::Social(ref edit) => {
                        edit.admit(caller).await?;
                        None
                    }
                    Request::Publication(ref selection) => {
                        selection.actor(caller.check_owner_read(None)?)?;
                        None
                    }
                    Request::Schedule(_)
                    | Request::Workforce(_)
                    | Request::Sticker(_)
                    | Request::Bot(_)
                    | Request::Billing(_)
                    | Request::Control(_)
                    | Request::Boost(_) => None,
                    Request::Room(ref room) => {
                        room.actor(&principal)?;
                        if room.carries_users() {
                            UserIngress::capture(caller).await?
                        } else {
                            None
                        }
                    }
                };
                let mut manifests = vec![];
                let ingress = match carriers::Ingress::capture(caller, users).await? {
                    Some(mut i) => {
                        let mut proof = None;
                        if let Some(target) = target {
                            let fence = i.capture_target(target).await?;
                            if channel {
                                let Some(p::target::Kind::ChatId(id)) = target.kind else {
                                    return Err(bad_request());
                                };
                                i.check_channel(id, None).await?;
                            }
                            if matches!(request, Request::Schedule(_)) {
                                manifests =
                                    scheduled::retained(caller, &principal, target, &fence).await?;
                                caller.check_read_owner(i.owner)?;
                            }
                            proof = Some(fence);
                        }
                        if method == m::CANCEL_SCHEDULED_MESSAGES || scoped {
                            i.room_budget = Some(budget.clone());
                        }
                        Some((i, proof))
                    }
                    None => None,
                };
                Ok((principal, ingress, manifests))
            })
            .await?;
            let users = ingress.as_ref().and_then(|(i, _)| i.users.as_ref());
            // Track transport handoff to drain a real loss before the scope closes.
            // Only Channels commands carry a channel target or require channel admission.
            if let Some(fence) = &control_fence {
                fence.check()?;
            }
            // Even a lost response can leave the slot assigned elsewhere.
            if method == tinkle_sdk_schema::methods::boostsservice::APPLY_BOOSTS {
                preflight(&budget, token, caller.withdraw_assignment()).await?;
                if let Some(rooms) = caller
                    .bound_transfer_generation()
                    .and_then(|g| g.activity.boost_status.get())
                {
                    rooms.invalidate_all();
                }
            }
            let mut sticker_repair = if sticker {
                Some(stickers::Repair {
                    generation: caller.bound_transfer_generation().ok_or_else(closed)?,
                    method,
                    armed: true,
                })
            } else {
                None
            };
            let result = if tracked {
                scope
                    .channel_attempt(payload, Client::remaining_timeout_ms(&budget)?, token)
                    .await
            } else {
                caller
                    .call_initialized(
                        method,
                        payload,
                        Client::remaining_timeout_ms(&budget)?,
                        token,
                    )
                    .await
            };
            if let (Some(repair), Err(error)) = (&mut sticker_repair, &result) {
                repair.armed =
                    error.is_unknown_outcome() || error.code() == crate::ErrorCode::Cancelled;
            }
            if result.as_ref().is_err_and(|e| {
                matches!(
                    e.code(),
                    crate::ErrorCode::PermissionDenied
                        | crate::ErrorCode::Unauthenticated
                        | crate::ErrorCode::NotFound
                )
            }) {
                if let Some(g) = caller.bound_transfer_generation() {
                    if settings_epoch.is_some()
                        || matches!(
                            &request,
                            Request::Boost(
                                boosts::Selection::Contributors(_)
                                    | boosts::Selection::Contribution(_)
                                    | boosts::Selection::Status(_)
                            )
                        )
                    {
                        g.activity.fence_management();
                    }
                    if let (Request::Boost(selection), Some(rooms)) =
                        (&request, g.activity.boost_status.get())
                    {
                        match selection {
                            boosts::Selection::Status(target) => rooms.deny(*target),
                            boosts::Selection::Contributors(req) => {
                                rooms.deny_contributors(req.target)
                            }
                            boosts::Selection::Contribution(target) => {
                                rooms.deny_contributors(*target)
                            }
                            _ => (),
                        }
                    }
                    if matches!(
                        method,
                        tinkle_sdk_schema::methods::boostsservice::GET_MY_BOOSTS
                            | tinkle_sdk_schema::methods::paymentsservice::GET_MY_ENTITLEMENTS
                    ) {
                        if let Some(scope) = g.inventory.get() {
                            scope.deny();
                        }
                    }
                }
            }
            // A keyed miss can permit a later explicit retry. It is not
            // authoritative once a concurrent operation has retired the read.
            if result
                .as_ref()
                .is_err_and(|e| e.code() == crate::ErrorCode::NotFound)
            {
                if let Some(fence) = &boost_fence {
                    caller.check_owner_read(None)?;
                    fence.check()?;
                }
                if let Some(fence) = &billing_fence {
                    if let Some((i, _)) = &ingress {
                        let incarnation =
                            preflight(&budget, token, caller.dialog_incarnation(i.owner)).await?;
                        if incarnation != Some(i.proof.incarnation()) {
                            return Err(closed());
                        }
                        caller.check_read_owner(i.owner)?;
                    }
                    caller.check_owner_read(None)?;
                    let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
                    if !caller.session_state.active_on(generation) || token.is_cancelled() {
                        return Err(closed());
                    }
                    fence.check()?;
                }
            }
            if method == tinkle_sdk_schema::methods::paymentsservice::GET_MY_ENTITLEMENTS
                && result.as_ref().is_err_and(|e| {
                    matches!(
                        e.code(),
                        crate::ErrorCode::NotFound
                            | crate::ErrorCode::PermissionDenied
                            | crate::ErrorCode::Unauthenticated
                    )
                })
            {
                if let Some(fence) = &billing_fence {
                    fence.withdraw_coverage();
                }
            }
            let raw = directory::received(method, result, users).map_err(|mut error| {
                if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) =
                    &mut error
                {
                    *message = "message command failed".into();
                }
                error
            })?;
            let mut entries = Vec::new();
            let decision = match request {
                Request::Workforce(selection) => selection.validate(command, &raw, &mut entries),
                Request::Control(selection) => {
                    selection.validate(command, caller, &raw, &mut entries)
                }
                Request::Call(selection) => selection.validate(command, caller, &raw, &mut entries),
                Request::Billing(selection) => selection.validate(
                    command,
                    &raw,
                    &mut entries,
                    billing_fence.as_mut().ok_or_else(closed)?,
                ),
                Request::Boost(selection) => selection.validate(
                    command,
                    &raw,
                    &mut entries,
                    boost_fence.as_mut().ok_or_else(closed)?,
                ),
                Request::Social(edit) => {
                    // Even a receipt without siblings invalidates held reads.
                    // Only a fresh disclosure may change the visible state.
                    caller
                        .bound_transfer_generation()
                        .ok_or_else(closed)?
                        .daily_revision
                        .fetch_add(1, Ordering::SeqCst);
                    edit.validate(method, &raw, &mut entries)
                }
                Request::Publication(selection) => {
                    let receipt = selection.validate(method, &raw, &mut entries);
                    rooms::repair_body_hints(&mut entries, receipt.is_ok());
                    receipt.map(|bytes| Checked {
                        bytes,
                        positives: vec![],
                        bodies: vec![],
                    })
                }
                Request::Bot(selection) => selection.validate(command, caller, &raw, &mut entries),
                Request::Sticker(command) => {
                    let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
                    command.validate(method, &principal, generation, &raw, &mut entries)
                }
                Request::Schedule(selection) => {
                    selection.validate(&principal, &manifests, raw, &mut entries)
                }
                Request::Send(request, file) => {
                    mutation_response::send_receipt(method, &raw, &mut entries)
                        .and_then(|wire| validate(&request, &principal, file, &wire, &entries))
                        .inspect_err(|_| directory::retain_rejected(method, Some(&raw), users))
                }
                Request::Room(room) => {
                    let owner = room.actor(&principal)?;
                    let result = room
                        .validate(method, owner, &raw, &mut entries)
                        .inspect_err(|_| directory::retain_rejected(method, Some(&raw), users));
                    if settings_epoch.is_none() {
                        rooms::repair(caller, &mut entries, owner, result.is_ok())?;
                    }
                    if let Some((i, _)) = &mut ingress {
                        if matches!(room, rooms::Command::InviteChannel(_))
                            && entries.iter().any(rooms::roster_hint)
                        {
                            // The invitation outcome is independent of current
                            // membership. Do not publish its profile sidecars.
                            i.users = None;
                        }
                        i.repair_rooms =
                            result.is_ok() && matches!(room, rooms::Command::Acknowledge(_));
                    }
                    result
                }
            };
            if let Some(repair) = &mut sticker_repair {
                repair.armed = decision.is_err();
            }
            if method == tinkle_sdk_schema::methods::paymentsservice::GET_MY_ENTITLEMENTS
                && decision.is_err()
            {
                if let Some(fence) = &billing_fence {
                    fence.withdraw_coverage();
                }
            }
            if !billing && !entries.is_empty() {
                caller
                    .bound_transfer_generation()
                    .ok_or_else(closed)?
                    .billing_hint(&entries);
            }
            if !entries.is_empty() {
                if let Some(scope) = caller
                    .bound_transfer_generation()
                    .and_then(|g| g.inventory.get())
                {
                    scope.hints(&entries);
                }
                let visibility = &caller
                    .bound_transfer_generation()
                    .ok_or_else(closed)?
                    .call_visibility;
                visibility.observe(&entries);
                if method != tinkle_sdk_schema::methods::callsservice::START_CALL_PRESENTATION {
                    visibility.share_changes(&entries);
                }
            }
            // Creation first names the room in its validated receipt. Keep
            // disclosure errors pending until independent negatives are owned.
            let decision = decision.and_then(|checked| {
                let receipt = rooms::disclosure(method, &checked.bytes, target)?;
                if channel {
                    if receipt.as_ref().is_some_and(|r| r.withheld_management) {
                        // Invalidate held privileged reads, even on a successful
                        // response. Never adopt a concurrent revocation's epoch.
                        let g = caller.bound_transfer_generation().ok_or_else(closed)?;
                        let prior = g.activity.management_changes.fetch_add(1, Ordering::SeqCst);
                        if settings_epoch == Some(prior) {
                            settings_epoch = Some(prior.wrapping_add(1));
                        }
                    }
                    if let (Some((i, _)), Some(id)) =
                        (&mut ingress, receipt.as_ref().and_then(|r| r.room))
                    {
                        i.proof.track_reply_room(id);
                    }
                }
                Ok((checked, receipt))
            });
            if let Some((i, _)) = &ingress {
                entries.retain(|entry| {
                    crate::response_updates::valid_action_sibling(i.owner, entry)
                        && !matches!(entry.change, Some(Change::MessageAccepted(_)))
                });
                if let Some(worker) = i.withdraw(&mut entries)? {
                    preflight(&budget, token, async {
                        worker.await.map_err(|_| closed())?
                    })
                    .await?;
                }
            } else if (method == m::CANCEL_SCHEDULED_MESSAGES || scoped) && !entries.is_empty() {
                let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
                preflight(
                    &budget,
                    token,
                    crate::service_catalog::route_domain_hints(caller, generation, &entries),
                )
                .await?;
            }
            let (
                Checked {
                    bytes,
                    positives,
                    bodies,
                },
                receipt,
            ) = decision?;
            if method == tinkle_sdk_schema::methods::callsservice::DELETE_CALL_HISTORY {
                caller.commit_history_deletion(&bytes).await?;
            }
            if let Some(fence) = &boost_fence {
                preflight(&budget, token, fence.confirm_floor()).await?;
            }
            let disclosed = receipt.as_ref().map_or(&bytes, |r| &r.bytes);
            let check = |bytes: &[u8]| {
                check_settings(settings_epoch)?;
                if let Some(fence) = &control_fence {
                    fence.check()?;
                }
                if let Some(fence) = &billing_fence {
                    fence.check()?;
                }
                if let Some(fence) = &boost_fence {
                    fence.check()?;
                }
                check(bytes)
            };
            let value = if let Some((mut i, fence)) = ingress {
                let users = i.users.take();
                let current = async || {
                    if let Some(profile) = caller
                        .bound_transfer_generation()
                        .and_then(|g| g.profile.get())
                    {
                        profile.negative_ready().await?;
                    }
                    if let (Some(target), Some(fence)) = (target, fence.as_ref()) {
                        i.check_target(fence, &bodies).await?;
                        if bodies.is_empty()
                            && (scheduled::owns(method)
                                || method == m::ADD_CHAT_PARTICIPANT
                                || receipt.is_some() && channel)
                            && i.capture_target(target).await?.generation() != fence.generation()
                        {
                            return Err(closed());
                        }
                    } else if caller.dialog_incarnation(i.owner).await?
                        != Some(i.proof.incarnation())
                    {
                        return Err(closed());
                    }
                    if let Some(id) = receipt.as_ref().and_then(|r| r.room) {
                        if channel {
                            i.check_channel(id, receipt.as_ref().and_then(|r| r.channel_kind))
                                .await?;
                        }
                        let origin = i.proof.clone();
                        let db = caller.sqlite_storage().ok_or_else(closed)?;
                        crate::cache_read::read_db(move || origin.check_reply_room(&db, id))
                            .await?;
                    }
                    if !bodies.is_empty() || receipt.is_some() {
                        caller.cache_read_admission(method, &principal)?;
                    }
                    if let Some(fence) = &bot_fence {
                        fence.check()?;
                    }
                    caller.check_read_owner(i.owner)
                };
                // Even the generic caller's decoder must not see a stale body.
                preflight(&budget, token, current()).await?;
                let value = check(disclosed)?;
                preflight(&budget, token, async {
                    if !positives.is_empty() {
                        crate::service_catalog::route_action_reply(
                            caller,
                            (i.owner, i.proof.clone()),
                            positives,
                            true,
                        )
                        .await?;
                        current().await?;
                    }
                    if users.is_some() {
                        // A retained operation still has a SQLite settlement ahead.
                        // Keep missing IDs, never publish its optional profile bodies.
                        let carrier = if retained { disclosed } else { &bytes };
                        directory::finish(caller, method, &encoded, carrier, users).await;
                    }
                    current().await
                })
                .await?;
                value
            } else {
                let current = async || {
                    if sender(caller, caller.principal().await)? != principal {
                        return Err(closed());
                    }
                    Ok(())
                };
                if scheduled::owns(method) || tracked {
                    preflight(&budget, token, current()).await?;
                    let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
                    if !caller.session_state.active_on(generation) {
                        return Err(closed());
                    }
                }
                if let Some(fence) = &bot_fence {
                    fence.check()?;
                }
                let value = check(disclosed)?;
                preflight(&budget, token, current()).await?;
                value
            };
            // The final scope check can complete in the same poll as cancellation.
            check_settings(settings_epoch)?;
            if let Some(fence) = &control_fence {
                fence.check()?;
            }
            if let Some(fence) = &billing_fence {
                fence.check()?;
            }
            if let Some(fence) = &boost_fence {
                fence.check()?;
            }
            if let Some(fence) = &bot_fence {
                fence.check()?;
            }
            budget.check().map_err(|_| {
                syntra_core::SyntraError::DeadlineExceeded("send budget elapsed".into())
            })?;
            if token.is_cancelled() {
                return Err(syntra_core::SyntraError::Cancelled("send cancelled".into()).into());
            }
            Ok((receipt.map_or(bytes, |r| r.bytes), value))
        }))
        .await
}
