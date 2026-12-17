//! Explicit ordinary network carriers at the pinned application boundary.
//! Cached entities, auth projections, workforce records and hints are not sources.
use super::*;
use tinkle_sdk_schema::methods::{channelsservice as c, messagesservice as m};

#[cfg(test)]
#[path = "carrier_tests.rs"]
mod tests;

/// Dialog/history/message sidecars are captured by the raw RPC owner. This list
/// covers the other ordinary facades and known action paths, never stored receipts.
pub(crate) fn owns(method: &str) -> bool {
    membership(method)
        || matches!(
            method,
            m::CREATE_CHAT
                | m::ADD_CHAT_PARTICIPANT
                | m::SEND_MESSAGE
                | m::SEND_MEDIA
                | m::SEND_ALBUM
                | m::GET_SEND_STATUS
                | m::EDIT_MESSAGE
                | m::START_BOT
                | m::SEARCH
                | m::LIST_MESSAGE_REACTIONS
                | m::SEND_REACTION
                | m::GET_UNREAD_MENTIONS
                | m::GET_UNREAD_REACTIONS
                | m::SEND_VOTE
                | m::GET_POLL_VOTES
                | m::GET_POLL_RESULTS
                | m::LIST_THREAD_MESSAGES
                | m::GET_CHAT_DETAILS
                | m::GET_ROOM_MEMBERS
                | c::GET_PARTICIPANTS
                | c::GET_PARTICIPANT
                | c::INVITE_TO_CHANNEL
                | c::GET_JOIN_REQUESTS
        )
}

fn membership(method: &str) -> bool {
    matches!(
        method,
        m::REMOVE_CHAT_PARTICIPANT
            | m::EDIT_CHAT_ADMIN
            | m::EDIT_CHAT_RESTRICTED_SCOPES
            | c::EDIT_ADMIN
            | c::EDIT_BANNED
            | c::HIDE_JOIN_REQUEST
            | c::HIDE_ALL_JOIN_REQUESTS
            | c::JOIN_CHANNEL
            | c::LEAVE_CHANNEL
            | c::DELETE_CHANNEL
            | c::TOGGLE_PARTICIPANTS_HIDDEN
            | c::TOGGLE_PRE_HISTORY_HIDDEN
            | c::TOGGLE_JOIN_REQUEST
    )
}

// Room membership does not identify which ordinary profiles were disclosed
// through that room. Bulk access changes therefore withdraw all known users,
// retaining IDs; they do not assert new membership, rights or list coverage.
fn membership_ids(method: &str, bytes: &[u8]) -> Result<Option<Vec<i64>>, E> {
    macro_rules! peer {
        ($ty:ident) => {
            Ok(Some(vec![
                p::$ty::decode(bytes).map_err(|_| invalid())?.user_id,
            ]))
        };
    }
    match method {
        m::REMOVE_CHAT_PARTICIPANT => peer!(RemoveChatParticipantRequest),
        m::EDIT_CHAT_ADMIN => peer!(EditChatAdminRequest),
        m::EDIT_CHAT_RESTRICTED_SCOPES => peer!(EditChatRestrictedScopesRequest),
        c::EDIT_ADMIN => peer!(EditAdminRequest),
        c::EDIT_BANNED => peer!(EditBannedRequest),
        c::HIDE_JOIN_REQUEST => peer!(HideJoinRequestRequest),
        _ => Ok(None),
    }
}

/// Entry and exit both withdraw: an uncertain mutation cannot leave either old
/// fields or an in-flight read from inside its interval available to readers.
pub(crate) struct MembershipGuard {
    ingress: UserIngress,
    entries: Vec<p::Update>,
    runtime: tokio::runtime::Handle,
}

impl Drop for MembershipGuard {
    fn drop(&mut self) {
        let client = self.ingress.caller();
        let mut active = client
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(generation) = client.bound_transfer_generation() {
            crate::account_sync::retain_directory(generation, &self.entries, &self.runtime);
        }
        active.remove(super::refresh::COMMAND);
    }
}

/// Called at the raw request owner, before handing bytes to the transport.
pub(crate) async fn before_membership(
    client: &Client,
    method: &str,
    request: &[u8],
) -> Result<Option<Box<MembershipGuard>>, E> {
    if !membership(method) {
        return Ok(None);
    }
    let Some(ingress) = UserIngress::capture(client).await? else {
        return Ok(None);
    };
    let ids = membership_ids(method, request)?;
    let affected = ids
        .as_deref()
        .filter(|ids| ids.iter().all(|id| *id > 0 && *id != ingress.scope.owner));
    // Removing/restricting the viewer changes access to other users, not the
    // separately protected self profile. Unknown selectors are broad negatives.
    let entries = negative_entries(ingress.scope.owner, affected);
    if !client
        .outgoing_active
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(super::refresh::COMMAND.into())
    {
        return Err(E::Sync("directory command in progress".into()));
    }
    let guard = Box::new(MembershipGuard {
        ingress,
        entries,
        runtime: tokio::runtime::Handle::current(),
    });
    let caller = guard.ingress.caller();
    if let Some(generation) = caller.bound_transfer_generation() {
        crate::account_sync::retain_directory(generation, &guard.entries, &guard.runtime);
    }
    guard.ingress.scope.check().await?;
    Ok(Some(guard))
}

pub(crate) fn snapshot(method: &str) -> bool {
    matches!(method, m::GET_DIALOGS | m::GET_HISTORY | m::GET_MESSAGES)
}

/// Inspect original User envelopes before any application decoder can merge ID
/// fields or oneof alternatives. Bad sidecars are removed, not made receipt errors.
pub(crate) fn filter_snapshot_users(
    client: &Client,
    method: &str,
    bytes: &mut Vec<u8>,
) -> Result<(), E> {
    if !snapshot(method) || exact_users(method, bytes).is_ok() {
        return Ok(());
    }
    if let Some(generation) = client.bound_transfer_generation() {
        crate::account_sync::retain_directory(
            generation,
            &negative_entries(0, None),
            &tokio::runtime::Handle::current(),
        );
    }
    use prost::encoding::{decode_key, skip_field};
    let selected = if method == m::GET_DIALOGS { 3 } else { 2 };
    let mut wire = bytes.as_slice();
    let mut filtered = Vec::new();
    while !wire.is_empty() {
        let start = wire;
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        if tag != selected {
            filtered.extend_from_slice(&start[..start.len() - wire.len()]);
        }
    }
    *bytes = filtered;
    Ok(())
}

/// Keep the original ingress alive until the waiter observes sidecar completion.
pub(crate) struct SnapshotSidecars {
    ingress: UserIngress,
    users: Vec<p::User>,
    runtime: tokio::runtime::Handle,
}

impl SnapshotSidecars {
    pub(crate) fn prepare(method: &str, bytes: &[u8], ingress: UserIngress) -> Self {
        let users = snapshot_users(method, bytes).unwrap_or_else(|_| {
            ingress.retain_negative(None);
            Vec::new()
        });
        Self {
            ingress,
            users,
            runtime: tokio::runtime::Handle::current(),
        }
    }

    /// Sidecar failures never turn a valid message body into a codec error.
    pub(crate) async fn finish_snapshot(&mut self) {
        let _ = Box::pin(
            self.ingress
                .publish_related_in_scope(&self.users, vec![], true),
        )
        .await;
    }

    pub(crate) fn settle(mut self) {
        self.users.clear();
    }
}

impl Drop for SnapshotSidecars {
    fn drop(&mut self) {
        if !self.users.is_empty() {
            // The retained writer is ordered after any already-started SQLite commit.
            let ids: Vec<_> = self
                .users
                .iter()
                .map(crate::files::user_entity_id)
                .collect();
            self.ingress.retain_negative_on(Some(&ids), &self.runtime);
        }
    }
}

/// Inspect only User fields, independent of the body decoder's limits.
fn snapshot_users(method: &str, mut wire: &[u8]) -> Result<Vec<p::User>, E> {
    use prost::encoding::{decode_key, decode_varint, skip_field, WireType};
    let selected = if method == m::GET_DIALOGS { 3 } else { 2 };
    let mut users = Vec::new();
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        if tag == selected {
            if kind != WireType::LengthDelimited || users.len() >= 512 {
                return Err(invalid());
            }
            let len = usize::try_from(decode_varint(&mut wire).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
            let (body, rest) = wire.split_at_checked(len).ok_or_else(invalid)?;
            users.push(p::User::decode(body).map_err(|_| invalid())?);
            wire = rest;
        } else {
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        }
    }
    Ok(users)
}

/// Exact requested user selectors constrain nested user results too. Other
/// sidecar lists are related entities, not one slot per requested message ID.
fn bound(method: &str, request: &[u8], rows: &Related) -> bool {
    // Invite sidecars can describe a subset; room or owner IDs are not selectors.
    let invitees_bound = |requested: &[i64]| {
        rows.ids.iter().all(|id| requested.contains(id))
            && rows.users.iter().all(|user| {
                let id = crate::files::user_entity_id(user);
                requested.contains(&id) && !rows.ids.contains(&id)
            })
    };
    match method {
        c::GET_PARTICIPANT => p::GetParticipantRequest::decode(request).is_ok_and(|r| {
            rows.users.len() == 1 && crate::files::user_entity_id(&rows.users[0]) == r.user_id
        }),
        c::INVITE_TO_CHANNEL => {
            p::InviteToChannelRequest::decode(request).is_ok_and(|r| invitees_bound(&r.user_ids))
        }
        m::CREATE_CHAT => {
            p::CreateChatRequest::decode(request).is_ok_and(|r| invitees_bound(&r.user_ids))
        }
        m::ADD_CHAT_PARTICIPANT => p::AddChatParticipantRequest::decode(request)
            .is_ok_and(|r| invitees_bound(&[r.user_id])),
        _ => true,
    }
}

#[derive(Default)]
struct Related {
    users: Vec<p::User>,
    ids: Vec<i64>,
    updates: Vec<p::Update>,
    // Some envelopes have only actor-private receipts or unknown/cache provenance.
    id_only: bool,
}

// Only actual User envelopes disclose basic fields. Roles, votes, member IDs,
// message contacts and cached search entities never grant profile authority.
fn related(method: &str, bytes: &[u8]) -> Result<Related, E> {
    let nested = matches!(
        method,
        m::GET_CHAT_DETAILS
            | c::GET_PARTICIPANTS
            | c::GET_PARTICIPANT
            | c::INVITE_TO_CHANNEL
            | c::GET_JOIN_REQUESTS
    )
    .then_some(1);
    budget_layer(bytes, nested)?;
    let mut out = Related::default();
    macro_rules! users {
        ($ty:ident) => {{
            out.users = p::$ty::decode(bytes).map_err(|_| invalid())?.users;
        }};
        ($ty:ident, updates) => {{
            let value = p::$ty::decode(bytes).map_err(|_| invalid())?;
            out.users = value.users;
            out.updates = value.updates;
        }};
    }
    match method {
        m::CREATE_CHAT => {
            let value = p::CreateChatResponse::decode(bytes).map_err(|_| invalid())?;
            out.ids.extend(value.missing.iter().map(|v| v.user_id));
            out.users = value.users;
            out.updates = value.updates;
        }
        m::ADD_CHAT_PARTICIPANT => {
            let value = p::AddChatParticipantResponse::decode(bytes).map_err(|_| invalid())?;
            out.ids.extend(value.missing.iter().map(|v| v.user_id));
            out.users = value.users;
            out.updates = value.updates;
        }
        m::SEND_MESSAGE => {
            let value = p::SendMessageResponse::decode(bytes).map_err(|_| invalid())?;
            out.id_only = value
                .message
                .as_ref()
                .is_none_or(|m| m.scheduled_state == p::MessageScheduledState::Pending as i32);
            out.users = value.users;
            out.updates = value.updates;
        }
        m::SEND_MEDIA => {
            let value = p::SendMediaResponse::decode(bytes).map_err(|_| invalid())?;
            out.id_only =
                value.message.is_none() || value.send_status.as_ref().is_some_and(|s| s.state != 3);
            out.users = value.users;
            out.updates = value.updates;
        }
        m::SEND_ALBUM => {
            let value = p::SendAlbumResponse::decode(bytes).map_err(|_| invalid())?;
            out.id_only = value.messages.is_empty()
                || value.send_status.as_ref().is_some_and(|s| s.state != 3);
            out.users = value.users;
            out.updates = value.updates;
        }
        m::GET_SEND_STATUS => {
            let value = p::GetSendStatusResponse::decode(bytes).map_err(|_| invalid())?;
            // Actor-private status revisions order receipts, not related profiles.
            out.id_only = true;
            out.users = value.users;
        }
        m::EDIT_MESSAGE => users!(EditMessageResponse, updates),
        m::START_BOT => users!(StartBotResponse, updates),
        m::SEARCH => {
            let value = p::SearchResponse::decode(bytes).map_err(|_| invalid())?;
            // A cache/unknown source is not positive network disclosure authority.
            out.id_only = value.source != p::SearchSource::Server as i32;
            out.users = value.users;
        }
        m::LIST_MESSAGE_REACTIONS => {
            let value = p::ListMessageReactionsResponse::decode(bytes).map_err(|_| invalid())?;
            out.ids.extend(value.reactions.iter().map(|v| v.peer_id));
            out.users = value.users;
        }
        m::SEND_REACTION => users!(SendReactionResponse, updates),
        m::GET_UNREAD_MENTIONS => users!(GetUnreadMentionsResponse),
        m::GET_UNREAD_REACTIONS => users!(GetUnreadReactionsResponse),
        m::SEND_VOTE => users!(SendVoteResponse, updates),
        m::GET_POLL_VOTES => {
            let value = p::GetPollVotesResponse::decode(bytes).map_err(|_| invalid())?;
            out.ids.extend(value.voters.iter().map(|v| v.user_id));
            out.users = value.users;
        }
        m::GET_POLL_RESULTS => users!(GetPollResultsResponse),
        m::LIST_THREAD_MESSAGES => users!(ListThreadMessagesResponse),
        m::GET_CHAT_DETAILS => {
            if let Some(value) = p::GetChatDetailsResponse::decode(bytes)
                .map_err(|_| invalid())?
                .chat_details
            {
                out.ids.extend(
                    value
                        .participants
                        .iter()
                        .chain(&value.admins)
                        .map(|v| v.user_id),
                );
                out.ids
                    .extend(value.restricted_users.iter().map(|v| v.user_id));
                out.ids
                    .extend(value.invite_links.iter().map(|v| v.admin_id));
            }
        }
        m::GET_ROOM_MEMBERS => {
            let value = p::GetRoomMembersResponse::decode(bytes).map_err(|_| invalid())?;
            out.ids.extend(value.members.iter().map(|v| v.user_id));
        }
        c::GET_PARTICIPANTS => {
            let value = p::GetParticipantsResponse::decode(bytes).map_err(|_| invalid())?;
            out.users
                .extend(value.participants.into_iter().filter_map(|v| v.user));
        }
        c::GET_PARTICIPANT => {
            let value = p::GetParticipantResponse::decode(bytes).map_err(|_| invalid())?;
            out.users.extend(value.participant.and_then(|v| v.user));
        }
        c::INVITE_TO_CHANNEL => {
            let value = p::InviteToChannelResponse::decode(bytes).map_err(|_| invalid())?;
            if let Some(invited) = value.invited_users {
                out.users = invited.users;
                out.ids
                    .extend(invited.missing_invitees.iter().map(|v| v.user_id));
            }
            out.updates = value.updates;
        }
        c::GET_JOIN_REQUESTS => {
            let value = p::GetJoinRequestsResponse::decode(bytes).map_err(|_| invalid())?;
            out.users
                .extend(value.requests.into_iter().filter_map(|v| v.user));
        }
        _ if membership(method) => out.updates = reply_updates(method, bytes),
        _ => return Err(invalid()),
    }
    if out.users.len() > 512 || out.ids.len() > 512 {
        return Err(invalid());
    }
    Ok(out)
}

/// Sidecars cannot turn a successful command into failure or authorize replay.
/// No new RPC is made here; repair remains the foreground coordinator's work.
pub(crate) async fn finish(
    client: &Client,
    method: &str,
    request: &[u8],
    bytes: &[u8],
    ingress: Option<UserIngress>,
) {
    let rows = related(method, bytes);
    if let Some(generation) = client.bound_transfer_generation() {
        // Reply hints are unordered with the returned snapshots. Invalidate first,
        // so pending peer/roster demand excludes any conflicting positive rows.
        match &rows {
            Ok(rows) => generation.profile_hint(&rows.updates),
            Err(_) => generation.profile_hint(&reply_updates(method, bytes)),
        }
    }
    let Ok(rows) = rows else {
        if let Some(ingress) = ingress {
            ingress.retain_negative(None);
        }
        return;
    };
    if let Some(ingress) = ingress {
        if membership(method) {
            // The raw request's preflight guard owns both negative edges.
            return;
        }
        if exact_users(method, bytes).is_err() {
            ingress.retain_negative(None);
            return;
        }
        let authorized = !rows.id_only && bound(method, request, &rows);
        let _ = Box::pin(ingress.publish_related(&rows.users, rows.ids, authorized)).await;
    }
}

/// A rejected application reply can withdraw disclosures, but cannot publish them.
/// Use exact sidecar IDs when recoverable; otherwise retain a directory-wide negative.
pub(crate) fn retain_rejected(method: &str, bytes: Option<&[u8]>, ingress: Option<&UserIngress>) {
    let Some(ingress) = ingress.filter(|_| !membership(method)) else {
        return;
    };
    let ids = bytes.and_then(|bytes| {
        let mut rows = related(method, bytes).ok()?;
        exact_users(method, bytes).ok()?;
        rows.ids
            .extend(rows.users.iter().map(crate::files::user_entity_id));
        rows.ids.retain(|&id| id > 0);
        (!rows.ids.is_empty()).then_some(rows.ids)
    });
    ingress.retain_negative(ids.as_deref());
}

/// A terminal size error can replace an already-produced reply. Local admission
/// failures and ordinary refusals are not evidence of a lost carrier payload.
pub(crate) fn received(
    method: &str,
    result: Result<Vec<u8>, E>,
    ingress: Option<&UserIngress>,
) -> Result<Vec<u8>, E> {
    use syntra_core::{ErrorCode, SyntraError};
    result.inspect_err(|error| {
        if matches!(
            error,
            E::Codec(_)
                | E::Syntra(SyntraError::Rpc {
                    code: ErrorCode::ResourceExhausted | ErrorCode::DataLoss,
                    ..
                })
        ) {
            retain_rejected(method, None, ingress);
        }
    })
}

// Bound a second, typed sidecar decode. Large parent messages are already
// bounded by transport; even empty repeated envelopes must have a finite count.
#[cfg(test)]
fn budget(bytes: &[u8]) -> Result<(), E> {
    budget_layer(bytes, None)
}

fn budget_layer(mut bytes: &[u8], nested: Option<u32>) -> Result<(), E> {
    use prost::encoding::{decode_key, decode_varint, skip_field, WireType};
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(invalid());
    }
    let mut counts = std::collections::HashMap::<u32, usize>::new();
    let mut fields = 0;
    while !bytes.is_empty() {
        fields += 1;
        if fields > 8192 {
            return Err(invalid());
        }
        let (tag, kind) = decode_key(&mut bytes).map_err(|_| invalid())?;
        let count = counts.entry(tag).or_default();
        *count += 1;
        if *count > 4096 {
            return Err(invalid());
        }
        if kind == WireType::LengthDelimited {
            let len = usize::try_from(decode_varint(&mut bytes).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
            let (body, rest) = bytes.split_at_checked(len).ok_or_else(invalid)?;
            if nested == Some(tag) {
                budget_layer(body, None)?;
            }
            bytes = rest;
        } else {
            skip_field(kind, tag, &mut bytes, Default::default()).map_err(|_| invalid())?;
        }
    }
    Ok(())
}

// Hints remain independent of sidecar budgets/validation and command outcomes.
fn reply_updates(method: &str, bytes: &[u8]) -> Vec<p::Update> {
    macro_rules! updates {
        ($ty:ident) => {
            p::$ty::decode(bytes).map(|v| v.updates).unwrap_or_default()
        };
    }
    match method {
        m::CREATE_CHAT => updates!(CreateChatResponse),
        m::ADD_CHAT_PARTICIPANT => updates!(AddChatParticipantResponse),
        m::SEND_MESSAGE => updates!(SendMessageResponse),
        m::SEND_MEDIA => updates!(SendMediaResponse),
        m::SEND_ALBUM => updates!(SendAlbumResponse),
        m::EDIT_MESSAGE => updates!(EditMessageResponse),
        m::START_BOT => updates!(StartBotResponse),
        m::SEND_REACTION => updates!(SendReactionResponse),
        m::SEND_VOTE => updates!(SendVoteResponse),
        c::INVITE_TO_CHANNEL => updates!(InviteToChannelResponse),
        m::REMOVE_CHAT_PARTICIPANT => updates!(RemoveChatParticipantResponse),
        m::EDIT_CHAT_ADMIN => updates!(EditChatAdminResponse),
        m::EDIT_CHAT_RESTRICTED_SCOPES => updates!(EditChatRestrictedScopesResponse),
        c::EDIT_ADMIN => updates!(EditAdminResponse),
        c::EDIT_BANNED => updates!(EditBannedResponse),
        c::HIDE_JOIN_REQUEST => updates!(HideJoinRequestResponse),
        c::HIDE_ALL_JOIN_REQUESTS => updates!(HideAllJoinRequestsResponse),
        c::JOIN_CHANNEL => updates!(JoinChannelResponse),
        c::LEAVE_CHANNEL => updates!(LeaveChannelResponse),
        c::DELETE_CHANNEL => updates!(DeleteChannelResponse),
        c::TOGGLE_PARTICIPANTS_HIDDEN => updates!(ToggleParticipantsHiddenResponse),
        c::TOGGLE_PRE_HISTORY_HIDDEN => updates!(TogglePreHistoryHiddenResponse),
        c::TOGGLE_JOIN_REQUEST => updates!(ToggleJoinRequestResponse),
        _ => vec![],
    }
}

// Check original wire identity before prost's last-oneof/merged-singular behavior
// can relabel a profile. Inspect only selected envelopes, not role/admin payloads.
fn exact_users(method: &str, bytes: &[u8]) -> Result<(), E> {
    use prost::encoding::{decode_key, decode_varint, skip_field, WireType};
    fn visit(
        mut bytes: &[u8],
        tag: u32,
        mut f: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut count = 0;
        while !bytes.is_empty() {
            let (field, kind) = decode_key(&mut bytes).map_err(|_| invalid())?;
            if field == tag {
                if kind != WireType::LengthDelimited || count >= 512 {
                    return Err(invalid());
                }
                count += 1;
                let len = usize::try_from(decode_varint(&mut bytes).map_err(|_| invalid())?)
                    .map_err(|_| invalid())?;
                let (value, rest) = bytes.split_at_checked(len).ok_or_else(invalid)?;
                f(value)?;
                bytes = rest;
            } else {
                skip_field(kind, field, &mut bytes, Default::default()).map_err(|_| invalid())?;
            }
        }
        Ok(())
    }
    let tag = match method {
        m::GET_SEND_STATUS | m::GET_DIALOGS => 3,
        m::LIST_MESSAGE_REACTIONS | m::GET_POLL_VOTES => 4,
        m::GET_CHAT_DETAILS | m::GET_ROOM_MEMBERS => return Ok(()),
        c::GET_PARTICIPANTS | c::GET_PARTICIPANT | c::INVITE_TO_CHANNEL | c::GET_JOIN_REQUESTS => 1,
        _ => 2,
    };
    // Reject an oversized snapshot list before doing descriptor work per user.
    if snapshot(method) {
        visit(bytes, tag, |_| Ok(()))?;
    }
    let mut count = 0;
    let mut user = |bytes: &[u8]| {
        count += 1;
        if count > 512 || bytes.len() > 65536 {
            return Err(invalid());
        }
        crate::service_catalog::mutation_response::exact_fields(".tinkle.v1.User", bytes)?;
        let value = p::User::decode(bytes).map_err(|_| invalid())?;
        super::refresh::basic_user(&value).map(|_| ())
    };
    if matches!(
        method,
        c::GET_PARTICIPANTS | c::GET_PARTICIPANT | c::INVITE_TO_CHANNEL | c::GET_JOIN_REQUESTS
    ) {
        let mut wrappers = 0;
        visit(bytes, tag, |nested| {
            wrappers += 1;
            if wrappers > 1 && matches!(method, c::GET_PARTICIPANT | c::INVITE_TO_CHANNEL) {
                return Err(invalid());
            }
            let mut fields = 0;
            visit(nested, 1, |body| {
                fields += 1;
                if fields > 1 && method != c::INVITE_TO_CHANNEL {
                    return Err(invalid());
                }
                user(body)
            })
        })
    } else {
        visit(bytes, tag, user)
    }
}
