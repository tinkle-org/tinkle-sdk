//! Direct commands capture verified Returning authority and one live socket. SQLite retains
//! dial or selection and unresolved terminal observations, never TURN/SDP/ICE.
use crate::{sending::Scope, Client, TinkleError};
use prost::Message;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use syntra_core::ErrorCode;
use tinkle_sdk_schema::proto as p;
use tinkle_sdk_storage::direct_intent::Intent;
pub mod control;
pub mod signals;

pub(crate) type Admission = (i64, i64, EndpointState);

pub(crate) enum EndpointState {
    Dial { peer: i64, media: i32 },
    Answer(p::Call, p::CallSession),
    Installed(p::Call, p::CallSession),
    Restarting(p::Call, u64, Option<p::CallSession>),
    Ended,
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid direct call transition".into())
}
fn conflict() -> TinkleError {
    TinkleError::Sync("direct call selection changed".into())
}
pub(crate) fn millis() -> Result<u64, TinkleError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| d.as_millis().try_into().ok())
        .ok_or_else(invalid)
}

pub struct Commands {
    client: Client,
    store: Arc<Scope>,
    owner: i64,
}
impl Client {
    pub async fn direct_commands(&self, owner: i64) -> Result<Commands, TinkleError> {
        let client = self.own_dialog_scope(owner).await?;
        let store = Scope::capture(&client).await.map_err(|_| conflict())?;
        store.check().map_err(|_| conflict())?;
        Ok(Commands {
            client,
            store,
            owner,
        })
    }
}
pub(crate) fn timestamp(key: &str) -> Result<u64, TinkleError> {
    let bytes = key.as_bytes();
    if bytes.len() != 36
        || !bytes.iter().enumerate().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => *c == b'-',
            14 => *c == b'7',
            19 => matches!(c, b'8' | b'9' | b'a' | b'b'),
            _ => c.is_ascii_digit() || (b'a'..=b'f').contains(c),
        })
    {
        return Err(invalid());
    }
    u64::from_str_radix(&format!("{}{}", &key[..8], &key[9..13]), 16).map_err(|_| invalid())
}

/// Only dispatch has a first-use window. Retained keys remain valid for lookup.
pub(crate) fn check_dial_key(key: &str) -> Result<(), TinkleError> {
    let age = millis()?.checked_sub(timestamp(key)?).ok_or_else(invalid)?;
    (age < 86_400_000).then_some(()).ok_or_else(invalid)
}

/// Shared call identity, not proof this device owns a participating endpoint.
pub(crate) fn valid_call_identity(row: &p::Call, owner: i64) -> bool {
    use p::call::State::*;

    fn time(t: prost_types::Timestamp) -> Option<(i64, i32)> {
        control::timestamp_ms(t).ok()?;
        Some((t.seconds, t.nanos))
    }

    let Some(created) = row.created_at.and_then(time) else {
        return false;
    };
    row.call_id > 0
        && row.revision > 0
        && row.caller_id > 0
        && row.callee_id > 0
        && row.caller_id != row.callee_id
        && [row.caller_id, row.callee_id].contains(&owner)
        && row.profile == 1
        && matches!(row.requested_media, 1 | 2)
        && (row.requested_media == 2
            || ![row.caller_media, row.callee_media]
                .into_iter()
                .flatten()
                .any(|m| m.camera_enabled))
        && match row.state {
            None => false,
            Some(Ringing(r)) => r.expires_at.and_then(time).is_some_and(|expires| {
                created < expires
                    && r.received_at.is_none_or(|t| {
                        time(t).is_some_and(|received| (created..expires).contains(&received))
                    })
            }),
            Some(Connecting(r)) => r.accepted_at.and_then(time).is_some_and(|accepted| {
                created <= accepted
                    && r.expires_at
                        .and_then(time)
                        .is_some_and(|end| accepted < end)
            }),
            Some(Active(r)) => r.started_at.and_then(time).is_some_and(|t| created <= t),
            Some(Ended(r)) => {
                row.caller_media.is_none()
                    && row.callee_media.is_none()
                    && r.ended_at.and_then(time).is_some_and(|t| created <= t)
            }
        }
}

pub(crate) fn check_relays(connection: &p::CallConnection) -> Result<(), TinkleError> {
    if !connection.relay_only || !(1..=8).contains(&connection.ice_servers.len()) {
        return Err(invalid());
    }
    let now = millis()?;
    for server in &connection.ice_servers {
        let deadline = control::timestamp_ms(server.expires_at.ok_or_else(invalid)?)?;
        if deadline as u64 <= now
            || !(1..=512).contains(&server.username.len())
            || !(1..=512).contains(&server.credential.len())
            || !(1..=8).contains(&server.urls.len())
            || server.urls.iter().any(|url| {
                url.len() > 2048
                    || url
                        .strip_prefix("turn:")
                        .or_else(|| url.strip_prefix("turns:"))
                        .is_none_or(|address| {
                            address.is_empty()
                                || address.contains(char::is_whitespace)
                                || address.contains(char::is_control)
                        })
            })
        {
            return Err(invalid());
        }
    }
    Ok(())
}

/// A newer observation cannot change participants or reopen a terminal call.
pub(crate) fn follows(before: &p::Call, after: &p::Call) -> bool {
    use p::call::State::*;
    if before.revision == after.revision {
        return before == after;
    }
    if before.revision > after.revision
        || before.call_id != after.call_id
        || before.caller_id != after.caller_id
        || before.callee_id != after.callee_id
        || before.created_at != after.created_at
        || before.profile != after.profile
        || before.requested_media != after.requested_media
    {
        return false;
    }
    // Both snapshots have been validated. Compare server instants without rounding to ms.
    let time = |t: Option<prost_types::Timestamp>| t.map(|t| (t.seconds, t.nanos));
    match (before.state, after.state) {
        (Some(Ringing(a)), Some(Ringing(b))) => {
            a.expires_at == b.expires_at
                && (a.received_at.is_none() || a.received_at == b.received_at)
        }
        (Some(Ringing(a)), Some(Connecting(b))) => {
            time(a.received_at) <= time(b.accepted_at) && time(b.accepted_at) < time(a.expires_at)
        }
        (Some(Ringing(a)), Some(Active(b))) => time(a.received_at) <= time(b.started_at),
        (Some(Ringing(a)), Some(Ended(b))) => time(a.received_at) <= time(b.ended_at),
        (Some(Connecting(a)), Some(Connecting(b))) => a == b,
        (Some(Connecting(a)), Some(Active(b))) => {
            time(a.accepted_at) <= time(b.started_at) && time(b.started_at) < time(a.expires_at)
        }
        (Some(Connecting(a)), Some(Ended(b))) => time(a.accepted_at) <= time(b.ended_at),
        (Some(Active(a)), Some(Active(b))) => a == b,
        (Some(Active(a)), Some(Ended(b))) => time(a.started_at) <= time(b.ended_at),
        _ => false,
    }
}

pub(crate) fn new_key(now: u64) -> String {
    let r = rand::random::<u64>();
    format!(
        "{:08x}-{:04x}-7{:03x}-{:04x}-{:012x}",
        now >> 16,
        now & 65535,
        rand::random::<u16>() & 4095,
        (r >> 48) & 0x3fff | 0x8000,
        r & 0xffffffffffff
    )
}
impl Commands {
    fn mark_fresh(
        &self,
        call: i64,
        revision: i64,
        state: EndpointState,
    ) -> Result<(), TinkleError> {
        self.check_active()?;
        let socket = self.client.bound_send_generation().ok_or_else(conflict)?;
        let mut fresh = socket.fresh_direct_call.lock().map_err(|_| conflict())?;
        if fresh
            .as_ref()
            .is_some_and(|(_, newer, _)| *newer >= revision)
        {
            return Err(conflict());
        }
        *fresh = Some((call, revision, state));
        Ok(())
    }
    /// Accept a current incoming invitation once. A shared active snapshot alone
    /// cannot identify the winning device after an ambiguous reply.
    pub async fn answer(&self, id: i64) -> Result<(), TinkleError> {
        self.check_active()?;
        self.answer_invitation(id).await?;
        self.check_active()
    }
    async fn answer_invitation(&self, id: i64) -> Result<(), TinkleError> {
        if id <= 0 {
            return Err(invalid());
        }
        let socket = self.client.bound_send_generation().ok_or_else(conflict)?;
        let _guard = socket.direct_terminal.lock().await;
        let initial = self.row().await?;
        self.check_active()?;
        if initial.dial.is_some() || initial.selected.is_some_and(|other| other != id) {
            return Err(conflict());
        }
        let api = self.client.calls();
        let get = || {
            api.get_call(p::GetCallRequest {
                selector: Some(p::get_call_request::Selector::CallId(id)),
            })
        };
        let call = self.while_active(get()).await?.call.ok_or_else(invalid)?;
        if !valid_call_identity(&call, self.owner)
            || call.call_id != id
            || call.callee_id != self.owner
            || !control::live_invitation(&call)?
        {
            return Err(invalid());
        }
        self.while_active(self.check_mode(call.requested_media))
            .await?;
        if !control::live_invitation(&call)? {
            return Err(invalid());
        }
        self.while_active(
            api.acknowledge_incoming_call(p::AcknowledgeIncomingCallRequest { call_id: id }),
        )
        .await?;
        if !control::live_invitation(&call)? {
            return Err(invalid());
        }
        let revision = if initial.selected.is_some() {
            if self.row().await?.revision != initial.revision {
                return Err(conflict());
            }
            initial.revision
        } else {
            self.replace(initial.revision, None, Some(id)).await?;
            initial.revision.checked_add(1).ok_or_else(conflict)?
        };
        if !control::live_invitation(&call)? {
            self.release_revision(revision).await?;
            return Err(invalid());
        }
        self.check_active()?;
        let session = match api
            .accept_call(p::AcceptCallRequest {
                call_id: id,
                profile: 1,
            })
            .await
        {
            Ok(r) => r.session.ok_or_else(invalid)?,
            Err(e)
                if matches!(
                    e.code(),
                    ErrorCode::PermissionDenied | ErrorCode::Unauthenticated
                ) =>
            {
                // A denial withdraws authorization. Clear only this selection, never
                // issue another read on the denied generation.
                self.release_revision(revision).await?;
                return Err(e);
            }
            Err(e) => {
                let row = self.while_active(get()).await?.call.ok_or_else(invalid)?;
                if !valid_call_identity(&row, self.owner) || !follows(&call, &row) {
                    return Err(invalid());
                }
                if !matches!(
                    row.state,
                    Some(p::call::State::Connecting(_) | p::call::State::Active(_))
                ) {
                    self.release_revision(revision).await?;
                    return Err(e);
                }
                if matches!(
                    &e,
                    TinkleError::Syntra(syntra_core::SyntraError::Rpc { .. })
                ) && !e.is_unknown_outcome()
                {
                    self.release_revision(revision).await?;
                    return Err(e);
                }
                // Only the private read can distinguish a winning accept from a sibling win.
                control::check_endpoint_lifetime(&row)?;
                let r = match api
                    .get_call_connection(p::GetCallConnectionRequest { call_id: id })
                    .await
                {
                    Err(error)
                        if matches!(
                            error.code(),
                            ErrorCode::PermissionDenied | ErrorCode::NotFound
                        ) =>
                    {
                        self.release_revision(revision).await?;
                        return Err(error);
                    }
                    result => result?,
                };
                let connection = r.connection.ok_or_else(invalid)?;
                control::check_endpoint_lifetime(&row)?;
                check_relays(&connection)?;
                connection
                    .session
                    .filter(|s| s.call_id == id && s.generation > 0 && !s.session_id.is_empty())
                    .ok_or_else(invalid)?
            }
        };
        // A release and reselect of even the same call retires this attempt.
        let current = self.row().await?;
        if current.selected != Some(id) || current.revision != revision {
            return Err(conflict());
        }
        self.mark_fresh(id, revision, EndpointState::Answer(call, session))
    }
    async fn row(&self) -> Result<Intent, TinkleError> {
        self.store
            .store(|db, p, d| db.direct_intent(p, d))
            .await
            .map_err(|_| conflict())
    }
    async fn replace(
        &self,
        rev: i64,
        dial: Option<Vec<u8>>,
        id: Option<i64>,
    ) -> Result<(), TinkleError> {
        self.store
            .store(move |db, p, d| db.replace_direct_intent(p, d, rev, dial, id))
            .await
            .map_err(|_| conflict())
    }
    fn decode(&self, bytes: &[u8]) -> Result<p::StartCallRequest, TinkleError> {
        if bytes.len() > 128 {
            return Err(invalid());
        }
        let r = p::StartCallRequest::decode(bytes).map_err(|_| invalid())?;
        timestamp(&r.idempotency_key)?;
        if r.callee_id <= 0
            || r.callee_id == self.owner
            || r.profile != 1
            || !matches!(r.requested_media, 1 | 2)
            || r.encode_to_vec() != bytes
        {
            return Err(invalid());
        }
        Ok(r)
    }
    pub async fn import(
        &self,
        dial: Option<Vec<u8>>,
        selected: Option<i64>,
    ) -> Result<(), TinkleError> {
        if self.row().await?.revision != 0 {
            return Ok(());
        }
        if selected.is_some_and(|id| id <= 0) {
            return Err(invalid());
        }
        // Old Keychain wrote selected before deleting dial. The selected ID is already a receipt.
        let pending = if selected.is_some() { None } else { dial };
        if let Some(d) = &pending {
            self.decode(d)?;
        }
        self.replace(0, pending, selected).await
    }
    pub async fn select(&self, id: i64) -> Result<(), TinkleError> {
        self.select_revision(id).await.map(|_| ())
    }
    async fn select_revision(&self, id: i64) -> Result<i64, TinkleError> {
        let r = self.row().await?;
        if id <= 0 || r.dial.is_some() || r.selected.is_some_and(|old| old != id) {
            return Err(conflict());
        }
        if r.selected.is_none() {
            self.replace(r.revision, None, Some(id)).await?;
            return r.revision.checked_add(1).ok_or_else(conflict);
        }
        Ok(r.revision)
    }
    pub async fn release(&self, id: i64) -> Result<(), TinkleError> {
        let r = self.row().await?;
        if r.selected == Some(id) {
            self.release_revision(r.revision).await?
        }
        Ok(())
    }

    async fn release_revision(&self, revision: i64) -> Result<(), TinkleError> {
        let socket = self.client.bound_send_generation().ok_or_else(conflict)?;
        // Retirement belongs to the CAS, not its waiter. A dropped waiter must
        // not leave permission to use the old endpoint after the tombstone.
        self.store
            .store(move |db, p, d| {
                db.replace_direct_intent(p, d, revision, None, None)?;
                let prior = socket
                    .direct_peer
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                socket.call_visibility.retire_direct_peer(prior);
                if let Ok(mut fresh) = socket.fresh_direct_call.lock() {
                    if fresh.as_ref().is_some_and(|(_, r, _)| *r <= revision) {
                        *fresh = None;
                    }
                }
                Ok(())
            })
            .await
            .map_err(|_| conflict())
    }
    pub async fn selected(&self) -> Result<Option<i64>, TinkleError> {
        Ok(self.row().await?.selected)
    }
    async fn lookup(
        &self,
        req: &p::StartCallRequest,
        rev: i64,
    ) -> Result<Option<p::Call>, TinkleError> {
        let q = p::GetCallRequest {
            selector: Some(p::get_call_request::Selector::IdempotencyKey(
                req.idempotency_key.clone(),
            )),
        };
        match self.client.calls().get_call(q).await {
            Ok(r) => {
                let c = r.call.ok_or_else(invalid)?;
                if !valid_call_identity(&c, self.owner)
                    || c.caller_id != self.owner
                    || c.callee_id != req.callee_id
                    || c.requested_media != req.requested_media
                    || c.profile != req.profile
                {
                    return Err(invalid());
                }
                self.replace(rev, None, Some(c.call_id)).await?;
                Ok(Some(c))
            }
            Err(e) if e.code() == ErrorCode::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
    /// Resolve only the original retained key or selection, without opening an endpoint.
    pub async fn recover(&self) -> Result<Option<i64>, TinkleError> {
        let row = self.row().await?;
        if let Some(d) = row.dial {
            Ok(self
                .lookup(&self.decode(&d)?, row.revision)
                .await?
                .map(|c| c.call_id))
        } else {
            Ok(row.selected)
        }
    }
    /// Persist a new dial before dispatch. A pending dial permits lookup, not reissue.
    pub async fn start(&self, peer: i64, video: bool) -> Result<i64, TinkleError> {
        self.while_active(self.dial(peer, video)).await
    }
    async fn dial(&self, peer: i64, video: bool) -> Result<i64, TinkleError> {
        let row = self.row().await?;
        let mode = if video { 2 } else { 1 };
        if peer <= 0 || peer == self.owner || row.selected.is_some() {
            return Err(invalid());
        }
        if let Some(bytes) = row.dial {
            let r = self.decode(&bytes)?;
            if r.callee_id != peer || r.requested_media != mode {
                return Err(conflict());
            }
            if let Some(call) = self.lookup(&r, row.revision).await? {
                return Ok(call.call_id);
            }
            // A miss is not proof the original dial was never dispatched.
            let age = millis()?
                .checked_sub(timestamp(&r.idempotency_key)?)
                .ok_or_else(invalid)?;
            if age >= 86_400_000 {
                self.replace(row.revision, None, None).await?;
            }
            return Err(TinkleError::Sync("dial outcome unknown".into()));
        }
        self.check_mode(mode).await?;
        let req = p::StartCallRequest {
            callee_id: peer,
            requested_media: mode,
            profile: 1,
            idempotency_key: new_key(millis()?),
        };
        let rev = row.revision.checked_add(1).ok_or_else(conflict)?;
        self.replace(row.revision, Some(req.encode_to_vec()), None)
            .await?;
        match self.client.calls().start_call(req.clone()).await {
            Ok(r) if r.call_id > 0 => {
                self.replace(rev, None, Some(r.call_id)).await?;
                self.mark_fresh(
                    r.call_id,
                    rev.checked_add(1).ok_or_else(conflict)?,
                    EndpointState::Dial { peer, media: mode },
                )?;
                Ok(r.call_id)
            }
            Ok(_) => Err(invalid()),
            Err(e)
                if matches!(
                    &e,
                    TinkleError::Syntra(syntra_core::error::SyntraError::Rpc { .. })
                ) && !e.is_unknown_outcome() =>
            {
                self.replace(rev, None, None).await?;
                Err(e)
            }
            Err(e) => {
                let call = self.lookup(&req, rev).await?.ok_or(e)?;
                if !matches!(call.state, Some(p::call::State::Ended(_))) {
                    self.mark_fresh(
                        call.call_id,
                        rev.checked_add(1).ok_or_else(conflict)?,
                        EndpointState::Dial { peer, media: mode },
                    )?;
                }
                Ok(call.call_id)
            }
        }
    }
}
