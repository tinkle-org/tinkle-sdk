//! Direct commands capture verified Returning authority and one live socket. Durable state
//! contains only a canonical StartCall request OR a selected id, never TURN/SDP/ICE.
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

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid direct call transition".into())
}
fn conflict() -> TinkleError {
    TinkleError::Sync("direct call selection changed".into())
}
fn millis() -> Result<u64, TinkleError> {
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
fn timestamp(key: &str) -> Result<u64, TinkleError> {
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
    fn mark_fresh(&self, call: i64) -> Result<(), TinkleError> {
        self.store.check().map_err(|_| conflict())?;
        self.client
            .bound_send_generation()
            .ok_or_else(conflict)?
            .fresh_direct_call
            .store(call, std::sync::atomic::Ordering::Release);
        Ok(())
    }
    pub async fn answer(&self, id: i64) -> Result<(), TinkleError> {
        let api = self.client.calls();
        let get = || {
            api.get_call(p::GetCallRequest {
                selector: Some(p::get_call_request::Selector::CallId(id)),
            })
        };
        let call = get().await?.call.ok_or_else(invalid)?;
        if call.call_id != id
            || call.callee_id != self.owner
            || call.profile != 1
            || !control::live_invitation(&call)?
        {
            return Err(invalid());
        }
        self.check_mode(call.requested_media).await?;
        api.acknowledge_incoming_call(p::AcknowledgeIncomingCallRequest { call_id: id })
            .await?;
        self.select(id).await?;
        match api
            .accept_call(p::AcceptCallRequest {
                call_id: id,
                profile: 1,
            })
            .await
        {
            Ok(r)
                if r.session.as_ref().is_some_and(|s| {
                    s.call_id == id && s.generation > 0 && !s.session_id.is_empty()
                }) =>
            {
                self.mark_fresh(id)
            }
            Ok(_) => Err(invalid()),
            Err(e) => {
                let row = get().await?.call.ok_or_else(invalid)?;
                if row.call_id != id || row.callee_id != self.owner {
                    return Err(invalid());
                }
                if !matches!(
                    row.state,
                    Some(p::call::State::Connecting(_) | p::call::State::Active(_))
                ) {
                    self.release(id).await?;
                    return Err(e);
                }
                // Only the private read can distinguish a winning accept from a sibling win.
                let r = api
                    .get_call_connection(p::GetCallConnectionRequest { call_id: id })
                    .await?;
                if !r
                    .connection
                    .and_then(|c| c.session)
                    .is_some_and(|s| s.call_id == id && s.generation > 0)
                {
                    return Err(invalid());
                }
                self.mark_fresh(id)
            }
        }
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
        let r = self.row().await?;
        if id <= 0 || r.dial.is_some() || r.selected.is_some_and(|old| old != id) {
            return Err(conflict());
        }
        if r.selected.is_none() {
            self.replace(r.revision, None, Some(id)).await?
        }
        Ok(())
    }
    pub async fn release(&self, id: i64) -> Result<(), TinkleError> {
        let r = self.row().await?;
        if r.selected == Some(id) {
            self.replace(r.revision, None, None).await?
        }
        Ok(())
    }
    pub async fn selected(&self) -> Result<Option<i64>, TinkleError> {
        Ok(self.row().await?.selected)
    }
    async fn lookup(
        &self,
        req: &p::StartCallRequest,
        rev: i64,
    ) -> Result<Option<i64>, TinkleError> {
        let q = p::GetCallRequest {
            selector: Some(p::get_call_request::Selector::IdempotencyKey(
                req.idempotency_key.clone(),
            )),
        };
        match self.client.calls().get_call(q).await {
            Ok(r) => {
                let c = r.call.ok_or_else(invalid)?;
                if c.call_id <= 0
                    || c.caller_id != self.owner
                    || c.callee_id != req.callee_id
                    || c.requested_media != req.requested_media
                    || c.profile != req.profile
                    || c.state.is_none()
                {
                    return Err(invalid());
                }
                self.replace(rev, None, Some(c.call_id)).await?;
                Ok(Some(c.call_id))
            }
            Err(e) if e.code() == ErrorCode::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
    pub async fn recover(&self) -> Result<Option<i64>, TinkleError> {
        let row = self.row().await?;
        if let Some(d) = row.dial {
            self.lookup(&self.decode(&d)?, row.revision).await
        } else {
            Ok(row.selected)
        }
    }
    pub async fn start(&self, peer: i64, video: bool) -> Result<i64, TinkleError> {
        let row = self.row().await?;
        let mode = if video { 2 } else { 1 };
        if peer <= 0 || peer == self.owner || row.selected.is_some() {
            return Err(invalid());
        }
        let now = millis()?;
        let newly_prepared = row.dial.is_none();
        let (req, rev) = if let Some(bytes) = row.dial {
            let r = self.decode(&bytes)?;
            let id = self.lookup(&r, row.revision).await?;
            if r.callee_id != peer || r.requested_media != mode {
                return Err(conflict());
            }
            if let Some(id) = id {
                return Ok(id);
            }
            let age = now
                .checked_sub(timestamp(&r.idempotency_key)?)
                .ok_or_else(invalid)?;
            if age >= 86_400_000 {
                self.replace(row.revision, None, None).await?;
                return Err(TinkleError::Sync("dial outcome unknown".into()));
            }
            (r, row.revision)
        } else {
            self.check_mode(mode).await?;
            let r = p::StartCallRequest {
                callee_id: peer,
                requested_media: mode,
                profile: 1,
                idempotency_key: new_key(now),
            };
            self.replace(row.revision, Some(r.encode_to_vec()), None)
                .await?;
            (r, row.revision + 1)
        };
        match self.client.calls().start_call(req.clone()).await {
            Ok(r) if r.call_id > 0 => {
                self.replace(rev, None, Some(r.call_id)).await?;
                if newly_prepared {
                    self.mark_fresh(r.call_id)?;
                }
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
                let id = self.lookup(&req, rev).await?.ok_or(e)?;
                if newly_prepared {
                    self.mark_fresh(id)?;
                }
                Ok(id)
            }
        }
    }
}
