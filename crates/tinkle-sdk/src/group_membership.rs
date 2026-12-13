//! Durable device membership. Only `join` can transmit JoinGroupCall. Media state,
//! relay credentials and endpoint fences exist only on the originating Returning socket.
use crate::{liveness::LiveGeneration, sending::Scope, Client, TinkleError};
pub mod management;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    sync::{atomic::Ordering, Arc},
    time::{SystemTime, UNIX_EPOCH},
};
use syntra_core::ErrorCode;
use tinkle_sdk_schema::proto as p;
pub use tinkle_sdk_storage::group_membership::JoinIntent;
use tinkle_sdk_storage::group_membership::{Journal, State};

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid group membership record".into())
}
fn stale() -> TinkleError {
    TinkleError::Sync("group membership changed".into())
}
fn end_disabled() -> TinkleError {
    TinkleError::Codec("group calls are Leave-only; End is disabled".into())
}
fn no_membership(e: &TinkleError) -> bool {
    matches!(
        e,
        TinkleError::Syntra(syntra_core::error::SyntraError::Rpc { .. })
    ) && !e.is_unknown_outcome()
        && matches!(e.code(), ErrorCode::NotFound | ErrorCode::PermissionDenied)
}

#[derive(Clone)]
pub struct Coordinator {
    client: Client,
    scope: Arc<Scope>,
    generation: Arc<LiveGeneration>,
    device: String,
    owner: i64,
}
impl Client {
    /// `owner` selects the host journal; it must also match the proved ACTIVE enrollment.
    pub async fn group_membership(&self, owner: i64) -> Result<Coordinator, TinkleError> {
        let client = self.own_dialog_scope(owner).await?;
        let generation = client.bound_send_generation().ok_or_else(stale)?;
        let device = {
            let source = client.trust_source.read().await;
            let crate::TrustSource::Returning { trust, enrollment } = &*source else {
                return Err(TinkleError::SignedOut);
            };
            if enrollment.active_user_id != Some(owner) {
                return Err(TinkleError::SignedOut);
            }
            let (handle, epoch) = enrollment.binding();
            let mut hash = Sha256::new();
            hash.update(trust.outbox_namespace());
            hash.update(handle);
            hash.update(epoch.to_be_bytes());
            format!("{:x}", hash.finalize())
        };
        let scope = Scope::capture(&client).await.map_err(|_| stale())?;
        let c = Coordinator {
            client,
            scope,
            generation,
            device,
            owner,
        };
        c.check()?;
        Ok(c)
    }
}

pub struct Endpoint {
    c: Coordinator,
    session: p::GroupCallSession,
    revision: i64,
}
pub struct Facts {
    pub session: p::GroupCallSession,
    pub servers: Vec<p::call_connection::IceServer>,
    pub video: bool,
    pub presentation_allowed: bool,
    pub participants: Vec<p::GroupCallParticipant>,
}

impl Coordinator {
    fn check(&self) -> Result<(), TinkleError> {
        self.client.transfer_application_fence()?;
        self.scope.check().map_err(|_| stale())?;
        if self.generation.retiring.load(Ordering::Acquire)
            || !Arc::ptr_eq(&self.generation, &self.client.session_generation()?)
        {
            return Err(stale());
        }
        Ok(())
    }
    fn writer(&self) -> Result<tokio::sync::MutexGuard<'_, ()>, TinkleError> {
        self.check()?;
        self.client
            .group_writer
            .try_lock()
            .map_err(|_| TinkleError::Sync("group membership busy".into()))
    }
    async fn journal<T: Send + 'static>(
        &self,
        op: impl FnOnce(Journal<'_>) -> Result<T, tinkle_sdk_storage::StorageError> + Send + 'static,
    ) -> Result<T, TinkleError> {
        self.check()?;
        let device = self.device.clone();
        let inc = self.scope.cache_incarnation();
        let r = self
            .scope
            .store(move |db, p, _| op(db.group_journal(p, &device, inc)))
            .await
            .map_err(|e| TinkleError::Sync(e.to_string()))?;
        self.check()?;
        Ok(r)
    }
    async fn row(&self, call: i64) -> Result<State, TinkleError> {
        self.journal(move |j| j.read(call)).await
    }
    async fn write(
        &self,
        rev: i64,
        call: i64,
        selected: Option<i64>,
        pending: Option<JoinIntent>,
    ) -> Result<i64, TinkleError> {
        self.journal(move |j| j.replace(rev, call, selected, pending.as_ref()))
            .await
    }
    /// Atomically compare or adopt the complete legacy batch, including its immutable receipt.
    pub async fn import(
        &self,
        token: String,
        selected: Option<i64>,
        mut joins: Vec<JoinIntent>,
    ) -> Result<String, TinkleError> {
        let _writer = self.writer()?;
        if !crate::enrollment::uuid(&token)
            || selected.is_some_and(|n| n <= 0)
            || joins.len() > 1024 - usize::from(selected.is_some())
        {
            return Err(invalid());
        }
        joins.sort_by_key(|j| j.call);
        let mut keys = HashSet::new();
        let mut last = 0;
        let mut h = Sha256::new();
        h.update(selected.unwrap_or(0).to_be_bytes());
        for j in &joins {
            if j.call <= last || j.previous < 0 || !valid_key(&j.key) || !keys.insert(&j.key) {
                return Err(invalid());
            }
            last = j.call;
            h.update(j.call.to_be_bytes());
            h.update(j.previous.to_be_bytes());
            h.update(j.key.as_bytes());
        }
        let receipt = token.clone();
        self.journal(move |j| j.import(&token, &h.finalize().into(), selected, &joins))
            .await?;
        Ok(receipt)
    }
    pub async fn selected(&self) -> Result<Option<i64>, TinkleError> {
        Ok(self.row(0).await?.selected)
    }
    async fn live(&self, id: i64) -> Result<(p::GroupCall, i64), TinkleError> {
        let r = self
            .client
            .calls()
            .get_group_call(p::GetGroupCallRequest { group_call_id: id })
            .await?;
        let call = r.group_call.ok_or_else(invalid)?;
        if call.group_call_id != id
            || r.last_participant_id < 0
            || !matches!(call.media_kind, 1 | 2)
        {
            return Err(invalid());
        }
        Ok((call, r.last_participant_id))
    }
    async fn connection(&self, id: i64) -> Result<p::GroupCallConnection, TinkleError> {
        self.client
            .calls()
            .get_group_call_connection(p::GetGroupCallConnectionRequest { group_call_id: id })
            .await?
            .connection
            .ok_or_else(invalid)
    }
    async fn roster(
        &self,
        s: &p::GroupCallSession,
    ) -> Result<Vec<p::GroupCallParticipant>, TinkleError> {
        let mut token = String::new();
        let mut seen = HashSet::new();
        let mut rev = None;
        let mut last = 0;
        let mut rows = Vec::new();
        loop {
            let page = self
                .client
                .calls()
                .list_group_call_participants(p::ListGroupCallParticipantsRequest {
                    group_call_id: s.group_call_id,
                    page_size: 100,
                    page_token: token,
                })
                .await?;
            if page.participants_revision == 0
                || rev
                    .replace(page.participants_revision)
                    .is_some_and(|v| v != page.participants_revision)
                || page.participants.len() > 100
                || rows.len() + page.participants.len() > 1024
            {
                return Err(stale());
            }
            if !page.next_page_token.is_empty() && page.participants.is_empty() {
                return Err(invalid());
            }
            for row in page.participants {
                if row.group_call_id != s.group_call_id
                    || row.participant_id <= last
                    || row.user_id <= 0
                    || row.revision == 0
                    || !(1..=4).contains(&row.role)
                {
                    return Err(invalid());
                }
                last = row.participant_id;
                rows.push(row);
            }
            token = page.next_page_token;
            if token.is_empty() {
                break;
            }
            if token.len() > 1024 || !seen.insert(token.clone()) {
                return Err(invalid());
            }
        }
        if !rows
            .iter()
            .any(|r| r.participant_id == s.participant_id && r.user_id == self.owner)
        {
            return Err(stale());
        }
        Ok(rows)
    }
    async fn facts(
        &self,
        call: p::GroupCall,
        s: p::GroupCallSession,
    ) -> Result<Facts, TinkleError> {
        let participants = self.roster(&s).await?;
        // Last private read follows the roster scan and must still name exactly this endpoint.
        let mut connection = self.connection(s.group_call_id).await?;
        let mut servers = relays(&connection, &s)?;
        if servers.is_empty() {
            connection = self.connection(s.group_call_id).await?;
            servers = relays(&connection, &s)?;
            if servers.is_empty() {
                return Err(invalid());
            }
        }
        self.check()?;
        Ok(Facts {
            session: s,
            servers,
            video: call.media_kind == 2,
            presentation_allowed: call.settings.is_some_and(|s| s.allow_presentation),
            participants,
        })
    }
    async fn install(
        &self,
        rev: i64,
        call: p::GroupCall,
        s: p::GroupCallSession,
    ) -> Result<(Endpoint, Facts), TinkleError> {
        let id = s.group_call_id;
        let facts = self.facts(call, s.clone()).await?;
        let revision = self.write(rev, id, Some(id), None).await?;
        self.generation
            .group_endpoint
            .store(revision, Ordering::Release);
        Ok((
            Endpoint {
                c: self.clone(),
                session: s,
                revision,
            },
            facts,
        ))
    }
    /// Sole join sender. A retained selection triggers device recovery, never another join.
    pub async fn join(&self, id: i64) -> Result<(Endpoint, Facts), TinkleError> {
        let _writer = self.writer()?;
        if id <= 0 {
            return Err(invalid());
        }
        let row = self.row(id).await?;
        if let Some(selected) = row.selected {
            if selected != id {
                return Err(stale());
            }
            return self.recover_inner(id, row).await;
        }
        let (call, previous) = self.live(id).await?;
        started(&call)?;
        let retry = row.pending.is_some();
        let j = match row.pending {
            Some(j) => j,
            None => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| invalid())?
                    .as_millis()
                    .try_into()
                    .map_err(|_| invalid())?;
                JoinIntent {
                    call: id,
                    previous,
                    key: crate::direct_calls::new_key(now),
                }
            }
        };
        if !valid_key(&j.key) || j.previous < 0 {
            return Err(invalid());
        }
        // A disconnect after remote commit but before reply still leaves an ID for
        // read-only device discovery, as well as the exact intent for explicit retry.
        let rev = self
            .write(row.revision, id, Some(id), Some(j.clone()))
            .await?;
        let result = self
            .client
            .calls()
            .join_group_call(p::JoinGroupCallRequest {
                group_call_id: id,
                idempotency_key: j.key,
                previous_participant_id: j.previous,
            })
            .await;
        let reply = match result {
            Ok(r) => r,
            Err(e) => {
                if matches!(
                    e,
                    TinkleError::Syntra(syntra_core::error::SyntraError::Rpc { .. })
                ) && !e.is_unknown_outcome()
                {
                    self.write(rev, id, None, None).await?;
                }
                return Err(e);
            }
        };
        let s = session(reply.session, id)?;
        if s.participant_id == j.previous {
            return Err(invalid());
        }
        let rev = self.write(rev, id, Some(id), None).await?;
        // An exact replay might recover a previously negotiated peer. Never reset its sequences in place.
        let s = if retry { self.restart(&s).await? } else { s };
        self.install(rev, call, s).await
    }
    /// Private lookup only. Restart a verified existing transport before handing it to a new peer.
    pub async fn recover(&self, id: i64) -> Result<(Endpoint, Facts), TinkleError> {
        let _writer = self.writer()?;
        if id <= 0 {
            return Err(invalid());
        }
        let row = self.row(id).await?;
        if row.selected.is_some_and(|s| s != id) {
            return Err(stale());
        }
        self.recover_inner(id, row).await
    }
    async fn recover_inner(&self, id: i64, row: State) -> Result<(Endpoint, Facts), TinkleError> {
        let lookup = async {
            let (call, _) = self.live(id).await?;
            if matches!(
                call.state,
                Some(p::group_call::State::EndedAt(_) | p::group_call::State::CancelledAt(_))
            ) {
                return Ok(None);
            }
            started(&call)?;
            let s = session(self.connection(id).await?.session, id)?;
            Ok(Some((call, s)))
        }
        .await;
        let (call, s) = match lookup {
            Ok(Some(pair)) => pair,
            Ok(None) => {
                self.write(row.revision, id, None, None).await?;
                return Err(stale());
            }
            Err(e) => {
                if no_membership(&e) && row.selected == Some(id) {
                    self.write(row.revision, id, None, row.pending).await?;
                }
                return Err(e);
            }
        };
        self.generation.group_endpoint.store(0, Ordering::Release);
        let rev = self.write(row.revision, id, Some(id), None).await?;
        let next = self.restart(&s).await?;
        self.install(rev, call, next).await
    }
    async fn restart(&self, old: &p::GroupCallSession) -> Result<p::GroupCallSession, TinkleError> {
        let r = self
            .client
            .calls()
            .restart_group_call_connection(p::RestartGroupCallConnectionRequest {
                session: Some(old.clone()),
            })
            .await;
        let c = match r {
            Ok(r) => r.connection.ok_or_else(invalid)?,
            Err(e) if !no_membership(&e) => self.connection(old.group_call_id).await?,
            Err(e) => return Err(e),
        };
        let s = session(c.session, old.group_call_id)?;
        if s.participant_id != old.participant_id
            || s.session_id != old.session_id
            || s.generation <= old.generation
        {
            return Err(stale());
        }
        Ok(s)
    }
}
fn started(call: &p::GroupCall) -> Result<(), TinkleError> {
    if matches!(call.state, Some(p::group_call::State::StartedAt(_))) {
        Ok(())
    } else {
        Err(stale())
    }
}
fn valid_key(key: &str) -> bool {
    crate::enrollment::uuid(key)
        && key.bytes().all(|b| !b.is_ascii_uppercase())
        && key.as_bytes()[14] == b'7'
        && matches!(key.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
}
fn session(s: Option<p::GroupCallSession>, call: i64) -> Result<p::GroupCallSession, TinkleError> {
    s.filter(|s| {
        s.group_call_id == call
            && s.participant_id > 0
            && s.generation > 0
            && (1..=128).contains(&s.session_id.len())
    })
    .ok_or_else(invalid)
}
fn relays(
    c: &p::GroupCallConnection,
    s: &p::GroupCallSession,
) -> Result<Vec<p::call_connection::IceServer>, TinkleError> {
    if c.session.as_ref() != Some(s) || !c.relay_only || !(1..=8).contains(&c.ice_servers.len()) {
        return Err(invalid());
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid())?
        .as_secs();
    let mut servers = Vec::new();
    for ice in &c.ice_servers {
        let expires = ice.expires_at.ok_or_else(invalid)?.seconds;
        if expires <= 0 || expires as u64 <= now {
            continue;
        }
        if !(1..=8).contains(&ice.urls.len())
            || ice
                .urls
                .iter()
                .any(|u| u.len() > 2048 || !(u.starts_with("turn:") || u.starts_with("turns:")))
            || !(1..=512).contains(&ice.username.len())
            || !(1..=512).contains(&ice.credential.len())
        {
            return Err(invalid());
        }
        servers.push(ice.clone());
    }
    Ok(servers)
}

impl Endpoint {
    /// Synchronous host fence, including socket loss. Must be checked after media awaits.
    pub fn current(&self) -> bool {
        self.c.check().is_ok()
            && self.c.generation.group_endpoint.load(Ordering::Acquire) == self.revision
    }
    pub fn retire(&self) {
        let _ = self.c.generation.group_endpoint.compare_exchange(
            self.revision,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    async fn selected(&self) -> Result<(), TinkleError> {
        let id = self.session.group_call_id;
        if !self.current() {
            return Err(stale());
        }
        let row = self.c.row(id).await?;
        if row.revision != self.revision || row.selected != Some(id) {
            return Err(stale());
        }
        Ok(())
    }
    async fn verified(&self) -> Result<Facts, TinkleError> {
        self.selected().await?;
        let id = self.session.group_call_id;
        let (call, _) = self.c.live(id).await?;
        started(&call)?;
        let facts = self.c.facts(call, self.session.clone()).await?;
        if !self.current() {
            return Err(stale());
        }
        Ok(facts)
    }
    pub async fn refresh(&self) -> Result<Facts, TinkleError> {
        let _writer = self.c.writer()?;
        let result = self.verified().await;
        if let Err(e) = &result {
            self.retire();
            if no_membership(e) {
                self.c
                    .write(self.revision, self.session.group_call_id, None, None)
                    .await?;
            }
        }
        result
    }
    /// Explicit peer repair targets only the displayed endpoint; recovery of a
    /// successor after reconnect is a different operation.
    pub async fn restart(&self) -> Result<(Endpoint, Facts), TinkleError> {
        let _writer = self.c.writer()?;
        self.selected().await?;
        let id = self.session.group_call_id;
        let (call, _) = self.c.live(id).await?;
        started(&call)?;
        self.consume()?;
        let s = self.c.restart(&self.session).await?;
        self.c.install(self.revision, call, s).await
    }
    /// Legacy selector retained for compatibility; never consumes the endpoint or sends End.
    pub async fn end(&self) -> Result<(), TinkleError> {
        Err(end_disabled())
    }
    pub async fn leave(&self) -> Result<(), TinkleError> {
        let _writer = self.c.writer()?;
        self.selected().await?;
        let id = self.session.group_call_id;
        let (call, _) = self.c.live(id).await?;
        started(&call)?;
        // Departure does not require a working peer or an unexpired relay grant.
        if self.c.connection(id).await?.session.as_ref() != Some(&self.session) {
            self.retire();
            return Err(stale());
        }
        // Consume before dispatch, including when the reply or its foreign waiter is lost.
        let rev = self.c.write(self.revision, id, Some(id), None).await?;
        self.consume()?;
        self.c
            .client
            .calls()
            .leave_group_call(p::LeaveGroupCallRequest {
                session: Some(self.session.clone()),
            })
            .await?;
        self.c.write(rev, id, None, None).await?;
        Ok(())
    }
    fn consume(&self) -> Result<(), TinkleError> {
        self.c
            .generation
            .group_endpoint
            .compare_exchange(self.revision, 0, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| stale())
    }
}
