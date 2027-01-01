//! Durable device membership. Only `join` can transmit JoinGroupCall. Media state,
//! relay credentials and endpoint fences exist only on the originating Returning socket.
use crate::{
    call_updates::{Scope as CallScope, Watch},
    liveness::LiveGeneration,
    sending::Scope,
    Client, TinkleError,
};
pub mod directory;
pub mod management;
pub mod media;
mod moderation;
mod snapshot;
pub(crate) use moderation::JoinedDisplay;
pub use moderation::ParticipantChange;
pub use moderation::{JoinedMember, JoinedRoom};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};
use syntra_core::ErrorCode;
use tinkle_sdk_schema::{methods::callsservice, proto as p};
pub use tinkle_sdk_storage::group_membership::JoinIntent;
use tinkle_sdk_storage::group_membership::{Journal, Repair, State};

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid group membership record".into())
}
fn stale() -> TinkleError {
    TinkleError::Sync("group membership changed".into())
}
fn end_disabled() -> TinkleError {
    TinkleError::Codec("group calls are Leave-only; End is disabled".into())
}
fn refused(e: &TinkleError) -> bool {
    matches!(
        e,
        TinkleError::Syntra(syntra_core::error::SyntraError::Rpc { raw_code: None, .. })
    ) && !e.is_unknown_outcome()
        && matches!(
            e.code(),
            ErrorCode::PermissionDenied
                | ErrorCode::Unauthenticated
                | ErrorCode::NotFound
                | ErrorCode::FailedPrecondition
                | ErrorCode::InvalidArgument
                | ErrorCode::Unimplemented
        )
}
fn no_membership(e: &TinkleError) -> bool {
    refused(e) && e.code() == ErrorCode::NotFound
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
    peer_owner: crate::call_media::PeerOwner,
    media: tokio::sync::Mutex<media::Exchange>,
    pub(crate) presentations: crate::presentations::Presentations,
    c: Coordinator,
    watch: Watch,
    active: Watch,
    retired: AtomicBool,
    session: p::GroupCallSession,
    revision: i64,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.retire();
    }
}

/// Preserve the predecessor without retaining an endpoint handle. A winning
/// generation must still belong to this exact device participation.
fn repair_marker(s: &p::GroupCallSession, generation: u64) -> Repair {
    let mut hash = Sha256::new();
    hash.update(b"group-repair-v1");
    hash.update(s.group_call_id.to_be_bytes());
    hash.update(s.participant_id.to_be_bytes());
    hash.update(generation.to_be_bytes());
    hash.update(s.session_id.as_bytes());
    Repair {
        generation,
        binding: hash.finalize().into(),
    }
}

fn visible(watches: &[Watch]) -> Result<(), TinkleError> {
    watches.iter().try_for_each(Watch::check)
}

/// A dropped journal waiter can still commit its reservation. Roll back only
/// that revision, and only when transport provably never saw the operation.
struct RepairPermit {
    revision: i64,
    sent: Arc<AtomicBool>,
    rollback: Option<Box<dyn FnOnce() + Send>>,
}

impl Drop for RepairPermit {
    fn drop(&mut self) {
        if !self.sent.load(Ordering::SeqCst) {
            if let Some(undo) = self.rollback.take() {
                undo();
            }
        }
    }
}
pub struct Facts {
    pub session: p::GroupCallSession,
    pub servers: Vec<p::call_connection::IceServer>,
    pub video: bool,
    pub presentation_allowed: bool,
    pub participants: Vec<p::GroupCallParticipant>,
}

impl Coordinator {
    fn replace_endpoint(&self, revision: i64) {
        let prior = self
            .generation
            .group_endpoint
            .swap(revision, Ordering::AcqRel);
        if prior != 0 {
            self.generation.call_visibility.retire_group_peer(prior);
        }
    }

    fn watch(&self, id: i64) -> Watch {
        self.generation.call_visibility.watch_group(id)
    }

    /// A retained management view is scoped to this enrollment and socket.
    pub fn current(&self) -> bool {
        self.check().is_ok()
    }

    fn check(&self) -> Result<(), TinkleError> {
        self.scope.check().map_err(|_| stale())?;
        // An open socket can already have lost Returning authorization.
        self.client.check_owner_read(Some(self.owner))?;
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
        let client = self.client.clone();
        let owner = self.owner;
        let r = self
            .scope
            .store(move |db, p, _| {
                client
                    .check_owner_read(Some(owner))
                    .map_err(|_| tinkle_sdk_storage::StorageError::CacheScopeChanged)?;
                op(db.group_journal(p, &device, inc))
            })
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
        self.check()?;
        let r = self
            .client
            .calls()
            .get_group_call(p::GetGroupCallRequest { group_call_id: id })
            .await?;
        self.check()?;
        let last = r.last_participant_id;
        Ok((snapshot::validate(r, id)?, last))
    }
    async fn connection(&self, id: i64) -> Result<p::GroupCallConnection, TinkleError> {
        self.check()?;
        let connection = self
            .client
            .calls()
            .get_group_call_connection(p::GetGroupCallConnectionRequest { group_call_id: id })
            .await?
            .connection
            .ok_or_else(invalid)?;
        self.check()?;
        Ok(connection)
    }
    async fn roster(
        &self,
        watches: &[Watch],
        call: &p::GroupCall,
        s: &p::GroupCallSession,
    ) -> Result<Vec<p::GroupCallParticipant>, TinkleError> {
        let mut token = String::new();
        let mut seen = HashSet::new();
        let mut users = HashSet::new();
        let mut last = 0;
        let mut rows = Vec::new();
        loop {
            self.check()?;
            visible(watches)?;
            let page = self
                .client
                .calls()
                .list_group_call_participants(p::ListGroupCallParticipantsRequest {
                    group_call_id: s.group_call_id,
                    page_size: 100,
                    page_token: token,
                })
                .await?;
            if page.participants_revision != call.participants_revision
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
                    || !users.insert(row.user_id)
                    || row.revision == 0
                    || !(1..=4).contains(&row.role)
                    || row.role == 4 && row.user_id != call.creator_user_id
                    || row.restrictions.is_none()
                    || !snapshot::joined_after_start(call, &row)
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
        if rows.len() != call.participant_count as usize
            || !rows
                .iter()
                .any(|r| r.participant_id == s.participant_id && r.user_id == self.owner)
        {
            return Err(stale());
        }
        Ok(rows)
    }
    async fn facts(
        &self,
        watches: &[Watch],
        call: p::GroupCall,
        s: p::GroupCallSession,
    ) -> Result<Facts, TinkleError> {
        let participants = self.roster(watches, &call, &s).await?;
        // Last private read follows the roster scan and must still name exactly this endpoint.
        visible(watches)?;
        let mut connection = self.connection(s.group_call_id).await?;
        let mut servers = relays(&connection, &s)?;
        if servers.is_empty() {
            visible(watches)?;
            connection = self.connection(s.group_call_id).await?;
            servers = relays(&connection, &s)?;
            if servers.is_empty() {
                return Err(invalid());
            }
        }
        self.check()?;
        visible(watches)?;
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
        watch: Watch,
        rev: i64,
        call: p::GroupCall,
        s: p::GroupCallSession,
    ) -> Result<(Endpoint, Facts), TinkleError> {
        let id = s.group_call_id;
        watch.check()?;
        let visibility = &self.generation.call_visibility;
        let active = visibility.watch(CallScope::Active(s.clone()));
        active.check()?;
        // Join changes the roster. Do not publish the pre-dispatch policy or
        // combine a successor's participation with the original private reply.
        let incoming = visibility.watch(CallScope::Snapshot(id, 0, 0));
        let (current, last) = self.live(id).await?;
        started(&current)?;
        if last != s.participant_id || !snapshot::follows(&call, &current) {
            return Err(stale());
        }
        let watches = [
            watch.clone(),
            active.clone(),
            visibility.watch_snapshot(&current),
        ];
        incoming.check()?;
        let facts = self.facts(&watches, current.clone(), s.clone()).await?;
        let fence = watches.clone();
        let revision = self
            .journal(move |j| {
                visible(&fence).map_err(|_| tinkle_sdk_storage::StorageError::IntentConflict)?;
                j.replace(rev, id, Some(id), None)
            })
            .await?;
        visible(&watches)?;
        self.replace_endpoint(revision);
        let peer_owner = crate::call_media::PeerOwner::issue(
            &self.client,
            self.scope.clone(),
            self.owner,
            crate::call_media::Endpoint::Group(revision, active.clone()),
            p::call_reference::Kind::GroupCallId(id),
            s.generation,
            (facts.video, &facts.servers),
        )?;
        self.display(revision, &current, &facts, &watches)?;
        Ok((
            Endpoint {
                peer_owner,
                media: Default::default(),
                presentations: Default::default(),
                c: self.clone(),
                watch,
                active,
                retired: AtomicBool::new(false),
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
        let watch = self.watch(id);
        let row = self.row(id).await?;
        watch.check()?;
        if let Some(selected) = row.selected {
            if selected != id {
                return Err(stale());
            }
            return self.recover_inner(id, row, watch).await;
        }
        let (call, previous) = self.live(id).await?;
        watch.check()?;
        started(&call)?;
        let retry = row.pending.is_some();
        let j = match row.pending {
            Some(j) => j,
            None => JoinIntent {
                call: id,
                previous,
                key: crate::direct_calls::new_key(crate::direct_calls::millis()?),
            },
        };
        if !valid_key(&j.key) || j.previous < 0 {
            return Err(invalid());
        }
        // A disconnect after remote commit but before reply still leaves an ID for
        // read-only device discovery, as well as the exact intent for explicit retry.
        let rev = self
            .write(row.revision, id, Some(id), Some(j.clone()))
            .await?;
        watch.check()?;
        let request = p::JoinGroupCallRequest {
            group_call_id: id,
            idempotency_key: j.key.clone(),
            previous_participant_id: j.previous,
        };
        let result = if retry {
            crate::sending::direct::group_calls::retained::<p::JoinGroupCallResponse>(
                &self.client,
                callsservice::JOIN_GROUP_CALL,
                &request.encode_to_vec(),
            )
            .await
        } else {
            self.client.calls().join_group_call(request).await
        };
        let reply = match result {
            Ok(r) => r,
            Err(e) => {
                // Refusing a replay cannot disprove a previous commit. Drop
                // only the lookup hint: explicit retry still needs this key.
                if refused(&e) && self.check().is_ok() {
                    self.write(rev, id, None, retry.then_some(j)).await?;
                }
                return Err(e);
            }
        };
        watch.check()?;
        let s = session(reply.session, id)?;
        if s.participant_id == j.previous {
            return Err(invalid());
        }
        // An exact replay might recover a previously negotiated peer. Never reset its sequences in place.
        let (rev, s) = if retry {
            self.verify_session(&s).await?;
            let permit = self.begin_repair(rev, &s).await?;
            (permit.revision, self.restart(&watch, &s, permit).await?)
        } else {
            (rev, s)
        };
        self.generation.call_visibility.refresh_groups();
        self.install(watch, rev, call, s).await
    }
    /// Private lookup only. Restart a verified existing transport before handing it to a new peer.
    pub async fn recover(&self, id: i64) -> Result<(Endpoint, Facts), TinkleError> {
        let _writer = self.writer()?;
        if id <= 0 {
            return Err(invalid());
        }
        let watch = self.watch(id);
        let row = self.row(id).await?;
        watch.check()?;
        if row.selected.is_some_and(|s| s != id) {
            return Err(stale());
        }
        self.recover_inner(id, row, watch).await
    }
    async fn recover_inner(
        &self,
        id: i64,
        row: State,
        watch: Watch,
    ) -> Result<(Endpoint, Facts), TinkleError> {
        let lookup = async {
            let (call, last) = self.live(id).await?;
            if matches!(
                call.state,
                Some(p::group_call::State::EndedAt(_) | p::group_call::State::CancelledAt(_))
            ) {
                return Ok(None);
            }
            started(&call)?;
            watch.check()?;
            let s = session(self.connection(id).await?.session, id)?;
            if last != s.participant_id || row.pending.as_ref().is_some_and(|j| j.previous == last)
            {
                return Err(stale());
            }
            Ok(Some((call, s)))
        }
        .await;
        let (call, s) = match lookup {
            Ok(Some(pair)) => pair,
            Ok(None) => {
                self.replace_endpoint(0);
                self.write(row.revision, id, None, None).await?;
                return Err(stale());
            }
            Err(e) => {
                if no_membership(&e) && row.selected == Some(id) && self.check().is_ok() {
                    self.replace_endpoint(0);
                    self.write(row.revision, id, None, row.pending).await?;
                }
                return Err(e);
            }
        };
        watch.check()?;
        self.replace_endpoint(0);
        if let Some(repair) = row.repair {
            // The previous peer was consumed before dispatch and no winner
            // has been handed out. Never restart this discovery, even on a tie.
            if s.generation <= repair.generation || repair_marker(&s, repair.generation) != repair {
                return Err(stale());
            }
            return self.install(watch, row.revision, call, s).await;
        }
        let permit = self.begin_repair(row.revision, &s).await?;
        let rev = permit.revision;
        let next = self.restart(&watch, &s, permit).await?;
        self.install(watch, rev, call, next).await
    }
    async fn begin_repair(
        &self,
        rev: i64,
        s: &p::GroupCallSession,
    ) -> Result<RepairPermit, TinkleError> {
        let id = s.group_call_id;
        let repair = repair_marker(s, s.generation);
        let db = self.client.sqlite_storage().ok_or_else(stale)?;
        let principal = format!("user:{}", self.owner);
        let device = self.device.clone();
        let inc = self.scope.cache_incarnation();
        let runtime = tokio::runtime::Handle::current();
        self.journal(move |j| {
            let revision = j.begin_repair(rev, id, repair)?;
            Ok(RepairPermit {
                revision,
                sent: Default::default(),
                rollback: Some(Box::new(move || {
                    runtime.spawn_blocking(move || {
                        let journal = db.group_journal(&principal, &device, inc);
                        if let Ok(state) = journal.read(id) {
                            if state.revision == revision && state.repair == Some(repair) {
                                let _ = journal.replace(
                                    revision,
                                    id,
                                    state.selected,
                                    state.pending.as_ref(),
                                );
                            }
                        }
                    });
                })),
            })
        })
        .await
    }
    async fn verify_session(&self, s: &p::GroupCallSession) -> Result<(), TinkleError> {
        if self.connection(s.group_call_id).await?.session.as_ref() != Some(s) {
            return Err(stale());
        }
        Ok(())
    }
    async fn restart(
        &self,
        watch: &Watch,
        old: &p::GroupCallSession,
        permit: RepairPermit,
    ) -> Result<p::GroupCallSession, TinkleError> {
        self.check()?;
        watch.check()?;
        if old.generation == u64::MAX {
            return Err(stale());
        }
        use crate::sending::direct;
        let request = p::RestartGroupCallConnectionRequest {
            session: Some(old.clone()),
        };
        let r = Box::pin(direct::call(
            &self.client,
            direct::command(callsservice::RESTART_GROUP_CALL_CONNECTION).ok_or_else(invalid)?,
            direct::Payload::Repair(request.encode_to_vec(), permit.sent.clone()),
            30_000,
            &crate::CancelToken::new(),
            |bytes| p::RestartGroupCallConnectionResponse::decode(bytes).map_err(|_| invalid()),
        ))
        .await;
        if !permit.sent.load(Ordering::SeqCst) {
            return Err(r.err().unwrap_or_else(stale));
        }
        let c = match r {
            Ok((_, r)) => r.connection.ok_or_else(invalid)?,
            Err(e) if !no_membership(&e) && self.check().is_ok() => {
                watch.check()?;
                self.connection(old.group_call_id).await?
            }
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
    // The server applies the first-use window, not the age of an accepted binding.
    crate::direct_calls::timestamp(key).is_ok_and(|issued| {
        issued > 0 && crate::direct_calls::millis().is_ok_and(|now| issued <= now)
    })
}

#[cfg(test)]
#[tokio::test]
async fn dropped_group_repair_before_dispatch_only_releases_its_own_marker() {
    use crate::session_review_tests::support;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("membership.sqlite");
    let db = Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let client = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        crate::TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db,
    );
    client.set_principal_user_id(42).await;
    let socket = LiveGeneration::new(true, client.retirement.revision());
    client.session_state.network(socket, true);
    client.session_state.authentication(true);
    let group = client.group_membership(42).await.unwrap();
    let session = p::GroupCallSession {
        group_call_id: 17,
        participant_id: 2,
        generation: 1,
        session_id: "fixture".into(),
    };
    let first = group.begin_repair(0, &session).await.unwrap();
    assert!(group.row(17).await.unwrap().repair.is_some());
    drop(first);
    let row = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let row = group.row(17).await.unwrap();
            if row.repair.is_none() {
                break row;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(row.selected, Some(17));
    let second = group.begin_repair(row.revision, &session).await.unwrap();
    second.sent.store(true, Ordering::SeqCst);
    drop(second);
    assert!(group.row(17).await.unwrap().repair.is_some());
    client.close().await;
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
        let expires = ice.expires_at.ok_or_else(invalid)?;
        crate::direct_calls::control::timestamp_ms(expires)?;
        if expires.seconds as u64 <= now {
            continue;
        }
        if !(1..=8).contains(&ice.urls.len())
            || ice.urls.iter().any(|u| {
                u.len() > 2048
                    || u.strip_prefix("turn:")
                        .or_else(|| u.strip_prefix("turns:"))
                        .is_none_or(|addr| {
                            addr.is_empty()
                                || addr.contains(char::is_whitespace)
                                || addr.contains(char::is_control)
                        })
            })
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
    pub fn media_ticket(&self) -> Arc<crate::call_media::CallMediaTicket> {
        self.peer_owner.0.clone()
    }

    /// Synchronous host fence, including socket loss. Must be checked after media awaits.
    pub fn current(&self) -> bool {
        self.watch.check().is_ok() && self.active.check().is_ok() && self.selected_here()
    }
    /// The provider never supplies the call identity.
    pub fn record_quality(
        &self,
        value: crate::call_history::CallQuality,
    ) -> Result<(), TinkleError> {
        if !self.current() {
            return Err(stale());
        }
        self.c
            .generation
            .call_visibility
            .quality
            .record(true, self.session.group_call_id, value)
    }
    fn selected_here(&self) -> bool {
        !self.retired.load(Ordering::Acquire)
            && self.c.check().is_ok()
            && self.c.generation.group_endpoint.load(Ordering::Acquire) == self.revision
    }
    pub fn retire(&self) {
        // Consumption already removed the displayed revision during a repair.
        // A concurrent local retirement must also fence its outstanding result.
        self.retired.store(true, Ordering::Release);
        self.peer_owner.0.revoke();
        let _ = self.c.generation.group_endpoint.compare_exchange(
            self.revision,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.discard_roster();
    }
    fn discard_roster(&self) {
        if let Ok(mut slot) = self.c.generation.joined_room.lock() {
            if slot.as_ref().is_some_and(|s| s.revision == self.revision) {
                *slot = None
            }
        }
    }
    async fn selected(&self) -> Result<(), TinkleError> {
        let id = self.session.group_call_id;
        if !self.selected_here() {
            return Err(stale());
        }
        let row = self.c.row(id).await?;
        if row.revision != self.revision || row.selected != Some(id) || !self.selected_here() {
            return Err(stale());
        }
        Ok(())
    }
    async fn live(&self) -> Result<p::GroupCall, TinkleError> {
        self.selected().await?;
        let (call, last) = self.c.live(self.session.group_call_id).await?;
        started(&call)?;
        if last != self.session.participant_id {
            return Err(stale());
        }
        Ok(call)
    }
    async fn verified(&self) -> Result<Facts, TinkleError> {
        self.watch.check()?;
        self.active.check()?;
        let incoming = self.c.generation.call_visibility.watch(CallScope::Snapshot(
            self.session.group_call_id,
            0,
            0,
        ));
        let call = self.live().await?;
        let watches = [
            self.watch.clone(),
            self.active.clone(),
            self.c.generation.call_visibility.watch_snapshot(&call),
        ];
        incoming.check()?;
        let facts = self
            .c
            .facts(&watches, call.clone(), self.session.clone())
            .await?;
        visible(&watches)?;
        if !self.current() {
            return Err(stale());
        }
        self.c.display(self.revision, &call, &facts, &watches)?;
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
        self.active.check()?;
        self.watch.check()?;
        let call = self.departure_or_repair().await?;
        self.watch.check()?;
        self.active.check()?;
        self.consume()?;
        let permit = self.c.begin_repair(self.revision, &self.session).await?;
        let rev = permit.revision;
        self.active.check()?;
        if self.retired.load(Ordering::Acquire) {
            return Err(stale());
        }
        let s = self.c.restart(&self.watch, &self.session, permit).await?;
        if self.retired.load(Ordering::Acquire) {
            return Err(stale());
        }
        let (endpoint, facts) = self.c.install(self.watch.clone(), rev, call, s).await?;
        if self.retired.load(Ordering::Acquire) {
            endpoint.retire();
            return Err(stale());
        }
        Ok((endpoint, facts))
    }
    /// Legacy selector retained for compatibility; never consumes the endpoint or sends End.
    pub async fn end(&self) -> Result<(), TinkleError> {
        Err(end_disabled())
    }
    async fn departure_or_repair(&self) -> Result<p::GroupCall, TinkleError> {
        let result = async {
            let call = self.live().await?;
            self.c.verify_session(&self.session).await?;
            Ok(call)
        }
        .await;
        if result.is_err() {
            self.retire();
        }
        result
    }
    /// A visibility hint fences media, not departure. Require a fresh private
    /// match, not a working peer or an unexpired relay grant.
    pub async fn leave(&self) -> Result<(), TinkleError> {
        let _writer = self.c.writer()?;
        let id = self.session.group_call_id;
        self.departure_or_repair().await?;
        // Consume before the cancellable journal wait as well as dispatch.
        self.consume()?;
        let rev = self.c.write(self.revision, id, Some(id), None).await?;
        self.c
            .client
            .calls()
            .leave_group_call(p::LeaveGroupCallRequest {
                session: Some(self.session.clone()),
            })
            .await?;
        self.c.write(rev, id, None, None).await?;
        self.c.generation.call_visibility.refresh_groups();
        Ok(())
    }
    fn consume(&self) -> Result<(), TinkleError> {
        self.peer_owner.0.revoke();
        self.c
            .generation
            .group_endpoint
            .compare_exchange(self.revision, 0, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| self.discard_roster())
            .map_err(|_| stale())
    }
}
