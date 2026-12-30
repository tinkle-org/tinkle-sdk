//! A dialog selects a candidate. Only a current, authorized room response
//! supplies a total. Never consult the owner's slot or a contributor list.
use super::{closed, snapshots::canonical, Chat, Client, LiveGeneration, Storage, TinkleError};
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    sync::{atomic::Ordering::SeqCst, Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tinkle_sdk_schema::{methods::boostsservice::GET_BOOST_STATUS, proto as p};
use tinkle_sdk_storage::{
    boosts::{Room, RoomStatus},
    DialogFilter, StorageError,
};
use tokio::{
    sync::Notify,
    time::{sleep, Instant},
};

const LIMIT: usize = 1024;
const READ_TIME: Duration = Duration::from_secs(5);

mod contributors;
pub(crate) use contributors::BoostProjection;
pub use contributors::LocalBoostContributors;

/// All three room fields are absent on a miss. Zero active boosts is a
/// confirmed result, not a fallback. The limit does not grant pin permission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalBoostStatus {
    pub revision: i64,
    pub room_revision: Option<u64>,
    pub active_boost_count: Option<u64>,
    pub shared_pin_limit: Option<u32>,
}

#[derive(Default)]
struct Changes {
    lease: [u8; 16],
    active: bool,
    retiring: HashSet<[u8; 16]>,
    retry: HashMap<Room, Instant>,
    epoch: u64,
    cleared: u64,
    withdrawn: HashMap<Room, u64>,
    contributor_changes: HashMap<Room, u64>,
    contributor_pending: HashSet<Room>,
    contributor_requests: HashSet<Room>,
    closed: bool,
    all: bool,
    pending: HashMap<Room, u64>,
    urgent: HashSet<Room>,
    denied: HashSet<Room>,
    floors: HashMap<Room, u64>,
}

/// Only outstanding withdrawals, revision floors and retry times cross
/// connection boundaries. A new socket always needs its own authorized read.
#[derive(Default)]
pub(crate) struct RoomBacklog {
    changes: Mutex<Changes>,
    withdraw: Notify,
}

pub(crate) struct RoomStatuses {
    db: Arc<Storage>,
    principal: String,
    source: String,
    incarnation: u64,
    lease: [u8; 16],
    backlog: Arc<RoomBacklog>,
    wake: Notify,
}

pub(crate) fn selector(target: Option<p::RoomQueryTarget>) -> Option<Room> {
    use p::room_query_target::Room::*;
    match target?.room? {
        ChatId(id @ 1..) => Some(Room::Group(id)),
        ChannelId(id @ 1..) => Some(Room::Channel(id)),
        _ => None,
    }
}

fn id(room: Room) -> i64 {
    match room {
        Room::Group(n) | Room::Channel(n) => n,
    }
}

fn candidate(db: &Storage, principal: &str, id: i64) -> Result<Option<(Room, u64)>, StorageError> {
    let page =
        db.local_dialog_page(principal, "", DialogFilter::Peer("room", id), None, None, 1)?;
    let key = format!("target:room:{id}");
    if !page.heads.first().is_some_and(|head| {
        head.target_key == key
            && p::Dialog::decode(&*head.proto)
                .is_ok_and(|d| d.target.and_then(|t| t.kind) == Some(p::target::Kind::ChatId(id)))
    }) {
        return Ok(None);
    }
    let Some(chat) = db
        .get_chat(principal, id)?
        .and_then(|row| p::Chat::decode(&*row.proto).ok())
        .filter(|c| c.chat_id == id)
    else {
        return Ok(None);
    };
    let room = match chat.chat_type() {
        p::ChatType::Group => Room::Group(id),
        p::ChatType::Channel | p::ChatType::Broadcast => Room::Channel(id),
        _ => return Ok(None),
    };
    let stream = db.stream_state(principal, &key)?;
    Ok(stream.valid.then_some((room, stream.generation)))
}

impl RoomStatuses {
    pub(crate) fn new(
        db: Arc<Storage>,
        principal: String,
        source: String,
        incarnation: u64,
        backlog: Arc<RoomBacklog>,
    ) -> Arc<Self> {
        let scope = Arc::new(Self {
            db,
            principal,
            source,
            incarnation,
            lease: rand::random(),
            backlog,
            wake: Notify::new(),
        });
        {
            let mut state = scope.state();
            state.lease = scope.lease;
            state.epoch = state.epoch.wrapping_add(1);
            state.closed = false;
            state.active = false;
            state.denied.clear();
            state.withdrawn.clear();
            state.contributor_changes.clear();
            state.contributor_pending.clear();
            state.contributor_requests.clear();
            if state.pending.is_empty() {
                state.floors.clear();
            }
            if !state.pending.is_empty() || state.all || !state.retiring.is_empty() {
                scope.backlog.withdraw.notify_one();
            }
        }
        scope
    }

    fn state(&self) -> std::sync::MutexGuard<'_, Changes> {
        self.backlog
            .changes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn ticket(&self, room: Room) -> Option<u64> {
        let state = self.state();
        (state.lease == self.lease
            && !state.closed
            && !state.all
            && !state.pending.contains_key(&room)
            && !state.denied.contains(&room))
        .then_some(state.epoch)
    }

    fn visible(&self, room: Room, revision: u64) -> bool {
        let state = self.state();
        state.lease == self.lease
            && !state.closed
            && !state.all
            && !state.denied.contains(&room)
            && state.pending.get(&room) != Some(&0)
            && state
                .floors
                .get(&room)
                .is_none_or(|&floor| revision >= floor)
    }

    fn disclosure_epoch(&self, room: Room) -> (u64, Option<u64>) {
        let s = self.state();
        (s.cleared, s.withdrawn.get(&room).copied())
    }

    pub(crate) fn reserve(&self, room: Room) -> bool {
        let mut state = self.state();
        let now = Instant::now();
        state.retry.retain(|_, until| *until > now);
        if state.lease != self.lease
            || state.closed
            || state.retry.contains_key(&room)
            || state.retry.len() >= LIMIT
        {
            return false;
        }
        // A denial may retire the transport before its response is returned.
        // Do not retry the same first room on every replacement socket.
        state.retry.insert(room, now + Duration::from_secs(60));
        true
    }

    pub(crate) fn finish_attempt(
        &self,
        room: Room,
        response: &Result<p::GetBoostStatusResponse, TinkleError>,
    ) {
        if response.as_ref().is_err_and(|e| {
            matches!(
                e.code(),
                crate::ErrorCode::PermissionDenied
                    | crate::ErrorCode::Unauthenticated
                    | crate::ErrorCode::NotFound
            )
        }) {
            return;
        }
        let mut state = self.state();
        if state.lease == self.lease && !state.closed {
            state.retry.remove(&room);
        }
    }

    #[cfg(test)]
    pub(crate) fn saw_floor(&self, room: Room, revision: u64) -> bool {
        self.state().floors.get(&room) == Some(&revision)
    }

    pub(crate) fn invalidate_all(&self) {
        let mut state = self.state();
        if state.lease == self.lease && state.active && !state.closed {
            state.all = true;
            state.epoch = state.epoch.wrapping_add(1);
            state.cleared = state.epoch;
            self.backlog.withdraw.notify_one();
        }
    }

    fn invalidate(&self, room: Room, floor: u64, deny: bool) {
        let mut state = self.state();
        if state.lease != self.lease
            || state.closed
            || (floor != 0 && state.floors.get(&room).is_some_and(|&n| n >= floor))
        {
            return;
        }
        // Before foreground admission this socket has no display rows or
        // outstanding reads. Keep denials in memory without taking a writer.
        if !state.active && floor == 0 {
            if deny && state.denied.len() < LIMIT {
                state.denied.insert(room);
            }
            return;
        }
        if state.pending.len() >= LIMIT
            || state.floors.len() >= LIMIT
            || state.denied.len() >= LIMIT
            || state.withdrawn.len() >= LIMIT
        {
            state.closed = true;
            state.all = true;
        } else {
            if deny {
                state.denied.insert(room);
            }
            if floor != 0 {
                state.floors.insert(room, floor);
            } else {
                let next = state.epoch.wrapping_add(1);
                state.withdrawn.insert(room, next);
            }
            state
                .pending
                .entry(room)
                .and_modify(|n| *n = (*n).min(floor))
                .or_insert(floor);
        }
        state.epoch = state.epoch.wrapping_add(1);
        self.backlog.withdraw.notify_one();
    }

    pub(crate) fn deny(&self, target: Option<p::RoomQueryTarget>) {
        if let Some(room) = selector(target) {
            self.invalidate(room, 0, true);
        }
    }

    pub(crate) fn hints(&self, entries: &[p::Update]) {
        use p::update::Change::*;
        for change in entries.iter().filter_map(|u| u.change.as_ref()) {
            let room = match change {
                BoostStatusChanged(x) => {
                    if let Some(room) = selector(x.target).filter(|_| x.revision > 0) {
                        self.changed(room, x.revision);
                    }
                    continue;
                }
                ChatRemoved(x) => Some(x.chat_id),
                ChatMembersChanged(x) => Some(x.chat_id),
                ChatMemberPermissionsChanged(x) => Some(x.chat_id),
                ChatSettingsChanged(x) => Some(x.chat_id),
                ChatChanged(x) => Some(x.chat_id),
                ConversationAccessChanged(x) => room_target(x.target),
                DialogRemoved(x) => room_target(x.target),
                _ => None,
            };
            if let Some(id @ 1..) = room {
                // Access notifications use the shared numeric room namespace.
                let deny = matches!(
                    change,
                    ChatRemoved(_) | ConversationAccessChanged(_) | DialogRemoved(_)
                );
                self.invalidate(Room::Group(id), 0, deny);
                self.invalidate(Room::Channel(id), 0, deny);
            }
        }
    }

    pub(crate) fn changed(&self, room: Room, revision: u64) {
        self.invalidate(room, revision, false);
    }

    // An earlier NotFound retires cached disclosure. It does not prohibit
    // a fresh, independently authorized direct read at or above the floor.
    pub(crate) fn accepts_direct(&self, room: Room, revision: u64) -> bool {
        let state = self.state();
        state.lease == self.lease
            && !state.closed
            && state
                .floors
                .get(&room)
                .is_none_or(|&floor| revision >= floor)
    }

    pub(crate) async fn observe_direct(
        self: &Arc<Self>,
        room: Room,
        revision: u64,
    ) -> Result<(), TinkleError> {
        if !self.accepts_direct(room, revision) {
            return Err(closed());
        }
        let scope = self.clone();
        super::read_db(move || {
            scope
                .db
                .observe_boost_floor(
                    &scope.principal,
                    &scope.source,
                    scope.incarnation,
                    room,
                    revision,
                )
                .map_err(|_| StorageError::CacheScopeChanged)
        })
        .await?;
        if !self.accepts_direct(room, revision) {
            return Err(closed());
        }
        Ok(())
    }

    pub(crate) fn retire(self: &Arc<Self>, runtime: &tokio::runtime::Handle) {
        {
            let mut state = self.state();
            if state.lease == self.lease {
                state.closed = true;
            }
            if state.retiring.len() < LIMIT {
                state.retiring.insert(self.lease);
            }
        }
        let scope = self.clone();
        runtime.spawn_blocking(move || {
            if scope.drain().is_err() {
                scope.backlog.withdraw.notify_one();
            }
        });
    }

    fn drain(&self) -> Result<(), StorageError> {
        let (epoch, all, pending, floors, retiring, contributors) = {
            let s = self.state();
            if s.lease != self.lease {
                return Err(StorageError::CacheScopeChanged);
            }
            (
                s.epoch,
                s.all,
                s.pending.clone(),
                s.floors.clone(),
                s.retiring.clone(),
                s.contributor_pending.clone(),
            )
        };
        for lease in &retiring {
            self.db
                .retire_boost_status(&self.principal, &self.source, self.incarnation, *lease)?;
        }
        for &room in &contributors {
            self.db.withdraw_contributors(
                &self.principal,
                &self.source,
                self.incarnation,
                room,
                self.lease,
            )?;
        }
        let withdraw = |room, floor| {
            self.db.withdraw_leased_boost_status(
                &self.principal,
                &self.source,
                self.incarnation,
                room,
                floor,
                self.lease,
            )
        };
        if all {
            withdraw(None, 0)?;
        }
        for (&room, &minimum) in &pending {
            if let Some(&floor) = floors.get(&room) {
                withdraw(Some(room), floor)?;
            }
            if minimum == 0 {
                withdraw(Some(room), 0)?;
            }
        }
        let mut state = self.state();
        if state.lease != self.lease || state.epoch != epoch {
            return Err(StorageError::CacheScopeChanged);
        }
        state.retiring.retain(|lease| !retiring.contains(lease));
        state.all = false;
        state.pending.clear();
        state.contributor_pending.clear();
        let mut changed = all;
        for room in pending.into_keys() {
            if !state.denied.contains(&room) && state.urgent.len() < LIMIT {
                changed |= state.urgent.insert(room);
            }
        }
        if changed {
            self.wake.notify_one();
        }
        Ok(())
    }
}

fn room_target(target: Option<p::Target>) -> Option<i64> {
    match target?.kind? {
        p::target::Kind::ChatId(id) => Some(id),
        _ => None,
    }
}

impl Chat {
    /// Read only this room's locally committed aggregate. A disconnected or
    /// replaced session cannot reuse a prior member's authorization.
    pub async fn local_boost_status(&self, channel: bool) -> Result<LocalBoostStatus, TinkleError> {
        let source = self.scope.check(&self.client)?;
        let id = room_target(Some(canonical(&self.key)?)).ok_or_else(closed)?;
        let room = if channel {
            Room::Channel(id)
        } else {
            Room::Group(id)
        };
        let socket = self.client.session_generation().ok();
        let scope = socket
            .as_ref()
            .and_then(|g| g.activity.boost_status.get())
            .cloned();
        let epoch = scope.as_ref().map(|s| s.disclosure_epoch(room));
        let selected = scope.clone();
        let result = self
            .client
            .chat_snapshot(
                self.scope.owner,
                GET_BOOST_STATUS,
                move |cache, revision| {
                    let row = match selected {
                        Some(s) if s.source == cache.source && s.principal == cache.principal => {
                            let access = candidate(cache.db, cache.principal, id)?;
                            cache
                                .db
                                .local_boost_status(cache.principal, cache.source, room, s.lease)?
                                .filter(|r| {
                                    access == Some((room, r.stream_generation))
                                        && s.visible(room, r.revision)
                                })
                        }
                        _ => None,
                    };
                    Ok(LocalBoostStatus {
                        revision,
                        room_revision: row.map(|r| r.revision),
                        active_boost_count: row.map(|r| r.active_boost_count),
                        shared_pin_limit: row.map(|r| r.shared_pin_limit),
                    })
                },
            )
            .await?;
        if self.scope.check(&self.client)? != source {
            return Err(closed());
        }
        if let Some(revision) = result.room_revision {
            let g = socket.ok_or_else(closed)?;
            let s = scope.ok_or_else(closed)?;
            g.activity.check_boost_revision(room, revision, false)?;
            if !self.client.session_state.active_on(&g)
                || g.closed.is_cancelled()
                || g.boost_writers.load(SeqCst) != 0
                || !s.visible(room, revision)
                || Some(s.disclosure_epoch(room)) != epoch
            {
                return Err(closed());
            }
        }
        Ok(result)
    }
}

impl Client {
    pub(crate) async fn withdraw_room_statuses(&self, g: &Arc<LiveGeneration>) {
        let Some(scope) = g.activity.boost_status.get() else {
            return;
        };
        loop {
            scope.backlog.withdraw.notified().await;
            let bound = scope.clone();
            if self.cloud_db(move |_| bound.drain()).await.is_err() {
                sleep(Duration::from_millis(500)).await;
                scope.backlog.withdraw.notify_one();
            }
        }
    }

    /// The foreground owner, never a chat attachment, selects rooms. A hint
    /// can accelerate a reread but cannot supply a count or a membership.
    pub(crate) async fn boost_status_loop(&self, g: &Arc<LiveGeneration>, owner: i64) {
        let Some(scope) = g.activity.boost_status.get() else {
            return;
        };
        if scope.principal != format!("user:{owner}") || scope.source != self.cloud_namespace {
            return;
        }
        {
            let mut state = scope.state();
            if state.lease != scope.lease || state.closed {
                return;
            }
            state.active = true;
        }
        let mut after = None;
        loop {
            if self.check_owner_read(Some(owner)).is_err() {
                if g.closed.is_cancelled() || self.owner_gone().is_cancelled() {
                    return;
                }
                sleep(Duration::from_millis(500)).await;
                continue;
            }
            let urgent = {
                let mut state = scope.state();
                if state.closed || state.lease != scope.lease {
                    return;
                }
                std::mem::take(&mut state.urgent)
            };
            let mut rooms = urgent.iter().copied().map(id).collect::<Vec<_>>();
            if rooms.is_empty() {
                let bound = scope.clone();
                let scan = self
                    .cloud_db(move |db| {
                        db.local_dialog_page(
                            &bound.principal,
                            "",
                            DialogFilter::Space(None),
                            None,
                            after.as_ref(),
                            8,
                        )
                    })
                    .await;
                let Ok(page) = scan else {
                    after = None;
                    sleep(Duration::from_secs(2)).await;
                    continue;
                };
                after = page.next;
                rooms.extend(
                    page.heads
                        .iter()
                        .filter_map(|h| room_target(canonical(&h.target_key).ok())),
                );
            }
            rooms.sort_unstable();
            rooms.dedup();
            let delay = if rooms.is_empty() { 2 } else { 20 };
            for room in rooms {
                let until = Instant::now() + READ_TIME;
                let _ = tokio::time::timeout_at(
                    until,
                    self.refresh_boost_status(g, scope, owner, room, &urgent, until),
                )
                .await;
                sleep(Duration::from_millis(250)).await;
            }
            tokio::select! {
                _ = scope.wake.notified() => (),
                _ = sleep(Duration::from_secs(delay)) => (),
            }
        }
    }

    async fn refresh_boost_status(
        &self,
        g: &Arc<LiveGeneration>,
        scope: &Arc<RoomStatuses>,
        owner: i64,
        room_id: i64,
        urgent: &HashSet<Room>,
        deadline: Instant,
    ) -> Result<(), TinkleError> {
        self.check_owner_read(Some(owner))?;
        let epoch = g.boost_changes.load(SeqCst);
        let bound = scope.clone();
        let (room, generation, proof, ticket) = self
            .cloud_db(move |db| {
                let p = &bound.principal;
                let before = db.capture_dialog_scope(p)?;
                let (room, stream) =
                    candidate(db, p, room_id)?.ok_or(StorageError::CacheScopeChanged)?;
                let ticket = bound.ticket(room).ok_or(StorageError::CacheScopeChanged)?;
                let proof = db.boost_status_read(p, &bound.source, room)?;
                if proof.incarnation() != bound.incarnation || db.capture_dialog_scope(p)? != before
                {
                    return Err(StorageError::CacheScopeChanged);
                }
                Ok((room, stream, proof, ticket))
            })
            .await?;
        if (!urgent.is_empty() && !urgent.contains(&room)) || !scope.reserve(room) {
            return Ok(());
        }
        let target = match room {
            Room::Group(id) => p::room_query_target::Room::ChatId(id),
            Room::Channel(id) => p::room_query_target::Room::ChannelId(id),
        };
        let request = p::GetBoostStatusRequest {
            target: Some(p::RoomQueryTarget { room: Some(target) }),
        };
        let mut reader = self.background_clone();
        reader.boost_projection = Some(Arc::new(BoostProjection::Status));
        let response = reader.boosts().get_boost_status(request).await;
        if !g.closed.is_cancelled() {
            scope.finish_attempt(room, &response);
        }
        let response = response?;
        let status = RoomStatus {
            revision: response.revision,
            active_boost_count: response.active_boost_count,
            shared_pin_limit: response.shared_pin_limit,
            stream_generation: generation,
        };
        let caller = self.background_clone();
        let bound = scope.clone();
        let socket = g.clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        // This is a local display bound, not an extension of room authority.
        let expires_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| closed())?
            .as_secs() as i64
            + 60;
        self.cloud_db(move |db| {
            if candidate(db, &bound.principal, room_id)? != Some((room, generation)) {
                return Err(StorageError::CacheScopeChanged);
            }
            proof.commit(db, status, bound.lease, expires_at, || {
                !live.is_closed()
                    && Instant::now() < deadline
                    && caller.check_owner_read(Some(owner)).is_ok()
                    && socket.boost_writers.load(SeqCst) == 0
                    && socket.boost_changes.load(SeqCst) == epoch
                    && bound.ticket(room) == Some(ticket)
                    && socket
                        .activity
                        .check_boost_revision(room, status.revision, true)
                        .is_ok()
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWNER: &str = "user:42";
    const SOURCE: &str = "deployment";
    const FIRST: Room = Room::Group(7);

    fn value(revision: u64) -> RoomStatus {
        RoomStatus {
            revision,
            active_boost_count: 0,
            shared_pin_limit: 5,
            stream_generation: 0,
        }
    }

    #[tokio::test]
    async fn boost_status_reconnect_keeps_unwritten_floors_and_rotates_failed_rooms_not_grants() {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let backlog = Arc::new(RoomBacklog::default());
        let bind =
            || RoomStatuses::new(db.clone(), OWNER.into(), SOURCE.into(), 0, backlog.clone());
        let first = bind();
        first.state().active = true;
        let read = || db.boost_status_read(OWNER, SOURCE, FIRST).unwrap();
        read()
            .commit(&db, value(9), first.lease, i64::MAX, || true)
            .unwrap();
        let revision = db.chat_revision(OWNER, 0, None).unwrap();
        first.changed(FIRST, 8);
        assert!(first.visible(FIRST, 9));
        first.drain().unwrap();
        assert_eq!(db.chat_revision(OWNER, 0, None).unwrap(), revision);
        assert!(first.reserve(FIRST));
        first.changed(FIRST, 10);
        assert!(!first.visible(FIRST, 9));
        let next = bind();
        assert!(first.drain().is_err());
        assert!(!next.reserve(FIRST));
        assert!(next.reserve(Room::Channel(7)));
        assert!(next.reserve(Room::Group(8)));
        assert!(next.ticket(FIRST).is_none());
        // Neither the replacement socket nor SQLite has observed revision 10
        // yet. The original socket's outstanding floor still vetoes disclosure.
        assert!(next.observe_direct(FIRST, 9).await.is_err());
        next.drain().unwrap();
        assert!(next.ticket(FIRST).is_some());
        assert!(db
            .local_boost_status(OWNER, SOURCE, FIRST, next.lease)
            .unwrap()
            .is_none());
        assert!(read()
            .commit(&db, value(9), next.lease, i64::MAX, || true)
            .is_err());
        read()
            .commit(&db, value(10), next.lease, i64::MAX, || true)
            .unwrap();
        assert!(!first.visible(FIRST, 10));
        assert!(next.visible(FIRST, 10));
        let reopened = bind();
        assert!(reopened.observe_direct(FIRST, 9).await.is_err());
        reopened.observe_direct(FIRST, 10).await.unwrap();
    }
}
