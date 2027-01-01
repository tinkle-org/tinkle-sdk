use super::*;
use p::{room_query_target::Room, update::Change};

// Local safety limits, not leases to add to the arrival time.
const MAX_TYPING: Duration = Duration::from_secs(30);
const SAMPLE_AGE: Duration = Duration::from_secs(60);
const LIMIT: usize = 1024;

type ActorKey = (String, Option<i64>, i64);

struct Actor {
    access: Access,
    action: ChatActivityAction,
    expires: Duration,
}

struct Aggregate {
    access: Access,
    time: Duration,
    count: i32,
}

#[derive(Default)]
pub(super) struct State {
    clock: Option<(Instant, Duration)>,
    actors: HashMap<ActorKey, Actor>,
    samples: HashMap<String, Aggregate>,
    // Negative evidence outlives a disclosure, but never its replay window or socket.
    actor_floors: HashMap<ActorKey, Duration>,
    sample_floors: HashMap<String, Duration>,
    withdrawn: HashSet<String>,
    closed: bool,
    revision: u64,
}

fn timestamp(t: prost_types::Timestamp) -> Option<Duration> {
    Some(Duration::new(
        t.seconds.try_into().ok()?,
        t.nanos.try_into().ok()?,
    ))
}

impl State {
    fn now(&self) -> Duration {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        self.clock.map_or(wall, |(start, at)| {
            wall.max(at.saturating_add(start.elapsed()))
        })
    }

    fn prune(&mut self) -> Duration {
        let start = Instant::now();
        let now = self.now();
        self.clock = Some((start, now));
        self.actors.retain(|_, a| a.expires > now);
        self.samples.retain(|_, s| s.time + SAMPLE_AGE > now);
        self.actor_floors.retain(|_, deadline| *deadline > now);
        self.sample_floors.retain(|_, at| *at + SAMPLE_AGE > now);
        now
    }

    pub(super) fn allows(&self, key: &str) -> bool {
        !self.closed && !self.withdrawn.contains(key)
    }

    pub(super) fn activities(&self, scope: &Scope) -> (ChatActivitySnapshot, Duration) {
        let now = self.now();
        let mut remaining = Duration::MAX;
        let mut activities = Vec::new();
        for ((key, root, actor_id), a) in &self.actors {
            if key == &scope.chat.key
                && *root == scope.root
                && a.access == scope.access
                && a.expires > now
            {
                remaining = remaining.min(a.expires - now);
                activities.push(ChatActivity {
                    actor_id: *actor_id,
                    action: a.action,
                    expires_at_seconds: a.expires.as_secs() as i64,
                    expires_at_nanos: a.expires.subsec_nanos() as i32,
                });
            }
        }
        activities.sort_unstable_by_key(|a| a.actor_id);
        let snapshot = ChatActivitySnapshot {
            owner: scope.chat.scope.owner,
            target_key: scope.chat.key.clone(),
            thread_root_id: scope.root,
            activities,
        };
        (snapshot, remaining)
    }

    pub(super) fn online(&self, scope: &Scope) -> (ChatOnlineCountSnapshot, Duration) {
        let now = self.now();
        let mut remaining = Duration::MAX;
        let sample = self
            .samples
            .get(&scope.chat.key)
            .filter(|s| s.access == scope.access && s.time + SAMPLE_AGE > now)
            .map(|s| {
                remaining = s.time + SAMPLE_AGE - now;
                ChatOnlineCountSample {
                    count: s.count,
                    sampled_at_seconds: s.time.as_secs() as i64,
                    sampled_at_nanos: s.time.subsec_nanos() as i32,
                }
            });
        let snapshot = ChatOnlineCountSnapshot {
            owner: scope.chat.scope.owner,
            target_key: scope.chat.key.clone(),
            kind: scope.access.kind,
            sample,
        };
        (snapshot, remaining)
    }

    pub(super) fn ticket(&self, key: &str) -> (u64, Option<Duration>) {
        (self.revision, self.sample_floors.get(key).copied())
    }

    fn invalidate(&mut self, key: &str) {
        self.actors.retain(|(k, _, _), _| k != key);
        self.samples.remove(key);
        self.revision = self.revision.wrapping_add(1);
    }
}

impl LiveActivity {
    /// Direct reads can run without SQLite. A later response must still
    /// respect a newer revision already seen on the same room and socket.
    pub(crate) fn check_boost_revision(
        &self,
        room: tinkle_sdk_storage::boosts::Room,
        revision: u64,
        record: bool,
    ) -> Result<(), TinkleError> {
        let mut seen = self.boost_revisions.lock().map_err(|_| closed())?;
        if seen.get(&room).is_some_and(|&n| revision < n) {
            return Err(closed());
        }
        if record {
            if seen.len() >= LIMIT && !seen.contains_key(&room) {
                return Err(closed());
            }
            seen.insert(room, revision);
        }
        Ok(())
    }

    pub(crate) fn fence_management(&self) {
        self.management_changes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    // Withholding and cancellation remain effective even during a late bind.
    pub(crate) fn discloses(update: &p::Update) -> bool {
        match &update.change {
            Some(Change::TypingChanged(t)) => t.action() != p::TypingAction::Cancel,
            Some(Change::RoomOnlineCountChanged(r)) => r.sample.is_some(),
            _ => false,
        }
    }

    pub(crate) fn clear(&self) {
        self.reports.invalidate();
        self.fence_management();
        if let Some(rooms) = self.boost_status.get() {
            rooms.invalidate_all();
        }
        self.state.send_modify(|state| {
            state.prune();
            state.actors.clear();
            state.samples.clear();
            state.revision = state.revision.wrapping_add(1);
        });
    }

    pub(super) fn deny(&self, key: &str) {
        self.reports.invalidate();
        self.state.send_modify(|state| {
            state.invalidate(key);
            if state.withdrawn.len() >= LIMIT {
                state.closed = true;
            } else {
                state.withdrawn.insert(key.to_owned());
            }
        });
    }

    fn membership(&self, id: i64, affected: &[i64]) {
        let key = format!("target:room:{id}");
        if self.binding.get().is_some_and(|b| affected.contains(&b.0)) {
            self.deny(&key);
        } else {
            // A roster refresh isn't evidence that this recipient lost access.
            self.state.send_modify(|state| state.invalidate(&key));
        }
    }

    // A fresh socket must supply a fresh disclosure after an access withdrawal.
    pub(crate) fn withdraw(&self, entries: &[p::Update]) {
        if entries.iter().any(|entry| !Self::discloses(entry)) {
            self.reports.invalidate();
        }
        if entries.iter().any(|u| {
            matches!(
                &u.change,
                Some(
                    Change::ChatMemberPermissionsChanged(_)
                        | Change::ChatMembersChanged(_)
                        | Change::JoinRequestsChanged(_)
                        | Change::ChatSettingsChanged(_)
                        | Change::ChatChanged(_)
                        | Change::ChatRemoved(_)
                        | Change::ConversationAccessChanged(_)
                        | Change::DialogRemoved(_)
                        | Change::BoostStatusChanged(_)
                )
            )
        }) {
            self.fence_management();
        }
        if let Some(rooms) = self.boost_status.get() {
            rooms.hints(entries);
        }
        for entry in entries {
            match &entry.change {
                Some(Change::BoostStatusChanged(v)) => {
                    if let Some(room) =
                        crate::chats::boost_selector(v.target).filter(|_| v.revision > 0)
                    {
                        let _ = self.check_boost_revision(room, v.revision, true);
                    }
                }
                Some(Change::ConversationAccessChanged(v)) => {
                    if let Some(t) = v.target.and_then(|t| t.kind) {
                        self.deny(&tinkle_sdk_schema::target_key_for(&t));
                    }
                }
                Some(Change::DialogRemoved(v)) => {
                    if let Some(t) = v.target.and_then(|t| t.kind) {
                        self.deny(&tinkle_sdk_schema::target_key_for(&t));
                    }
                }
                Some(Change::ChatRemoved(v)) => self.deny(&format!("target:room:{}", v.chat_id)),
                Some(Change::ChatMembersChanged(v)) => self.membership(v.chat_id, &v.user_ids),
                Some(Change::ChatMemberPermissionsChanged(v)) => {
                    self.membership(v.chat_id, &[v.user_id])
                }
                Some(Change::PeerBlockChanged(v)) => {
                    self.deny(&format!("target:user:{}", v.user_id));
                    self.clear();
                }
                Some(Change::PrivacyChanged(_) | Change::ReconciliationRequired(_)) => self.clear(),
                _ => {}
            }
        }
    }

    fn typing(&self, scope: &Scope, hint: &p::TypingChanged, revision: u64) {
        use p::TypingAction as A;
        let action = match hint.action() {
            A::Unspecified => return,
            A::Typing => ChatActivityAction::Typing,
            A::RecordAudio => ChatActivityAction::RecordAudio,
            A::UploadPhoto => ChatActivityAction::UploadPhoto,
            A::UploadDocument => ChatActivityAction::UploadDocument,
            A::RecordVideo => ChatActivityAction::RecordVideo,
            A::UploadVideo => ChatActivityAction::UploadVideo,
            A::RecordRound => ChatActivityAction::RecordRound,
            A::UploadRound => ChatActivityAction::UploadRound,
            A::ChooseSticker => ChatActivityAction::ChooseSticker,
            A::Cancel => ChatActivityAction::Cancel,
        };
        let Some(mut expires) = hint.expires_at.and_then(timestamp) else {
            return;
        };
        let key = (scope.chat.key.clone(), scope.root, hint.actor_id);
        self.state.send_if_modified(|state| {
            let now = state.prune();
            if !state.allows(&key.0)
                || revision != state.revision
                || expires <= now
                || expires - now > MAX_TYPING
            {
                return false;
            }
            if let Some(&floor) = state.actor_floors.get(&key) {
                if action == ChatActivityAction::Cancel {
                    expires = expires.max(floor);
                } else if expires <= floor {
                    return false;
                }
            } else if state.actor_floors.len() >= LIMIT {
                return false;
            }
            state.actor_floors.insert(key.clone(), expires);
            if action == ChatActivityAction::Cancel {
                return state.actors.remove(&key).is_some();
            }
            state.actors.insert(
                key,
                Actor {
                    access: scope.access,
                    action,
                    expires,
                },
            );
            true
        });
    }

    pub(super) fn sample(
        &self,
        scope: &Scope,
        sample: Option<p::RoomOnlineCountSample>,
        ticket: (u64, Option<Duration>),
        live: bool,
    ) {
        let key = &scope.chat.key;
        self.state.send_if_modified(|state| {
            if !state.allows(key)
                || state.revision != ticket.0
                || !live && state.ticket(key) != ticket
            {
                return false;
            }
            let now = state.prune();
            let floor = state.sample_floors.get(key);
            if floor.is_none() && state.sample_floors.len() >= LIMIT {
                return false;
            }
            let Some(sample) = sample else {
                // Withholding has no server clock. Keep a negative floor, not a zero.
                state.sample_floors.insert(key.clone(), now);
                return state.samples.remove(key).is_some();
            };
            let Some(time) = sample.sampled_at.and_then(timestamp) else {
                return false;
            };
            if time > now || now - time >= SAMPLE_AGE || floor.is_some_and(|&at| at >= time) {
                return false;
            }
            state.sample_floors.insert(key.clone(), time);
            state.samples.insert(
                key.clone(),
                Aggregate {
                    access: scope.access,
                    time,
                    count: sample.count,
                },
            );
            true
        });
    }
}

impl Client {
    pub(crate) async fn live_activity(
        &self,
        socket: &Arc<LiveGeneration>,
        update: &p::Update,
    ) -> bool {
        let (id, root, online) = match &update.change {
            Some(Change::TypingChanged(t)) => {
                let id = match t.target.and_then(|t| t.kind) {
                    Some(p::target::Kind::UserId(id)) if id == t.actor_id => {
                        crate::ChatId::User(id)
                    }
                    Some(p::target::Kind::ChatId(id)) => crate::ChatId::Room(id),
                    _ => return true,
                };
                (id, t.thread_root_id, false)
            }
            Some(Change::RoomOnlineCountChanged(r)) => {
                let Some(Room::ChatId(id) | Room::ChannelId(id)) = r.target.and_then(|t| t.room)
                else {
                    return true;
                };
                (crate::ChatId::Room(id), None, true)
            }
            _ => return false,
        };
        let Ok(chat) = self.chat(id) else { return true };
        let ticket = socket.activity.state.borrow().ticket(&chat.key);
        let Ok(scope) = Scope::capture(&chat, root, online).await else {
            return true;
        };
        if !Arc::ptr_eq(socket, &scope.socket) || !scope.current() {
            return true;
        }
        match &update.change {
            Some(Change::TypingChanged(t)) if t.actor_id != chat.scope.owner => {
                socket.activity.typing(&scope, t, ticket.0)
            }
            Some(Change::RoomOnlineCountChanged(r)) if r.target == scope.room() => {
                socket.activity.sample(&scope, r.sample, ticket, true);
            }
            _ => {}
        }
        true
    }
}
