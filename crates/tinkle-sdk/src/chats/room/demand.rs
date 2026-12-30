use super::RoomProjection;
use prost::Message;
use ring::{aead, rand::SecureRandom};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, OnceLock},
};
use tinkle_sdk_schema::proto::{self as p, update::Change};
use tinkle_sdk_storage::{
    DialogCacheFence,
    StorageError::{self, CacheScopeChanged},
};

const CAPACITY: usize = 256;

/// Withhold immediately, including while an earlier RPC or the SQLite writer
/// is suspended. A dropped foreground turn does not consume pending work.
#[derive(Default)]
pub(crate) struct RoomDemand {
    pending: Mutex<Pending>,
    key: OnceLock<aead::LessSafeKey>,
    // PageScope retains a dialog proof. Pin one admission anchor per socket
    // rather than tying every local room token to unrelated dialog changes.
    pub(super) page_anchor: OnceLock<DialogCacheFence>,
}

#[derive(Clone, Default)]
pub(crate) struct Pending {
    pub(crate) epoch: u64,
    all: bool,
    pub(crate) overflow: bool,
    rooms: BTreeSet<i64>,
    pub(crate) routes: BTreeMap<i64, i32>,
    // Keep subjects off disk. A fresh socket must establish roster visibility again.
    reads: BTreeMap<i64, Reads>,
}

#[derive(Clone, Default)]
pub(crate) struct Reads {
    pub(crate) basic: bool,
    pub(crate) subjects: BTreeSet<i64>,
}

impl Pending {
    pub(crate) fn ids(&self) -> Option<Vec<i64>> {
        (!self.all).then(|| self.rooms.iter().copied().collect())
    }
}

impl RoomDemand {
    pub(crate) fn hints(&self, entries: &[p::Update]) {
        for change in entries.iter().filter_map(|e| e.change.as_ref()) {
            let id = match change {
                Change::ChatAdded(v) => v.chat.as_ref().map_or(0, |c| c.chat_id),
                Change::ChatChanged(v) => v.chat_id,
                Change::ChatRemoved(v) => v.chat_id,
                Change::ChatSettingsChanged(v) => v.chat_id,
                Change::ChatMembersChanged(v) => v.chat_id,
                Change::ChatMemberPermissionsChanged(v) => v.chat_id,
                Change::JoinRequestsChanged(v) => v.chat_id,
                Change::DialogRemoved(v) => match v.target.and_then(|t| t.kind) {
                    Some(p::target::Kind::ChatId(id)) => id,
                    Some(p::target::Kind::UserId(_)) => continue,
                    None => 0,
                },
                Change::ReconciliationRequired(_) => 0,
                Change::ConversationAccessChanged(v) => match v.target.and_then(|t| t.kind) {
                    Some(p::target::Kind::ChatId(id)) => id,
                    Some(p::target::Kind::UserId(_)) => continue,
                    None => 0,
                },
                _ => continue,
            };
            let route = match change {
                Change::ChatAdded(v) => v
                    .chat
                    .as_ref()
                    .map(|c| c.chat_type)
                    .filter(|k| matches!(k, 1..=3)),
                Change::ChatRemoved(_)
                | Change::DialogRemoved(_)
                | Change::ConversationAccessChanged(_) => Some(0),
                _ => None,
            };
            self.record(id, route, Some(change));
        }
    }

    pub(crate) fn invalidate_all(&self) {
        self.changed(0);
    }

    pub(crate) fn changed(&self, id: i64) {
        self.record(id, None, None);
    }

    fn record(&self, id: i64, route: Option<i32>, change: Option<&Change>) {
        if let Ok(mut p) = self.pending.lock() {
            p.epoch = p.epoch.saturating_add(1);
            if id <= 0 {
                p.all = true;
                // The reset supersedes queued exact rereads, but not route vetoes or additions.
                p.reads.clear();
                return;
            }
            if p.rooms.len() == CAPACITY && !p.rooms.contains(&id) {
                p.all = true;
                p.overflow = true;
            } else {
                p.rooms.insert(id);
            }
            // A reset withdraws values, not selectors. Keep coalescing route
            // evidence independently, including a veto at a full queue.
            if let Some(kind) = route {
                if p.routes.len() == CAPACITY && !p.routes.contains_key(&id) {
                    p.all = true;
                    p.overflow = true;
                } else {
                    p.routes
                        .entry(id)
                        .and_modify(|v| {
                            if *v != kind {
                                *v = 0
                            }
                        })
                        .or_insert(kind);
                }
            }
            if p.routes.get(&id) == Some(&0) {
                p.reads.remove(&id);
            } else if matches!(
                change,
                Some(Change::ChatChanged(_) | Change::ChatMemberPermissionsChanged(_))
            ) {
                if p.reads.len() == CAPACITY && !p.reads.contains_key(&id) {
                    p.overflow = true;
                    p.all = true;
                } else {
                    let read = p.reads.entry(id).or_default();
                    if let Some(Change::ChatMemberPermissionsChanged(v)) = change {
                        // A larger burst falls back to the full authorized roster sweep.
                        if v.user_id > 0 && read.subjects.len() < 32 {
                            read.subjects.insert(v.user_id);
                        }
                    } else {
                        read.basic = true;
                    }
                }
            }
        }
    }

    pub(crate) fn batch(&self) -> Result<Pending, StorageError> {
        self.pending
            .lock()
            .map(|p| p.clone())
            .map_err(|_| CacheScopeChanged)
    }

    #[cfg(test)]
    pub(crate) fn pending(&self) -> Result<(u64, Option<Vec<i64>>), StorageError> {
        let p = self.batch()?;
        Ok((p.epoch, p.ids()))
    }

    pub(crate) fn flushed(&self, epoch: u64) -> bool {
        self.pending.lock().is_ok_and(|mut p| {
            if epoch != p.epoch || epoch == u64::MAX {
                return false;
            }
            p.all = false;
            if p.overflow {
                p.reads.clear();
            }
            p.overflow = false;
            p.rooms.clear();
            p.routes.clear();
            true
        })
    }

    pub(crate) fn visible(&self, id: i64) -> Option<u64> {
        let p = self.pending.lock().ok()?;
        (!p.all && !p.rooms.contains(&id) && p.epoch != u64::MAX).then_some(p.epoch)
    }

    pub(crate) fn pending_work(&self) -> bool {
        !self
            .pending
            .lock()
            .is_ok_and(|p| !p.all && p.rooms.is_empty())
    }

    pub(crate) fn reads(&self, id: i64) -> Result<Reads, StorageError> {
        let p = self.pending.lock().map_err(|_| CacheScopeChanged)?;
        Ok(p.reads.get(&id).cloned().unwrap_or_default())
    }

    pub(crate) fn completed(&self, id: i64, basic_only: bool) {
        if let Ok(mut p) = self.pending.lock() {
            if !p.all && !p.rooms.contains(&id) {
                if basic_only {
                    if let Some(read) = p.reads.get_mut(&id) {
                        read.basic = false;
                    }
                } else {
                    p.reads.remove(&id);
                }
            }
        }
    }

    // Intentionally irrecoverable after socket replacement: neither a cold
    // cache nor a new Returning session proves current roster disclosure.
    pub(crate) fn seal(&self, id: i64, room: &RoomProjection) -> Result<Vec<u8>, StorageError> {
        let rng = ring::rand::SystemRandom::new();
        if self.key.get().is_none() {
            let mut bytes = zeroize::Zeroizing::new([0; 32]);
            rng.fill(bytes.as_mut()).map_err(|_| CacheScopeChanged)?;
            let key = aead::UnboundKey::new(&aead::CHACHA20_POLY1305, bytes.as_ref())
                .map_err(|_| CacheScopeChanged)?;
            let _ = self.key.set(aead::LessSafeKey::new(key));
        }
        let mut nonce = [0; aead::NONCE_LEN];
        rng.fill(&mut nonce).map_err(|_| CacheScopeChanged)?;
        let mut data = room.encode_to_vec();
        self.key
            .get()
            .ok_or(CacheScopeChanged)?
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(id.to_be_bytes()),
                &mut data,
            )
            .map_err(|_| CacheScopeChanged)?;
        data.extend(nonce);
        Ok(data)
    }

    pub(crate) fn open(&self, id: i64, mut data: Vec<u8>) -> Result<RoomProjection, StorageError> {
        let end = data
            .len()
            .checked_sub(aead::NONCE_LEN)
            .ok_or(CacheScopeChanged)?;
        let nonce =
            aead::Nonce::try_assume_unique_for_key(&data[end..]).map_err(|_| CacheScopeChanged)?;
        let plain = self
            .key
            .get()
            .ok_or(CacheScopeChanged)?
            .open_in_place(nonce, aead::Aad::from(id.to_be_bytes()), &mut data[..end])
            .map_err(|_| CacheScopeChanged)?;
        RoomProjection::decode(&*plain).map_err(|_| CacheScopeChanged)
    }
}
