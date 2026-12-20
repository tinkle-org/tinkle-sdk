//! Refresh only on the originating socket. Unfinished withdrawals belong to the enrollment.
use crate::{
    client::self_profile::ProfileDemand, directory, liveness::LiveGeneration, preferences, Client,
    TinkleError,
};
use futures_util::future::{BoxFuture, FutureExt, Shared};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tinkle_sdk_schema::proto::{update::Change, Update};
use tinkle_sdk_storage::{directory::DirectoryChange, StorageError};
use tokio::sync::watch;

#[derive(Default)]
struct Pending {
    all: bool,
    changes: Vec<Update>,
    slots: BTreeSet<u8>,
}

#[derive(Default)]
pub(crate) struct Demand {
    users: Queue,
    peers: Mutex<Vec<i64>>,
    peer_wake: watch::Sender<()>,
    settings: Queue,
    disconnected: OnceLock<Disconnected>,
}

/// Socket-local scheduling only; SQLite remains the authority for missing slots.
pub(crate) struct DirectoryRefresh {
    pub(crate) bootstrap: Option<i64>,
    pub(crate) retry_bootstrap: bool,
    // Revalidate contacts, saved numbers and block membership once per socket.
    pub(crate) lists: u8,
    pub(crate) next: u8,
}

impl Default for DirectoryRefresh {
    fn default() -> Self {
        Self {
            bootstrap: Some(0),
            retry_bootstrap: false,
            lists: 0b111,
            next: 0,
        }
    }
}

#[derive(Default)]
struct Queue {
    pending: Mutex<Pending>,
    wake: watch::Sender<()>,
    // A repair wake requests another turn without discarding current progress.
    withdrawal: watch::Sender<()>,
}

impl Demand {
    // Called only on the blocking commit path. A late hint must either exclude
    // its row from publication or be ordered after the completed transaction.
    pub(crate) fn publish_users<T>(
        &self,
        publish: impl FnOnce(&[i64]) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let peers = self.peers.lock().unwrap_or_else(|e| e.into_inner());
        let roster = self.users.pending.lock().unwrap_or_else(|e| e.into_inner());
        if !roster.empty() || self.disconnected.get().is_some() {
            return Err(StorageError::CacheScopeChanged);
        }
        publish(&peers)
    }

    pub(crate) fn peer_wakes(&self) -> watch::Receiver<()> {
        self.peer_wake.subscribe()
    }

    pub(crate) fn take_peers(&self) -> Vec<i64> {
        std::mem::take(&mut *self.peers.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn retry_peers(&self, ids: &[i64]) {
        for &user_id in ids {
            self.hints(&[Update {
                change: Some(Change::UserChanged(tinkle_sdk_schema::proto::UserChanged {
                    user_id,
                })),
            }]);
        }
    }

    #[cfg(test)]
    pub(crate) fn queues_empty(&self) -> bool {
        self.peers.lock().unwrap().is_empty()
            && [&self.users, &self.settings]
                .iter()
                .all(|queue| queue.pending.lock().unwrap().empty())
    }

    #[cfg(test)]
    pub(crate) fn full_withdrawal_pending(&self) -> bool {
        [&self.users, &self.settings]
            .iter()
            .all(|queue| queue.pending.lock().unwrap().all)
    }

    pub(crate) fn all(&self) {
        self.hints(&[Update {
            change: Some(Change::ReconciliationRequired(Default::default())),
        }]);
    }

    pub(crate) fn repair(&self, directory: bool, preferences: bool) {
        if directory {
            self.users.wake.send_replace(());
        }
        if preferences {
            self.settings.wake.send_replace(());
        }
    }

    pub(crate) fn hints(&self, entries: &[Update]) {
        for item in entries {
            match &item.change {
                Some(Change::UserChanged(v)) if v.user_id > 0 => {
                    let mut peers = self.peers.lock().unwrap_or_else(|e| e.into_inner());
                    if peers.contains(&v.user_id) {
                        continue;
                    }
                    if peers.len() >= 128 {
                        peers.clear();
                        self.users.push(&Update {
                            change: Some(Change::ReconciliationRequired(Default::default())),
                        });
                    } else {
                        peers.push(v.user_id);
                        self.peer_wake.send_replace(());
                        self.users.wake.send_replace(());
                    }
                }
                Some(
                    Change::UserChanged(_)
                    | Change::ContactsChanged(_)
                    | Change::PeerBlockChanged(_),
                ) => self.users.push(item),
                Some(
                    Change::PrivacyChanged(_)
                    | Change::ContentSettingsChanged(_)
                    | Change::NotificationSettingsChanged(_)
                    | Change::ProfilePhotosChanged(_)
                    | Change::SessionChanged(_),
                ) => self.settings.push(item),
                Some(Change::ReconciliationRequired(_)) => {
                    self.users.push(item);
                    self.settings.push(item);
                }
                _ => continue,
            }
        }
        // A cancelled scan can return its peer batch after the socket owner exits.
        self.flush_disconnected();
    }

    fn take(&self, users: bool) -> Pending {
        let queue = if users { &self.users } else { &self.settings };
        let mut pending =
            std::mem::take(&mut *queue.pending.lock().unwrap_or_else(|e| e.into_inner()));
        if users {
            let peers = self.take_peers();
            if !pending.all {
                pending
                    .changes
                    .extend(peers.into_iter().map(|user_id| Update {
                        change: Some(Change::UserChanged(tinkle_sdk_schema::proto::UserChanged {
                            user_id,
                        })),
                    }));
            }
        }
        pending
    }

    fn flush_disconnected(&self) {
        let Some(target) = self.disconnected.get() else {
            return;
        };
        target.submit(self.take(true), self.take(false));
    }
}

impl Pending {
    fn empty(&self) -> bool {
        !self.all && self.changes.is_empty() && self.slots.is_empty()
    }

    fn merge(&mut self, other: Self) {
        if self.all || other.empty() {
            return;
        }
        if other.all || self.empty() {
            *self = other;
        } else {
            for item in other.changes {
                self.push(&item);
            }
            if !self.all {
                self.slots.extend(other.slots);
            }
        }
    }

    fn push(&mut self, item: &Update) -> bool {
        if self.all {
            return false;
        }
        if matches!(item.change, Some(Change::ReconciliationRequired(_)))
            || self.changes.len() >= 128
        {
            self.all = true;
            self.changes.clear();
            self.slots.clear();
        } else if !self.changes.contains(item) {
            self.changes.push(item.clone());
        } else {
            return false;
        }
        true
    }
}

impl Queue {
    fn push(&self, item: &Update) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if !pending.push(item) {
            return;
        }
        self.withdrawal.send_replace(());
        self.wake.send_replace(());
    }
}

struct Disconnected {
    profile: Arc<ProfileDemand>,
    cache: u64,
    runtime: tokio::runtime::Handle,
}

/// Retain negative directory work on the original enrollment, also while its
/// socket is live. The same writer/read barrier owns cancellation and SQL failure.
pub(crate) fn retain_directory(
    generation: &LiveGeneration,
    entries: &[Update],
    runtime: &tokio::runtime::Handle,
) {
    retain_account(generation, entries, &[], runtime);
}

/// Submit both negative domains before any caller await. Exact slots exclude
/// values settled by a validated receipt; no second writer reapplies them.
pub(crate) fn retain_account(
    generation: &LiveGeneration,
    directory: &[Update],
    slots: &[u8],
    runtime: &tokio::runtime::Handle,
) {
    let (Some(profile), Some(&cache)) = (
        generation.profile.get(),
        generation.account_incarnation.get(),
    ) else {
        return;
    };
    let mut users = Pending::default();
    for entry in directory {
        users.push(entry);
    }
    Disconnected {
        profile: profile.clone(),
        cache,
        runtime: runtime.clone(),
    }
    .submit(
        users,
        Pending {
            slots: slots.iter().copied().collect(),
            ..Default::default()
        },
    );
    generation
        .account_updates
        .repair(!directory.is_empty(), !slots.is_empty());
}

impl Disconnected {
    fn submit(&self, users: Pending, settings: Pending) {
        let mut state = self.profile.withdrawals.lock();
        // A wipe supersedes queued work; late producers retain their original incarnation.
        if self.cache < state.cache {
            return;
        }
        if self.cache != state.cache {
            state.cache = self.cache;
            state.users = Pending::default();
            state.settings = Pending::default();
        }
        state.users.merge(users);
        state.settings.merge(settings);
        if state.task.is_none() && state.pending() {
            let profile = self.profile.clone();
            let task = self.runtime.spawn_blocking(move || drain(profile));
            state.task = Some(task.map(|result| result.is_ok()).boxed().shared());
        }
    }
}

/// Arm before spawning: either task can be cancelled before its first poll.
pub(crate) struct Disconnect(Arc<LiveGeneration>, tokio::runtime::Handle);

impl Disconnect {
    pub(crate) fn arm(generation: &Arc<LiveGeneration>) -> Self {
        Self(generation.clone(), tokio::runtime::Handle::current())
    }
}

impl Drop for Disconnect {
    fn drop(&mut self) {
        self.0.activity.clear();
        let (Some(profile), Some(&cache)) =
            (self.0.profile.get(), self.0.account_incarnation.get())
        else {
            return;
        };
        let demand = &self.0.account_updates;
        demand.disconnected.get_or_init(|| Disconnected {
            profile: profile.clone(),
            cache,
            runtime: self.1.clone(),
        });
        demand.flush_disconnected();
    }
}

#[derive(Default)]
struct Backlog {
    cache: u64,
    task: Option<Shared<BoxFuture<'static, bool>>>,
    users: Pending,
    settings: Pending,
}

impl Backlog {
    fn pending(&self) -> bool {
        !self.users.empty() || !self.settings.empty()
    }
}

/// One negative-only writer per retained enrollment, independent of socket lifetime.
#[derive(Default)]
pub(crate) struct Withdrawals(Mutex<Backlog>);

impl Withdrawals {
    pub(crate) fn settled(&self) -> bool {
        let state = self.lock();
        state.task.is_none() && !state.pending()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Backlog> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Retry failed writes on a new socket even if it never receives another hint.
    pub(crate) fn retry(profile: &Arc<ProfileDemand>, cache: u64) {
        Disconnected {
            profile: profile.clone(),
            cache,
            runtime: tokio::runtime::Handle::current(),
        }
        .submit(Pending::default(), Pending::default());
    }

    /// A local read can retry negative SQLite work, never retrieval. Retain the
    /// backlog's original incarnation rather than adopting the current database.
    pub(crate) fn retry_current(profile: &Arc<ProfileDemand>) {
        let cache = profile.withdrawals.lock().cache;
        Self::retry(profile, cache);
    }

    pub(crate) async fn ready(&self) -> Result<(), TinkleError> {
        loop {
            let task = {
                let state = self.lock();
                if state.task.is_none() && !state.pending() {
                    return Ok(());
                }
                state.task.clone()
            };
            if let Some(task) = task {
                if task.await {
                    continue;
                }
            }
            return Err(TinkleError::CursorStore("account withdrawal failed".into()));
        }
    }
}

fn drain(profile: Arc<ProfileDemand>) {
    let principal = format!("user:{}", profile.owner);
    let scope = profile.account_digest();
    let db = &profile.db;
    let backlog = &profile.withdrawals;
    loop {
        let _guard = profile.checkpoint.blocking_lock();
        let (cache, users, settings) = {
            let mut state = backlog.lock();
            (
                state.cache,
                std::mem::take(&mut state.users),
                std::mem::take(&mut state.settings),
            )
        };
        // Check after capturing each proof. The transaction itself rejects a later wipe.
        let current = || -> Result<bool, StorageError> {
            Ok(!profile.revoked.is_cancelled()
                && db.cache_principal_incarnation(&principal)? == cache)
        };
        let directory = || -> Result<(), StorageError> {
            let Some(mut change) = directory::withdrawal(&users.changes) else {
                return Ok(());
            };
            if let DirectoryChange::Withdraw { ids, .. } = &mut change {
                ids.retain(|&id| id != profile.owner);
            }
            let key = db.directory_fence(&principal, &scope)?;
            if current()? {
                db.commit_directory(key, change)?;
            }
            Ok(())
        };
        let preferences = || -> Result<(), StorageError> {
            let mut slots = settings.slots.clone();
            if settings.all || !settings.changes.is_empty() {
                slots.extend(preferences::affected(profile.owner, &settings.changes));
            }
            let slots: Vec<_> = slots.into_iter().collect();
            if slots.is_empty() {
                return Ok(());
            }
            let snapshot = db.preference_snapshot(&principal, &scope)?;
            if current()? {
                db.invalidate_preferences(&snapshot, &slots)?;
            }
            Ok(())
        };
        let failed_users = !users.empty() && directory().is_err();
        let failed_settings = !settings.empty() && preferences().is_err();
        let mut state = backlog.lock();
        if state.cache == cache {
            let more = state.pending();
            if failed_users {
                state.users.merge(users);
            }
            if failed_settings {
                state.settings.merge(settings);
            }
            if !more {
                state.task = None;
                return;
            }
        }
    }
}

// Cancellation may race an already committed blocking write. Repeating a withdrawal
// is safe; forgetting one before observing success is not.
struct Batch<'a> {
    demand: &'a Demand,
    users: bool,
    pending: Pending,
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if self.pending.empty() {
            return;
        }
        if self.pending.all {
            let queue = if self.users {
                &self.demand.users
            } else {
                &self.demand.settings
            };
            queue.push(&Update {
                change: Some(Change::ReconciliationRequired(Default::default())),
            });
            self.demand.flush_disconnected();
        } else {
            self.demand.hints(&self.pending.changes);
        }
    }
}

pub(crate) async fn run(client: &Client, generation: &Arc<LiveGeneration>, owner: i64) {
    if generation.profile.get().is_none() {
        return;
    }
    let demand = &generation.account_updates;
    tokio::join!(
        drive(client, generation, owner, &demand.users, true),
        drive(client, generation, owner, &demand.settings, false)
    );
}

async fn drive(
    client: &Client,
    generation: &Arc<LiveGeneration>,
    owner: i64,
    demand: &Queue,
    users: bool,
) {
    let mut wake = demand.wake.subscribe();
    let mut withdrawal = demand.withdrawal.subscribe();
    let mut delay = 1;
    let mut directory = DirectoryRefresh::default();
    let mut preference = 0;
    loop {
        wake.borrow_and_update();
        withdrawal.borrow_and_update();
        let pending = generation.account_updates.take(users);
        if !pending.empty() {
            let mut batch = Batch {
                demand: &generation.account_updates,
                users,
                pending,
            };
            let result = if users {
                directory::invalidate(client, owner, &batch.pending.changes).await
            } else {
                preferences::invalidate(client, owner, &batch.pending.changes).await
            };
            if result.is_err() {
                drop(batch);
                tokio::time::sleep(Duration::from_secs(delay)).await;
                delay = (delay * 2).min(60);
                continue;
            }
            batch.pending = Pending::default();
        }
        // Withdrawal is mandatory even when the host hasn't enabled retrieval.
        if !client.foreground_sync_enabled() {
            tokio::select! {
                _ = wake.changed() => continue,
                _ = client.wait_foreground_sync() => (),
            }
        }
        let work = async {
            if users {
                directory::sync(client, owner, &mut directory).await
            } else {
                preferences::sync(client, owner, &mut preference).await
            }
        };
        let result = tokio::select! { biased;
            _ = withdrawal.changed() => continue,
            result = work => result,
        };
        if result.is_ok() {
            delay = 1;
            if wake.changed().await.is_err() {
                return;
            }
        } else {
            tokio::select! { _ = wake.changed() => (), _ = tokio::time::sleep(Duration::from_secs(delay)) => () }
            delay = (delay * 2).min(60);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinkle_sdk_schema::proto::UserChanged;

    #[test]
    fn repair_wakes_preserve_progress_and_overflow_withdraws_only_the_affected_domain() {
        let demand = Demand::default();
        let wake = demand.users.wake.subscribe();
        let cancellation = demand.users.withdrawal.subscribe();
        let mut peers = demand.peer_wakes();
        for _ in 0..256 {
            demand.repair(true, false);
        }
        assert!(wake.has_changed().unwrap());
        assert!(!cancellation.has_changed().unwrap());
        let user = |user_id| Update {
            change: Some(Change::UserChanged(UserChanged { user_id })),
        };
        demand.hints(&[user(1)]);
        demand
            .publish_users(|ids| {
                assert_eq!(ids, &[1]);
                Ok(())
            })
            .unwrap();
        assert!(peers.has_changed().unwrap());
        peers.borrow_and_update();
        for _ in 0..256 {
            demand.hints(&[user(1)]);
        }
        assert!(!cancellation.has_changed().unwrap());
        assert!(!peers.has_changed().unwrap());
        assert!(!demand.users.pending.lock().unwrap().all);
        for id in 2..=129 {
            demand.hints(&[user(id)]);
        }
        assert!(demand.users.pending.lock().unwrap().all);
        assert!(demand.publish_users(|_| Ok(())).is_err());
        assert!(cancellation.has_changed().unwrap());
        assert!(!demand.settings.pending.lock().unwrap().all);
    }
}
