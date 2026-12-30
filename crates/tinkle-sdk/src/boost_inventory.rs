//! The private slot and room aggregates have different revisions and disclosure rules.
use crate::{liveness::LiveGeneration, Client, Storage, TinkleError};
use std::{
    sync::{atomic::Ordering::SeqCst, Arc},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tinkle_sdk_schema::proto::{self as p, update::Change};
use tinkle_sdk_storage::boosts::{Inventory, InventorySlot, Room};
use tokio::{sync::watch, time::Instant};

#[derive(Clone, Copy, Default)]
struct Demand {
    epoch: u64,
    owner: u64,
    coverage: u64,
    clear: bool,
    writing: bool,
    failed: bool,
    denied: bool,
    pending_denials: usize,
}

/// Bound before the first notification. A negative writer retains only the
/// original database and wipe fence, not the client or its connection.
pub(crate) struct Scope {
    pub(crate) rooms: Arc<crate::chats::RoomBacklog>,
    db: Arc<Storage>,
    principal: String,
    source: String,
    incarnation: u64,
    demand: watch::Sender<Demand>,
}

impl Scope {
    fn new(db: Arc<Storage>, principal: String, source: String, incarnation: u64) -> Arc<Self> {
        Arc::new(Self {
            rooms: Default::default(),
            db,
            principal,
            source,
            incarnation,
            demand: Default::default(),
        })
    }

    pub(crate) fn refresh(&self) {
        self.demand
            .send_modify(|d| d.epoch = d.epoch.wrapping_add(1));
    }

    pub(crate) fn hints(self: &Arc<Self>, entries: &[p::Update]) {
        for change in entries.iter().filter_map(|u| u.change.as_ref()) {
            match change {
                Change::MyBoostsChanged(h) if h.revision > 0 => self.invalidate(h.revision, 0),
                Change::MyEntitlementsChanged(h) if h.revision > 0 => {
                    self.invalidate(0, h.revision)
                }
                Change::ReconciliationRequired(_) => self.invalidate(0, 0),
                _ => {}
            }
        }
    }

    pub(crate) fn invalidate(self: &Arc<Self>, owner: u64, coverage: u64) {
        self.queue(owner, coverage, false);
    }

    pub(crate) fn deny(self: &Arc<Self>) {
        self.queue(0, 0, true);
    }

    fn queue(self: &Arc<Self>, owner: u64, coverage: u64, denied: bool) {
        let mut start = false;
        self.demand.send_if_modified(|d| {
            if !denied
                && (owner != 0 || coverage != 0)
                && owner <= d.owner
                && coverage <= d.coverage
            {
                return false;
            }
            d.epoch = d.epoch.wrapping_add(1);
            d.owner = d.owner.max(owner);
            d.coverage = d.coverage.max(coverage);
            d.clear |= denied || owner == 0 && coverage == 0;
            d.denied |= denied;
            start = !d.writing;
            d.writing = true;
            true
        });
        if start {
            let scope = self.clone();
            tokio::task::spawn_blocking(move || scope.drain());
        }
    }

    fn retry_withdrawal(self: &Arc<Self>) {
        if self.demand.send_if_modified(|d| {
            if !d.failed || d.writing {
                return false;
            }
            d.writing = true;
            true
        }) {
            let scope = self.clone();
            tokio::task::spawn_blocking(move || scope.drain());
        }
    }

    fn drain(&self) {
        loop {
            let batch = *self.demand.borrow();
            let failed = self
                .db
                .invalidate_boost_inventory(
                    &self.principal,
                    &self.source,
                    self.incarnation,
                    batch.owner,
                    batch.coverage,
                    batch.clear,
                )
                .is_err();
            if self.demand.send_if_modified(|d| {
                if d.epoch != batch.epoch {
                    return false;
                }
                d.writing = false;
                d.failed = failed;
                if !failed {
                    d.clear = false;
                }
                true
            }) {
                return;
            }
        }
    }

    pub(crate) fn pending_for(&self, principal: &str) -> bool {
        let d = self.demand.borrow();
        if self.principal == principal && d.pending_denials > 0 {
            return true;
        }
        self.principal == principal && (d.writing || d.failed)
    }

    pub(crate) fn matches_owner(&self, principal: &str, source: &str, incarnation: u64) -> bool {
        self.principal == principal && self.source == source && self.incarnation == incarnation
    }

    pub(crate) fn deny_read(self: &Arc<Self>, proof: tinkle_sdk_storage::boosts::InventoryRead) {
        self.demand.send_modify(|d| d.pending_denials += 1);
        let scope = self.clone();
        tokio::task::spawn_blocking(move || {
            if let Err(error) = proof.withdraw_if_current(&scope.db) {
                scope.retain_negative(&error, 0, 0);
            }
            scope.demand.send_modify(|d| d.pending_denials -= 1);
        });
    }

    pub(crate) fn retain_negative(
        self: &Arc<Self>,
        error: &tinkle_sdk_storage::StorageError,
        owner: u64,
        coverage: u64,
    ) {
        use tinkle_sdk_storage::StorageError;
        if !matches!(
            error,
            StorageError::CacheScopeChanged | StorageError::IntentConflict
        ) {
            self.queue(owner, coverage, true);
        }
    }

    pub(crate) fn recipient_epoch(&self) -> Option<u64> {
        let d = self.demand.borrow();
        (!d.writing && !d.failed && d.pending_denials == 0).then_some(d.epoch)
    }

    #[cfg(test)]
    pub(crate) async fn withdrawal_failed(&self) {
        let mut events = self.demand.subscribe();
        let _ = events.wait_for(|d| d.failed && !d.writing).await;
    }
}

fn invalid() -> TinkleError {
    TinkleError::Sync("boost inventory unavailable".into())
}

fn remaining(end: i64) -> Option<Duration> {
    Duration::from_secs(end.try_into().ok()?)
        .checked_sub(SystemTime::now().duration_since(UNIX_EPOCH).ok()?)
        .filter(|d| !d.is_zero())
}

pub(crate) fn snapshot(
    mine: p::MyBoosts,
    coverage_revision: u64,
    until: Option<i64>,
) -> Result<Inventory, TinkleError> {
    if until != mine.slot.map(|s| s.expires_at) {
        return Err(TinkleError::Codec("inconsistent boost coverage".into()));
    }
    let slot = mine
        .slot
        .map(|slot| -> Result<_, TinkleError> {
            let target = match slot.target.map(|t| t.room) {
                None => None,
                Some(Some(p::room_query_target::Room::ChatId(id @ 1..))) => Some(Room::Group(id)),
                Some(Some(p::room_query_target::Room::ChannelId(id @ 1..))) => {
                    Some(Room::Channel(id))
                }
                _ => return Err(invalid()),
            };
            Ok(InventorySlot {
                expires_at: slot.expires_at,
                target,
            })
        })
        .transpose()?;
    Ok(Inventory {
        revision: mine.revision,
        coverage_revision,
        slot,
    })
}

impl Client {
    // Preserve negative work while disconnected and across a socket replacement.
    pub(crate) fn bind_inventory(
        &self,
        db: Arc<Storage>,
        principal: &str,
        incarnation: u64,
    ) -> Arc<Scope> {
        let mut slot = self
            .inventory_scope
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(scope) = slot.as_ref().filter(|s| {
            s.principal == principal
                && s.source == self.cloud_namespace
                && s.incarnation == incarnation
                && Arc::ptr_eq(&s.db, &db)
        }) {
            return scope.clone();
        }
        let scope = Scope::new(
            db,
            principal.to_owned(),
            self.cloud_namespace.clone(),
            incarnation,
        );
        *slot = Some(scope.clone());
        scope
    }

    pub(crate) async fn withdraw_assignment(&self) -> Result<(), TinkleError> {
        if self.sqlite_storage().is_none() {
            return Ok(());
        }
        let scope = self
            .bound_transfer_generation()
            .and_then(|g| g.inventory.get())
            .cloned()
            .ok_or_else(invalid)?;
        self.cloud_db(move |db| {
            db.withdraw_boost_inventory(&scope.principal, &scope.source, scope.incarnation, 0, 0)
        })
        .await
    }

    pub(crate) async fn inventory_loop(&self, g: &Arc<LiveGeneration>, owner: i64) {
        let Some(scope) = g.inventory.get() else {
            return;
        };
        let mut demand = scope.demand.subscribe();
        let mut retry = Duration::from_secs(2);
        loop {
            let d = *demand.borrow_and_update();
            if d.writing {
                let _ = demand.changed().await;
                continue;
            }
            if d.failed {
                tokio::time::sleep(retry).await;
                scope.retry_withdrawal();
                retry = (retry * 2).min(Duration::from_secs(60));
                continue;
            }
            if d.denied {
                scope.demand.send_if_modified(|state| {
                    if d.epoch == state.epoch {
                        state.denied = false;
                    }
                    false
                });
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(Duration::from_secs(60));
                continue;
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            let read = self.refresh_inventory(g, scope, owner, d.epoch, deadline);
            let result = tokio::select! {
                _ = demand.changed() => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                },
                result = tokio::time::timeout_at(deadline, read) => result,
            };
            let wait = match result {
                Ok(Ok(expiry)) => {
                    retry = Duration::from_secs(2);
                    expiry.map(|end| remaining(end).unwrap_or_default())
                }
                Ok(Err(e))
                    if matches!(
                        e.code(),
                        crate::ErrorCode::PermissionDenied
                            | crate::ErrorCode::NotFound
                            | crate::ErrorCode::Unauthenticated
                    ) || matches!(e, TinkleError::Codec(_)) =>
                {
                    if scope.demand.borrow().epoch == d.epoch {
                        scope.deny();
                    }
                    continue;
                }
                _ => {
                    let wait = retry;
                    retry = (retry * 2).min(Duration::from_secs(60));
                    Some(wait)
                }
            };
            tokio::select! {
                _ = demand.changed() => (),
                _ = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => (),
            }
        }
    }

    async fn refresh_inventory(
        &self,
        g: &Arc<LiveGeneration>,
        scope: &Arc<Scope>,
        owner: i64,
        epoch: u64,
        deadline: Instant,
    ) -> Result<Option<i64>, TinkleError> {
        self.check_owner_read(Some(owner))?;
        if scope.principal != format!("user:{owner}") || scope.source != self.cloud_namespace {
            return Err(invalid());
        }
        let changes = g.boost_changes.load(SeqCst);
        let billing = g.billing_changes.load(SeqCst);
        if billing & 1 != 0 || g.boost_writers.load(SeqCst) != 0 {
            return Err(invalid());
        }
        let bound = scope.clone();
        let proof = self
            .cloud_db(move |db| db.boost_inventory_read(&bound.principal, &bound.source))
            .await?;
        if proof.incarnation() != scope.incarnation {
            return Err(invalid());
        }
        // GetMyBoosts has no partition field. Require a validated LAB coverage
        // read on this same connection. Never retain the checkout fence.
        let session = self.session_state.preference_epoch(g).map(|v| v.0);
        let response = self
            .payments()
            .get_my_entitlements(Default::default())
            .await?;
        let malformed = || TinkleError::Codec("invalid boost coverage".into());
        let coverage = response.entitlements.ok_or_else(malformed)?;
        let first = crate::billing::validation::coverage(&coverage, &response.checkout_fence)
            .map_err(|_| malformed())?;
        let revision = coverage.revision;
        let until = coverage.premium_until;
        let bound = scope.clone();
        let proof = self
            .cloud_db(move |db| {
                proof
                    .observe_coverage(db, revision, until)
                    .inspect_err(|error| {
                        // A late writer must not clear a successor's snapshot. A
                        // failed negative write still belongs to the original scope.
                        if !matches!(
                            error,
                            tinkle_sdk_storage::StorageError::CacheScopeChanged
                                | tinkle_sdk_storage::StorageError::IntentConflict
                        ) {
                            bound.queue(0, revision, true);
                        }
                    })
            })
            .await?;
        if let Some(session) = session {
            self.check_owner_read(Some(owner))?;
            if Instant::now() < deadline
                && scope.demand.borrow().epoch == epoch
                && self.session_state.preference_epoch(g).map(|v| v.0) == Some(session)
            {
                g.offer_billing(
                    session,
                    billing,
                    coverage,
                    !response.checkout_fence.is_empty(),
                );
            }
        }
        let mine = self
            .boosts()
            .get_my_boosts(Default::default())
            .await?
            .my_boosts
            .ok_or_else(malformed)?;
        let inventory = snapshot(mine, revision, until)?;
        let caller = self.background_clone();
        let socket = g.clone();
        let bound = scope.clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        self.cloud_db(move |db| {
            proof.commit(db, inventory, || {
                !live.is_closed()
                    && Instant::now() < deadline
                    && first.is_none_or(|end| remaining(end).is_some())
                    && caller.check_owner_read(Some(owner)).is_ok()
                    && socket.boost_writers.load(SeqCst) == 0
                    && socket.boost_changes.load(SeqCst) == changes
                    && socket.billing_changes.load(SeqCst) == billing
                    && bound.demand.borrow().epoch == epoch
            })
        })
        .await?;
        scope.demand.send_if_modified(|d| {
            d.owner = d.owner.max(inventory.revision);
            d.coverage = d.coverage.max(revision);
            false
        });
        Ok(first)
    }
}
