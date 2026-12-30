//! Owner inventory is a display snapshot, independent of assignment settlement and room reads.
use super::{CacheScopeChanged, IntentConflict, Room};
use crate::{check_account_principal, valid_account_scope_key, Storage, StorageError};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(test)]
mod tests;

/// A confirmed owner snapshot. No slot means known ineligibility, not a cache miss.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inventory {
    pub revision: u64,
    /// Independent revision of the entitlement read supporting this snapshot.
    pub coverage_revision: u64,
    pub slot: Option<InventorySlot>,
}

/// An eligible slot is either free or assigned to one typed room.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InventorySlot {
    /// Exclusive Unix deadline in seconds.
    pub expires_at: i64,
    pub target: Option<Room>,
}

/// Single-use proof captured before either network read.
pub struct InventoryRead {
    principal: String,
    source: String,
    database: String,
    incarnation: u64,
    projection: u64,
    generation: Option<i64>,
}

pub(super) fn check_scope(principal: &str, source: &str) -> Result<(), StorageError> {
    check_account_principal(principal)?;
    if !valid_account_scope_key(source) {
        return Err(StorageError::InvalidInput("invalid boost source".into()));
    }
    Ok(())
}

pub(super) fn now() -> Result<i64, StorageError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| CacheScopeChanged)?;
    i64::try_from(elapsed.as_secs()).map_err(|_| CacheScopeChanged)
}

fn generation(
    conn: &Connection,
    principal: &str,
    source: &str,
) -> Result<Option<i64>, StorageError> {
    Ok(conn
        .query_row(
            "SELECT generation FROM boost_inventory_v1 WHERE principal=? AND source=?",
            (principal, source),
            |r| r.get(0),
        )
        .optional()?)
}

impl Storage {
    /// Fence the exact trust scope, including a first read with no retained row.
    pub fn boost_inventory_read(
        &self,
        principal: &str,
        source: &str,
    ) -> Result<InventoryRead, StorageError> {
        check_scope(principal, source)?;
        // The expiry timer and a local observation can wake together. Retire
        // the old slot before capturing the next request's generation so a
        // reader cannot invalidate that request by observing the same expiry.
        self.observe_boosts(principal, Some(source), |tx| {
            Ok(InventoryRead {
                principal: principal.into(),
                source: source.into(),
                database: Self::search_snapshot(tx, principal)?.database_id,
                incarnation: Self::cache_incarnation(tx, principal)?,
                projection: Self::generation_floor(tx, principal)?,
                generation: generation(tx, principal, source)?,
            })
        })
    }

    /// Fence all outstanding reads. Two zero floors withdraw unconditionally;
    /// otherwise only a snapshot behind either hint loses visibility.
    pub fn withdraw_boost_inventory(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        floor: u64,
        coverage_floor: u64,
    ) -> Result<(), StorageError> {
        self.invalidate_boost_inventory(
            principal,
            source,
            incarnation,
            floor,
            coverage_floor,
            floor == 0 && coverage_floor == 0,
        )
    }

    /// A coalesced gap must hide the slot and retain both hint floors atomically.
    pub fn invalidate_boost_inventory(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        floor: u64,
        coverage_floor: u64,
        clear: bool,
    ) -> Result<(), StorageError> {
        check_scope(principal, source)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        Self::withdraw_inventory(&tx, principal, source, floor, coverage_floor)?;
        if clear && (floor != 0 || coverage_floor != 0) {
            Self::withdraw_inventory(&tx, principal, source, 0, 0)?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn withdraw_inventory(
        tx: &Transaction<'_>,
        principal: &str,
        source: &str,
        floor: u64,
        coverage_floor: u64,
    ) -> Result<(), StorageError> {
        tx.execute(
            "INSERT INTO boost_inventory_v1(principal,source,floor,coverage_floor) VALUES(?,?,?,?)
             ON CONFLICT(principal,source) DO UPDATE SET generation=generation+1,
               floor=max(floor,excluded.floor),coverage_floor=max(coverage_floor,excluded.coverage_floor),
               visible=CASE WHEN ? OR revision<excluded.floor OR coverage<excluded.coverage_floor
                            THEN 0 ELSE visible END",
            (
                principal,
                source,
                floor.to_be_bytes(),
                coverage_floor.to_be_bytes(),
                floor == 0 && coverage_floor == 0,
            ),
        )?;
        Ok(())
    }

    /// Check expiry and read the projection or its observation clock in one snapshot.
    /// Unchanged polls never reserve the writer. If due, release the read snapshot
    /// and recheck under the writer so a concurrent replacement cannot be lost.
    pub(crate) fn observe_boosts<T>(
        &self,
        principal: &str,
        source: Option<&str>,
        read: impl FnOnce(&Transaction<'_>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let earliest: Option<i64> = tx.query_row(
            "SELECT min(deadline) FROM (
                SELECT min(expires) AS deadline FROM boost_inventory_v1 WHERE principal=?1
                AND visible=1 AND expires IS NOT NULL AND (?2 IS NULL OR source=?2)
                UNION ALL
                SELECT min(expires) FROM boost_status_v1 WHERE principal=?1
                AND lease IS NOT NULL AND (?2 IS NULL OR source=?2)
                UNION ALL
                SELECT min(expires) FROM boost_contributors_v1 WHERE principal=?1
                AND lease IS NOT NULL AND (?2 IS NULL OR source=?2))",
            (principal, source),
            |r| r.get(0),
        )?;
        let Some(deadline) = earliest else {
            let value = read(&tx)?;
            tx.commit()?;
            return Ok(value);
        };
        let observed = now()?;
        if observed < deadline {
            let value = read(&tx)?;
            tx.commit()?;
            return Ok(value);
        }
        tx.commit()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let cutoff = observed.max(now()?);
        tx.execute(
            "UPDATE boost_inventory_v1 SET visible=0,generation=generation+1 WHERE principal=?1
             AND visible=1 AND expires<=?2 AND (?3 IS NULL OR source=?3)",
            (principal, cutoff, source),
        )?;
        tx.execute(
            "UPDATE boost_status_v1 SET lease=NULL,generation=generation+1 WHERE principal=?1
             AND lease IS NOT NULL AND expires<=?2 AND (?3 IS NULL OR source=?3)",
            (principal, cutoff, source),
        )?;
        tx.execute(
            "UPDATE boost_contributors_v1 SET published=NULL,lease=NULL,expires=NULL,
             generation=generation+1 WHERE principal=?1 AND lease IS NOT NULL
             AND expires<=?2 AND (?3 IS NULL OR source=?3)",
            (principal, cutoff, source),
        )?;
        let value = read(&tx)?;
        tx.commit()?;
        self.discard_expired_contributors(cutoff);
        Ok(value)
    }

    /// Last confirmed unexpired inventory. A miss never implies a free slot.
    pub fn local_boost_inventory(
        &self,
        principal: &str,
        source: &str,
    ) -> Result<Option<Inventory>, StorageError> {
        check_scope(principal, source)?;
        self.observe_boosts(principal, Some(source), |tx| {
            Ok(tx
                .query_row(
                    "SELECT revision,coverage,expires,channel,room FROM boost_inventory_v1
                     WHERE principal=? AND source=? AND visible=1",
                    (principal, source),
                    |r| {
                        let channel: bool = r.get(3)?;
                        let target = r.get::<_, Option<i64>>(4)?.map(|id| {
                            if channel {
                                Room::Channel(id)
                            } else {
                                Room::Group(id)
                            }
                        });
                        Ok(Inventory {
                            revision: u64::from_be_bytes(r.get(0)?),
                            coverage_revision: u64::from_be_bytes(r.get(1)?),
                            slot: r
                                .get::<_, Option<i64>>(2)?
                                .map(|expires_at| InventorySlot { expires_at, target }),
                        })
                    },
                )
                .optional()?)
        })
    }
}

impl InventoryRead {
    /// A denial belongs to the slot generation selected before the read.
    /// A later authenticated publication must not be withdrawn by it.
    #[doc(hidden)]
    pub fn withdraw_if_current(self, db: &Storage) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        Storage::withdraw_inventory(&tx, &self.principal, &self.source, 0, 0)?;
        tx.commit()?;
        Ok(())
    }

    /// A newly read coverage revision supersedes the prior slot even if the
    /// subsequent inventory request times out. Never recapture a changed proof.
    pub fn observe_coverage(
        mut self,
        db: &Storage,
        revision: u64,
        until: Option<i64>,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        let p = &self.principal;
        let source = &self.source;
        let conflict: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM boost_inventory_v1 WHERE principal=? AND source=?
             AND coverage=? AND expires IS NOT ?)",
            (p, source, revision.to_be_bytes(), until),
            |row| row.get(0),
        )?;
        if conflict {
            Storage::withdraw_inventory(&tx, p, source, 0, 0)?;
            tx.commit()?;
            return Err(IntentConflict);
        }
        Storage::withdraw_inventory(&tx, p, source, 0, revision)?;
        self.generation = generation(&tx, p, source)?;
        tx.commit()?;
        Ok(self)
    }

    fn check(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        let p = &self.principal;
        if Storage::cache_incarnation(tx, p)? != self.incarnation
            || Storage::search_snapshot(tx, p)?.database_id != self.database
            || Storage::generation_floor(tx, p)? != self.projection
            || generation(tx, p, &self.source)? != self.generation
        {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    /// Original account wipe fence for the caller's admission check.
    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    /// Bind a staged read to the exact recipient owner and provisioned trust scope.
    pub(crate) fn matches_scope(&self, principal: &str, source: &str, incarnation: u64) -> bool {
        self.principal == principal && self.source == source && self.incarnation == incarnation
    }

    /// Publish a standalone read, rechecking admission and expiry after the writer wait.
    pub fn commit(
        self,
        db: &Storage,
        inventory: Inventory,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        self.publish(&tx, inventory)?;
        if !current() || matches!(inventory.slot, Some(slot) if now()? >= slot.expires_at) {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Stage a matching pair. The transaction owner must check admission and
    /// expiry before commit. Owner identity binds the slot; coverage binds its deadline.
    pub(crate) fn publish(
        &self,
        tx: &Transaction<'_>,
        inventory: Inventory,
    ) -> Result<(), StorageError> {
        let expires = inventory.slot.map(|s| s.expires_at);
        let target = inventory.slot.and_then(|s| s.target).map(Room::parts);
        if inventory.revision == 0
            || inventory.coverage_revision == 0
            || expires.is_some_and(|end| end <= 0)
            || target.is_some_and(|(_, id)| id <= 0)
        {
            return Err(StorageError::InvalidInput("invalid boost inventory".into()));
        }
        let p = &self.principal;
        self.check(tx)?;
        if tx.execute(
            "INSERT INTO boost_inventory_v1(principal,source,floor,coverage_floor,
                revision,coverage,expires,channel,room,visible) VALUES(?1,?2,?3,?4,?3,?4,?5,?6,?7,1)
             ON CONFLICT(principal,source) DO UPDATE SET generation=generation+1,
                floor=excluded.floor,coverage_floor=excluded.coverage_floor,
                revision=excluded.revision,coverage=excluded.coverage,expires=excluded.expires,
                channel=excluded.channel,room=excluded.room,visible=1
             WHERE floor<=excluded.revision AND coverage_floor<=excluded.coverage
               AND (revision IS NOT excluded.revision OR
                    (expires IS excluded.expires AND channel=excluded.channel AND room IS excluded.room))
               AND (coverage IS NOT excluded.coverage OR expires IS excluded.expires)",
            (
                p,
                &self.source,
                inventory.revision.to_be_bytes(),
                inventory.coverage_revision.to_be_bytes(),
                expires,
                target.is_some_and(|(channel, _)| channel),
                target.map(|(_, id)| id),
            ),
        )? != 1
        {
            return Err(IntentConflict);
        }
        Ok(())
    }
}
