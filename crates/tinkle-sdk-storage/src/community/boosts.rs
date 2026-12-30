//! A retained assignment and its post-acceptance room reads have separate lifetimes.
use super::*;
use crate::cloud::Pass;
use StorageError::{CacheScopeChanged, IntentConflict};

mod contributors;
mod inventory;
mod status;
pub(crate) use contributors::ContributorCache;
pub use contributors::{
    ContributorPage, ContributorRead, ContributorReply, ContributorRequest, ContributorWindow,
};
pub use inventory::{Inventory, InventoryRead, InventorySlot};
pub use status::{RoomStatus, StatusRead};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub enum Room {
    Group(i64),
    Channel(i64),
}

impl Room {
    fn parts(self) -> (bool, i64) {
        match self {
            Self::Group(id) => (false, id),
            Self::Channel(id) => (true, id),
        }
    }
}

pub struct Repair {
    pub room: Room,
    uuid: String,
    sweep: i64,
    source: String,
    pass: Pass,
}

impl Storage {
    pub fn pending_boost(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
    ) -> Result<Option<(String, Vec<u8>)>, StorageError> {
        check_account_principal(principal)?;
        let mut conn = self.lock()?;
        if conn.path().unwrap_or_default().is_empty() {
            return Err(StorageError::Unavailable(
                "durable boost storage required".into(),
            ));
        }
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        tx.query_row(
            "SELECT uuid,body FROM community_intent_v1 WHERE principal=? AND source=? AND slot='boost'",
            (principal, source), |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional().map_err(Into::into)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn begin_boost(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        uuid: &str,
        body: &[u8],
        previous: Option<Room>,
        expires: i64,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        let mut conn = self.lock()?;
        if conn.path().unwrap_or_default().is_empty() {
            return Err(StorageError::Unavailable(
                "durable boost storage required".into(),
            ));
        }
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        if tx.execute(
            "INSERT INTO community_intent_v1 VALUES(?,?,'boost',?,?)
             ON CONFLICT(principal,source,slot) DO NOTHING",
            (principal, source, uuid, body),
        )? != 1
        {
            return Err(IntentConflict);
        }
        let previous = previous.map(Room::parts);
        tx.execute(
            "INSERT INTO boost_origin_v1 VALUES(?,?,'boost',?,?,?)",
            (
                principal,
                source,
                previous.is_some_and(|r| r.0),
                previous.map(|r| r.1),
                expires,
            ),
        )?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn accept_boost(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        uuid: &str,
        body: &[u8],
        destination: Option<Room>,
        advanced: bool,
        unchanged_expiry: Option<i64>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        let origin = tx
            .query_row(
                "SELECT channel,room,expires FROM boost_origin_v1 WHERE principal=? AND source=?",
                (principal, source),
                |r| {
                    let channel = r.get::<_, bool>(0)?;
                    Ok((
                        r.get::<_, Option<i64>>(1)?.map(|id| (channel, id)),
                        r.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;
        let destination = destination.map(Room::parts);
        // An existing slot and an identical selection imply an accepted no-op.
        // A legacy intent without an origin proves neither change nor equality.
        if let Some((previous, expires)) = origin {
            if (previous != destination) != advanced
                || unchanged_expiry.is_some_and(|end| end != expires)
            {
                return Err(IntentConflict);
            }
        }
        if tx.execute(
            "DELETE FROM community_intent_v1 WHERE principal=? AND source=? AND slot='boost' AND uuid=? AND body=?",
            (principal, source, uuid, body),
        )? != 1 {
            return Err(IntentConflict);
        }
        for (channel, id) in origin.and_then(|r| r.0).into_iter().chain(destination) {
            tx.execute(
                "INSERT INTO boost_repair_v1(principal,source,channel,room,uuid) VALUES(?,?,?,?,?)
                 ON CONFLICT(principal,source,channel,room) DO UPDATE SET uuid=excluded.uuid,sweep=NULL",
                (principal, source, channel, id, uuid),
            )?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

impl Pass {
    pub fn next_boost_repair(
        &self,
        db: &Storage,
        source: String,
        sweep: i64,
    ) -> Result<Option<Repair>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        let work = tx
            .query_row(
                "SELECT channel,room,uuid FROM boost_repair_v1
             WHERE principal=? AND source=? AND sweep IS NOT ?
             ORDER BY turn,channel,room LIMIT 1",
                (&self.principal, &source, sweep),
                |r| {
                    let id = r.get(1)?;
                    Ok(Repair {
                        room: if r.get(0)? {
                            Room::Channel(id)
                        } else {
                            Room::Group(id)
                        },
                        uuid: r.get(2)?,
                        sweep,
                        source: source.clone(),
                        pass: self.clone(),
                    })
                },
            )
            .optional()?;
        if let Some(work) = &work {
            // Rotate before dispatch: denial can retire the entire socket and
            // prevent any later commit on this pass.
            let (channel, id) = work.room.parts();
            tx.execute(
                "UPDATE boost_repair_v1 SET sweep=?5,
                 turn=1+(SELECT max(turn) FROM boost_repair_v1 WHERE principal=?1 AND source=?2)
                 WHERE principal=?1 AND source=?2 AND channel=?3 AND room=?4",
                (&self.principal, &source, channel, id, sweep),
            )?;
            tx.commit()?;
        }
        Ok(work)
    }
}

impl Repair {
    /// A scoped absence removes the pending selector without lowering its revision floor.
    pub fn finish(
        self,
        db: &Storage,
        selector: [u8; 32],
        status: Option<(u64, [u8; 32])>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.settle(
            db,
            selector,
            status,
            |tx, repair| {
                status::record_floor(
                    tx,
                    &repair.pass.principal,
                    &repair.source,
                    repair.room,
                    status.map_or(0, |(revision, _)| revision),
                )
            },
            current,
        )
    }

    /// Settle the repair and its fingerprint together with the room's verified
    /// revision, count and pin limit. Repair never grants or renews a lease.
    pub fn finish_observed(
        self,
        db: &Storage,
        selector: [u8; 32],
        status: Option<(u64, [u8; 32], u64, u32)>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.settle(
            db,
            selector,
            status.map(|(revision, digest, ..)| (revision, digest)),
            |tx, repair| {
                status::observe_repair(
                    tx,
                    &repair.pass.principal,
                    &repair.source,
                    repair.room,
                    status.map(|(revision, _, count, limit)| (revision, count, limit)),
                )
            },
            current,
        )
    }

    fn settle(
        self,
        db: &Storage,
        selector: [u8; 32],
        status: Option<(u64, [u8; 32])>,
        observe: impl FnOnce(&Transaction<'_>, &Self) -> Result<(), StorageError>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.pass.check(&tx)?;
        let p = &self.pass.principal;
        let (channel, id) = self.room.parts();
        if tx.execute(
            "DELETE FROM boost_repair_v1 WHERE principal=? AND source=? AND channel=? AND room=? AND uuid=? AND sweep=?",
            (p, &self.source, channel, id, &self.uuid, self.sweep),
        )? != 1 {
            return Err(IntentConflict);
        }
        if let Some((revision, digest)) = status {
            if revision == 0
                || tx.execute(
                    "INSERT INTO boost_evidence_v1 VALUES(?,?,?,?,?)
                 ON CONFLICT DO UPDATE SET revision=excluded.revision,digest=excluded.digest
                 WHERE revision<excluded.revision OR
                       (revision=excluded.revision AND digest=excluded.digest)",
                    (p, &self.source, selector, revision.to_be_bytes(), digest),
                )? != 1
            {
                return Err(IntentConflict);
            }
        }
        observe(&tx, &self)?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}
