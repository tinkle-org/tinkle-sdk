//! Room display data is scoped to one socket. Comparison evidence outlives it.
use super::inventory::{check_scope, now};
use super::{contributors, CacheScopeChanged, IntentConflict, Room};
use crate::{MessageCacheFence, Storage, StorageError};
use rusqlite::{OptionalExtension, Transaction, TransactionBehavior};

#[cfg(test)]
mod tests;

/// A verified room snapshot, without the account, room or socket identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RoomStatus {
    pub revision: u64,
    pub active_boost_count: u64,
    pub shared_pin_limit: u32,
    /// Local disclosure fence, not part of the server revision's identity.
    pub stream_generation: u64,
}

/// Single-use proof for a room read, including the absence of a previous value.
pub struct StatusRead {
    pub(super) scope: MessageCacheFence,
    pub(super) source: String,
    pub(super) room: Room,
    projection: u64,
    generations: (Option<i64>, Option<i64>),
}

pub(super) fn checked_room(room: Room) -> Result<(bool, i64), StorageError> {
    let (channel, id) = room.parts();
    if id <= 0 {
        return Err(StorageError::InvalidInput("invalid boost room".into()));
    }
    Ok((channel, id))
}

fn generations(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    room: Room,
) -> Result<(Option<i64>, Option<i64>), StorageError> {
    let (channel, id) = room.parts();
    Ok(tx.query_row(
        "SELECT (SELECT epoch FROM boost_status_epoch_v1 WHERE principal=?1 AND source=?2),
                (SELECT generation FROM boost_status_v1
                 WHERE principal=?1 AND source=?2 AND channel=?3 AND room=?4)",
        (principal, source, channel, id),
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?)
}

fn withdraw_room(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    (channel, id): (bool, i64),
    floor: u64,
    lease: Option<[u8; 16]>,
) -> Result<(), StorageError> {
    tx.execute(
        "INSERT INTO boost_status_v1(principal,source,channel,room,floor) VALUES(?,?,?,?,?)
         ON CONFLICT(principal,source,channel,room) DO UPDATE SET generation=generation+1,
           floor=max(floor,excluded.floor),
           lease=CASE WHEN revision<excluded.floor OR (?6 AND (?7 IS NULL OR lease=?7))
                      THEN NULL ELSE lease END",
        (
            principal,
            source,
            channel,
            id,
            floor.to_be_bytes(),
            floor == 0,
            lease,
        ),
    )?;
    if floor == 0 {
        contributors::withdraw(tx, principal, source, Some((channel, id)), lease)?;
    }
    Ok(())
}

/// Contributor and digest-only reads supply a room floor, never a totals grant.
pub(super) fn record_floor(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    room: Room,
    revision: u64,
) -> Result<(), StorageError> {
    let (channel, id) = room.parts();
    if revision != 0 {
        let floor = tx.query_row(
            "SELECT floor FROM boost_status_v1 WHERE principal=? AND source=? AND channel=? AND room=?",
            (principal, source, channel, id),
            |r| Ok(u64::from_be_bytes(r.get(0)?)),
        ).optional()?;
        if floor.is_some_and(|floor| floor > revision) {
            return Err(IntentConflict);
        }
        if floor == Some(revision) {
            return Ok(());
        }
    }
    withdraw_room(tx, principal, source, (channel, id), revision, None)
}

/// A scoped absence fences even an outstanding first read. A verified repair
/// supplies comparison evidence but no stream authorization or live deadline.
pub(super) fn observe_repair(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    room: Room,
    observed: Option<(u64, u64, u32)>,
) -> Result<(), StorageError> {
    let Some((revision, active_boost_count, shared_pin_limit)) = observed else {
        return withdraw_room(tx, principal, source, room.parts(), 0, None);
    };
    if revision == 0 || shared_pin_limit == 0 {
        return Err(IntentConflict);
    }
    record_status(
        tx,
        principal,
        source,
        room,
        RoomStatus {
            revision,
            active_boost_count,
            shared_pin_limit,
            stream_generation: 0,
        },
        None,
    )
}

/// Both readers compare the same full-width identity, even on hidden rows.
/// Only a display read can replace the stream fence and deadline of a live lease.
fn record_status(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    room: Room,
    value: RoomStatus,
    grant: Option<([u8; 16], i64)>,
) -> Result<(), StorageError> {
    let (channel, id) = room.parts();
    // v1 requires a positive deadline for every verified identity. Use the
    // earliest expired instant for evidence-only rows; their lease stays NULL.
    let expires = grant.map_or(1, |(_, expires)| expires);
    if tx.execute(
        "INSERT INTO boost_status_v1(principal,source,channel,room,floor,revision,
            active_count,pin_limit,stream_generation,lease,expires)
         VALUES(?1,?2,?3,?4,?5,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(principal,source,channel,room) DO UPDATE SET generation=generation+1,
            floor=excluded.floor,revision=excluded.revision,active_count=excluded.active_count,
            pin_limit=excluded.pin_limit,
            stream_generation=CASE WHEN excluded.lease IS NULL AND revision=excluded.revision
                                   THEN stream_generation ELSE excluded.stream_generation END,
            expires=CASE WHEN excluded.lease IS NULL AND revision=excluded.revision
                         THEN expires ELSE excluded.expires END,
            lease=CASE WHEN excluded.lease IS NULL AND revision=excluded.revision AND expires>unixepoch()
                       THEN lease ELSE excluded.lease END
         WHERE floor<=excluded.revision AND (revision IS NOT excluded.revision OR
            (active_count=excluded.active_count AND pin_limit=excluded.pin_limit))",
        (
            principal,
            source,
            channel,
            id,
            value.revision.to_be_bytes(),
            value.active_boost_count.to_be_bytes(),
            value.shared_pin_limit,
            value.stream_generation.to_be_bytes(),
            grant.map(|(lease, _)| lease),
            expires,
        ),
    )? != 1
    {
        return Err(IntentConflict);
    }
    Ok(())
}

impl Storage {
    /// A direct room read must also respect comparison evidence from earlier
    /// connections. Record only its floor, never a new display grant.
    pub fn observe_boost_floor(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        room: Room,
        revision: u64,
    ) -> Result<(), StorageError> {
        check_scope(principal, source)?;
        let parts = checked_room(room)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if revision == 0 || Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        record_floor(&tx, principal, source, room, revision)?;
        tx.commit()?;
        self.discard_contributors(principal, source, Some(parts), revision, None);
        Ok(())
    }

    /// Capture the original database, account, projection, stream and room before I/O.
    pub fn boost_status_read(
        &self,
        principal: &str,
        source: &str,
        room: Room,
    ) -> Result<StatusRead, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        StatusRead::capture(&tx, principal, source, room)
    }

    /// Return only an unexpired snapshot for this socket and current valid stream.
    pub fn local_boost_status(
        &self,
        principal: &str,
        source: &str,
        room: Room,
        lease: [u8; 16],
    ) -> Result<Option<RoomStatus>, StorageError> {
        check_scope(principal, source)?;
        let (channel, id) = checked_room(room)?;
        self.observe_boosts(principal, Some(source), |tx| {
            let value = tx
                .query_row(
                    "SELECT revision,active_count,pin_limit,stream_generation FROM boost_status_v1
                     WHERE principal=? AND source=? AND channel=? AND room=? AND lease=?
                       AND expires>unixepoch()",
                    (principal, source, channel, id, lease),
                    |r| {
                        Ok(RoomStatus {
                            revision: u64::from_be_bytes(r.get(0)?),
                            active_boost_count: u64::from_be_bytes(r.get(1)?),
                            shared_pin_limit: r.get(2)?,
                            stream_generation: u64::from_be_bytes(r.get(3)?),
                        })
                    },
                )
                .optional()?;
            let Some(value) = value else {
                return Ok(None);
            };
            let scope = Self::message_scope_tx(tx, principal, &format!("target:room:{id}"))?;
            Ok((scope.valid && scope.generation == value.stream_generation).then_some(value))
        })
    }

    /// Zero withdraws unconditionally (all rooms if unspecified). A positive
    /// floor belongs to one room and only hides snapshots behind it.
    pub fn withdraw_boost_status(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        room: Option<Room>,
        floor: u64,
    ) -> Result<(), StorageError> {
        self.withdraw_status(principal, source, incarnation, room, floor, None)
    }

    /// Scope a denial to its original socket. Revision hints cross socket changes.
    pub fn withdraw_leased_boost_status(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        room: Option<Room>,
        floor: u64,
        lease: [u8; 16],
    ) -> Result<(), StorageError> {
        self.withdraw_status(principal, source, incarnation, room, floor, Some(lease))
    }

    /// Hide only this socket's rows. Its admission callback fences unpublished
    /// reads without invalidating a replacement socket's outstanding reads.
    pub fn retire_boost_status(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        lease: [u8; 16],
    ) -> Result<(), StorageError> {
        self.withdraw_leased_boost_status(principal, source, incarnation, None, 0, lease)
    }

    fn withdraw_status(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        room: Option<Room>,
        floor: u64,
        lease: Option<[u8; 16]>,
    ) -> Result<(), StorageError> {
        check_scope(principal, source)?;
        let room = room.map(checked_room).transpose()?;
        if room.is_none() && floor != 0 {
            return Err(StorageError::InvalidInput("missing boost room".into()));
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        if let Some(room) = room {
            withdraw_room(&tx, principal, source, room, floor, lease)?;
        } else if let Some(lease) = lease {
            contributors::withdraw(&tx, principal, source, None, Some(lease))?;
            tx.execute(
                "UPDATE boost_status_v1 SET lease=NULL,generation=generation+1
                 WHERE principal=? AND source=? AND lease=?",
                (principal, source, lease),
            )?;
        } else {
            Self::withdraw_all_status(&tx, principal, source)?;
        }
        tx.commit()?;
        self.discard_contributors(principal, source, room, floor, lease);
        Ok(())
    }

    /// Fence even the first in-flight room read when the source is forgotten.
    pub(crate) fn withdraw_all_status(
        tx: &Transaction<'_>,
        principal: &str,
        source: &str,
    ) -> Result<(), StorageError> {
        contributors::withdraw(tx, principal, source, None, None)?;
        tx.execute(
            "INSERT INTO boost_status_epoch_v1 VALUES(?,?,1)
             ON CONFLICT(principal,source) DO UPDATE SET epoch=epoch+1",
            (principal, source),
        )?;
        tx.execute(
            "UPDATE boost_status_v1 SET lease=NULL
             WHERE principal=? AND source=? AND lease IS NOT NULL",
            (principal, source),
        )?;
        Ok(())
    }
}

impl StatusRead {
    pub(super) fn capture(
        tx: &Transaction<'_>,
        principal: &str,
        source: &str,
        room: Room,
    ) -> Result<Self, StorageError> {
        check_scope(principal, source)?;
        let (_, id) = checked_room(room)?;
        let scope = Storage::message_scope_tx(tx, principal, &format!("target:room:{id}"))?;
        if !scope.valid {
            return Err(CacheScopeChanged);
        }
        Ok(Self {
            scope,
            source: source.into(),
            room,
            projection: Storage::generation_floor(tx, principal)?,
            generations: generations(tx, principal, source, room)?,
        })
    }

    pub(super) fn check(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        let p = &self.scope.principal;
        let scope = Storage::message_scope_tx(tx, p, &self.scope.target_key)?;
        if !scope.valid
            || scope.database_id != self.scope.database_id
            || scope.incarnation != self.scope.incarnation
            || scope.generation != self.scope.generation
            || Storage::generation_floor(tx, p)? != self.projection
            || generations(tx, p, &self.source, self.room)? != self.generations
        {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    /// Original cache wipe fence for the caller's admission check.
    pub fn incarnation(&self) -> u64 {
        self.scope.incarnation()
    }

    /// Publish only while the original socket and exclusive Unix deadline
    /// (seconds) remain current after waiting for the writer.
    pub fn commit(
        self,
        db: &Storage,
        value: RoomStatus,
        lease: [u8; 16],
        expires_at: i64,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if value.revision == 0 || value.shared_pin_limit == 0 || expires_at <= 0 {
            return Err(StorageError::InvalidInput("invalid boost status".into()));
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let p = &self.scope.principal;
        self.check(&tx)?;
        if self.scope.generation != value.stream_generation {
            return Err(CacheScopeChanged);
        }
        record_status(
            &tx,
            p,
            &self.source,
            self.room,
            value,
            Some((lease, expires_at)),
        )?;
        if !current() || now()? >= expires_at {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}
