//! Private account projections. Null payloads are durable repair demands, not defaults.
use crate::{check_principal, Storage, StorageError};
use rusqlite::{Connection, TransactionBehavior};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS account_preferences_v1(
 principal TEXT NOT NULL, scope TEXT NOT NULL, slot INTEGER NOT NULL CHECK(slot BETWEEN 1 AND 12),
 revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
 generation TEXT, payload BLOB CHECK(length(payload)<=131072),
 gallery_floor BLOB CHECK(gallery_floor IS NULL OR (length(gallery_floor)=8 AND slot=11)),
 CHECK((generation IS NULL)=(payload IS NULL)),
 PRIMARY KEY(principal,scope,slot));
CREATE TRIGGER IF NOT EXISTS preferences_clear_insert AFTER INSERT ON cache_incarnations
 BEGIN DELETE FROM account_preferences_v1 WHERE principal=NEW.principal; END;
CREATE TRIGGER IF NOT EXISTS preferences_clear_update AFTER UPDATE OF incarnation ON cache_incarnations
 WHEN OLD.incarnation != NEW.incarnation
 BEGIN DELETE FROM account_preferences_v1 WHERE principal=NEW.principal; END;";

/// Slots 1..6: privacy kinds; 7..9: notification categories; 10..12: content, gallery, devices.
#[derive(Default)]
pub struct Entry {
    revision: i64,
    generation: Option<String>,
    payload: Option<Vec<u8>>,
    floor: Option<u64>,
}

impl Entry {
    pub fn payload(&self) -> Option<&[u8]> {
        self.payload.as_deref()
    }
    pub fn fresh(&self, generation: &str) -> bool {
        self.generation.as_deref() == Some(generation)
    }
}

pub struct Snapshot {
    principal: String,
    scope: String,
    database: String,
    incarnation: u64,
    entries: [Entry; 12],
}

impl Snapshot {
    pub fn revision(&self) -> i64 {
        self.entries
            .iter()
            .map(|e| e.revision)
            .max()
            .unwrap_or_default()
    }
    pub fn entry(&self, slot: u8) -> Option<&Entry> {
        self.entries.get(usize::from(slot.checked_sub(1)?))
    }
    fn matches(&self, other: &Self) -> bool {
        self.incarnation == other.incarnation && self.database == other.database
    }
}

pub struct Value {
    pub slot: u8,
    pub payload: Vec<u8>,
    pub gallery_revision: Option<u64>,
}

fn load(conn: &Connection, principal: &str, scope: &str) -> Result<Snapshot, StorageError> {
    check_principal(principal)?;
    if !principal
        .strip_prefix("user:")
        .and_then(|v| v.parse::<i64>().ok())
        .is_some_and(|id| id > 0 && principal == format!("user:{id}"))
        || scope.is_empty()
        || scope.len() > 256
    {
        return Err(StorageError::InvalidInput(
            "invalid preference owner".into(),
        ));
    }
    let mut snapshot = Snapshot {
        principal: principal.into(),
        scope: scope.into(),
        database: Storage::search_snapshot(conn, principal)?.database_id,
        incarnation: Storage::cache_incarnation(conn, principal)?,
        entries: Default::default(),
    };
    let mut stmt = conn.prepare(
        "SELECT slot,revision,CASE WHEN octet_length(generation)<=128 THEN generation END,
        CASE WHEN octet_length(payload)<=131072 THEN payload END, gallery_floor,payload IS NOT NULL
        FROM account_preferences_v1 WHERE principal=?1 AND scope=?2",
    )?;
    let mut rows = stmt.query((principal, scope))?;
    while let Some(row) = rows.next()? {
        let slot: u8 = row.get(0)?;
        let entry = Entry {
            revision: row.get(1)?,
            generation: row.get(2)?,
            payload: row.get(3)?,
            floor: row.get::<_, Option<[u8; 8]>>(4)?.map(u64::from_be_bytes),
        };
        let populated: bool = row.get(5)?;
        if !(1..=12).contains(&slot)
            || entry.revision <= 0
            || populated != entry.payload.is_some()
            || populated != entry.generation.is_some()
            || (slot == 11 && populated && entry.floor.is_none())
        {
            return Err(StorageError::Corrupt("invalid preference slot".into()));
        }
        snapshot.entries[usize::from(slot - 1)] = entry;
    }
    Ok(snapshot)
}

impl Storage {
    /// Final delivery check without waiting for this handle's writer mutex.
    pub fn try_check_preference_slot(
        &self,
        snapshot: &Snapshot,
        slot: u8,
    ) -> Result<(), StorageError> {
        let mut conn = self
            .inner
            .try_lock()
            .map_err(|_| StorageError::CacheScopeChanged)?;
        let tx = conn.transaction()?;
        let expected = snapshot
            .entry(slot)
            .ok_or(StorageError::CacheScopeChanged)?;
        let revision: i64 = tx.query_row("SELECT coalesce((SELECT revision FROM account_preferences_v1 WHERE principal=?1 AND scope=?2 AND slot=?3),0)",
            (&snapshot.principal, &snapshot.scope, slot), |r| r.get(0))?;
        if revision != expected.revision
            || Self::cache_incarnation(&tx, &snapshot.principal)? != snapshot.incarnation
            || Self::search_snapshot(&tx, &snapshot.principal)?.database_id != snapshot.database
        {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    pub fn preference_snapshot(
        &self,
        principal: &str,
        scope: &str,
    ) -> Result<Snapshot, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let snap = load(&tx, principal, scope)?;
        tx.commit()?;
        Ok(snap)
    }

    pub fn preference_revision(&self, principal: &str, scope: &str) -> Result<i64, StorageError> {
        let conn = self.lock()?;
        Ok(conn.query_row(
            "SELECT coalesce(max(revision),0) FROM account_preferences_v1 WHERE principal=?1 AND scope=?2",
            (principal,scope),|r|r.get(0))?)
    }

    pub fn check_preferences(&self, snapshot: &Snapshot) -> Result<(), StorageError> {
        let now = self.preference_snapshot(&snapshot.principal, &snapshot.scope)?;
        if !snapshot.matches(&now) || snapshot.revision() != now.revision() {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// A concurrent session review does not invalidate a read of a different setting.
    pub fn check_preference_slot(&self, snapshot: &Snapshot, slot: u8) -> Result<(), StorageError> {
        let now = self.preference_snapshot(&snapshot.principal, &snapshot.scope)?;
        let expected = snapshot
            .entry(slot)
            .ok_or(StorageError::CacheScopeChanged)?;
        if !snapshot.matches(&now) || now.entry(slot).map(|v| v.revision) != Some(expected.revision)
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// Invalidation wins over intervening replies, including those racing from other connections.
    pub fn invalidate_preferences(
        &self,
        snapshot: &Snapshot,
        slots: &[u8],
    ) -> Result<Snapshot, StorageError> {
        self.write_preferences(snapshot, slots, None, &[], false)
    }

    /// Refuse a stale read-modify-write if an invalidation landed during preflight.
    pub fn begin_preference_change(
        &self,
        snapshot: &Snapshot,
        slots: &[u8],
    ) -> Result<Snapshot, StorageError> {
        self.write_preferences(snapshot, slots, None, &[], true)
    }

    /// Compare only touched slots so unrelated review and settings work can finish independently.
    pub fn commit_preferences(
        &self,
        snapshot: &Snapshot,
        generation: &str,
        values: &[Value],
    ) -> Result<(), StorageError> {
        self.apply_preferences(snapshot, generation, values, &[])
    }

    /// Apply a reply and its additional repair demands in the same transaction.
    pub fn apply_preferences(
        &self,
        snapshot: &Snapshot,
        generation: &str,
        values: &[Value],
        invalidated: &[u8],
    ) -> Result<(), StorageError> {
        if generation.is_empty()
            || generation.len() > 128
            || values.len() > 12
            || invalidated.len() > 12
        {
            return Err(StorageError::InvalidInput("invalid preferences".into()));
        }
        let slots: Vec<_> = values
            .iter()
            .map(|v| v.slot)
            .chain(invalidated.iter().copied())
            .collect();
        self.write_preferences(snapshot, &slots, Some(generation), values, false)
            .map(drop)
    }

    fn write_preferences(
        &self,
        snapshot: &Snapshot,
        slots: &[u8],
        generation: Option<&str>,
        values: &[Value],
        require_unchanged: bool,
    ) -> Result<Snapshot, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (p, s) = (&snapshot.principal, &snapshot.scope);
        let now = load(&tx, p, s)?;
        if !snapshot.matches(&now) || slots.len() > 12 {
            return Err(StorageError::CacheScopeChanged);
        }
        let next = now
            .revision()
            .checked_add(1)
            .ok_or(StorageError::CacheScopeChanged)?;
        for (index, &slot) in slots.iter().enumerate() {
            let old = now.entry(slot).ok_or(StorageError::CacheScopeChanged)?;
            let value = values.get(index);
            let floor = value.and_then(|v| v.gallery_revision);
            if slots[..index].contains(&slot)
                || value.is_some_and(|v| {
                    v.payload.len() > 131072 || (slot == 11) != floor.is_some() || floor == Some(0)
                })
            {
                return Err(StorageError::InvalidInput(
                    "invalid preference value".into(),
                ));
            }
            if (require_unchanged || value.is_some())
                && snapshot.entry(slot).map(|e| e.revision) != Some(old.revision)
            {
                return Err(StorageError::CacheScopeChanged);
            }
            if value.is_some()
                && (floor < old.floor
                    || (floor.is_some()
                        && floor == old.floor
                        && old
                            .payload()
                            .is_some_and(|b| Some(b) != value.map(|v| v.payload.as_slice()))))
            {
                return Err(StorageError::CacheScopeChanged);
            }
            tx.execute("INSERT INTO account_preferences_v1(principal,scope,slot,revision,generation,payload,gallery_floor)
                VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(principal,scope,slot) DO UPDATE SET
                revision=excluded.revision,generation=excluded.generation,payload=excluded.payload,gallery_floor=excluded.gallery_floor",
                (p,s,slot,next,generation.filter(|_|value.is_some()),value.map(|v|&v.payload),floor.or(old.floor).map(u64::to_be_bytes)))?;
        }
        let result = load(&tx, p, s)?;
        tx.commit()?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn final_delivery_checks_cross_handle_slot_revision_and_wipe() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("preferences.db");
        let reader = Storage::open(path.to_str().unwrap()).unwrap();
        let writer = Storage::open(path.to_str().unwrap()).unwrap();
        for slot in 1..=12 {
            let empty = reader.preference_snapshot("user:1", "a").unwrap();
            reader
                .commit_preferences(&empty, "socket", &[value(slot)])
                .unwrap();
            let captured = reader.preference_snapshot("user:1", "a").unwrap();
            reader.check_preference_slot(&captured, slot).unwrap();
            reader.try_check_preference_slot(&captured, slot).unwrap();
            let unrelated = if slot == 12 { 1 } else { slot + 1 };
            writer
                .invalidate_preferences(&captured, &[unrelated])
                .unwrap();
            reader.try_check_preference_slot(&captured, slot).unwrap();
            writer.invalidate_preferences(&captured, &[slot]).unwrap();
            assert!(captured.entry(slot).unwrap().fresh("socket"));
            assert!(matches!(
                reader.try_check_preference_slot(&captured, slot),
                Err(StorageError::CacheScopeChanged)
            ));
        }
        // Both revisions remain zero: only the incarnation can detect this wipe.
        let absent = reader.preference_snapshot("user:1", "empty").unwrap();
        reader.try_check_preference_slot(&absent, 7).unwrap();
        writer.clear_principal("user:1").unwrap();
        assert!(matches!(
            reader.try_check_preference_slot(&absent, 7),
            Err(StorageError::CacheScopeChanged)
        ));
    }

    #[test]
    fn final_delivery_rejects_another_database_and_invalid_slots() {
        let reader = Storage::open_in_memory().unwrap();
        let other = Storage::open_in_memory().unwrap();
        let snapshot = reader.preference_snapshot("user:1", "a").unwrap();
        reader.try_check_preference_slot(&snapshot, 7).unwrap();
        assert!(matches!(
            other.try_check_preference_slot(&snapshot, 7),
            Err(StorageError::CacheScopeChanged)
        ));
        for slot in [0, 13, u8::MAX] {
            assert!(matches!(
                reader.try_check_preference_slot(&snapshot, slot),
                Err(StorageError::CacheScopeChanged)
            ));
        }
    }

    #[test]
    fn final_delivery_rejects_a_busy_handle_without_waiting() {
        let db = Storage::open_in_memory().unwrap();
        let snapshot = db.preference_snapshot("user:1", "a").unwrap();
        std::thread::scope(|threads| {
            let held = db.lock().unwrap();
            let (send, receive) = std::sync::mpsc::channel();
            let db = &db;
            let snapshot = &snapshot;
            let worker = threads.spawn(move || {
                send.send(db.try_check_preference_slot(snapshot, 7))
                    .unwrap();
            });
            let result = receive.recv_timeout(std::time::Duration::from_secs(1));
            // Release and join even if a blocking regression missed the deadline.
            drop(held);
            worker.join().unwrap();
            assert!(
                matches!(result, Ok(Err(StorageError::CacheScopeChanged))),
                "delivery waited for the writer mutex"
            );
        });
        db.try_check_preference_slot(&snapshot, 7).unwrap();
    }

    fn value(slot: u8) -> Value {
        Value {
            slot,
            payload: vec![1],
            gallery_revision: (slot == 11).then_some(u64::MAX),
        }
    }
    #[test]
    fn scoped_change_and_all_withdrawal_fence_ambiguous_replies() {
        let db = Storage::open_in_memory().unwrap();
        let read = || db.preference_snapshot("user:1", "a").unwrap();
        db.commit_preferences(
            &read(),
            "socket",
            &[value(7), value(8), value(9), value(10)],
        )
        .unwrap();
        let attempt = db.begin_preference_change(&read(), &[7]).unwrap();
        assert!(attempt.entry(7).unwrap().payload().is_none());
        assert!(attempt.entry(8).unwrap().fresh("socket"));
        let all = db.invalidate_preferences(&attempt, &[7, 8, 9]).unwrap();
        assert!(db
            .commit_preferences(&attempt, "socket", &[value(7)])
            .is_err());
        assert!((7..=9).all(|s| all.entry(s).unwrap().payload().is_none()));
        assert!(all.entry(10).unwrap().fresh("socket"));
        assert!(!all.entry(10).unwrap().fresh("replacement"));
        let mut absent = value(8);
        absent.payload.clear();
        db.commit_preferences(&all, "replacement", &[absent])
            .unwrap();
        let repaired = read();
        assert_eq!(repaired.entry(8).unwrap().payload(), Some(&[][..]));
        assert!(repaired.entry(8).unwrap().fresh("replacement"));
    }

    #[test]
    fn reply_and_sibling_invalidation_roll_back_together() {
        let db = Storage::open_in_memory().unwrap();
        let read = || db.preference_snapshot("user:1", "a").unwrap();
        let initial = read();
        db.commit_preferences(&initial, "old", &[value(1), value(7)])
            .unwrap();
        let before = read();
        assert!(db
            .apply_preferences(&before, "new", &[value(1)], &[7, 7])
            .is_err());
        db.check_preferences(&before).unwrap();
        db.apply_preferences(&before, "new", &[value(1)], &[7])
            .unwrap();
        let after = read();
        assert!(after.entry(1).unwrap().fresh("new"));
        assert!(after.entry(7).unwrap().payload().is_none());
        assert!(db.begin_preference_change(&before, &[1]).is_err());
        assert!(db.check_preference_slot(&before, 1).is_err());
        assert!(db.check_preference_slot(&before, 7).is_err());
        db.check_preference_slot(&before, 10).unwrap();
        db.clear_principal("user:1").unwrap();
        assert!(db.check_preference_slot(&before, 10).is_err());
        assert_eq!(after.revision(), before.revision() + 1);
    }

    #[test]
    fn scoped_reopen_invalidation_and_wipe() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let path = path.to_str().unwrap();
        let db = Storage::open(path).unwrap();
        let initial = db.preference_snapshot("user:1", "a").unwrap();
        db.commit_preferences(&initial, "socket", &[value(2), value(11)])
            .unwrap();
        let other = Storage::open(path).unwrap();
        let saved = other.preference_snapshot("user:1", "a").unwrap();
        assert!(saved.entry(2).unwrap().fresh("socket"));
        assert_eq!(other.preference_revision("user:1", "b").unwrap(), 0);
        assert_eq!(other.preference_revision("user:2", "a").unwrap(), 0);
        db.invalidate_preferences(&initial, &[11]).unwrap();
        assert!(other
            .commit_preferences(&saved, "socket", &[value(2), value(11)])
            .is_err());
        let repair = other.preference_snapshot("user:1", "a").unwrap();
        assert!(repair.entry(11).unwrap().payload().is_none());
        let mut older = value(11);
        older.gallery_revision = Some(1);
        assert!(db.commit_preferences(&repair, "socket", &[older]).is_err());
        other
            .commit_preferences(&saved, "socket", &[value(2)])
            .unwrap();
        db.clear_principal("user:1").unwrap();
        assert!(other
            .commit_preferences(&initial, "socket", &[value(1)])
            .is_err());
        assert_eq!(other.preference_revision("user:1", "a").unwrap(), 0);
    }
}
