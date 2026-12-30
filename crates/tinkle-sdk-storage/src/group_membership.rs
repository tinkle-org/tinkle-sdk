//! A selection is only a lookup hint. No endpoint handles or media grants in the journal.
use crate::{check_principal, Storage, StorageError};
use rusqlite::{OptionalExtension, TransactionBehavior};

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS group_membership_v1(
 principal TEXT NOT NULL, device TEXT NOT NULL, revision INTEGER NOT NULL,
 selected INTEGER CHECK(selected>0), receipt TEXT, digest BLOB,
 repair BLOB CHECK(repair IS NULL OR (length(repair)=40 AND selected IS NOT NULL)),
 PRIMARY KEY(principal,device));
 CREATE TABLE IF NOT EXISTS group_join_v1(principal TEXT NOT NULL, device TEXT NOT NULL,
 call INTEGER NOT NULL CHECK(call>0), previous INTEGER NOT NULL CHECK(previous>=0),
 key TEXT NOT NULL CHECK(length(key)=36), PRIMARY KEY(principal,device,call), UNIQUE(principal,device,key));
 CREATE TABLE IF NOT EXISTS group_management_v1(principal TEXT NOT NULL, device TEXT NOT NULL,
 channel INTEGER NOT NULL, room INTEGER NOT NULL CHECK(room>0), revision INTEGER NOT NULL CHECK(revision>0),
 pending BLOB CHECK(length(pending) BETWEEN 1 AND 1024), PRIMARY KEY(principal,device,channel,room));";

/// Ordered by call on import. The same key is bound to the exact predecessor across retries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinIntent {
    pub call: i64,
    pub previous: i64,
    pub key: String,
}

/// A pending compare-and-replace that has not been handed to a peer. The
/// binding is a digest, never the device's private session or relay grants.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Repair {
    pub generation: u64,
    pub binding: [u8; 32],
}

#[derive(Default)]
pub struct State {
    pub revision: i64,
    pub selected: Option<i64>,
    pub pending: Option<JoinIntent>,
    pub repair: Option<Repair>,
}

/// All journal operations compare the captured incarnation *inside* their SQLite transaction.
pub struct Journal<'a> {
    db: &'a Storage,
    principal: &'a str,
    device: &'a str,
    incarnation: u64,
}
impl Storage {
    pub fn group_journal<'a>(
        &'a self,
        principal: &'a str,
        device: &'a str,
        incarnation: u64,
    ) -> Journal<'a> {
        Journal {
            db: self,
            principal,
            device,
            incarnation,
        }
    }
}

impl Journal<'_> {
    /// A cleared room retains its revision: a delayed second tap cannot create another job.
    pub fn management(
        &self,
        channel: bool,
        room: i64,
    ) -> Result<(i64, Option<Vec<u8>>), StorageError> {
        self.transaction(TransactionBehavior::Deferred, |tx| {
            Ok(tx.query_row("SELECT revision,pending FROM group_management_v1 WHERE principal=? AND device=? AND channel=? AND room=?",
                (self.principal,self.device,channel,room), |r| Ok((r.get(0)?, r.get(1)?))).optional()?.unwrap_or_default())
        })
    }

    /// Insert or advance only the version observed in this same cache incarnation.
    pub fn replace_management(
        &self,
        channel: bool,
        room: i64,
        expected: i64,
        pending: Option<Vec<u8>>,
    ) -> Result<i64, StorageError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            let next = expected.checked_add(1).ok_or(StorageError::IntentConflict)?;
            let changed = if expected == 0 {
                tx.execute("INSERT INTO group_management_v1 VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                    (self.principal,self.device,channel,room,next,pending))?
            } else {
                tx.execute("UPDATE group_management_v1 SET revision=?,pending=? WHERE principal=? AND device=? AND channel=? AND room=? AND revision=?",
                    (next,pending,self.principal,self.device,channel,room,expected))?
            };
            if changed != 1 {return Err(StorageError::IntentConflict)}
            Ok(next)
        })
    }

    fn transaction<T>(
        &self,
        behavior: TransactionBehavior,
        body: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        check_principal(self.principal)?;
        let mut conn = self.db.lock()?;
        // An import receipt permits deletion of the host's original protected selectors.
        if conn.path().unwrap_or_default().is_empty() {
            return Err(StorageError::Unavailable(
                "durable group journal required".into(),
            ));
        }
        let tx = conn.transaction_with_behavior(behavior)?;
        if Storage::cache_incarnation(&tx, self.principal)? != self.incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        let value = body(&tx)?;
        tx.commit()?;
        Ok(value)
    }
    fn state(&self, tx: &rusqlite::Transaction<'_>, call: i64) -> Result<State, StorageError> {
        let query = if Storage::has_column(tx, "group_membership_v1", "repair")? {
            "SELECT revision,selected,repair FROM group_membership_v1 WHERE principal=? AND device=?"
        } else {
            "SELECT revision,selected,NULL FROM group_membership_v1 WHERE principal=? AND device=?"
        };
        let (revision, selected, marker): (i64, Option<i64>, Option<Vec<u8>>) = tx
            .query_row(query, (self.principal, self.device), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .optional()?
            .unwrap_or_default();
        let repair = if let Some(bytes) = marker {
            let (generation, binding) = bytes
                .split_first_chunk::<8>()
                .ok_or(StorageError::IntentConflict)?;
            let generation = u64::from_be_bytes(*generation);
            if generation == 0 || generation == u64::MAX || selected.is_none() {
                return Err(StorageError::IntentConflict);
            }
            Some(Repair {
                generation,
                binding: binding
                    .try_into()
                    .map_err(|_| StorageError::IntentConflict)?,
            })
        } else {
            None
        };
        let pending = tx
            .query_row(
                "SELECT previous,key FROM group_join_v1 WHERE principal=? AND device=? AND call=?",
                (self.principal, self.device, call),
                |r| {
                    Ok(JoinIntent {
                        call,
                        previous: r.get(0)?,
                        key: r.get(1)?,
                    })
                },
            )
            .optional()?;
        Ok(State {
            revision,
            selected,
            pending,
            repair,
        })
    }
    pub fn read(&self, call: i64) -> Result<State, StorageError> {
        self.transaction(TransactionBehavior::Deferred, |tx| self.state(tx, call))
    }
    fn insert(&self, tx: &rusqlite::Transaction<'_>, j: &JoinIntent) -> Result<(), StorageError> {
        tx.execute(
            "INSERT INTO group_join_v1 VALUES(?,?,?,?,?)",
            (self.principal, self.device, j.call, j.previous, &j.key),
        )?;
        Ok(())
    }
    /// Install the batch and immutable receipt together. Exact receipt retries never restore old jobs.
    pub fn import(
        &self,
        token: &str,
        digest: &[u8; 32],
        selected: Option<i64>,
        joins: &[JoinIntent],
    ) -> Result<(), StorageError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            let p=(self.principal,self.device);
            let receipt:Option<(Option<String>,Option<Vec<u8>>)>=tx.query_row("SELECT receipt,digest FROM group_membership_v1 WHERE principal=? AND device=?",p,|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((Some(old),hash))=&receipt {
                return if old==token && hash.as_deref()==Some(digest) {Ok(())} else {Err(StorageError::IntentConflict)};
            }
            if receipt.is_some() {
                // A Rust writer already advanced this slot. Compare, never merge missing rows
                // (absence may be a completed job or a cleared selection).
                let count:i64=tx.query_row("SELECT count(*) FROM group_join_v1 WHERE principal=? AND device=?",p,|r|r.get(0))?;
                if self.state(tx,0)?.selected!=selected || usize::try_from(count).ok()!=Some(joins.len()){return Err(StorageError::IntentConflict)}
                for j in joins {if self.state(tx,j.call)?.pending.as_ref()!=Some(j){return Err(StorageError::IntentConflict)}}
                tx.execute("UPDATE group_membership_v1 SET receipt=?,digest=? WHERE principal=? AND device=?",(token,digest.as_slice(),p.0,p.1))?;
            } else {
                tx.execute("INSERT INTO group_membership_v1(principal,device,revision,selected,receipt,digest) VALUES(?,?,1,?,?,?)",(p.0,p.1,selected,token,digest.as_slice()))?;
                for j in joins {self.insert(tx,j)?;}
            }
            Ok(())
        })
    }
    /// Claim one restart before dispatch. Do not consume a pending Join key or
    /// replace a previous unresolved generation, including after reconnect.
    pub fn begin_repair(
        &self,
        expected: i64,
        call: i64,
        repair: Repair,
    ) -> Result<i64, StorageError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            if !Storage::has_column(tx, "group_membership_v1", "repair")? {
                // Upgrade an existing v1 cache under the same writer as the first repair.
                tx.execute_batch("ALTER TABLE group_membership_v1 ADD COLUMN repair BLOB CHECK(repair IS NULL OR (length(repair)=40 AND selected IS NOT NULL));")?;
            }
            let state = self.state(tx, call)?;
            if state.revision != expected || state.repair.is_some()
                || state.selected.is_some_and(|id| id != call)
                || call <= 0 || repair.generation == 0 || repair.generation == u64::MAX {
                return Err(StorageError::IntentConflict);
            }
            let next = expected.checked_add(1).ok_or(StorageError::IntentConflict)?;
            let mut bytes = [0; 40];
            bytes[..8].copy_from_slice(&repair.generation.to_be_bytes());
            bytes[8..].copy_from_slice(&repair.binding);
            tx.execute("INSERT INTO group_membership_v1(principal,device,revision,selected,repair) VALUES(?,?,?,?,?)
                ON CONFLICT(principal,device) DO UPDATE SET revision=excluded.revision,selected=excluded.selected,repair=excluded.repair",
                (self.principal,self.device,next,call,bytes.as_slice()))?;
            Ok(next)
        })
    }
    /// Compare the slot version, then atomically replace the selection and just this call's job.
    /// Even clearing an empty slot leaves a revision tombstone to fence stale writers.
    pub fn replace(
        &self,
        expected: i64,
        call: i64,
        selected: Option<i64>,
        pending: Option<&JoinIntent>,
    ) -> Result<i64, StorageError> {
        self.transaction(TransactionBehavior::Immediate,|tx|{
            let state = self.state(tx,call)?;
            if state.revision!=expected || pending.is_some_and(|j|j.call!=call){return Err(StorageError::IntentConflict)}
            if state.repair.is_some() {
                if state.selected != Some(call) { return Err(StorageError::IntentConflict); }
                tx.execute("UPDATE group_membership_v1 SET repair=NULL WHERE principal=? AND device=?", (self.principal,self.device))?;
            }
            let next=expected.checked_add(1).ok_or(StorageError::IntentConflict)?;
            tx.execute("INSERT INTO group_membership_v1(principal,device,revision,selected) VALUES(?,?,?,?) ON CONFLICT(principal,device) DO UPDATE SET revision=excluded.revision,selected=excluded.selected",(self.principal,self.device,next,selected))?;
            tx.execute("DELETE FROM group_join_v1 WHERE principal=? AND device=? AND call=?",(self.principal,self.device,call))?;
            if let Some(j)=pending {self.insert(tx,j)?;}
            Ok(next)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn group_repair_upgrades_legacy_selection_and_consumes_marker_with_handoff() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("repair.sqlite");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let repair = Repair {
            generation: u64::MAX - 1,
            binding: [4; 32],
        };
        let job = JoinIntent {
            call: 17,
            previous: 8,
            key: "018bcfe5-6800-7000-8000-000000000001".into(),
        };
        {
            let db = open();
            db.lock().unwrap().execute_batch("DROP TABLE group_membership_v1;
                CREATE TABLE group_membership_v1(principal TEXT NOT NULL,device TEXT NOT NULL,
                revision INTEGER NOT NULL,selected INTEGER CHECK(selected>0),receipt TEXT,digest BLOB,
                PRIMARY KEY(principal,device));").unwrap();
            let j = db.group_journal("user:1", "device", 0);
            j.import("legacy", &[2; 32], Some(17), std::slice::from_ref(&job))
                .unwrap();
            assert!(j.read(17).unwrap().repair.is_none());
            assert_eq!(j.begin_repair(1, 17, repair).unwrap(), 2);
        }
        let db = open();
        let j = db.group_journal("user:1", "device", 0);
        let row = j.read(17).unwrap();
        assert!(row.repair == Some(repair));
        assert_eq!(row.pending, Some(job));
        assert!(j.begin_repair(2, 17, repair).is_err());
        assert!(j.replace(1, 17, None, None).is_err());
        assert!(j.replace(2, 18, Some(18), None).is_err());
        assert!(j.read(17).unwrap().repair == Some(repair));
        j.replace(2, 17, Some(17), None).unwrap();
        let row = j.read(17).unwrap();
        assert!(row.repair.is_none() && row.pending.is_none());
        assert_eq!(row.selected, Some(17));
        j.begin_repair(3, 17, repair).unwrap();
        db.clear_principal("user:1").unwrap();
        assert!(j.read(17).is_err());
    }

    #[test]
    fn transient_group_journal_cannot_acknowledge_legacy_import_or_stage_a_mutation() {
        let db = Storage::open_in_memory().unwrap();
        let slot = db.group_journal("user:1", "device", 0);
        assert!(matches!(
            slot.import("receipt", &[1; 32], Some(17), &[]),
            Err(StorageError::Unavailable(_))
        ));
        assert!(matches!(
            slot.replace_management(false, 17, 0, Some(vec![1])),
            Err(StorageError::Unavailable(_))
        ));
    }
    #[test]
    fn group_management_wipe_and_stale_revision() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("calls.sqlite");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let slot = db.group_journal("user:1", "source", 0);
        let bytes = vec![123];
        let rev = slot
            .replace_management(false, 17, 0, Some(bytes.clone()))
            .unwrap();
        let other = db.group_journal("user:2", "source", 0);
        assert_eq!(other.management(false, 17).unwrap(), (0, None));
        other
            .replace_management(false, 17, 0, Some(bytes.clone()))
            .unwrap();
        slot.replace_management(false, 17, rev, None).unwrap();
        assert!(slot
            .replace_management(false, 17, 0, Some(bytes.clone()))
            .is_err());
        db.clear_principal("user:1").unwrap();
        assert!(slot.management(false, 17).is_err());
        assert!(slot
            .replace_management(false, 17, 0, Some(bytes.clone()))
            .is_err());
        let inc = db.principal_cache_incarnation("user:1").unwrap();
        assert_eq!(
            db.group_journal("user:1", "source", inc)
                .management(false, 17)
                .unwrap(),
            (0, None)
        );
        assert_eq!(other.management(false, 17).unwrap(), (1, Some(bytes)));
    }
    #[test]
    fn group_membership_atomic_import_lost_receipt_reopen_and_scope() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.sqlite");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let join = JoinIntent {
            call: 7,
            previous: 3,
            key: "10000000-0000-7000-8000-000000000001".into(),
        };
        let batch = std::slice::from_ref(&join);
        {
            let db = open();
            let j = db.group_journal("user:1", "device1", 0);
            // Second insert fails: the slot, receipt and first row all roll back.
            assert!(j
                .import("token", &[1; 32], Some(7), &[join.clone(), join.clone()])
                .is_err());
            assert_eq!(j.read(7).unwrap().revision, 0);
            j.import("token", &[1; 32], Some(7), batch).unwrap();
            let r = j.read(7).unwrap();
            assert_eq!(r.selected, Some(7));
            assert_eq!(r.pending, Some(join.clone()));
            j.replace(r.revision, 7, None, None).unwrap();
        }
        let db = open();
        let j = db.group_journal("user:1", "device1", 0);
        j.import("token", &[1; 32], Some(7), batch).unwrap();
        assert!(j.read(7).unwrap().pending.is_none());
        assert!(j.read(7).unwrap().selected.is_none());
        assert!(j.import("token", &[2; 32], None, &[]).is_err());
        assert!(j.import("other", &[1; 32], None, &[]).is_err());
        assert!(j.replace(1, 7, Some(7), None).is_err());
        let other = db.group_journal("user:1", "device2", 0);
        let rev = other.replace(0, 8, Some(8), None).unwrap();
        assert!(other.import("token", &[1; 32], Some(7), batch).is_err());
        assert_eq!(other.read(8).unwrap().revision, rev);
        db.clear_principal("user:1").unwrap();
        assert!(j.read(7).is_err());
        assert!(other.replace(rev, 8, None, None).is_err());
    }
}
