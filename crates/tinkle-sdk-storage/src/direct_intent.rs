//! One durable local call selection per account and deployment. Never store endpoint material.
use crate::{check_principal, Storage, StorageError};
use rusqlite::OptionalExtension;

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS direct_intent_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, revision INTEGER NOT NULL,
    dial BLOB, selected INTEGER, PRIMARY KEY(principal,deployment),
    CHECK(dial IS NULL OR (length(dial) BETWEEN 1 AND 128 AND selected IS NULL)),
    CHECK(selected IS NULL OR selected>0));
    CREATE TABLE IF NOT EXISTS direct_terminal_v1(
      principal TEXT NOT NULL, deployment TEXT NOT NULL, call INTEGER NOT NULL CHECK(call>0),
      action INTEGER NOT NULL CHECK(action BETWEEN 1 AND 3),
      original BLOB NOT NULL CHECK(length(original) BETWEEN 1 AND 1024),
      PRIMARY KEY(principal,deployment,call,action));
    CREATE TRIGGER IF NOT EXISTS direct_terminal_clear AFTER DELETE ON direct_intent_v1
    BEGIN DELETE FROM direct_terminal_v1 WHERE principal=OLD.principal AND deployment=OLD.deployment; END;";

#[derive(Default)]
pub struct Intent {
    pub revision: i64,
    pub dial: Option<Vec<u8>>,
    pub selected: Option<i64>,
}

impl Storage {
    /// Reserve before dispatch, even for a decline without a local selection.
    pub fn reserve_direct_terminal(
        &self,
        principal: &str,
        deployment: &str,
        revision: i64,
        call: i64,
        action: u8,
        original: Vec<u8>,
    ) -> Result<(), StorageError> {
        check_principal(principal)?;
        let changed = self.lock()?.execute(
            "INSERT INTO direct_terminal_v1
            SELECT ?1,?2,?3,?4,?5 WHERE
            COALESCE((SELECT revision FROM direct_intent_v1 WHERE principal=?1 AND deployment=?2),0)=?6
            AND (SELECT count(*) FROM direct_terminal_v1 WHERE principal=?1 AND deployment=?2)<256
            ON CONFLICT DO NOTHING",
            (principal, deployment, call, action, original, revision),
        )?;
        if changed != 1 {
            return Err(StorageError::IntentConflict);
        }
        Ok(())
    }

    pub fn direct_terminals(
        &self,
        principal: &str,
        deployment: &str,
        call: i64,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        check_principal(principal)?;
        let db = self.lock()?;
        let mut stmt = db.prepare(
            "SELECT original FROM direct_terminal_v1 WHERE principal=?1 AND deployment=?2 AND call=?3",
        )?;
        let rows = stmt.query_map((principal, deployment, call), |r| r.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Confirmed state clears all attempts; definitive denial clears only its own.
    pub fn settle_direct_terminal(
        &self,
        principal: &str,
        deployment: &str,
        call: i64,
        action: Option<u8>,
        release: Option<i64>,
    ) -> Result<(), StorageError> {
        check_principal(principal)?;
        let mut db = self.lock()?;
        let tx = db.transaction()?;
        if let Some(revision) = release {
            let next = revision
                .checked_add(1)
                .ok_or(StorageError::IntentConflict)?;
            if tx.execute(
                "UPDATE direct_intent_v1 SET selected=NULL,revision=?5
                 WHERE principal=?1 AND deployment=?2 AND selected=?3 AND revision=?4",
                (principal, deployment, call, revision, next),
            )? != 1
            {
                return Err(StorageError::IntentConflict);
            }
        }
        tx.execute(
            "DELETE FROM direct_terminal_v1 WHERE principal=?1 AND deployment=?2 AND call=?3
             AND (?4 IS NULL OR action=?4)",
            (principal, deployment, call, action),
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn direct_intent(&self, principal: &str, deployment: &str) -> Result<Intent, StorageError> {
        check_principal(principal)?;
        Ok(self.lock()?.query_row("SELECT revision,dial,selected FROM direct_intent_v1 WHERE principal=?1 AND deployment=?2", (principal,deployment), |r| Ok(Intent { revision:r.get(0)?, dial:r.get(1)?, selected:r.get(2)? })).optional()?.unwrap_or_default())
    }

    /// Empty rows are tombstones: clearing a selection must not reopen legacy import or an old CAS.
    pub fn replace_direct_intent(
        &self,
        principal: &str,
        deployment: &str,
        expected: i64,
        dial: Option<Vec<u8>>,
        selected: Option<i64>,
    ) -> Result<(), StorageError> {
        check_principal(principal)?;
        let conn = self.lock()?;
        let changed = if expected == 0 {
            conn.execute("INSERT INTO direct_intent_v1 VALUES(?1,?2,1,?3,?4) ON CONFLICT(principal,deployment) DO NOTHING", (principal,deployment,dial,selected))?
        } else {
            let next = expected
                .checked_add(1)
                .ok_or(StorageError::IntentConflict)?;
            conn.execute("UPDATE direct_intent_v1 SET revision=?3,dial=?4,selected=?5 WHERE principal=?1 AND deployment=?2 AND revision=?6",(principal,deployment,next,dial,selected,expected))?
        };
        if changed == 1 {
            Ok(())
        } else {
            Err(StorageError::IntentConflict)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn direct_terminal_upgrade_preserves_dial_and_refuses_a_lost_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.sqlite");
        let open = || Storage::open(path.to_str().unwrap());
        let db = open().unwrap();
        db.replace_direct_intent("user:1", "a", 0, Some(vec![7]), None)
            .unwrap();
        db.lock()
            .unwrap()
            .execute_batch(
                "DROP TRIGGER direct_terminal_clear; DROP TABLE direct_terminal_v1;
                 UPDATE meta SET value='16' WHERE key='schema_version';",
            )
            .unwrap();
        drop(db);
        let db = open().unwrap();
        assert_eq!(db.direct_intent("user:1", "a").unwrap().dial, Some(vec![7]));
        db.reserve_direct_terminal("user:1", "a", 1, 2, 2, vec![1])
            .unwrap();
        db.lock()
            .unwrap()
            .execute_batch("DROP TABLE direct_terminal_v1")
            .unwrap();
        drop(db);
        assert!(open().is_err());
    }
    #[test]
    fn direct_terminal_capacity_and_atomic_release_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("calls.sqlite");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        db.replace_direct_intent("user:1", "a", 0, None, Some(1))
            .unwrap();
        for id in 1..=256 {
            db.reserve_direct_terminal("user:1", "a", 1, id, 2, vec![1])
                .unwrap();
        }
        drop(db);
        let db = open();
        assert!(db
            .reserve_direct_terminal("user:1", "a", 1, 257, 2, vec![1])
            .is_err());
        assert!(db.direct_terminals("user:1", "b", 1).unwrap().is_empty());
        assert!(db
            .settle_direct_terminal("user:1", "a", 1, None, Some(2))
            .is_err());
        assert_eq!(db.direct_terminals("user:1", "a", 1).unwrap(), [vec![1]]);
        db.settle_direct_terminal("user:1", "a", 1, None, Some(1))
            .unwrap();
        db.reserve_direct_terminal("user:1", "a", 2, 257, 2, vec![1])
            .unwrap();
        db.clear_principal("user:1").unwrap();
        assert!(db.direct_terminals("user:1", "a", 257).unwrap().is_empty());
    }
    #[test]
    fn direct_intent_reopens_without_demoting_selection_or_reimporting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("calls.sqlite");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        db.replace_direct_intent("user:1", "a", 0, Some(vec![1]), None)
            .unwrap();
        drop(db);
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        db.replace_direct_intent("user:1", "a", 1, None, Some(91))
            .unwrap();
        assert!(db
            .replace_direct_intent("user:1", "a", 1, None, None)
            .is_err());
        assert_eq!(db.direct_intent("user:1", "a").unwrap().selected, Some(91));
        assert_eq!(db.direct_intent("user:1", "b").unwrap().revision, 0);
        assert_eq!(db.direct_intent("user:2", "a").unwrap().revision, 0);
        db.replace_direct_intent("user:1", "a", 2, None, None)
            .unwrap();
        assert!(db
            .replace_direct_intent("user:1", "a", 0, None, Some(91))
            .is_err());
        db.clear_principal("user:1").unwrap();
        assert_eq!(db.direct_intent("user:1", "a").unwrap().revision, 0);
    }
}
