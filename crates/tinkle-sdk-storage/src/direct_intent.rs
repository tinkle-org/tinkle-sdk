//! One durable local call selection per account and deployment. Never store endpoint material.
use crate::{check_principal, Storage, StorageError};
use rusqlite::OptionalExtension;

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS direct_intent_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, revision INTEGER NOT NULL,
    dial BLOB, selected INTEGER, PRIMARY KEY(principal,deployment),
    CHECK(dial IS NULL OR (length(dial) BETWEEN 1 AND 128 AND selected IS NULL)),
    CHECK(selected IS NULL OR selected>0));";

#[derive(Default)]
pub struct Intent {
    pub revision: i64,
    pub dial: Option<Vec<u8>>,
    pub selected: Option<i64>,
}

impl Storage {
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
