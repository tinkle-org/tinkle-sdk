//! Local-only publication slots. Not part of the outgoing job scheduler.
use super::*;

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS publication_slots_v1(
 principal TEXT NOT NULL, source TEXT NOT NULL, kind INTEGER NOT NULL CHECK(kind IN(1,2)),
 revision INTEGER NOT NULL, body BLOB NOT NULL, PRIMARY KEY(principal,source,kind));";

impl Storage {
    pub fn publication_slot(
        &self,
        principal: &str,
        source: &str,
        kind: i32,
    ) -> Result<Option<(i64, Vec<u8>)>, StorageError> {
        check_principal(principal)?;
        let conn = self.lock()?;
        if conn.path().unwrap_or_default().is_empty() {
            return Err(StorageError::Unavailable(
                "durable publication storage required".into(),
            ));
        }
        Ok(conn.query_row("SELECT revision,body FROM publication_slots_v1 WHERE principal=? AND source=? AND kind=?", params![principal,source,kind], |r| Ok((r.get(0)?,r.get(1)?))).optional()?)
    }

    pub fn write_publication_slot(
        &self,
        principal: &str,
        source: &str,
        kind: i32,
        previous: i64,
        body: &[u8],
    ) -> Result<(), StorageError> {
        check_principal(principal)?;
        let conn = self.lock()?;
        if conn.path().unwrap_or_default().is_empty() || body.len() > 1024 * 1024 {
            return Err(StorageError::InvalidInput(
                "invalid publication storage".into(),
            ));
        }
        let count = if previous == 0 {
            conn.execute(
                "INSERT INTO publication_slots_v1 VALUES(?,?,?,1,?) ON CONFLICT DO NOTHING",
                params![principal, source, kind, body],
            )?
        } else {
            conn.execute("UPDATE publication_slots_v1 SET revision=revision+1,body=? WHERE principal=? AND source=? AND kind=? AND revision=?",params![body,principal,source,kind,previous])?
        };
        if count != 1 {
            return Err(StorageError::IntentConflict);
        }
        Ok(())
    }
}

#[test]
fn publication_slots_reject_invalid_principals() {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
    assert!(matches!(
        db.write_publication_slot("user:0", "source", 1, 0, b"draft"),
        Err(StorageError::InvalidInput(_))
    ));
    assert!(matches!(
        db.publication_slot("user:0", "source", 1),
        Err(StorageError::InvalidInput(_))
    ));
}
