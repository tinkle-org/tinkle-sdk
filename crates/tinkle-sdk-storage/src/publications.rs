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

    /// Compare the exact captured draft and cache lifetime under the same
    /// writer lock as the replacement. A reused revision is not the original.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn replace_publication_slot(
        &self,
        principal: &str,
        source: &str,
        kind: i32,
        previous: Option<&(i64, Vec<u8>)>,
        body: &[u8],
        incarnation: u64,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        check_principal(principal)?;
        let mut conn = self.lock()?;
        if conn.path().unwrap_or_default().is_empty() || body.len() > 1024 * 1024 {
            return Err(StorageError::InvalidInput(
                "invalid publication storage".into(),
            ));
        }
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        let count = match previous {
            None => tx.execute(
                "INSERT INTO publication_slots_v1 VALUES(?,?,?,1,?) ON CONFLICT DO NOTHING",
                params![principal, source, kind, body],
            )?,
            Some((revision, original)) if (1..i64::MAX).contains(revision) => tx.execute(
                "UPDATE publication_slots_v1 SET revision=revision+1,body=?
                 WHERE principal=? AND source=? AND kind=? AND revision=? AND body=?",
                params![body, principal, source, kind, revision, original],
            )?,
            _ => return Err(StorageError::IntentConflict),
        };
        if count != 1 {
            return Err(StorageError::IntentConflict);
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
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
fn publication_replacement_checks_original_bytes_and_wipe_even_at_same_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let first = open();
    let other = open();
    let owner = "user:42";
    let inc = first.principal_cache_incarnation(owner).unwrap();
    let replace = |previous, bytes: &[u8]| {
        first.replace_publication_slot(owner, "a", 1, previous, bytes, inc, || true)
    };
    replace(None, b"draft").unwrap();
    let captured = first.publication_slot(owner, "a", 1).unwrap().unwrap();
    assert!(matches!(
        first.replace_publication_slot(owner, "a", 1, Some(&captured), b"retired", inc, || false),
        Err(StorageError::CacheScopeChanged)
    ));
    assert!(matches!(
        replace(None, b"another"),
        Err(StorageError::IntentConflict)
    ));
    let different = (captured.0, b"another".to_vec());
    assert!(matches!(
        replace(Some(&different), b"receipt"),
        Err(StorageError::IntentConflict)
    ));
    assert_eq!(
        other.publication_slot(owner, "a", 1).unwrap().as_ref(),
        Some(&captured)
    );
    replace(Some(&captured), b"pending").unwrap();
    assert!(matches!(
        replace(Some(&captured), b"late"),
        Err(StorageError::IntentConflict)
    ));
    other.clear_principal(owner).unwrap();
    assert!(matches!(
        replace(None, b"recreated"),
        Err(StorageError::CacheScopeChanged)
    ));
    assert!(first.publication_slot(owner, "a", 1).unwrap().is_none());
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
