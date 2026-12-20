use super::*;

pub mod history_deletion;

pub(super) const SCHEMA: &str = concat!(
    "CREATE TABLE IF NOT EXISTS community_intent_v1(
 principal TEXT NOT NULL, source TEXT NOT NULL, slot TEXT NOT NULL, uuid TEXT NOT NULL,
 body BLOB NOT NULL CHECK(length(body) BETWEEN 1 AND 262144), PRIMARY KEY(principal,source,slot));",
    include_str!("community/history_deletion.sql")
);

impl Storage {
    /// Install only into an empty slot. A concurrent or recovered intent wins unchanged.
    pub fn retain_community(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        slot: &str,
        uuid: &str,
        body: &[u8],
    ) -> Result<(String, Vec<u8>), StorageError> {
        let mut conn = self.lock()?;
        if conn.path().unwrap_or_default().is_empty() {
            return Err(StorageError::Unavailable(
                "durable community storage required".into(),
            ));
        }
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute("INSERT INTO community_intent_v1 VALUES(?,?,?,?,?) ON CONFLICT(principal,source,slot) DO NOTHING", (principal,source,slot,uuid,body))?;
        let row = tx.query_row(
            "SELECT uuid,body FROM community_intent_v1 WHERE principal=? AND source=? AND slot=?",
            (principal, source, slot),
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        tx.commit()?;
        Ok(row)
    }

    pub fn finish_community(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        slot: &str,
        uuid: &str,
        body: &[u8],
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        let changed = tx.execute(
            "DELETE FROM community_intent_v1 WHERE principal=? AND source=? AND slot=? AND uuid=? AND body=?",
            (principal, source, slot, uuid, body),
        )?;
        if changed != 1 {
            return Err(StorageError::IntentConflict);
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn community_late_completion_cannot_remove_replacement_or_cross_a_wipe() {
        let dir = tempfile::tempdir().unwrap();
        let db = Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
        let retain =
            |inc, key, bytes| db.retain_community("user:1", "source", inc, "group", key, bytes);
        let finish =
            |inc, key, bytes| db.finish_community("user:1", "source", inc, "group", key, bytes);
        retain(0, "a", b"first").unwrap();
        finish(0, "a", b"first").unwrap();
        retain(0, "b", b"second").unwrap();
        assert!(finish(0, "a", b"first").is_err());
        assert!(finish(0, "b", b"first").is_err());
        assert_eq!(retain(0, "a", b"third").unwrap().1, b"second");
        db.clear_principal("user:1").unwrap();
        assert!(retain(0, "c", b"late").is_err());
        retain(1, "b", b"second").unwrap();
        assert!(finish(0, "b", b"second").is_err());
        finish(1, "b", b"second").unwrap();
    }
}
