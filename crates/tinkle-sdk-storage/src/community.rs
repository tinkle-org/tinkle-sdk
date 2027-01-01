use super::*;

pub mod boosts;
pub mod history_deletion;

pub(super) const SCHEMA: &str = concat!(
    "CREATE TABLE IF NOT EXISTS community_intent_v1(
 principal TEXT NOT NULL, source TEXT NOT NULL, slot TEXT NOT NULL, uuid TEXT NOT NULL,
 body BLOB NOT NULL CHECK(length(body) BETWEEN 1 AND 262144), PRIMARY KEY(principal,source,slot));
 CREATE TABLE IF NOT EXISTS saved_daily_ids_v1(
 principal TEXT NOT NULL, source TEXT NOT NULL, daily INTEGER NOT NULL CHECK(daily>0),
 post INTEGER NOT NULL CHECK(post>0), PRIMARY KEY(principal,source,daily));",
    include_str!("community/history_deletion.sql"),
    include_str!("community/boosts.sql")
);

impl Storage {
    /// The mapping survives deletion. It supplies neither Post coverage nor a file grant.
    pub fn finish_saved_daily(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        receipt: (i64, i64),
        intent: (&str, &[u8]),
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let (daily, post) = receipt;
        let (uuid, body) = intent;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        if tx.execute("INSERT INTO saved_daily_ids_v1 VALUES(?,?,?,?) ON CONFLICT DO UPDATE SET post=excluded.post WHERE post=excluded.post",
            (principal,source,daily,post))?!=1 ||
            tx.execute("DELETE FROM community_intent_v1 WHERE principal=? AND source=? AND slot=? AND uuid=? AND body=?",
                (principal,source,format!("save/{daily}"),uuid,body))?!=1{return Err(StorageError::IntentConflict)}
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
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
        self.retain_community_fenced(principal, source, incarnation, slot, uuid, body, || true)
    }

    /// A queued worker must not create a new pending command after admission
    /// is lost. A pre-existing intent is returned unchanged for comparison.
    #[allow(clippy::too_many_arguments)]
    pub fn retain_community_fenced(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        slot: &str,
        uuid: &str,
        body: &[u8],
        current: impl FnOnce() -> bool,
    ) -> Result<(String, Vec<u8>), StorageError> {
        check_principal(principal)?;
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
        let created = tx.execute("INSERT INTO community_intent_v1 VALUES(?,?,?,?,?) ON CONFLICT(principal,source,slot) DO NOTHING", (principal,source,slot,uuid,body))?;
        let row = tx.query_row(
            "SELECT uuid,body FROM community_intent_v1 WHERE principal=? AND source=? AND slot=?",
            (principal, source, slot),
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if created != 0 && !current() {
            return Err(StorageError::CacheScopeChanged);
        }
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
        self.finish_community_fenced(principal, source, incarnation, slot, uuid, body, || true)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn finish_community_fenced(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        slot: &str,
        uuid: &str,
        body: &[u8],
        current: impl FnOnce() -> bool,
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
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn saved_daily_receipt_cannot_replace_an_original_or_lose_the_pending_intent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("receipts");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let retain = |db: &Storage, key: &str| {
            db.retain_community("user:42", "origin", 0, "save/7", key, b"body")
                .unwrap()
                .0
        };
        let finish = |db: &Storage, key: &str, post, live| {
            db.finish_saved_daily("user:42", "origin", 0, (7, post), (key, b"body"), || live)
        };
        let db = open();
        assert_eq!(retain(&db, "first"), "first");
        assert!(finish(&db, "first", 9, false).is_err());
        finish(&db, "first", 7, true).unwrap();
        drop(db);
        let db = open();
        assert_eq!(retain(&db, "second"), "second");
        assert!(finish(&db, "second", 8, true).is_err());
        assert_eq!(retain(&db, "third"), "second");
        finish(&db, "second", 7, true).unwrap();
    }

    #[test]
    fn community_retired_admission_cannot_reserve_or_replace_a_slot() {
        let dir = tempfile::tempdir().unwrap();
        let db = Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
        let retain = |key, current| {
            db.retain_community_fenced("user:42", "source", 0, "like/17", key, b"request", || {
                current
            })
        };
        assert!(matches!(
            retain("retired", false),
            Err(StorageError::CacheScopeChanged)
        ));
        assert_eq!(retain("original", true).unwrap().0, "original");
        assert_eq!(retain("replacement", false).unwrap().0, "original");
    }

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
