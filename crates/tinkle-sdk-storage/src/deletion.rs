//! A reservation blocks another mutation; it never establishes a server outcome.
use super::{check_account_principal, Storage, StorageError};
use rusqlite::params;

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS account_deletion_v1(
    principal TEXT NOT NULL, scope BLOB NOT NULL CHECK(length(scope)=32),
    PRIMARY KEY(principal,scope));";

impl Storage {
    /// Commit before dispatch. Only the inserting caller owns the returned wipe fence.
    pub fn reserve_account_deletion(
        &self,
        principal: &str,
        scope: &[u8; 32],
    ) -> Result<Option<u64>, StorageError> {
        check_account_principal(principal)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if tx.execute(
            "INSERT INTO account_deletion_v1(principal,scope) VALUES(?1,?2)
                       ON CONFLICT(principal,scope) DO NOTHING",
            params![principal, &scope[..]],
        )? == 0
        {
            return Ok(None);
        }
        let incarnation = Self::cache_incarnation(&tx, principal)?;
        tx.commit()?;
        Ok(Some(incarnation))
    }

    /// A late definite negative cannot release a reservation made after a wipe.
    pub fn release_account_deletion(
        &self,
        principal: &str,
        scope: &[u8; 32],
        incarnation: u64,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        let incarnation =
            i64::try_from(incarnation).map_err(|_| StorageError::CacheScopeChanged)?;
        if self.lock()?.execute(
            "DELETE FROM account_deletion_v1 WHERE principal=?1 AND scope=?2
            AND COALESCE((SELECT incarnation FROM cache_incarnations WHERE principal=?1),0)=?3",
            params![principal, &scope[..], incarnation],
        )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// Check independently of whether a caller tried to delete again after reopening.
    pub fn account_deletion_pending(
        &self,
        principal: &str,
        scope: &[u8; 32],
    ) -> Result<bool, StorageError> {
        check_account_principal(principal)?;
        let conn = self.lock()?;
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM account_deletion_v1 WHERE principal=?1 AND scope=?2)",
            params![principal, &scope[..]],
            |row| row.get(0),
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deletion_reservations_require_canonical_user_keys() {
        let db = Storage::open_in_memory().unwrap();
        let key = [1; 32];
        for principal in [
            "room:1",
            "user:01",
            "user:+1",
            "user:0",
            "user:9223372036854775808",
        ] {
            assert!(matches!(
                db.reserve_account_deletion(principal, &key),
                Err(StorageError::InvalidInput(_))
            ));
            assert!(matches!(
                db.account_deletion_pending(principal, &key),
                Err(StorageError::InvalidInput(_))
            ));
            assert!(matches!(
                db.release_account_deletion(principal, &key, 0),
                Err(StorageError::InvalidInput(_))
            ));
        }
        assert_eq!(
            db.reserve_account_deletion("user:9223372036854775807", &key)
                .unwrap(),
            Some(0)
        );
    }

    #[test]
    fn only_the_reserving_incarnation_can_release() {
        let db = Storage::open_in_memory().unwrap();
        let key = [1; 32];
        let reserve = || db.reserve_account_deletion("user:1", &key).unwrap();
        let old = reserve().unwrap();
        assert_eq!(reserve(), None);
        assert!(!db.account_deletion_pending("user:2", &key).unwrap());
        db.clear_principal("user:1").unwrap();
        let new = reserve().unwrap();
        assert!(db
            .release_account_deletion("user:1", &key, u64::MAX)
            .is_err());
        assert!(db.release_account_deletion("user:1", &key, old).is_err());
        db.release_account_deletion("user:1", &key, new).unwrap();
        assert!(!db.account_deletion_pending("user:1", &key).unwrap());
    }
}
