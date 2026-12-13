//! One complete Help snapshot per verified principal and provisioned trust domain.
use crate::{check_principal, Storage, StorageError};
use rusqlite::{params, OptionalExtension, TransactionBehavior};

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS cloud_config_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, revision INTEGER NOT NULL,
    service BLOB NOT NULL, app_response BLOB NOT NULL, PRIMARY KEY(principal,deployment));";

// Deliberately no Debug: the bodies can contain opaque setting values.
pub struct ConfigRow {
    pub revision: i64,
    pub service: Vec<u8>,
    /// Always the full response, including its hash. Never persist a not-modified reply.
    pub app_response: Vec<u8>,
}

pub struct ConfigSlot {
    principal: String,
    deployment: String,
    incarnation: u64,
    pub row: Option<ConfigRow>,
}

impl Storage {
    pub fn config_slot(
        &self,
        principal: &str,
        deployment: &str,
    ) -> Result<ConfigSlot, StorageError> {
        check_principal(principal)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let incarnation = Self::cache_incarnation(&tx, principal)?;
        let row = tx.query_row(
            "SELECT revision,service,app_response FROM cloud_config_v1 WHERE principal=?1 AND deployment=?2",
            (principal, deployment),
            |r| Ok(ConfigRow { revision: r.get(0)?, service: r.get(1)?, app_response: r.get(2)? }),
        ).optional()?;
        tx.commit()?;
        Ok(ConfigSlot {
            principal: principal.into(),
            deployment: deployment.into(),
            incarnation,
            row,
        })
    }

    pub fn commit_config(&self, slot: ConfigSlot, row: ConfigRow) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = tx
            .query_row(
                "SELECT revision FROM cloud_config_v1 WHERE principal=?1 AND deployment=?2",
                (&slot.principal, &slot.deployment),
                |r| r.get::<_, i64>(0),
            )
            .optional()?;
        if Self::cache_incarnation(&tx, &slot.principal)? != slot.incarnation
            || current != slot.row.map(|r| r.revision)
        {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute(
            "INSERT OR REPLACE INTO cloud_config_v1(principal,deployment,revision,service,app_response) VALUES(?1,?2,?3,?4,?5)",
            params![slot.principal, slot.deployment, row.revision, row.service, row.app_response],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn forget_config(&self, principal: &str, deployment: &str) -> Result<(), StorageError> {
        self.lock()?.execute(
            "DELETE FROM cloud_config_v1 WHERE principal=?1 AND deployment=?2",
            (principal, deployment),
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn different_deployments_do_not_share_validators_and_logout_retires_inflight_writes() {
        let db = Storage::open_in_memory().unwrap();
        let slot = |deployment| db.config_slot("user:1", deployment).unwrap();
        let row = || ConfigRow {
            revision: 1,
            app_response: vec![1],
            service: vec![2],
        };
        let before = slot("a");
        db.commit_config(slot("a"), row()).unwrap();
        assert!(matches!(
            db.commit_config(before, row()),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(slot("b").row.is_none());
        let before_logout = slot("b");
        db.clear_principal("user:1").unwrap();
        assert!(slot("a").row.is_none());
        assert!(matches!(
            db.commit_config(before_logout, row()),
            Err(StorageError::CacheScopeChanged)
        ));
    }
}
