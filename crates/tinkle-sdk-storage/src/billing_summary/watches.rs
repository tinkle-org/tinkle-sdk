//! Durable, bounded exact-read obligations, independent of display membership.
use super::*;
use std::collections::{HashMap, HashSet};

impl BillingSummaryScope {
    /// Return verified LAB payment selectors for this installation, not ledger
    /// rows or a display order. Capture a fresh scope after a competing write.
    pub fn known_payments(&self, db: &Storage) -> Result<Vec<String>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        let (p, d) = self.keys();
        if Self::identify(&tx, p, d, &self.account)? != *self {
            return Err(CacheScopeChanged);
        }
        self.watches(&tx)
    }

    fn watches(&self, tx: &Transaction<'_>) -> Result<Vec<String>, StorageError> {
        let mut stmt = tx.prepare(
            "SELECT CASE WHEN length(CAST(payment AS BLOB)) BETWEEN 1 AND 256 THEN payment END
             FROM billing_watches_v1 WHERE principal=? AND deployment=? ORDER BY payment LIMIT 1001",
        )?;
        let ids = stmt
            .query_map(self.keys(), |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        if ids.len() > 1000 || ids.iter().any(|s| !rows::id(s)) {
            return Err(CacheScopeChanged);
        }
        Ok(ids)
    }

    pub(super) fn reconcile_watches(
        &self,
        tx: &Transaction<'_>,
        listed: &[p::Payment],
        detached: &[p::Payment],
        refunds: &[p::Refund],
        missing: &[String],
        keys: &[(identity::Identity, u64)],
    ) -> Result<(), StorageError> {
        let (p, d) = self.keys();
        let known = self.watches(tx)?;
        let mut retained: HashSet<_> = known.iter().map(String::as_str).collect();
        let mut remove = tx.prepare(
            "DELETE FROM billing_watches_v1 WHERE principal=? AND deployment=? AND payment=?",
        )?;
        for id in missing {
            if !rows::id(id) || !retained.remove(id.as_str()) {
                return Err(CacheScopeChanged);
            }
            remove.execute((p, d, id))?;
        }
        if detached
            .iter()
            .any(|row| !retained.contains(row.payment_id.as_str()))
        {
            return Err(CacheScopeChanged);
        }
        let misses: HashSet<_> = missing.iter().map(String::as_str).collect();
        let mut insert = tx.prepare("INSERT INTO billing_watches_v1 VALUES(?,?,?)")?;
        for row in listed {
            let id = row.payment_id.as_str();
            if misses.contains(id) {
                return Err(CacheScopeChanged);
            }
            if retained.insert(id) {
                if retained.len() > 1000 {
                    return Err(CacheScopeChanged);
                }
                insert.execute((p, d, id))?;
            }
        }

        // The caller already checked reciprocal IDs. Persist their immutable
        // association using exactly the selectors compared by both writers.
        let (payment_keys, refund_keys) = keys
            .split_at_checked(listed.len() + detached.len())
            .ok_or(CacheScopeChanged)?;
        if refund_keys.len() != refunds.len() {
            return Err(CacheScopeChanged);
        }
        let links: HashMap<_, _> = refunds
            .iter()
            .zip(refund_keys)
            .map(|(row, ((selector, _), _))| (row.payment_id.as_str(), selector))
            .collect();
        let mut bind = tx.prepare(
            "INSERT INTO billing_links_v1 VALUES(?,?,?,?)
             ON CONFLICT(principal,deployment,payment) DO UPDATE SET refund=excluded.refund
             WHERE refund=excluded.refund",
        )?;
        for (row, ((selector, _), _)) in listed.iter().chain(detached).zip(payment_keys) {
            let refund = links.get(row.payment_id.as_str()).copied();
            check_pair(tx, p, d, selector, refund)?;
            if let Some(refund) = refund {
                if bind.execute(params![p, d, selector, refund])? != 1 {
                    return Err(CacheScopeChanged);
                }
            }
        }
        Ok(())
    }
}
