//! Compare both writers without enrolling a watch or updating a checkpoint.
use super::*;

pub(super) type Identity = ([u8; 32], [u8; 32]);

const RECIPIENT_CONFLICT: &str = "SELECT EXISTS(
    SELECT 1 FROM recipient_benefits_v1
    LEFT JOIN recipient_benefit_identity_v1 USING(principal,deployment,selector)
    WHERE principal=?1 AND deployment=?2 AND selector=?3
      AND (floor>?4 OR revision>?4 OR (revision=?4 AND digest<>?5)))";

// A payment may gain a refund, but the edge cannot be removed, moved or
// reassigned. The two writers need not have observed the same selectors.
pub(crate) fn check_pair(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    payment: &[u8; 32],
    refund: Option<&[u8; 32]>,
) -> Result<(), StorageError> {
    if refund == Some(payment) {
        return Err(CacheScopeChanged);
    }
    for table in ["billing_links_v1", "recipient_refund_links_v1"] {
        if table == "recipient_refund_links_v1" && !tx.table_exists(None, table)? {
            continue;
        }
        if tx.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM {table} WHERE principal=?1 AND deployment=?2
                       AND payment=?3 AND refund IS NOT ?4)
                    OR EXISTS(SELECT 1 FROM {table} WHERE principal=?1 AND deployment=?2
                       AND refund=?4 AND payment<>?3)"
            ),
            params![p, d, payment, refund],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(CacheScopeChanged);
        }
    }
    Ok(())
}

// Compare both writers before a response can select a dependent private
// request. Neither the response nor an absent comparison is a grant.
pub(crate) fn check_link(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    (selector, digest): Identity,
    revision: u64,
    payment: &[u8; 32],
    refund: &[u8; 32],
) -> Result<(), StorageError> {
    if revision == 0 || (&selector != payment && &selector != refund) {
        return Err(CacheScopeChanged);
    }
    let rev = revision.to_be_bytes();
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM billing_identity_v1
          WHERE principal=?1 AND deployment=?2 AND selector=?3
            AND (revision>?4 OR (revision=?4 AND digest<>?5)))",
        params![p, d, selector, rev, digest],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(CacheScopeChanged);
    }
    if tx.table_exists(None, "recipient_benefits_v1")?
        && tx.query_row(
            RECIPIENT_CONFLICT,
            params![p, d, selector, rev, digest],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Err(CacheScopeChanged);
    }
    check_pair(tx, p, d, payment, Some(refund))
}

impl BillingSummaryScope {
    /// Check an exact payment before dispatching the linked refund lookup.
    #[doc(hidden)]
    pub fn check_payment_link(
        &self,
        db: &Storage,
        identity: Identity,
        revision: u64,
        refund: [u8; 32],
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        let (p, d) = self.keys();
        if Self::identify(&tx, p, d, &self.account)? != *self {
            return Err(CacheScopeChanged);
        }
        check_link(&tx, p, d, identity, revision, &identity.0, &refund)
    }

    pub(super) fn compare(
        &self,
        tx: &Transaction<'_>,
        coverage: Identity,
        revision: u64,
        payments: &[(Identity, u64)],
    ) -> Result<(), StorageError> {
        let mut check = if tx.table_exists(None, "recipient_benefits_v1")? {
            Some(tx.prepare(RECIPIENT_CONFLICT)?)
        } else {
            None
        };
        let mut write = tx.prepare(
            "INSERT INTO billing_identity_v1 VALUES(?1,?2,?3,?6,?4,?5)
             ON CONFLICT DO UPDATE SET revision=excluded.revision,digest=excluded.digest
             WHERE coverage=excluded.coverage AND (revision<excluded.revision
                 OR (revision=excluded.revision AND digest=excluded.digest))",
        )?;
        let (p, d) = self.keys();
        for (n, ((selector, digest), rev)) in std::iter::once((coverage, revision))
            .chain(payments.iter().copied())
            .enumerate()
        {
            let rev = rev.to_be_bytes();
            if let Some(stmt) = &mut check {
                if stmt.query_row(params![p, d, selector, rev, digest], |r| {
                    r.get::<_, bool>(0)
                })? {
                    return Err(CacheScopeChanged);
                }
            }
            if write.execute(params![p, d, selector, rev, digest, n == 0])? != 1 {
                return Err(CacheScopeChanged);
            }
        }
        Ok(())
    }
}

/// Also call immediately after lazily installing the recipient benefit schema.
/// New recipient evidence must respect the last verified display, even after
/// withdrawal. A new floor or negative retires only its matching domain.
pub(crate) fn install_recipient(tx: &Transaction<'_>) -> Result<(), StorageError> {
    for op in ["INSERT", "UPDATE"] {
        tx.execute_batch(&format!(
            "CREATE TRIGGER IF NOT EXISTS billing_compare_{op}_v1
             BEFORE {op} ON recipient_benefit_identity_v1
             WHEN EXISTS(SELECT 1 FROM billing_identity_v1
                 WHERE principal=NEW.principal AND deployment=NEW.deployment
                 AND selector=NEW.selector AND (revision>NEW.revision OR
                     (revision=NEW.revision AND digest<>NEW.digest)))
             BEGIN SELECT RAISE(ABORT,'billing observation changed'); END;
             CREATE TRIGGER IF NOT EXISTS billing_floor_{op}_v1
             AFTER {op} ON recipient_benefits_v1
             WHEN EXISTS(SELECT 1 FROM billing_identity_v1
                 WHERE principal=NEW.principal AND deployment=NEW.deployment
                 AND selector=NEW.selector AND (NEW.confirmed=0 OR NEW.floor>revision))
             BEGIN
                 UPDATE billing_summary_v1
                 SET epoch=epoch+1,
                     version=version+((CASE WHEN i.coverage THEN sources ELSE payments END)
                         IS NOT NULL AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1
                             WHERE principal=NEW.principal AND deployment=NEW.deployment AND pending=1)),
                     sources=CASE WHEN NOT i.coverage THEN sources END,
                     expires=CASE WHEN NOT i.coverage THEN expires END,
                     payments=CASE WHEN i.coverage THEN payments END
                 FROM billing_identity_v1 AS i
                 WHERE i.principal=NEW.principal AND i.deployment=NEW.deployment
                     AND i.selector=NEW.selector AND billing_summary_v1.principal=i.principal
                     AND billing_summary_v1.deployment=i.deployment;
             END;"
        ))?;
    }
    Ok(())
}
