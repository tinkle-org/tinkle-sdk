//! Session-only LAB display. Neither a checkout authorization nor recipient progress.
use super::*;
use rusqlite::TransactionBehavior::Immediate;
use tinkle_sdk_schema::proto as p;
use StorageError::CacheScopeChanged;

mod identity;
pub(crate) use identity::{check_link, check_pair, install_recipient};
mod rows;
#[cfg(test)]
mod tests;
mod watches;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalBillingDetails {
    pub summary: LocalBillingSummary,
    pub receipts: Vec<LocalSettlement>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalSettlement {
    pub payment_id: String,
    pub settled_at: i64,
}

/// A refund selection belongs to the exact installation, ledger epoch and
/// authorized occurrence. Unrelated chat commits do not change this proof.
#[derive(PartialEq, Eq)]
pub struct RefundSettlement {
    scope: BillingSummaryScope,
    pub payment: LocalPayment,
    pub settled_at: i64,
}

fn receipts(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    summary: &LocalBillingSummary,
) -> Result<Vec<LocalSettlement>, StorageError> {
    let Some(rows) = &summary.payments else {
        return Ok(vec![]);
    };
    let mut stmt = tx.prepare("SELECT payment, settled FROM billing_receipts_v1 JOIN billing_payments_v1 USING(principal,deployment,payment) WHERE principal=? AND deployment=? ORDER BY ordinal LIMIT 1001")?;
    let mut result = Vec::new();
    let mut cursor = stmt.query([p, d])?;
    let mut payments = rows.iter();
    while let Some(row) = cursor.next()? {
        let payment_id: String = row.get(0)?;
        let settled_at = row.get(1)?;
        if settled_at <= 0
            || !payments
                .any(|r| r.payment_id == payment_id && r.state == p::PaymentState::Succeeded as i32)
        {
            return Err(CacheScopeChanged);
        }
        result.push(LocalSettlement {
            payment_id,
            settled_at,
        });
    }
    Ok(result)
}

/// Unknown history is distinct from a verified empty traversal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalBillingSummary {
    pub revision: i64,
    pub coverage: Option<LocalPremiumCoverage>,
    pub payments: Option<Vec<LocalPayment>>,
}

/// Eligibility is an observation only. Always refetch before starting checkout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalPremiumCoverage {
    pub revision: u64,
    pub premium_until: Option<i64>,
    pub checkout_unresolved: bool,
    pub reserved_store: Option<i32>,
    pub reservation_expires_at: Option<i64>,
    pub can_request_checkout: bool,
    pub sources: Vec<LocalPremiumSource>,
}

/// Authorized display fields, without subscription lineage or store evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalPremiumSource {
    pub origin: i32,
    pub product_id: String,
    pub state: i32,
    pub covered_until: Option<i64>,
    pub auto_renews: Option<bool>,
}

/// Neutral ledger identifiers are not proof of ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalPayment {
    pub payment_id: String,
    pub revision: u64,
    pub origin: i32,
    pub product_id: String,
    pub state: i32,
    pub currency: Option<String>,
    pub minor_units: Option<i64>,
    pub invoice_id: Option<String>,
    pub billing_source_id: Option<String>,
    pub refund_id: Option<String>,
    pub refund_revision: Option<u64>,
    pub refund_state: Option<i32>,
}

/// Input to the SDK's recipient selector and content digest function.
pub enum BillingRecord<'a> {
    /// Canonical source order, without the response's checkout fence.
    Coverage(&'a p::MyEntitlements),
    Payment(&'a p::Payment),
    Refund(&'a p::Refund),
}

/// Capture before the first authorized request. Even a no-op consumes its epoch.
#[derive(Clone, PartialEq, Eq)]
pub struct BillingSummaryScope {
    principal: String,
    deployment: String,
    account: String,
    database: String,
    cache: i64,
    runtime: [u8; 16],
    epoch: i64,
}

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    let installed = tx.table_exists(None, "billing_summary_v1")?;
    for table in [
        "billing_identity_v1",
        "billing_coverage_v1",
        "billing_sources_v1",
        "billing_payments_v1",
    ] {
        if installed != tx.table_exists(None, table)? {
            return Err(StorageError::Corrupt("incomplete billing summary".into()));
        }
    }
    let exact = tx.table_exists(None, "billing_watches_v1")?;
    let receipts = tx.table_exists(None, "billing_receipts_v1")?;
    if receipts != tx.table_exists(None, "billing_occurrences_v1")? || receipts && !installed {
        return Err(StorageError::Corrupt("incomplete billing receipts".into()));
    }
    if exact != tx.table_exists(None, "billing_refunds_v1")?
        || exact != tx.table_exists(None, "billing_links_v1")?
        || exact && !installed
    {
        return Err(StorageError::Corrupt(
            "incomplete billing exact reads".into(),
        ));
    }
    tx.execute_batch(include_str!("billing_summary/schema.sql"))?;
    if installed && !exact {
        // A legacy list has no exact GetPayment/GetRefund evidence. Preserve
        // its comparison floors but never promote its IDs into verified watches.
        tx.execute(
            "UPDATE billing_summary_v1 SET payments=NULL,epoch=epoch+1,version=version+1
             WHERE payments IS NOT NULL",
            [],
        )?;
    }
    if tx.table_exists(None, "recipient_benefits_v1")? {
        install_recipient(tx)?;
    }
    Ok(())
}

fn now() -> Result<i64, StorageError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| CacheScopeChanged)?
        .as_secs()
        .try_into()
        .map_err(|_| CacheScopeChanged)
}

/// Run before sampling the display clock. Expiry does not revoke payment history.
pub(crate) fn expire(tx: &Transaction<'_>, principal: &str) -> Result<(), StorageError> {
    expire_at(tx, principal, now()?)
}

fn expire_at(tx: &Transaction<'_>, principal: &str, at: i64) -> Result<(), StorageError> {
    tx.execute(
        "UPDATE billing_summary_v1 AS b SET epoch=epoch+1,observed=max(observed,?2),
         version=version+NOT EXISTS(SELECT 1 FROM recipient_updates_v1 u
             WHERE u.principal=?1 AND u.deployment=b.deployment AND pending=1),
         sources=NULL,expires=NULL WHERE principal=?1 AND expires<=?2",
        (principal, at),
    )?;
    Ok(())
}

impl Storage {
    /// Check the actual lease even during a pending build. This returns no
    /// display data and does not bypass the reset barrier for local readers.
    pub fn billing_summary_present(
        &self,
        p: &str,
        deployment: &str,
        session: (u128, u64),
    ) -> Result<bool, StorageError> {
        check_account_principal(p)?;
        if !valid_account_scope_key(deployment) || !session.1.is_multiple_of(2) {
            return Ok(false);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        expire(&tx, p)?;
        let account: Option<String> = tx
            .query_row(
                "SELECT account FROM billing_summary_v1 WHERE principal=?1 AND deployment=?2
                 AND runtime=(SELECT id FROM temp.billing_runtime_v1) AND session=?3 AND generation=?4
                 AND EXISTS(SELECT 1 FROM billing_coverage_v1 WHERE principal=?1 AND deployment=?2)
                 AND sources=(SELECT count(*) FROM billing_sources_v1 WHERE principal=?1 AND deployment=?2)
                 AND payments=(SELECT count(*) FROM billing_payments_v1 b
                    LEFT JOIN billing_refunds_v1 f USING(principal,deployment,payment)
                    WHERE principal=?1 AND deployment=?2 AND (b.refund IS NULL)=(f.revision IS NULL))",
                params![
                    p,
                    deployment,
                    session.0.to_be_bytes(),
                    session.1.to_be_bytes()
                ],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(account) = &account {
            BillingSummaryScope::identify(&tx, p, deployment, account)?;
        }
        tx.commit()?;
        Ok(account.is_some())
    }

    /// Establish a database, cache, installation and connection bound proof.
    pub fn billing_summary_scope(
        &self,
        p: &str,
        deployment: &str,
        account: &str,
        cache: u64,
    ) -> Result<BillingSummaryScope, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        expire(&tx, p)?;
        let scope = BillingSummaryScope::identify(&tx, p, deployment, account)?;
        if i64::try_from(cache).ok() != Some(scope.cache) {
            return Err(CacheScopeChanged);
        }
        tx.execute(
            "INSERT INTO billing_summary_v1(principal,deployment,account,database_id,cache)
             VALUES(?,?,?,?,?) ON CONFLICT(principal,deployment) DO NOTHING",
            params![p, deployment, account, scope.database, scope.cache],
        )?;
        tx.commit()?;
        Ok(scope)
    }

    /// Caller rechecks the live session and even generation around this read.
    pub fn local_billing_summary(
        &self,
        p: &str,
        deployment: &str,
        account: &str,
        session: Option<(u128, u64)>,
        revision: i64,
    ) -> Result<LocalBillingSummary, StorageError> {
        Ok(self
            .local_billing_details(p, deployment, account, session, revision)?
            .summary)
    }

    pub fn local_billing_details(
        &self,
        p: &str,
        deployment: &str,
        account: &str,
        session: Option<(u128, u64)>,
        revision: i64,
    ) -> Result<LocalBillingDetails, StorageError> {
        self.billing_view(p, deployment, account, session, Some(revision))
            .map(|(_, details)| details)
    }

    /// Select only a listed payment with an exact, still-visible receipt.
    pub fn refund_settlement(
        &self,
        p: &str,
        deployment: &str,
        account: &str,
        cache: u64,
        session: (u128, u64),
        payment_id: &str,
    ) -> Result<RefundSettlement, StorageError> {
        let (scope, details) = self.billing_view(p, deployment, account, Some(session), None)?;
        if i64::try_from(cache).ok() != Some(scope.cache) {
            return Err(CacheScopeChanged);
        }
        let payment = details
            .summary
            .payments
            .and_then(|rows| rows.into_iter().find(|row| row.payment_id == payment_id))
            .ok_or(CacheScopeChanged)?;
        let receipt = details
            .receipts
            .into_iter()
            .find(|row| row.payment_id == payment_id)
            .ok_or(CacheScopeChanged)?;
        Ok(RefundSettlement {
            scope,
            payment,
            settled_at: receipt.settled_at,
        })
    }

    fn billing_view(
        &self,
        p: &str,
        deployment: &str,
        account: &str,
        session: Option<(u128, u64)>,
        expected: Option<i64>,
    ) -> Result<(BillingSummaryScope, LocalBillingDetails), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        expire(&tx, p)?;
        let scope = BillingSummaryScope::identify(&tx, p, deployment, account)?;
        let revision = chat_queries::observation_revision(&tx, p)?;
        if expected.is_some_and(|prior| prior != revision) {
            tx.commit()?;
            return Err(CacheScopeChanged);
        }
        let mut result = LocalBillingSummary {
            revision,
            coverage: None,
            payments: None,
        };
        if let Some(session) = session.filter(|s| s.1.is_multiple_of(2)) {
            if !scope.pending(&tx)? {
                scope.read(&tx, session, &mut result)?;
            }
        }
        let receipts = receipts(&tx, p, deployment, &result)?;
        tx.commit()?;
        Ok((
            scope,
            LocalBillingDetails {
                summary: result,
                receipts,
            },
        ))
    }

    /// Retire all generations of this session, never a replacement session.
    pub fn retire_billing_session(&self, p: &str, session: u128) -> Result<(), StorageError> {
        check_account_principal(p)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        tx.execute(
            "UPDATE billing_summary_v1 AS b SET epoch=epoch+1,
             version=version+(session IS NOT NULL AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1 u
                 WHERE u.principal=?1 AND u.deployment=b.deployment AND pending=1)),
             sources=NULL,payments=NULL,expires=NULL
             WHERE principal=?1 AND (session=?2 OR session IS NULL)",
            params![p, session.to_be_bytes()],
        )?;
        tx.commit()?;
        Ok(())
    }
}

impl BillingSummaryScope {
    fn identify(
        tx: &Transaction<'_>,
        p: &str,
        d: &str,
        account: &str,
    ) -> Result<Self, StorageError> {
        check_account_principal(p)?;
        if !valid_account_scope_key(d) || !valid_account_scope_key(account) {
            return Err(CacheScopeChanged);
        }
        let database = Storage::authored_database_id(tx)?;
        let cache =
            i64::try_from(Storage::cache_incarnation(tx, p)?).map_err(|_| CacheScopeChanged)?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_installations_v1 WHERE principal=?1
             AND (deployment<>?2 OR account<>?3 OR database_id<>?4 OR cache<>?5))
             OR EXISTS(SELECT 1 FROM recipient_account_scope_v1
             WHERE principal=?1 AND deployment=?2 AND scope<>?3)
             OR EXISTS(SELECT 1 FROM billing_summary_v1 WHERE principal=?1 AND deployment=?2
             AND (account<>?3 OR database_id<>?4 OR cache<>?5))",
            params![p, d, account, database, cache],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(CacheScopeChanged);
        }
        let (runtime, epoch) = tx.query_row(
            "SELECT id,coalesce((SELECT epoch FROM billing_summary_v1
             WHERE principal=? AND deployment=?),0) FROM temp.billing_runtime_v1",
            (p, d),
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(Self {
            principal: p.to_owned(),
            deployment: d.to_owned(),
            account: account.to_owned(),
            database,
            cache,
            runtime,
            epoch,
        })
    }

    fn keys(&self) -> (&str, &str) {
        (&self.principal, &self.deployment)
    }

    fn pending(&self, tx: &Transaction<'_>) -> Result<bool, StorageError> {
        Ok(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_updates_v1
             WHERE principal=? AND deployment=? AND pending=1)",
            self.keys(),
            |r| r.get(0),
        )?)
    }

    /// Inputs must pass SDK billing validation. `identity` returns the recipient
    /// (selector, digest) for this principal and deployment. No fence is accepted.
    #[allow(clippy::too_many_arguments)]
    pub fn commit(
        &self,
        db: &Storage,
        session: (u128, u64),
        coverage: &p::MyEntitlements,
        can_request_checkout: bool,
        payments: Option<&[p::Payment]>,
        refunds: &[p::Refund],
        missing: &[String],
        identity: impl Fn(BillingRecord<'_>) -> ([u8; 32], [u8; 32]),
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.commit_with_detached(
            db,
            session,
            coverage,
            can_request_checkout,
            payments,
            refunds,
            missing,
            &[],
            identity,
            current,
        )
    }

    /// `payments` is the complete authorized list in order, using exact records.
    /// `detached` contains only verified exact reads for previously watched IDs
    /// omitted from that list. `refunds` covers both sets. Only scoped exact
    /// NotFound results for omitted watches may be supplied in `missing`.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_with_detached(
        &self,
        db: &Storage,
        session: (u128, u64),
        coverage: &p::MyEntitlements,
        can_request_checkout: bool,
        payments: Option<&[p::Payment]>,
        refunds: &[p::Refund],
        missing: &[String],
        detached: &[p::Payment],
        identity: impl Fn(BillingRecord<'_>) -> ([u8; 32], [u8; 32]),
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.commit_details(
            db,
            session,
            coverage,
            can_request_checkout,
            payments,
            refunds,
            missing,
            detached,
            &[],
            identity,
            current,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn commit_details(
        &self,
        db: &Storage,
        session: (u128, u64),
        coverage: &p::MyEntitlements,
        can_request_checkout: bool,
        payments: Option<&[p::Payment]>,
        refunds: &[p::Refund],
        missing: &[String],
        detached: &[p::Payment],
        settlements: &[LocalSettlement],
        identity: impl Fn(BillingRecord<'_>) -> ([u8; 32], [u8; 32]),
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if !session.1.is_multiple_of(2) {
            return Err(CacheScopeChanged);
        }
        if missing.len() > 1000 || payments.is_none() && !missing.is_empty() {
            return Err(CacheScopeChanged);
        }
        let snapshot = rows::snapshot(coverage, can_request_checkout, payments, refunds, detached)?;
        let mut canonical = coverage.clone();
        canonical
            .billing_sources
            .sort_by(|a, b| a.billing_source_id.cmp(&b.billing_source_id));
        let coverage_key = identity(BillingRecord::Coverage(&canonical));
        let keys: Vec<_> = payments
            .unwrap_or_default()
            .iter()
            .chain(detached)
            .map(|row| (identity(BillingRecord::Payment(row)), row.revision))
            .chain(
                refunds
                    .iter()
                    .map(|row| (identity(BillingRecord::Refund(row)), row.revision)),
            )
            .collect();
        let deadline = snapshot.deadline();
        let sources =
            i64::try_from(coverage.billing_sources.len()).map_err(|_| CacheScopeChanged)?;
        let count = payments
            .map(|p| i64::try_from(p.len()))
            .transpose()
            .map_err(|_| CacheScopeChanged)?;
        let (p, d) = self.keys();
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let at = now()?;
        expire_at(&tx, p, at)?;
        if Self::identify(&tx, p, d, &self.account)? != *self {
            tx.commit()?;
            return Err(CacheScopeChanged);
        }
        let observed: i64 = tx
            .query_row(
                "UPDATE billing_summary_v1 SET observed=max(observed,?1)
             WHERE principal=?2 AND deployment=?3
               AND (runtime IS NOT ?4 OR session IS NOT ?5 OR generation<=?6)
             RETURNING observed",
                params![
                    at,
                    p,
                    d,
                    self.runtime,
                    session.0.to_be_bytes(),
                    session.1.to_be_bytes()
                ],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(CacheScopeChanged)?;
        if deadline.is_some_and(|end| end <= observed) {
            tx.commit()?;
            return Err(CacheScopeChanged);
        }
        self.compare(&tx, coverage_key, coverage.revision, &keys)?;
        if let Some(list) = payments {
            self.reconcile_watches(&tx, list, detached, refunds, missing, &keys)?;
        }
        let mut old = LocalBillingSummary {
            revision: 0,
            coverage: None,
            payments: None,
        };
        self.read(&tx, session, &mut old)?;
        let prior = receipts(&tx, p, d, &old)?;
        let mut listed = payments.unwrap_or_default().iter().zip(&keys);
        for receipt in settlements {
            use sha2::{Digest, Sha256};
            let (_, ((selector, _), _)) = listed
                .find(|(row, _)| {
                    row.payment_id == receipt.payment_id
                        && row.state() == p::PaymentState::Succeeded
                })
                .ok_or(CacheScopeChanged)?;
            let digest: [u8; 32] = Sha256::new()
                .chain_update(selector)
                .chain_update(receipt.settled_at.to_be_bytes())
                .finalize()
                .into();
            if receipt.settled_at <= 0 || tx.execute(
                "INSERT INTO billing_occurrences_v1 VALUES(?,?,?,?) ON CONFLICT(principal,deployment,selector)
                 DO UPDATE SET digest=excluded.digest WHERE billing_occurrences_v1.digest=excluded.digest",
                params![p,d,selector,digest],
            )? != 1 {
                return Err(CacheScopeChanged);
            }
        }
        let changed = old != snapshot || prior != settlements;
        if changed {
            self.replace(&tx, &snapshot)?;
            for r in settlements {
                tx.execute(
                    "INSERT INTO billing_receipts_v1 VALUES(?,?,?,?)",
                    params![p, d, r.payment_id, r.settled_at],
                )?;
            }
        }
        let notify = changed && !self.pending(&tx)?;
        if tx.execute(
            "UPDATE billing_summary_v1 SET epoch=epoch+1,version=version+?,runtime=?,session=?,
             generation=?,sources=?,payments=?,expires=? WHERE principal=? AND deployment=? AND epoch=?",
            params![notify,self.runtime,session.0.to_be_bytes(),session.1.to_be_bytes(),
                sources,count,deadline,p,d,self.epoch],
        )? != 1 || !current() {
            return Err(CacheScopeChanged);
        }
        let finished = now()?;
        if deadline.is_some_and(|end| end <= finished) {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// A current authoritative denial wins over overlapping positive reads.
    pub fn withdraw(
        &self,
        db: &Storage,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.withdraw_parts(db, true, true, current)
    }

    /// Withdraw only affected domains; comparison metadata survives.
    pub fn withdraw_parts(
        &self,
        db: &Storage,
        coverage: bool,
        payments: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let (p, d) = self.keys();
        let mut actual = Self::identify(&tx, p, d, &self.account)?;
        actual.epoch = self.epoch;
        if actual != *self || !(coverage || payments) {
            return Err(CacheScopeChanged);
        }
        withdraw_tx(&tx, p, d, coverage, payments)?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

/// Join explicit recipient negatives, including first hints for new payments.
pub(crate) fn withdraw_tx(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    coverage: bool,
    payments: bool,
) -> Result<(), StorageError> {
    tx.execute(
        "UPDATE billing_summary_v1 SET epoch=epoch+1,
         version=version+(((?3 AND sources IS NOT NULL) OR (?4 AND payments IS NOT NULL))
             AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1
                 WHERE principal=?1 AND deployment=?2 AND pending=1)),
         sources=CASE WHEN NOT ?3 THEN sources END,expires=CASE WHEN NOT ?3 THEN expires END,
         payments=CASE WHEN NOT ?4 THEN payments END WHERE principal=?1 AND deployment=?2",
        (p, d, coverage, payments),
    )?;
    Ok(())
}
