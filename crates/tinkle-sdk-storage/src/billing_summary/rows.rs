use super::*;
use std::collections::{HashMap, HashSet};

pub(super) fn id(value: &str) -> bool {
    (1..=256).contains(&value.len())
        && !value.trim().is_empty()
        && !value.contains(char::is_control)
}

/// Bound both collections before hashing, copying or opening the transaction.
/// The SDK validates the full ledger contract before crossing this boundary.
pub(super) fn snapshot(
    e: &p::MyEntitlements,
    eligible: bool,
    payments: Option<&[p::Payment]>,
    refunds: &[p::Refund],
    detached: &[p::Payment],
) -> Result<LocalBillingSummary, StorageError> {
    let mut sources = HashSet::new();
    let mut ids = HashSet::new();
    let mut refund_ids = HashSet::new();
    let mut by_payment = HashMap::new();
    let listed = payments.unwrap_or_default();
    let quote = e.reserved_checkout.as_ref();
    if e.environment() != p::PaymentEnvironment::Lab
        || e.billing_sources.len() > 100
        || listed.len().saturating_add(detached.len()) > 1000
        || payments.is_none() && !detached.is_empty()
        || refunds.len() > 1000
        || refunds.iter().any(|r| {
            !id(&r.refund_id)
                || !id(&r.payment_id)
                || r.revision == 0
                || r.state() == p::RefundState::Unspecified
                || !refund_ids.insert(&r.refund_id)
                || by_payment.insert(r.payment_id.as_str(), r).is_some()
        })
        || quote.is_some_and(|q| {
            q.environment() != p::PaymentEnvironment::Lab
                || !id(&q.invoice_id)
                || !id(&q.product_id)
                || q.amount.is_some()
        })
        || e.billing_sources.iter().any(|s| {
            !id(&s.billing_source_id) || !id(&s.product_id) || !sources.insert(&s.billing_source_id)
        })
        || listed.iter().chain(detached).any(|r| {
            r.environment() != p::PaymentEnvironment::Lab
                || !id(&r.payment_id)
                || !ids.insert(r.payment_id.as_str())
                || !id(&r.product_id)
                || !r.invoice_id.as_deref().is_none_or(id)
                || !r.billing_source_id.as_deref().is_none_or(id)
                || !r.refund_id.as_deref().is_none_or(id)
                || r.refund_id.as_deref()
                    != by_payment
                        .get(r.payment_id.as_str())
                        .map(|v| v.refund_id.as_str())
                || r.amount.as_ref().is_some_and(|a| a.currency.len() != 3)
        })
        || by_payment.keys().any(|key| !ids.contains(*key))
    {
        return Err(StorageError::InvalidInput(
            "invalid LAB billing summary".into(),
        ));
    }
    let mut summary = LocalBillingSummary {
        revision: 0,
        coverage: Some(LocalPremiumCoverage {
            revision: e.revision,
            premium_until: e.premium_until,
            checkout_unresolved: e.checkout_unresolved,
            reserved_store: quote.map(|q| q.origin),
            reservation_expires_at: quote.map(|q| q.expires_at),
            can_request_checkout: eligible,
            sources: e
                .billing_sources
                .iter()
                .map(|s| LocalPremiumSource {
                    origin: s.origin,
                    product_id: s.product_id.clone(),
                    state: s.state,
                    covered_until: s.covered_until,
                    auto_renews: s.auto_renews,
                })
                .collect(),
        }),
        payments: payments.map(|rows| {
            rows.iter()
                .chain(detached)
                .map(|r| LocalPayment {
                    payment_id: r.payment_id.clone(),
                    revision: r.revision,
                    origin: r.origin,
                    product_id: r.product_id.clone(),
                    state: r.state,
                    currency: r.amount.as_ref().map(|a| a.currency.clone()),
                    minor_units: r.amount.as_ref().map(|a| a.minor_units),
                    invoice_id: r.invoice_id.clone(),
                    billing_source_id: r.billing_source_id.clone(),
                    refund_id: r.refund_id.clone(),
                    refund_revision: by_payment.get(r.payment_id.as_str()).map(|v| v.revision),
                    refund_state: by_payment.get(r.payment_id.as_str()).map(|v| v.state),
                })
                .collect()
        }),
    };
    summary.validate()?;
    if let Some(rows) = &mut summary.payments {
        rows.truncate(listed.len());
    }
    Ok(summary)
}

impl LocalBillingSummary {
    // Recheck persisted display fields too: reopening or reading a legacy row
    // must not turn malformed data into an eligible checkout or a ledger entry.
    fn validate(&self) -> Result<(), StorageError> {
        use p::{PaymentOrigin as Origin, PaymentState as State, PremiumSourceState as Source};
        let store = |origin| matches!(Origin::try_from(origin), Ok(Origin::Apple | Origin::Play));
        if let Some(c) = &self.coverage {
            if c.revision == 0
                || c.sources.len() > 100
                || c.premium_until != c.sources.iter().filter_map(|s| s.covered_until).max()
                || c.can_request_checkout && (c.checkout_unresolved || c.premium_until.is_some())
                || c.reserved_store.is_some() != c.reservation_expires_at.is_some()
                || c.reserved_store.is_some_and(|origin| {
                    !store(origin) || !c.checkout_unresolved || c.premium_until.is_some()
                })
                || c.reservation_expires_at.is_some_and(|end| end <= 0)
                || c.sources.iter().any(|s| {
                    !id(&s.product_id)
                        || !store(s.origin)
                        || !matches!(
                            (Source::try_from(s.state), s.covered_until),
                            (Ok(Source::Covered), Some(1..))
                                | (Ok(Source::NotCovered | Source::Revoked), None)
                        )
                })
            {
                return Err(CacheScopeChanged);
            }
        }
        let mut refunds = HashSet::new();
        for r in self.payments.iter().flatten() {
            let succeeded = r.state == State::Succeeded as i32;
            if !id(&r.payment_id)
                || !id(&r.product_id)
                || r.revision == 0
                || !r.invoice_id.as_deref().is_none_or(id)
                || !r.billing_source_id.as_deref().is_none_or(id)
                || !r
                    .refund_id
                    .as_deref()
                    .is_none_or(|v| id(v) && succeeded && refunds.insert(v))
                || r.refund_id.is_some() != r.refund_revision.is_some()
                || r.refund_id.is_some() != r.refund_state.is_some()
                || r.refund_revision == Some(0)
                || r.refund_state.is_some_and(|v| {
                    matches!(
                        p::RefundState::try_from(v),
                        Err(_) | Ok(p::RefundState::Unspecified)
                    )
                })
                || r.currency.is_some() != r.minor_units.is_some()
                || r.currency
                    .as_ref()
                    .is_some_and(|s| s.len() != 3 || !s.bytes().all(|b| b.is_ascii_uppercase()))
                || r.minor_units.is_some_and(|v| v < 0)
                || match Origin::try_from(r.origin) {
                    Ok(Origin::Apple | Origin::Play) => !succeeded,
                    Ok(Origin::OtherInvoice) => {
                        r.invoice_id.is_none()
                            || r.billing_source_id.is_some()
                            || matches!(State::try_from(r.state), Err(_) | Ok(State::Unspecified))
                    }
                    _ => true,
                }
            {
                return Err(CacheScopeChanged);
            }
        }
        Ok(())
    }

    pub(super) fn deadline(&self) -> Option<i64> {
        let c = self.coverage.as_ref()?;
        c.sources
            .iter()
            .filter_map(|s| s.covered_until)
            .chain(c.reservation_expires_at)
            .min()
    }
}

impl BillingSummaryScope {
    pub(super) fn replace(
        &self,
        tx: &Transaction<'_>,
        snapshot: &LocalBillingSummary,
    ) -> Result<(), StorageError> {
        let (p, d) = self.keys();
        tx.execute(
            "DELETE FROM billing_coverage_v1 WHERE principal=? AND deployment=?",
            self.keys(),
        )?;
        tx.execute(
            "DELETE FROM billing_payments_v1 WHERE principal=? AND deployment=?",
            self.keys(),
        )?;
        let c = snapshot.coverage.as_ref().ok_or(CacheScopeChanged)?;
        tx.execute(
            "INSERT INTO billing_coverage_v1 VALUES(?,?,?,?,?,?,?,?)",
            params![
                p,
                d,
                c.revision.to_be_bytes(),
                c.premium_until,
                c.checkout_unresolved,
                c.reserved_store,
                c.reservation_expires_at,
                c.can_request_checkout
            ],
        )?;
        let mut sources = tx.prepare("INSERT INTO billing_sources_v1 VALUES(?,?,?,?,?,?,?,?)")?;
        for (i, s) in c.sources.iter().enumerate() {
            sources.execute(params![
                p,
                d,
                i64::try_from(i).map_err(|_| CacheScopeChanged)?,
                s.origin,
                s.product_id,
                s.state,
                s.covered_until,
                s.auto_renews
            ])?;
        }
        let mut payments =
            tx.prepare("INSERT INTO billing_payments_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)")?;
        let mut refunds = tx.prepare("INSERT INTO billing_refunds_v1 VALUES(?,?,?,?,?)")?;
        for (i, r) in snapshot.payments.iter().flatten().enumerate() {
            payments.execute(params![
                p,
                d,
                i64::try_from(i).map_err(|_| CacheScopeChanged)?,
                r.payment_id,
                r.revision.to_be_bytes(),
                r.origin,
                r.product_id,
                r.state,
                r.currency,
                r.minor_units,
                r.invoice_id,
                r.billing_source_id,
                r.refund_id
            ])?;
            if let (Some(revision), Some(state)) = (r.refund_revision, r.refund_state) {
                refunds.execute(params![p, d, r.payment_id, revision.to_be_bytes(), state])?;
            }
        }
        Ok(())
    }

    pub(super) fn read(
        &self,
        tx: &Transaction<'_>,
        session: (u128, u64),
        out: &mut LocalBillingSummary,
    ) -> Result<(), StorageError> {
        let Some((sources, payments, deadline)) = tx
            .query_row(
                "SELECT sources,payments,expires FROM billing_summary_v1
             WHERE principal=? AND deployment=? AND runtime=? AND session=? AND generation=?",
                params![
                    self.principal,
                    self.deployment,
                    self.runtime,
                    session.0.to_be_bytes(),
                    session.1.to_be_bytes()
                ],
                |r| {
                    Ok((
                        r.get::<_, Option<u16>>(0)?,
                        r.get::<_, Option<u16>>(1)?,
                        r.get::<_, Option<i64>>(2)?,
                    ))
                },
            )
            .optional()?
        else {
            return Ok(());
        };
        if let Some(size) = sources {
            let mut coverage = tx.query_row(
                "SELECT revision,premium_until,unresolved,store,reservation_end,eligible
                 FROM billing_coverage_v1 WHERE principal=? AND deployment=?",
                self.keys(),
                |r| {
                    Ok(LocalPremiumCoverage {
                        revision: u64::from_be_bytes(r.get(0)?),
                        premium_until: r.get(1)?,
                        checkout_unresolved: r.get(2)?,
                        reserved_store: r.get(3)?,
                        reservation_expires_at: r.get(4)?,
                        can_request_checkout: r.get(5)?,
                        sources: Vec::new(),
                    })
                },
            )?;
            let mut stmt = tx.prepare(
                "SELECT ordinal,origin,product,state,covered_until,renews FROM billing_sources_v1
                 WHERE principal=? AND deployment=? AND length(CAST(product AS BLOB)) BETWEEN 1 AND 256
                 ORDER BY ordinal LIMIT 101",
            )?;
            let mut rows = stmt.query(self.keys())?;
            while let Some(r) = rows.next()? {
                if usize::from(r.get::<_, u16>(0)?) != coverage.sources.len() {
                    return Err(CacheScopeChanged);
                }
                coverage.sources.push(LocalPremiumSource {
                    origin: r.get(1)?,
                    product_id: r.get(2)?,
                    state: r.get(3)?,
                    covered_until: r.get(4)?,
                    auto_renews: r.get(5)?,
                });
            }
            if coverage.sources.len() != usize::from(size) || size > 100 {
                return Err(CacheScopeChanged);
            }
            out.coverage = Some(coverage);
        }
        if out.deadline() != deadline {
            return Err(CacheScopeChanged);
        }
        if let Some(size) = payments {
            let mut stmt = tx.prepare(
                "SELECT ordinal,payment,b.revision,origin,product,b.state,currency,units,invoice,source,
                        refund,f.revision,f.state
                 FROM billing_payments_v1 b LEFT JOIN billing_refunds_v1 f USING(principal,deployment,payment)
                 WHERE principal=? AND deployment=?
                 AND length(CAST(payment AS BLOB)) BETWEEN 1 AND 256
                 AND length(CAST(product AS BLOB)) BETWEEN 1 AND 256
                 AND (currency IS NULL OR length(CAST(currency AS BLOB))=3)
                 AND (invoice IS NULL OR length(CAST(invoice AS BLOB)) BETWEEN 1 AND 256)
                 AND (source IS NULL OR length(CAST(source AS BLOB)) BETWEEN 1 AND 256)
                 AND (refund IS NULL OR length(CAST(refund AS BLOB)) BETWEEN 1 AND 256)
                 ORDER BY ordinal LIMIT 1001")?;
            let mut rows = stmt.query(self.keys())?;
            let mut history = Vec::new();
            while let Some(r) = rows.next()? {
                if usize::from(r.get::<_, u16>(0)?) != history.len() {
                    return Err(CacheScopeChanged);
                }
                history.push(LocalPayment {
                    payment_id: r.get(1)?,
                    revision: u64::from_be_bytes(r.get(2)?),
                    origin: r.get(3)?,
                    product_id: r.get(4)?,
                    state: r.get(5)?,
                    currency: r.get(6)?,
                    minor_units: r.get(7)?,
                    invoice_id: r.get(8)?,
                    billing_source_id: r.get(9)?,
                    refund_id: r.get(10)?,
                    refund_revision: r.get::<_, Option<[u8; 8]>>(11)?.map(u64::from_be_bytes),
                    refund_state: r.get(12)?,
                });
            }
            if history.len() != usize::from(size) || size > 1000 {
                return Err(CacheScopeChanged);
            }
            out.payments = Some(history);
        }
        out.validate()
    }
}
