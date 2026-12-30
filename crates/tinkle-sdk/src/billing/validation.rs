//! Structural checks common to the private ledger, native decisions and recovery.
use super::{p, DecisionError as E};
use p::{PaymentEnvironment::Lab, PaymentOrigin as Origin, PaymentState};
use std::collections::HashSet;

pub(crate) fn id(s: &str) -> bool {
    (1..=1024).contains(&s.len()) && !s.trim().is_empty() && !s.contains(char::is_control)
}

fn amount(a: &p::PaymentAmount) -> bool {
    a.minor_units >= 0
        && a.currency.len() == 3
        && a.currency.bytes().all(|c| c.is_ascii_uppercase())
}

pub(crate) fn invoice(q: &p::Invoice) -> bool {
    id(&q.invoice_id)
        && id(&q.product_id)
        && q.environment() == Lab
        && q.expires_at > 0
        && match q.origin() {
            Origin::Apple | Origin::Play => q.amount.is_none(),
            Origin::OtherInvoice => q.amount.as_ref().is_some_and(amount),
            Origin::Unspecified => false,
        }
}

pub(crate) fn payment(row: &p::Payment) -> bool {
    id(&row.payment_id)
        && id(&row.product_id)
        && row.revision > 0
        && row.environment() == Lab
        && row.invoice_id.as_deref().is_none_or(id)
        && row.amount.as_ref().is_none_or(amount)
        && row
            .refund_id
            .as_deref()
            .is_none_or(|v| id(v) && row.state() == PaymentState::Succeeded)
        && match row.origin() {
            Origin::Apple | Origin::Play => {
                row.state() == PaymentState::Succeeded
                    && row.billing_source_id.as_deref().is_none_or(id)
            }
            Origin::OtherInvoice => {
                row.state() != PaymentState::Unspecified
                    && row.invoice_id.is_some()
                    && row.billing_source_id.is_none()
            }
            Origin::Unspecified => false,
        }
}

pub(crate) fn refund(row: &p::Refund) -> bool {
    id(&row.payment_id)
        && id(&row.refund_id)
        && row.revision > 0
        && row.state() != p::RefundState::Unspecified
}

/// Return the first deadline at which the current snapshot needs another read.
/// A reservation is neither store evidence nor a grant of premium coverage.
pub(crate) fn coverage(e: &p::MyEntitlements, fence: &[u8]) -> Result<Option<i64>, E> {
    if e.environment() != Lab
        || e.revision == 0
        || !fence.is_empty() && (e.checkout_unresolved || e.premium_until.is_some())
    {
        return Err(E::Invalid);
    }
    let mut seen = HashSet::new();
    let mut latest = None;
    let mut first = None;
    for source in &e.billing_sources {
        if !id(&source.billing_source_id)
            || !seen.insert(&source.billing_source_id)
            || !id(&source.product_id)
            || !matches!(source.origin(), Origin::Apple | Origin::Play)
        {
            return Err(E::Invalid);
        }
        match (source.state(), source.covered_until) {
            (p::PremiumSourceState::Covered, Some(end @ 1..)) => {
                first = Some(end.min(first.unwrap_or(end)));
                latest = latest.max(Some(end));
            }
            (p::PremiumSourceState::NotCovered | p::PremiumSourceState::Revoked, None) => {}
            _ => return Err(E::Invalid),
        }
    }
    if latest != e.premium_until {
        return Err(E::Invalid);
    }
    if let Some(q) = &e.reserved_checkout {
        if !e.checkout_unresolved
            || latest.is_some()
            || !invoice(q)
            || !matches!(q.origin(), Origin::Apple | Origin::Play)
        {
            return Err(E::Invalid);
        }
        first = Some(q.expires_at);
    }
    Ok(first)
}

pub(crate) fn store_result(result: &p::StorePurchaseResult, origin: Option<Origin>) -> bool {
    use p::store_purchase_result::Outcome;
    match &result.outcome {
        Some(Outcome::Pending(_) | Outcome::NotCompleted(_)) => true,
        Some(Outcome::VerifiedPayment(row)) => {
            payment(row)
                && matches!(row.origin(), Origin::Apple | Origin::Play)
                && origin.is_none_or(|expected| row.origin() == expected)
        }
        None => false,
    }
}
