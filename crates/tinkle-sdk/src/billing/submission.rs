//! Read-only recovery of an already dispatched, ambiguous LAB other invoice.
//! No form, validation, submission, store evidence or entitlement is involved.

use super::{lookup_failure, uuid, DecisionError as E, LookupFailure};
use crate::{service_catalog::mutation_response::exact_fields, Client, ServerTrust, TinkleError};
use prost::Message;
use syntra_core::SyntraError;
use tinkle_sdk_schema::{methods::paymentsservice::GET_PAYMENT, proto as p};
use zeroize::Zeroizing;

const LIMIT: usize = 64 * 1024;

/// Minimal projection of the protected SubmitPayment journal, never a command body.
/// All fields must come from the original operation, not the current session.
#[derive(Clone, PartialEq, Eq)]
pub struct AmbiguousSubmission {
    /// Changes on every replacement, including namespace reset. Never reuse a revision.
    pub revision: u64,
    /// Authenticated actor at dispatch.
    pub owner: i64,
    /// Original provisioned server pin, key ID and scope.
    pub trust: ServerTrust,
    /// Original submit UUID, not the form, validation or verification UUID.
    pub submit_request_id: String,
    /// Exact confirmed `Invoice` wire, including amount and partition (at most 64 KiB).
    pub invoice: Vec<u8>,
}

/// Read-only view of a protected, method-specific journal. Expose only submissions
/// with an uncertain outcome, never quotes or prepared operations. Read an atomic
/// snapshot without blocking the executor; load protected storage off-thread first.
/// Missing or unavailable evidence must not cause a new record to be allocated.
pub trait ProtectedSubmissions {
    /// Resolve the selected invoice in this host's LAB namespace.
    fn ambiguous(&self, owner: i64, invoice_id: &str) -> Result<Option<AmbiguousSubmission>, E>;
}

/// Independent trusted host configuration. Never infer LAB or a non-premium
/// product from the current connection, a UI selection or a lookup reply.
pub struct LabProduct<'a> {
    /// Provisioned trust for the isolated LAB endpoint.
    pub trust: &'a ServerTrust,
    /// Exact allowlisted OTHER_INVOICE product, never a store SKU.
    pub product_id: &'a str,
}

/// Historical settlement only. No variant authorizes fulfillment, replay or a new charge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum Outcome {
    /// The server returned a stable, pending payment row.
    Pending,
    /// Original settlement succeeded; not a grant of access.
    Settled,
    /// Settlement succeeded and a refund record exists; reversal is not implied.
    SettledWithRefundRecord,
    /// The origin definitively rejected settlement.
    Failed,
    /// The keyed read returned a definitive miss. This is not a pending payment.
    NotFound,
    /// The read failed or the original session is no longer current.
    Unresolved,
}

fn id(s: &str) -> bool {
    (1..=256).contains(&s.len()) && !s.trim().is_empty() && !s.contains(char::is_control)
}

impl LabProduct<'_> {
    /// Look up the original submit UUID once on the active Returning connection.
    /// Neither cancellation nor a miss consumes the protected record. Reopen it for
    /// another explicit read after restart. No provider or store calls are made.
    pub async fn recover(
        &self,
        client: &Client,
        host: &impl ProtectedSubmissions,
        owner: i64,
        invoice_id: &str,
    ) -> Result<Outcome, E> {
        if owner <= 0 || !id(invoice_id) || !id(self.product_id) || self.trust.validate().is_err() {
            return Err(E::Invalid);
        }
        let scope = client
            .message_read_scope(GET_PAYMENT)
            .await
            .map_err(|_| E::Invalid)?;
        let caller = &scope.caller;
        caller.check_read_owner(owner).map_err(|_| E::Invalid)?;
        if caller.cloud_namespace != self.trust.outbox_namespace() {
            return Err(E::Invalid);
        }
        let load = || host.ambiguous(owner, invoice_id)?.ok_or(E::Storage);
        let original = load()?;
        let invoice = self.quote(&original, owner, invoice_id)?;
        let request = p::GetPaymentRequest {
            lookup: Some(p::get_payment_request::Lookup::SubmitPaymentRequestId(
                original.submit_request_id.clone(),
            )),
        };
        caller.check_read_owner(owner).map_err(|_| E::Invalid)?;
        let reply = scope
            .read(caller.call_raw(GET_PAYMENT, request.encode_to_vec(), 30_000))
            .await;
        let outcome = match reply {
            Ok(wire) => settlement(&invoice, &Zeroizing::new(wire))?,
            Err(TinkleError::Codec(_)) => return Err(E::Invalid),
            Err(ref error @ TinkleError::Syntra(SyntraError::Rpc { code, raw_code, .. }))
                if lookup_failure(code as i32, raw_code, error.is_unknown_outcome())
                    == LookupFailure::AuthoritativeMiss =>
            {
                Outcome::NotFound
            }
            Err(_) => return Ok(Outcome::Unresolved),
        };
        if load()? != original {
            return Err(E::Storage);
        }
        if caller.check_read_owner(owner).is_err() {
            return Ok(Outcome::Unresolved);
        }
        Ok(outcome)
    }

    // Expiry limits starting checkout, not recovery of a prior submission.
    fn quote(
        &self,
        original: &AmbiguousSubmission,
        owner: i64,
        invoice_id: &str,
    ) -> Result<p::Invoice, E> {
        if original.revision == 0
            || original.owner != owner
            || original.trust != *self.trust
            || !uuid(&original.submit_request_id)
            || original.invoice.len() > LIMIT
        {
            return Err(E::Storage);
        }
        exact_fields(".tinkle.v1.Invoice", &original.invoice).map_err(|_| E::Storage)?;
        let invoice = p::Invoice::decode(original.invoice.as_slice()).map_err(|_| E::Storage)?;
        if invoice.origin != p::PaymentOrigin::OtherInvoice as i32
            || invoice.environment != p::PaymentEnvironment::Lab as i32
            || invoice.invoice_id != invoice_id
            || invoice.product_id != self.product_id
            || invoice.expires_at <= 0
            || !invoice.amount.as_ref().is_some_and(|a| {
                a.minor_units >= 0
                    && a.currency.len() == 3
                    && a.currency.bytes().all(|c| c.is_ascii_uppercase())
            })
        {
            return Err(E::Storage);
        }
        Ok(invoice)
    }
}

/// Reject duplicate fields and conflicting oneof arms before decoding can merge them.
fn settlement(invoice: &p::Invoice, wire: &[u8]) -> Result<Outcome, E> {
    if wire.len() > LIMIT {
        return Err(E::Invalid);
    }
    exact_fields(".tinkle.v1.GetPaymentResponse", wire).map_err(|_| E::Invalid)?;
    let reply = p::GetPaymentResponse::decode(wire).map_err(|_| E::Invalid)?;
    let Some(p::get_payment_response::Outcome::Payment(row)) = reply.outcome else {
        return Err(E::Invalid);
    };
    if reply.entitlements.is_some()
        || row.billing_source_id.is_some()
        || row.origin != invoice.origin
        || row.environment != invoice.environment
        || row.invoice_id.as_ref() != Some(&invoice.invoice_id)
        || row.product_id != invoice.product_id
        || row.amount != invoice.amount
        || !id(&row.payment_id)
        || row.revision == 0
    {
        return Err(E::Invalid);
    }
    match (row.state(), row.refund_id.as_deref()) {
        (p::PaymentState::Pending, None) => Ok(Outcome::Pending),
        (p::PaymentState::Failed, None) => Ok(Outcome::Failed),
        (p::PaymentState::Succeeded, None) => Ok(Outcome::Settled),
        (p::PaymentState::Succeeded, Some(key)) if id(key) => Ok(Outcome::SettledWithRefundRecord),
        _ => Err(E::Invalid),
    }
}

#[cfg(test)]
mod tests;
