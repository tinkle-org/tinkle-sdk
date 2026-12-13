//! An eligibility read can yield a lookup or a status, never a submission.
use super::{uuid, DecisionError as E, LookupFailure, ProtectedStore};
use prost::Message;
use tinkle_sdk_schema::proto as p;

fn receipt(bytes: &[u8], payment: &str) -> Result<p::Payment, E> {
    let r = p::GetPaymentReceiptResponse::decode(bytes).map_err(|_| E::Invalid)?;
    r.payment
        .filter(|row| {
            !payment.is_empty()
                && payment.len() <= 1024
                && r.settled_at > 0
                && row.payment_id == payment
                && row.revision > 0
                && row.state == p::PaymentState::Succeeded as i32
                && row.origin == p::PaymentOrigin::OtherInvoice as i32
                && row.environment == p::PaymentEnvironment::Lab as i32
                && row.invoice_id.as_ref().is_some_and(|v| !v.is_empty())
                && row.billing_source_id.is_none()
                && !row.refund_id.as_ref().is_some_and(String::is_empty)
        })
        .ok_or(E::Invalid)
}

enum Source {
    Linked(String),
    Original { id: String, bytes: Vec<u8> },
    Fresh,
}

pub struct Review {
    row: p::Payment,
    key: String,
    confirmed: Option<u64>,
    source: Source,
}

pub enum Next {
    Ready,
    Retry,
    Recheck,
}
pub enum Status {
    Pending,
    Succeeded,
    Failed,
}

impl Review {
    pub fn new(
        host: &impl ProtectedStore,
        key: String,
        payment: &str,
        bytes: &[u8],
        confirmed: Option<u64>,
    ) -> Result<Self, E> {
        let row = receipt(bytes, payment)?;
        let source = if let Some(id) = &row.refund_id {
            Source::Linked(id.clone())
        } else if let Some(bytes) = host.original(&key)? {
            let req = p::CreateRefundRequest::decode(bytes.as_slice()).map_err(|_| E::Storage)?;
            if req.payment_id != payment || !uuid(&req.request_id) || req.encode_to_vec() != bytes {
                return Err(E::Storage);
            }
            Source::Original {
                id: req.request_id,
                bytes,
            }
        } else {
            Source::Fresh
        };
        Ok(Self {
            row,
            key,
            confirmed,
            source,
        })
    }
    pub fn lookup(&self) -> Option<Vec<u8>> {
        use p::get_refund_request::Lookup;
        let selector = match &self.source {
            Source::Linked(id) => Lookup::RefundId(id.clone()),
            Source::Original { id, .. } => Lookup::CreateRefundRequestId(id.clone()),
            Source::Fresh => return None,
        };
        Some(
            p::GetRefundRequest {
                lookup: Some(selector),
            }
            .encode_to_vec(),
        )
    }
    pub fn next(&self, failure: Option<LookupFailure>) -> Result<Next, E> {
        let status = match (&self.source, failure) {
            (Source::Fresh, None) => Next::Ready,
            (Source::Original { .. }, Some(LookupFailure::AuthoritativeMiss)) => Next::Retry,
            _ => return Err(E::Invalid),
        };
        match self.confirmed {
            None => Ok(status),
            Some(revision) if revision == self.row.revision => Ok(Next::Recheck),
            _ => Err(E::Invalid),
        }
    }
    /// Caller has just checked live user consent. Compare the new server receipt
    /// and the protected record after the await, before returning any bytes.
    pub fn submit(
        &self,
        host: &impl ProtectedStore,
        failure: Option<LookupFailure>,
        fresh: &[u8],
        uuid_candidate: String,
    ) -> Result<Vec<u8>, E> {
        if !matches!(self.next(failure)?, Next::Recheck)
            || receipt(fresh, &self.row.payment_id)? != self.row
        {
            return Err(E::Invalid);
        }
        match &self.source {
            Source::Original { bytes, .. } if host.original(&self.key)?.as_ref() == Some(bytes) => {
                Ok(bytes.clone())
            }
            Source::Fresh if uuid(&uuid_candidate) => {
                let bytes = p::CreateRefundRequest {
                    request_id: uuid_candidate,
                    payment_id: self.row.payment_id.clone(),
                }
                .encode_to_vec();
                if host.insert_original(&self.key, &bytes)? {
                    Ok(bytes)
                } else {
                    Err(E::Storage)
                }
            }
            _ => Err(E::Storage),
        }
    }
    pub fn status(&self, refund: Option<p::Refund>) -> Result<Status, E> {
        let r = refund.ok_or(E::Invalid)?;
        if r.refund_id.is_empty()
            || r.payment_id != self.row.payment_id
            || r.revision == 0
            || matches!(&self.source, Source::Linked(id) if *id != r.refund_id)
        {
            return Err(E::Invalid);
        }
        match p::RefundState::try_from(r.state) {
            Ok(p::RefundState::Pending) => Ok(Status::Pending),
            Ok(p::RefundState::Succeeded) => Ok(Status::Succeeded),
            Ok(p::RefundState::Failed) => Ok(Status::Failed),
            _ => Err(E::Invalid),
        }
    }
}
