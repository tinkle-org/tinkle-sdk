//! An eligibility read can yield a lookup or a status, never a submission.
use super::{uuid, DecisionError as E, LookupFailure, ProtectedStore};
use prost::Message;
use tinkle_sdk_schema::proto as p;

fn receipt(bytes: &[u8], payment: &str) -> Result<(p::Payment, i64), E> {
    super::exact(".tinkle.v1.GetPaymentReceiptResponse", bytes)?;
    let r = p::GetPaymentReceiptResponse::decode(bytes).map_err(|_| E::Invalid)?;
    r.payment
        .filter(|row| {
            super::validation::payment(row)
                && r.settled_at > 0
                && row.payment_id == payment
                && row.state == p::PaymentState::Succeeded as i32
                && row.origin == p::PaymentOrigin::OtherInvoice as i32
        })
        .map(|row| (row, r.settled_at))
        .ok_or(E::Invalid)
}

enum Source {
    Linked(String),
    Original { id: String, bytes: Vec<u8> },
    Fresh,
}

pub struct Review {
    row: p::Payment,
    settled_at: i64,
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
        let (row, settled_at) = receipt(bytes, payment)?;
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
            settled_at,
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
            (Source::Fresh, None) if self.row.amount.is_some() => Next::Ready,
            (Source::Original { .. }, Some(LookupFailure::AuthoritativeMiss))
                if self.row.amount.is_some() =>
            {
                Next::Retry
            }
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
        let (row, settled_at) = receipt(fresh, &self.row.payment_id)?;
        if !matches!(self.next(failure)?, Next::Recheck)
            || row != self.row
            || settled_at != self.settled_at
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
    /// CreateRefund and GetRefund have the same shape after sibling extraction.
    pub fn status_reply(&self, response: &[u8]) -> Result<Status, E> {
        super::exact(".tinkle.v1.GetRefundResponse", response)?;
        self.status(
            p::GetRefundResponse::decode(response)
                .map_err(|_| E::Invalid)?
                .refund,
        )
    }
    pub fn status(&self, refund: Option<p::Refund>) -> Result<Status, E> {
        let r = refund.ok_or(E::Invalid)?;
        if !super::validation::refund(&r)
            || r.payment_id != self.row.payment_id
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
