use super::{classify, core, error, BillingSecureStore, FfiError, Host};
use core::{checkout, refund};
#[cfg(test)]
use prost::Message;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
#[cfg(test)]
use tinkle_sdk_schema::proto as p;

#[derive(uniffi::Enum)]
pub enum BillingCheckoutStep {
    Blocked,
    Reserve { body: Vec<u8> },
    Claim { body: Vec<u8>, deadline: u64 },
}

#[uniffi::export]
pub fn billing_checkout_command(
    step: BillingCheckoutStep,
    original: Option<Vec<u8>>,
    candidate_id: String,
) -> Result<Vec<u8>, FfiError> {
    let step = match step {
        BillingCheckoutStep::Blocked => checkout::Step::Blocked,
        BillingCheckoutStep::Reserve { body } => checkout::Step::Reserve(body),
        BillingCheckoutStep::Claim { body, deadline } => checkout::Step::Claim { body, deadline },
    };
    step.command(original, candidate_id).map_err(error)
}
#[uniffi::export]
pub fn billing_checkout_step(
    snapshot: Vec<u8>,
    sku: String,
    now: u64,
    created_invoice: Option<Vec<u8>>,
) -> Result<BillingCheckoutStep, FfiError> {
    Ok(
        match checkout::step(&snapshot, sku, now, created_invoice.as_deref()).map_err(error)? {
            checkout::Step::Blocked => BillingCheckoutStep::Blocked,
            checkout::Step::Reserve(body) => BillingCheckoutStep::Reserve { body },
            checkout::Step::Claim { body, deadline } => {
                BillingCheckoutStep::Claim { body, deadline }
            }
        },
    )
}

#[derive(uniffi::Object)]
pub struct BillingRefundReview {
    review: refund::Review,
    host: Host,
    consumed: AtomicBool,
}

#[uniffi::export]
pub fn billing_review_refund(
    host: Arc<dyn BillingSecureStore>,
    key: String,
    payment_id: String,
    receipt: Vec<u8>,
    confirmed_revision: Option<u64>,
) -> Result<Arc<BillingRefundReview>, FfiError> {
    let host = Host(host);
    let review = refund::Review::new(&host, key, &payment_id, &receipt, confirmed_revision)
        .map_err(error)?;
    Ok(Arc::new(BillingRefundReview {
        review,
        host,
        consumed: AtomicBool::new(false),
    }))
}

#[derive(uniffi::Enum)]
pub enum BillingRefundNext {
    Ready,
    Retry,
    Recheck,
}
#[derive(uniffi::Enum)]
pub enum BillingRefundStatus {
    Pending,
    Refunded,
    Failed,
}

#[uniffi::export]
impl BillingRefundReview {
    pub fn lookup(&self) -> Option<Vec<u8>> {
        self.review.lookup()
    }
    pub fn next(&self, lookup_error: Option<FfiError>) -> Result<BillingRefundNext, FfiError> {
        Ok(
            match self
                .review
                .next(lookup_error.as_ref().map(classify))
                .map_err(|e| lookup_error.unwrap_or_else(|| error(e)))?
            {
                refund::Next::Ready => BillingRefundNext::Ready,
                refund::Next::Retry => BillingRefundNext::Retry,
                refund::Next::Recheck => BillingRefundNext::Recheck,
            },
        )
    }
    pub fn prepare_submission(
        &self,
        fresh_receipt: Vec<u8>,
        lookup_error: Option<FfiError>,
        request_id: String,
    ) -> Result<Vec<u8>, FfiError> {
        if self.consumed.swap(true, Ordering::AcqRel) {
            return Err(error(core::DecisionError::Invalid));
        }
        self.review
            .submit(
                &self.host,
                lookup_error.as_ref().map(classify),
                &fresh_receipt,
                request_id,
            )
            .inspect_err(|_| self.consumed.store(false, Ordering::Release))
            .map_err(error)
    }
    /// Both CreateRefund and GetRefund carry the same refund in field one.
    pub fn status(&self, response: Vec<u8>) -> Result<BillingRefundStatus, FfiError> {
        Ok(match self.review.status_reply(&response).map_err(error)? {
            refund::Status::Pending => BillingRefundStatus::Pending,
            refund::Status::Succeeded => BillingRefundStatus::Refunded,
            refund::Status::Failed => BillingRefundStatus::Failed,
        })
    }
}

#[test]
fn rejected_submission_can_be_corrected_but_success_is_final() {
    struct Store;
    impl BillingSecureStore for Store {
        fn read_original(&self, _: String) -> Result<Option<Vec<u8>>, FfiError> {
            Ok(None)
        }
        fn insert_original(&self, _: String, _: Vec<u8>) -> Result<bool, FfiError> {
            Ok(true)
        }
        fn consume_intent(&self, _: String, _: String) -> Result<bool, FfiError> {
            unreachable!()
        }
    }
    let receipt = |revision| {
        p::GetPaymentReceiptResponse {
            settled_at: 9,
            payment: Some(p::Payment {
                payment_id: "p".into(),
                product_id: "order".into(),
                amount: Some(p::PaymentAmount {
                    currency: "USD".into(),
                    minor_units: 100,
                }),
                origin: p::PaymentOrigin::OtherInvoice.into(),
                environment: p::PaymentEnvironment::Lab.into(),
                state: p::PaymentState::Succeeded.into(),
                invoice_id: Some("i".into()),
                revision,
                ..Default::default()
            }),
        }
        .encode_to_vec()
    };
    let review = billing_review_refund(
        Arc::new(Store),
        "key".into(),
        "p".into(),
        receipt(7),
        Some(7),
    )
    .unwrap();
    let submit = |rev, failure| {
        review.prepare_submission(
            receipt(rev),
            failure,
            "d5bd87d0-f7f3-4532-9a76-5ea1e21a9714".into(),
        )
    };
    assert!(submit(8, None).is_err());
    assert!(submit(7, Some(FfiError::Codec("bad lookup".into()))).is_err());
    assert!(submit(7, None).is_ok());
    assert!(submit(7, None).is_err());
}
