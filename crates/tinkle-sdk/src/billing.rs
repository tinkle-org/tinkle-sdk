//! Decisions for the lab Apple checkout. No networking, background retry or cache.
use crate::enrollment::uuid;
use prost::Message;
use tinkle_sdk_schema::{methods::UNARY_REQUEST_LIMIT, proto as p};
use zeroize::Zeroizing;
pub mod checkout;
pub mod refund;

#[derive(Debug, thiserror::Error)]
pub enum DecisionError {
    #[error("invalid billing input")]
    Invalid,
    #[error("protected billing record unavailable")]
    Storage,
}

/// Synchronous, principal/endpoint-scoped storage for a single billing operation.
pub trait ProtectedStore {
    fn original(&self, key: &str) -> Result<Option<Vec<u8>>, DecisionError>;
    fn insert_original(&self, key: &str, bytes: &[u8]) -> Result<bool, DecisionError>;
    /// Atomically consume the intent, then persist its account binding. A partial
    /// write must leave the intent consumed and return failure, not a launch.
    fn consume_intent(&self, id: &str, token: &str) -> Result<bool, DecisionError>;
}

pub struct AppleLaunch {
    pub intent_id: String,
    pub token: String,
    pub deadline: u64,
}

/// Only a fresh claim response, never a snapshot or the saved binding, is input.
pub fn consume_claim(
    claim: &[u8],
    reservation_deadline: u64,
    now: u64,
    host: &impl ProtectedStore,
) -> Result<Option<AppleLaunch>, DecisionError> {
    let claim = p::ClaimStoreCheckoutResponse::decode(claim).map_err(|_| DecisionError::Invalid)?;
    let Some(intent) = claim.store_intent else {
        return Ok(None);
    };
    let Some(p::store_purchase_intent::Binding::AppleAppAccountToken(token)) = intent.binding
    else {
        return Ok(None);
    };
    let deadline = reservation_deadline.min(u64::try_from(intent.expires_at).unwrap_or(0));
    if deadline <= now
        || intent.intent_id.is_empty()
        || !uuid(&token)
        || !host.consume_intent(&intent.intent_id, &token)?
    {
        return Ok(None);
    }
    Ok(Some(AppleLaunch {
        intent_id: intent.intent_id,
        token,
        deadline,
    }))
}

pub enum VerificationPlan {
    Submit(Vec<u8>),
    Recover(OriginalVerification),
}

#[derive(Debug, PartialEq, Eq)]
pub enum VerificationOutcome {
    Pending,
    NotCompleted,
    Verified,
}

pub fn verification_outcome(
    result: p::StorePurchaseResult,
    entitlements: p::MyEntitlements,
    sku: &str,
) -> Result<VerificationOutcome, DecisionError> {
    use p::store_purchase_result::Outcome;
    if entitlements.environment != p::PaymentEnvironment::Lab as i32 || entitlements.revision == 0 {
        return Err(DecisionError::Invalid);
    }
    match result.outcome {
        Some(Outcome::Pending(_)) => Ok(VerificationOutcome::Pending),
        Some(Outcome::NotCompleted(_)) => Ok(VerificationOutcome::NotCompleted),
        Some(Outcome::VerifiedPayment(p))
            if p.origin == p::PaymentOrigin::Apple as i32
                && p.environment == p::PaymentEnvironment::Lab as i32
                && p.state == p::PaymentState::Succeeded as i32
                && !p.payment_id.is_empty()
                && !sku.is_empty()
                && p.product_id == sku =>
        {
            Ok(VerificationOutcome::Verified)
        }
        _ => Err(DecisionError::Invalid),
    }
}

pub struct OriginalVerification {
    bytes: Zeroizing<Vec<u8>>,
    request_id: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LookupFailure {
    AuthoritativeMiss,
    Unresolved,
}

/// Only classify a received terminal RPC error from the keyed lookup itself.
pub fn lookup_failure(code: i32, raw: Option<i32>, unknown_outcome: bool) -> LookupFailure {
    let missing = syntra_core::ErrorCode::NotFound as i32;
    if !unknown_outcome && code == missing && raw.is_none_or(|r| r == missing) {
        LookupFailure::AuthoritativeMiss
    } else {
        LookupFailure::Unresolved
    }
}

impl OriginalVerification {
    pub fn lookup(&self) -> Vec<u8> {
        p::GetPaymentRequest {
            lookup: Some(
                p::get_payment_request::Lookup::VerifyStorePurchaseRequestId(
                    self.request_id.clone(),
                ),
            ),
        }
        .encode_to_vec()
    }
    pub fn replay(&self, failure: LookupFailure) -> Option<Vec<u8>> {
        (failure == LookupFailure::AuthoritativeMiss).then(|| self.bytes.to_vec())
    }
}

/// A newly signed redelivery is never substituted for the original evidence.
/// Only insert (never overwrite) before releasing the first submit decision.
pub fn plan_verification(
    host: &impl ProtectedStore,
    key: &str,
    request_id: String,
    intent_id: Option<String>,
    signed: String,
) -> Result<VerificationPlan, DecisionError> {
    use p::verify_store_purchase_request::Evidence::AppleSignedTransaction;
    if let Some(bytes) = host.original(key)? {
        if bytes.len() > UNARY_REQUEST_LIMIT {
            return Err(DecisionError::Storage);
        }
        let req = p::VerifyStorePurchaseRequest::decode(bytes.as_slice())
            .map_err(|_| DecisionError::Storage)?;
        if !uuid(&req.request_id)
            || req.intent_id.as_ref().is_some_and(String::is_empty)
            || !matches!(&req.evidence, Some(AppleSignedTransaction(jws)) if !jws.is_empty())
            || req.encode_to_vec() != bytes
        {
            return Err(DecisionError::Storage);
        }
        return Ok(VerificationPlan::Recover(OriginalVerification {
            bytes: Zeroizing::new(bytes),
            request_id: req.request_id,
        }));
    }
    if !uuid(&request_id) || signed.is_empty() || intent_id.as_ref().is_some_and(String::is_empty) {
        return Err(DecisionError::Invalid);
    }
    let req = p::VerifyStorePurchaseRequest {
        request_id,
        intent_id,
        evidence: Some(AppleSignedTransaction(signed)),
    };
    if req.encoded_len() > UNARY_REQUEST_LIMIT {
        return Err(DecisionError::Invalid);
    }
    let bytes = req.encode_to_vec();
    if !host.insert_original(key, &bytes)? {
        return Err(DecisionError::Storage);
    }
    Ok(VerificationPlan::Submit(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[derive(Default)]
    struct Store(RefCell<Option<Vec<u8>>>);
    impl ProtectedStore for Store {
        fn original(&self, _: &str) -> Result<Option<Vec<u8>>, DecisionError> {
            Ok(self.0.borrow().clone())
        }
        fn insert_original(&self, _: &str, bytes: &[u8]) -> Result<bool, DecisionError> {
            let mut slot = self.0.borrow_mut();
            if slot.is_some() {
                return Ok(false);
            }
            *slot = Some(bytes.into());
            Ok(true)
        }
        fn consume_intent(&self, _: &str, _: &str) -> Result<bool, DecisionError> {
            panic!("verification cannot launch")
        }
    }

    #[test]
    fn lost_response_recovers_by_original_uuid_and_only_replays_original_bytes() {
        let store = Store::default();
        let id = "d5bd87d0-f7f3-4532-9a76-5ea1e21a9714";
        let plan = |id: &str, intent, jws: &str| {
            plan_verification(&store, "tx", id.into(), intent, jws.into()).unwrap()
        };
        let VerificationPlan::Submit(bytes) = plan(id, Some("intent".into()), "first") else {
            panic!()
        };
        assert!(store.0.borrow().as_ref() == Some(&bytes));
        let VerificationPlan::Recover(original) = plan("unused", None, "new signature") else {
            panic!()
        };
        let lookup = p::GetPaymentRequest::decode(original.lookup().as_slice()).unwrap();
        assert_eq!(
            lookup.lookup,
            Some(p::get_payment_request::Lookup::VerifyStorePurchaseRequestId(id.into()))
        );
        for failure in [
            (14, None, true),
            (7, None, false),
            (5, None, true),
            (5, Some(99), false),
        ] {
            assert!(original
                .replay(lookup_failure(failure.0, failure.1, failure.2))
                .is_none());
        }
        assert!(original.replay(lookup_failure(5, None, false)) == Some(bytes));
    }

    #[test]
    fn refund_read_and_recovery_do_not_authorize_a_new_submission() {
        let store = Store::default();
        let id = "d5bd87d0-f7f3-4532-9a76-5ea1e21a9714";
        let receipt = |rev, refund_id| {
            p::GetPaymentReceiptResponse {
                settled_at: 9,
                payment: Some(p::Payment {
                    payment_id: "p".into(),
                    origin: 3,
                    environment: 2,
                    state: 2,
                    invoice_id: Some("i".into()),
                    revision: rev,
                    refund_id,
                    ..Default::default()
                }),
            }
            .encode_to_vec()
        };
        let bytes = receipt(7, None);
        let review = |bytes: &[u8], revision| {
            refund::Review::new(&store, "key".into(), "p", bytes, revision).unwrap()
        };
        assert!(review(&bytes, None)
            .submit(&store, None, &bytes, id.into())
            .is_err());
        let first = review(&bytes, Some(7));
        assert!(first
            .submit(&store, None, &receipt(8, None), id.into())
            .is_err());
        let original = first.submit(&store, None, &bytes, id.into()).unwrap();
        let miss = Some(LookupFailure::AuthoritativeMiss);
        assert!(matches!(
            review(&bytes, None).next(miss),
            Ok(refund::Next::Retry)
        ));
        let recovered = review(&bytes, Some(7));
        for failure in [None, Some(LookupFailure::Unresolved)] {
            assert!(recovered
                .submit(&store, failure, &bytes, String::new())
                .is_err());
        }
        assert_eq!(
            recovered
                .submit(&store, miss, &bytes, String::new())
                .unwrap(),
            original
        );
        assert!(review(&receipt(7, Some("linked".into())), Some(7))
            .next(miss)
            .is_err());
        store.0.borrow_mut().take();
        assert!(recovered
            .submit(&store, miss, &bytes, String::new())
            .is_err());
    }

    #[test]
    fn corrupt_protected_record_is_not_absence() {
        let store = Store(RefCell::new(Some(vec![0xff])));
        assert!(matches!(
            plan_verification(&store, "tx", String::new(), None, "new signature".into()),
            Err(DecisionError::Storage)
        ));
        assert_eq!(*store.0.borrow(), Some(vec![0xff]));
    }
}
