//! Lab billing decisions and single-attempt submission recovery. A local
//! ledger display is never checkout, fulfillment or retry authority.
use crate::enrollment::uuid;
use prost::Message;
use tinkle_sdk_schema::{methods::UNARY_REQUEST_LIMIT, proto as p};
use zeroize::Zeroizing;
pub mod checkout;
pub(crate) mod display;
pub mod refund;
pub mod submission;
pub(crate) mod validation;
mod workflow;
pub use workflow::*;

fn exact(name: &str, bytes: &[u8]) -> Result<(), DecisionError> {
    crate::service_catalog::mutation_response::exact_fields(name, bytes)
        .map_err(|_| DecisionError::Invalid)
}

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
    exact(".tinkle.v1.ClaimStoreCheckoutResponse", claim)?;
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
        || !validation::id(&intent.intent_id)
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

/// Decode the sanitized method result before the platform can merge competing
/// outcomes. A lookup uses different tags from the first submission.
pub fn verification_reply(
    bytes: &[u8],
    sku: &str,
    recovery: bool,
) -> Result<VerificationOutcome, DecisionError> {
    let (result, entitlements) = if recovery {
        exact(".tinkle.v1.GetPaymentResponse", bytes)?;
        let r = p::GetPaymentResponse::decode(bytes).map_err(|_| DecisionError::Invalid)?;
        let Some(p::get_payment_response::Outcome::Verification(v)) = r.outcome else {
            return Err(DecisionError::Invalid);
        };
        (Some(v), r.entitlements)
    } else {
        exact(".tinkle.v1.VerifyStorePurchaseResponse", bytes)?;
        let r =
            p::VerifyStorePurchaseResponse::decode(bytes).map_err(|_| DecisionError::Invalid)?;
        (r.result, r.entitlements)
    };
    verification_outcome(
        result.ok_or(DecisionError::Invalid)?,
        entitlements.ok_or(DecisionError::Invalid)?,
        sku,
    )
}

pub fn verification_outcome(
    result: p::StorePurchaseResult,
    entitlements: p::MyEntitlements,
    sku: &str,
) -> Result<VerificationOutcome, DecisionError> {
    use p::store_purchase_result::Outcome;
    if !validation::id(sku)
        || !validation::store_result(&result, Some(p::PaymentOrigin::Apple))
        || validation::coverage(&entitlements, &[])?.is_some_and(|end| {
            !std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .is_ok_and(|now| now.as_secs() < end as u64)
        })
    {
        return Err(DecisionError::Invalid);
    }
    match result.outcome {
        Some(Outcome::Pending(_)) => Ok(VerificationOutcome::Pending),
        Some(Outcome::NotCompleted(_)) => Ok(VerificationOutcome::NotCompleted),
        Some(Outcome::VerifiedPayment(p)) if p.product_id == sku => {
            Ok(VerificationOutcome::Verified)
        }
        _ => Err(DecisionError::Invalid),
    }
}

pub struct OriginalVerification {
    bytes: Zeroizing<Vec<u8>>,
    request_id: String,
    key: String,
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
    pub fn replay(&self, host: &impl ProtectedStore, failure: LookupFailure) -> Option<Vec<u8>> {
        if failure != LookupFailure::AuthoritativeMiss {
            return None;
        }
        let current = Zeroizing::new(host.original(&self.key).ok()??);
        (current == self.bytes).then(|| self.bytes.to_vec())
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
    if !validation::id(key) {
        return Err(DecisionError::Invalid);
    }
    if let Some(bytes) = host.original(key)? {
        if bytes.len() > UNARY_REQUEST_LIMIT {
            return Err(DecisionError::Storage);
        }
        let req = p::VerifyStorePurchaseRequest::decode(bytes.as_slice())
            .map_err(|_| DecisionError::Storage)?;
        if !uuid(&req.request_id)
            || req.intent_id.as_deref().is_some_and(|s| !validation::id(s))
            || intent_id.is_some() && req.intent_id != intent_id
            || !matches!(&req.evidence, Some(AppleSignedTransaction(jws)) if !jws.trim().is_empty())
            || req.encode_to_vec() != bytes
        {
            return Err(DecisionError::Storage);
        }
        return Ok(VerificationPlan::Recover(OriginalVerification {
            bytes: Zeroizing::new(bytes),
            request_id: req.request_id,
            key: key.into(),
        }));
    }
    if !uuid(&request_id)
        || signed.trim().is_empty()
        || intent_id.as_deref().is_some_and(|s| !validation::id(s))
    {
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
    fn reopened_checkout_reuses_only_valid_commands_and_never_relaunches() {
        struct Marker(std::path::PathBuf);
        impl ProtectedStore for Marker {
            fn original(&self, _: &str) -> Result<Option<Vec<u8>>, DecisionError> {
                unreachable!()
            }
            fn insert_original(&self, _: &str, _: &[u8]) -> Result<bool, DecisionError> {
                unreachable!()
            }
            fn consume_intent(&self, id: &str, token: &str) -> Result<bool, DecisionError> {
                assert_eq!(id, "intent");
                assert!(uuid(token));
                match std::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&self.0)
                {
                    Ok(_) => Ok(true),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                    Err(_) => Err(DecisionError::Storage),
                }
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let key = "d5bd87d0-f7f3-4532-9a76-5ea1e21a9714";
        let other = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
        let q = p::Invoice {
            invoice_id: "quote".into(),
            environment: 2,
            origin: 1,
            expires_at: 100,
            product_id: "sku".into(),
            amount: None,
        };
        for reserved in [false, true] {
            let path = dir.path().join(if reserved { "claim" } else { "reserve" });
            let snapshot = p::GetMyEntitlementsResponse {
                entitlements: Some(p::MyEntitlements {
                    environment: 2,
                    revision: 4,
                    checkout_unresolved: reserved,
                    reserved_checkout: reserved.then(|| q.clone()),
                    ..Default::default()
                }),
                checkout_fence: if reserved {
                    Default::default()
                } else {
                    vec![1].into()
                },
            }
            .encode_to_vec();
            let step = |now| checkout::step(&snapshot, "sku".into(), now, None).unwrap();
            let bytes = step(90).command(None, key.into()).unwrap();
            std::fs::write(&path, &bytes).unwrap();
            let reopened = std::fs::read(path).unwrap();
            assert_eq!(
                step(91).command(Some(reopened), other.into()).unwrap(),
                bytes
            );
            let incomplete = p::CreateInvoiceRequest {
                request_id: key.into(),
                purpose: None,
            }
            .encode_to_vec();
            assert!(matches!(
                step(91).command(Some(incomplete), other.into()),
                Err(DecisionError::Storage)
            ));
            if reserved {
                assert!(matches!(step(100), checkout::Step::Blocked));
                let replaced = p::Invoice {
                    expires_at: 101,
                    ..q.clone()
                }
                .encode_to_vec();
                assert!(matches!(
                    checkout::step(&snapshot, "sku".into(), 90, Some(&replaced)),
                    Ok(checkout::Step::Blocked)
                ));
            }
        }
        let claim = p::ClaimStoreCheckoutResponse {
            store_intent: Some(p::StorePurchaseIntent {
                intent_id: "intent".into(),
                expires_at: 105,
                binding: Some(p::store_purchase_intent::Binding::AppleAppAccountToken(
                    key.into(),
                )),
            }),
            updates: vec![],
        }
        .encode_to_vec();
        let open = || Marker(dir.path().join("consumed"));
        assert!(consume_claim(&claim, 100, 100, &open()).unwrap().is_none());
        assert!(consume_claim(&claim.repeat(2), 100, 90, &open()).is_err());
        assert_eq!(
            consume_claim(&claim, 100, 90, &open())
                .unwrap()
                .unwrap()
                .deadline,
            100
        );
        assert!(consume_claim(&claim, 100, 91, &open()).unwrap().is_none());
        assert!(consume_claim(&[], 100, 91, &open()).unwrap().is_none());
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
                .replay(&store, lookup_failure(failure.0, failure.1, failure.2))
                .is_none());
        }
        let miss = lookup_failure(5, None, false);
        assert!(original.replay(&store, miss) == Some(bytes));
        assert!(plan_verification(
            &store,
            "tx",
            id.into(),
            Some("different".into()),
            "second".into()
        )
        .is_err());
        store.0.replace(Some(vec![1]));
        assert!(original.replay(&store, miss).is_none());
        store.0.take();
        assert!(original.replay(&store, miss).is_none());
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
                    product_id: "order".into(),
                    amount: Some(p::PaymentAmount {
                        currency: "USD".into(),
                        minor_units: 100,
                    }),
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
        let mut changed = p::GetPaymentReceiptResponse::decode(&*bytes).unwrap();
        changed.settled_at += 1;
        assert!(first
            .submit(&store, None, &changed.encode_to_vec(), id.into())
            .is_err());
        changed.payment.as_mut().unwrap().amount = None;
        assert!(review(&changed.encode_to_vec(), Some(7))
            .next(None)
            .is_err());
        assert!(store.0.borrow().is_none());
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
