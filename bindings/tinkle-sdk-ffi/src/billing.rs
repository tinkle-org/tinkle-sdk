//! Native-only decisions; no evidence or RPC diagnostics in bridge-facing errors.
use crate::FfiError;
use std::sync::Arc;
use tinkle_sdk::billing as core;
mod decisions;
mod workflow;
pub use decisions::*;
pub use workflow::*;

#[uniffi::export(with_foreign)]
pub trait BillingSecureStore: Send + Sync {
    fn read_original(&self, key: String) -> Result<Option<Vec<u8>>, FfiError>;
    fn insert_original(&self, key: String, bytes: Vec<u8>) -> Result<bool, FfiError>;
    fn consume_intent(&self, intent_id: String, token: String) -> Result<bool, FfiError>;
}

struct Host(Arc<dyn BillingSecureStore>);

#[derive(uniffi::Enum)]
pub enum BillingReply {
    Submission,
    Recovery,
}

#[derive(uniffi::Enum)]
pub enum BillingOutcome {
    Pending,
    NotCompleted,
    Verified,
}

#[uniffi::export]
pub fn billing_verification_outcome(
    reply: BillingReply,
    bytes: Vec<u8>,
    sku: String,
) -> Result<BillingOutcome, FfiError> {
    Ok(
        match core::verification_reply(&bytes, &sku, matches!(reply, BillingReply::Recovery))
            .map_err(error)?
        {
            core::VerificationOutcome::Pending => BillingOutcome::Pending,
            core::VerificationOutcome::NotCompleted => BillingOutcome::NotCompleted,
            core::VerificationOutcome::Verified => BillingOutcome::Verified,
        },
    )
}
impl core::ProtectedStore for Host {
    fn original(&self, key: &str) -> Result<Option<Vec<u8>>, core::DecisionError> {
        self.0
            .read_original(key.into())
            .map_err(|_| core::DecisionError::Storage)
    }
    fn insert_original(&self, key: &str, bytes: &[u8]) -> Result<bool, core::DecisionError> {
        self.0
            .insert_original(key.into(), bytes.into())
            .map_err(|_| core::DecisionError::Storage)
    }
    fn consume_intent(&self, id: &str, token: &str) -> Result<bool, core::DecisionError> {
        self.0
            .consume_intent(id.into(), token.into())
            .map_err(|_| core::DecisionError::Storage)
    }
}

fn error(e: core::DecisionError) -> FfiError {
    match e {
        core::DecisionError::Invalid => FfiError::Codec(e.to_string()),
        core::DecisionError::Storage => FfiError::Storage(e.to_string()),
    }
}

#[derive(uniffi::Record)]
pub struct BillingAppleLaunch {
    pub intent_id: String,
    pub token: String,
    pub deadline: u64,
}

#[uniffi::export]
pub fn billing_consume_claim(
    claim: Vec<u8>,
    reservation_deadline: u64,
    now: u64,
    host: Arc<dyn BillingSecureStore>,
) -> Result<Option<BillingAppleLaunch>, FfiError> {
    Ok(
        core::consume_claim(&claim, reservation_deadline, now, &Host(host))
            .map_err(error)?
            .map(|permit| BillingAppleLaunch {
                intent_id: permit.intent_id,
                token: permit.token,
                deadline: permit.deadline,
            }),
    )
}

fn classify(e: &FfiError) -> core::LookupFailure {
    match e {
        FfiError::Rpc {
            code,
            raw_code,
            unknown_outcome,
            ..
        } => core::lookup_failure(*code, *raw_code, *unknown_outcome),
        _ => core::LookupFailure::Unresolved,
    }
}

#[uniffi::export]
pub fn billing_lookup_is_authoritative_miss(failure: FfiError) -> bool {
    classify(&failure) == core::LookupFailure::AuthoritativeMiss
}

#[derive(uniffi::Enum)]
pub enum BillingVerificationPlan {
    Submit {
        request: Vec<u8>,
    },
    Recover {
        original: Arc<BillingOriginalVerification>,
    },
}

#[derive(uniffi::Object)]
pub struct BillingOriginalVerification(core::OriginalVerification, Host);

#[uniffi::export]
impl BillingOriginalVerification {
    pub fn lookup(&self) -> Vec<u8> {
        self.0.lookup()
    }
    pub fn exact_retry(&self, failure: FfiError) -> Result<Vec<u8>, FfiError> {
        self.0.replay(&self.1, classify(&failure)).ok_or(failure)
    }
}

#[uniffi::export]
pub fn billing_plan_verification(
    host: Arc<dyn BillingSecureStore>,
    transaction_key: String,
    request_id: String,
    intent_id: Option<String>,
    signed_transaction: String,
) -> Result<BillingVerificationPlan, FfiError> {
    let host = Host(host);
    match core::plan_verification(
        &host,
        &transaction_key,
        request_id,
        intent_id,
        signed_transaction,
    )
    .map_err(error)?
    {
        core::VerificationPlan::Submit(request) => Ok(BillingVerificationPlan::Submit { request }),
        core::VerificationPlan::Recover(original) => Ok(BillingVerificationPlan::Recover {
            original: Arc::new(BillingOriginalVerification(original, host)),
        }),
    }
}
