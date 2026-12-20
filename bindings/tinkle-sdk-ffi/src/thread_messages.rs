//! Errors returned when selecting a thread on a scoped chat.
use crate::FfiError;
use tinkle_sdk::thread_messages as core;

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum ThreadReadError {
    #[error("invalid thread owner, conversation, root or page")]
    InvalidRequest,
    #[error("thread owner does not match the active account")]
    OwnerMismatch,
    #[error("thread read scope changed")]
    ScopeChanged,
    #[error("invalid thread response")]
    InvalidResponse,
    #[error("thread read cancelled")]
    Cancelled,
    #[error("thread read failed: {error}")]
    Client { error: FfiError },
}

impl From<core::ThreadReadError> for ThreadReadError {
    fn from(error: core::ThreadReadError) -> Self {
        use core::ThreadReadError as E;
        match error {
            E::InvalidRequest => Self::InvalidRequest,
            E::OwnerMismatch => Self::OwnerMismatch,
            E::ScopeChanged => Self::ScopeChanged,
            E::InvalidResponse => Self::InvalidResponse,
            E::Cancelled => Self::Cancelled,
            E::Client(error) => Self::Client {
                error: error.into(),
            },
        }
    }
}
