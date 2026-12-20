//! Thread selection errors.

#[cfg(test)]
mod fixture;
#[cfg(test)]
pub(crate) use fixture::ThreadPage;

/// A thread selection must have a valid root and retain the original chat scope.
#[derive(Debug, thiserror::Error)]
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
    #[error(transparent)]
    Client(#[from] crate::TinkleError),
}
