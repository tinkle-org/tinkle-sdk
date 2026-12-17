//! Typed local account invalidations.
use crate::{FfiError, TinkleClient};
use std::sync::Arc;
pub use tinkle_sdk::AccountRevision;

/// Independent local clocks for the owner's account snapshots.
#[uniffi::remote(Record)]
struct AccountRevision {
    directory: i64,
    preferences: i64,
}

/// An independent observer of one account and cache incarnation.
#[derive(uniffi::Object)]
pub struct AccountRevisionSubscription {
    inner: tinkle_sdk::AccountRevisionSubscription,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Observe local directory and preference changes without connecting.
    pub async fn subscribe_account_revisions(
        &self,
        owner: i64,
    ) -> Result<Arc<AccountRevisionSubscription>, FfiError> {
        Ok(Arc::new(AccountRevisionSubscription {
            inner: self
                .core_client()
                .subscribe_account_revisions(owner)
                .await?,
        }))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl AccountRevisionSubscription {
    /// Pull the current clocks, then coalesced changes. None is terminal.
    pub async fn next(&self) -> Result<Option<AccountRevision>, FfiError> {
        Ok(self.inner.next().await?)
    }

    /// Wake a pending pull and stop only this observer.
    pub fn stop(&self) {
        self.inner.stop();
    }
}
