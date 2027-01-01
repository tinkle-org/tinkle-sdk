use crate::{FfiError, TinkleClient};
use std::sync::Arc;
use tinkle_sdk::{FileTransfer, LocalTransfers, TransferPhase};

#[uniffi::remote(Enum)]
enum TransferPhase {
    Starting,
    Uploading,
    Downloading,
    Completing,
    AbortUnconfirmed,
    Aborted,
    Expired,
    Complete,
}

#[uniffi::remote(Record)]
struct FileTransfer {
    id: String,
    revision: i64,
    upload: bool,
    phase: TransferPhase,
    confirmed_bytes: i64,
    total_bytes: i64,
    representation_revision: Option<u64>,
    available: bool,
    can_abort: bool,
}

#[uniffi::remote(Record)]
struct LocalTransfers {
    revision: i64,
    transfers: Vec<FileTransfer>,
}

#[derive(uniffi::Object)]
pub struct TransferSubscription {
    inner: tinkle_sdk::TransferSubscription,
}

#[uniffi::export(async_runtime = "tokio")]
impl TransferSubscription {
    pub async fn next(&self) -> Result<Option<i64>, FfiError> {
        Ok(self.inner.next().await?)
    }
    pub fn stop(&self) {
        self.inner.stop();
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_transfers(&self, owner: i64) -> Result<LocalTransfers, FfiError> {
        Ok(self.core_client().local_transfers(owner).await?)
    }
    pub async fn subscribe_transfers(
        &self,
        owner: i64,
    ) -> Result<Arc<TransferSubscription>, FfiError> {
        Ok(Arc::new(TransferSubscription {
            inner: self.core_client().subscribe_transfers(owner).await?,
        }))
    }

    pub async fn check_file_upload(
        &self,
        owner: i64,
        id: String,
    ) -> Result<FileTransfer, FfiError> {
        self.core_client()
            .check_file_upload(owner, id)
            .await
            .map_err(transfer_failure)
    }

    pub async fn abort_file_upload(
        &self,
        owner: i64,
        id: String,
        revision: i64,
    ) -> Result<FileTransfer, FfiError> {
        self.core_client()
            .abort_file_upload(owner, id, revision)
            .await
            .map_err(transfer_failure)
    }
}

pub(super) fn transfer_failure(e: tinkle_sdk::TinkleError) -> FfiError {
    let mut result = FfiError::from(e);
    match &mut result {
        FfiError::Rpc {
            diagnostic: text, ..
        }
        | FfiError::Network(text)
        | FfiError::Auth(text)
        | FfiError::Retryable(text)
        | FfiError::Storage(text)
        | FfiError::Internal(text)
        | FfiError::Sync(text)
        | FfiError::Codec(text) => *text = "file transfer unavailable".into(),
        _ => {}
    }
    result
}
