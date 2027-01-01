use super::{progress::transfer_failure, FfiTransferPhase, TransferControl};
use crate::{FfiError, TinkleClient};
use std::sync::Arc;
use tinkle_sdk::ChatId;

#[derive(uniffi::Enum)]
pub enum MediaReference {
    Message { chat: ChatId, message_id: i64 },
    ProfilePhoto { user_id: i64, photo_id: i64 },
    RoomPhoto { room_id: i64, photo_id: i64 },
    Sticker { asset_id: i64, version: u64 },
    Daily { daily_id: i64, file_id: i64 },
    Post { post_id: i64, file_id: i64 },
}

impl From<MediaReference> for tinkle_sdk::MediaReference {
    fn from(reference: MediaReference) -> Self {
        match reference {
            MediaReference::Message { chat, message_id } => Self::Message { chat, message_id },
            MediaReference::ProfilePhoto { user_id, photo_id } => {
                Self::ProfilePhoto { user_id, photo_id }
            }
            MediaReference::RoomPhoto { room_id, photo_id } => {
                Self::RoomPhoto { room_id, photo_id }
            }
            MediaReference::Sticker { asset_id, version } => Self::Sticker { asset_id, version },
            MediaReference::Daily { daily_id, file_id } => Self::Daily { daily_id, file_id },
            MediaReference::Post { post_id, file_id } => Self::Post { post_id, file_id },
        }
    }
}

#[derive(uniffi::Object)]
pub struct MediaLease {
    inner: Arc<tinkle_sdk::MediaLease>,
}

#[uniffi::export(async_runtime = "tokio")]
impl MediaLease {
    pub fn uri(&self) -> String {
        self.inner.uri().into()
    }
    pub fn video(&self) -> bool {
        self.inner.video()
    }
    pub fn is_current(&self) -> bool {
        self.inner.is_current()
    }
    pub fn stop(&self) {
        self.inner.stop();
    }

    /// Native renderer only. The app-facing source is the URI, not this private location.
    pub async fn claim(&self, uri: String) -> Result<String, FfiError> {
        self.inner
            .claim(&uri)
            .await
            .map_err(transfer_failure)?
            .into_os_string()
            .into_string()
            .map_err(|_| FfiError::Storage("media unavailable".into()))
    }
    pub async fn wait_for_invalidation(&self) -> Result<(), FfiError> {
        self.inner
            .wait_for_invalidation()
            .await
            .map_err(transfer_failure)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn open_media(
        &self,
        owner: i64,
        reference: MediaReference,
        control: Arc<TransferControl>,
    ) -> Result<Arc<MediaLease>, FfiError> {
        let mut wait = control.begin(FfiTransferPhase::Downloading)?;
        let result = self
            .core_client()
            .open_media(owner, reference.into(), control.token())
            .await;
        wait.finish(
            result.is_ok(),
            result.as_ref().ok().map(|lease| lease.size()),
        );
        Ok(Arc::new(MediaLease {
            inner: result.map_err(transfer_failure)?,
        }))
    }

    pub async fn download_media(
        &self,
        owner: i64,
        reference: MediaReference,
        control: Arc<TransferControl>,
    ) -> Result<(), FfiError> {
        let mut wait = control.begin(FfiTransferPhase::Downloading)?;
        let result = self
            .core_client()
            .download_media(owner, reference.into(), control.token())
            .await;
        wait.finish(result.is_ok(), result.as_ref().ok().copied());
        result.map(|_| ()).map_err(transfer_failure)
    }

    pub async fn trim_media_cache(&self, owner: i64, max_bytes: u64) -> Result<u64, FfiError> {
        self.core_client()
            .trim_media_cache(owner, max_bytes)
            .await
            .map_err(transfer_failure)
    }
}
