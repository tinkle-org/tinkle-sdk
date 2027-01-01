//! Native-only protected visual originals. No provider-supplied first-dispatch keys.
use super::*;
use crate::{ServerTrustFfi, TinkleClient};
use std::sync::Mutex;
use tinkle_sdk::photo_replacement::{self as core, ProfilePhotoOrigin, ProfilePhotoProgress};

#[derive(uniffi::Enum)]
pub enum VisualSlot {
    Profile,
    Room { id: i64 },
    Channel { id: i64 },
    Stickers,
}

#[derive(uniffi::Enum)]
pub enum VisualReplacement {
    Room {
        chat_id: i64,
        photo: ChatPhotoInput,
    },
    Channel {
        channel_id: i64,
        photo: ChatPhotoInput,
    },
    CreateSticker {
        kind: StickerAssetKind,
        source: StickerAssetInput,
    },
    UpdateSticker {
        asset_id: i64,
        expected_version: u64,
        source: Option<StickerAssetInput>,
        fallback_text: Option<String>,
    },
}

impl From<VisualReplacement> for VisualActionCommand {
    fn from(input: VisualReplacement) -> Self {
        match input {
            VisualReplacement::Room { chat_id, photo } => Self::EditChatPhoto {
                chat_id,
                operation_id: 0,
                photo,
            },
            VisualReplacement::Channel { channel_id, photo } => Self::EditChannelPhoto {
                channel_id,
                request_id: String::new(),
                photo,
            },
            VisualReplacement::CreateSticker { kind, source } => Self::CreateStickerAsset {
                request_id: String::new(),
                kind,
                source,
            },
            VisualReplacement::UpdateSticker {
                asset_id,
                expected_version,
                source,
                fallback_text,
            } => Self::UpdateStickerAsset {
                request_id: String::new(),
                asset_id,
                expected_version,
                source,
                fallback_text,
            },
        }
    }
}

#[derive(uniffi::Enum, Clone, Copy)]
pub enum VisualJobTarget {
    Room {
        chat_id: i64,
    },
    Channel {
        channel_id: i64,
    },
    CreateSticker,
    UpdateSticker {
        asset_id: i64,
        expected_version: u64,
    },
}

impl From<core::VisualJobTarget> for VisualJobTarget {
    fn from(target: core::VisualJobTarget) -> Self {
        match target {
            core::VisualJobTarget::Room(chat_id) => Self::Room { chat_id },
            core::VisualJobTarget::Channel(channel_id) => Self::Channel { channel_id },
            core::VisualJobTarget::CreateSticker => Self::CreateSticker,
            core::VisualJobTarget::UpdateSticker {
                asset_id,
                expected_version,
            } => Self::UpdateSticker {
                asset_id,
                expected_version,
            },
        }
    }
}

impl From<VisualJobTarget> for core::VisualJobTarget {
    fn from(target: VisualJobTarget) -> Self {
        match target {
            VisualJobTarget::Room { chat_id } => Self::Room(chat_id),
            VisualJobTarget::Channel { channel_id } => Self::Channel(channel_id),
            VisualJobTarget::CreateSticker => Self::CreateSticker,
            VisualJobTarget::UpdateSticker {
                asset_id,
                expected_version,
            } => Self::UpdateSticker {
                asset_id,
                expected_version,
            },
        }
    }
}

#[derive(uniffi::Record)]
pub struct ProtectedVisualJob {
    pub owner: i64,
    pub trust: ServerTrustFfi,
    pub host: String,
    pub port: u16,
    pub wire_epoch: String,
    pub database: String,
    pub incarnation: u64,
    pub job_id: String,
    pub target: VisualJobTarget,
    pub request: Vec<u8>,
}

#[derive(uniffi::Object)]
pub struct VisualJobWrite(Mutex<Option<core::VisualJobWrite>>);

#[uniffi::export]
impl VisualJobWrite {
    pub fn original(&self) -> Result<ProtectedVisualJob, FfiSendError> {
        let guard = self.0.lock().map_err(|_| FfiSendError::Storage)?;
        let write = guard.as_ref().ok_or(FfiSendError::Conflict)?;
        let origin = write.origin()?;
        Ok(ProtectedVisualJob {
            owner: origin.owner,
            trust: ServerTrustFfi {
                server_public_key: origin.trust.server_public_key.to_vec(),
                server_key_id: origin.trust.server_key_id,
                scope: origin.trust.scope.clone(),
            },
            host: origin.endpoint.0.into(),
            port: origin.endpoint.1,
            wire_epoch: origin.wire_epoch.into(),
            database: origin.database.into(),
            incarnation: origin.incarnation,
            job_id: write.job_id().into(),
            target: write.target().into(),
            request: write.request().into(),
        })
    }

    pub fn take_intent(&self) -> Result<Arc<VisualJobIntent>, FfiSendError> {
        let write = self
            .0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .take()
            .ok_or(FfiSendError::Conflict)?;
        Ok(VisualJobIntent::wrap(write.into_intent()))
    }
}

#[derive(uniffi::Object)]
pub struct VisualJobIntent(Mutex<Option<core::VisualJobIntent>>);

/// A status can disclose a historical asset selection without authorizing a file or catalog read.
#[derive(uniffi::Record)]
pub struct VisualJobSnapshot {
    pub token: String,
    pub revision: i64,
    pub state: PhotoOperationState,
    pub asset_id: Option<i64>,
    pub asset_version: Option<u64>,
}

impl VisualJobIntent {
    fn wrap(intent: core::VisualJobIntent) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Some(intent))))
    }

    fn take(&self) -> Result<core::VisualJobIntent, FfiSendError> {
        self.0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .take()
            .ok_or(FfiSendError::Conflict)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl VisualJobIntent {
    pub fn snapshot(&self) -> Result<VisualJobSnapshot, FfiSendError> {
        let value = self
            .0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .as_ref()
            .ok_or(FfiSendError::Conflict)?
            .snapshot()?;
        Ok(VisualJobSnapshot {
            token: value.token,
            revision: value.revision,
            state: value.state.into(),
            asset_id: value.asset.map(|a| a.asset_id),
            asset_version: value.asset.map(|a| a.asset_version),
        })
    }

    pub fn state(&self) -> Result<PhotoOperationState, FfiSendError> {
        Ok(self
            .0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .as_ref()
            .ok_or(FfiSendError::Conflict)?
            .state()
            .into())
    }

    pub fn revision(&self) -> Result<i64, FfiSendError> {
        Ok(self
            .0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .as_ref()
            .ok_or(FfiSendError::Conflict)?
            .revision())
    }

    pub async fn attempt(&self) -> Result<PhotoOperationState, FfiSendError> {
        Ok(self.take()?.attempt().await?.into())
    }
    pub async fn check(&self) -> Result<PhotoOperationState, FfiSendError> {
        Ok(self.take()?.check().await?.into())
    }
    pub async fn cancel(&self) -> Result<PhotoOperationState, FfiSendError> {
        Ok(self.take()?.cancel().await?.into())
    }
    pub async fn discard(&self) -> Result<(), FfiSendError> {
        Ok(self.take()?.discard().await?)
    }
    pub async fn dismiss(&self) -> Result<(), FfiSendError> {
        Ok(self.take()?.dismiss().await?)
    }
}

impl TinkleClient {
    async fn restore_visual_job(
        &self,
        record: ProtectedVisualJob,
        progress: Option<ProfilePhotoProgress>,
    ) -> Result<Arc<VisualJobIntent>, FfiSendError> {
        let trust = record
            .trust
            .core()
            .map_err(|_| FfiSendError::ScopeChanged)?;
        let origin = ProfilePhotoOrigin {
            owner: record.owner,
            trust: &trust,
            endpoint: (&record.host, record.port),
            wire_epoch: &record.wire_epoch,
            database: &record.database,
            incarnation: record.incarnation,
        };
        let intent = self
            .core_client()
            .sending()
            .restore_visual_job(
                origin,
                record.target.into(),
                record.job_id,
                record.request,
                progress,
            )
            .await?;
        Ok(VisualJobIntent::wrap(intent))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn verify_empty_visual_slot(
        &self,
        origin: crate::authored_sends::ProtectedAuthoredOrigin,
        slot: VisualSlot,
    ) -> Result<(), FfiSendError> {
        let trust = origin
            .trust
            .core()
            .map_err(|_| FfiSendError::InvalidRequest)?;
        let slot = match slot {
            VisualSlot::Profile => core::VisualSlot::Profile,
            VisualSlot::Room { id } => core::VisualSlot::Room(id),
            VisualSlot::Channel { id } => core::VisualSlot::Channel(id),
            VisualSlot::Stickers => core::VisualSlot::Stickers,
        };
        let origin = ProfilePhotoOrigin {
            owner: origin.owner,
            trust: &trust,
            endpoint: (&origin.host, origin.port),
            wire_epoch: &origin.wire_epoch,
            database: &origin.database,
            incarnation: origin.incarnation,
        };
        self.core_client()
            .sending()
            .verify_empty_visual_slot(origin, slot)
            .await?;
        Ok(())
    }

    pub async fn prepare_room_photo(
        &self,
        owner: i64,
        room_id: i64,
        channel: bool,
        preparation: String,
    ) -> Result<Arc<VisualJobWrite>, FfiSendError> {
        let write = self
            .core_client()
            .sending()
            .prepare_room_photo(owner, room_id, channel, preparation)
            .await?;
        Ok(Arc::new(VisualJobWrite(Mutex::new(Some(write)))))
    }

    pub async fn upload_sticker_image(
        &self,
        owner: i64,
        key: String,
        bytes: Vec<u8>,
        emoji: String,
        control: Arc<crate::TransferControl>,
    ) -> Result<StickerAssetInput, FfiSendError> {
        if emoji.len() > 64 {
            return Err(FfiSendError::InvalidRequest);
        }
        let mut wait = control
            .begin(crate::FfiTransferPhase::Uploading)
            .map_err(|error| FfiSendError::Rpc { error })?;
        let size = bytes.len() as u64;
        let result = self
            .core_client()
            .sending()
            .upload_sticker_image(owner, key, bytes, control.token())
            .await;
        wait.finish(result.is_ok(), Some(size));
        let (file_id, width, height) = result?;
        Ok(StickerAssetInput {
            file_id,
            width,
            height,
            format: StickerAssetFormat::Png,
            emoji,
            thumbnail: None,
        })
    }

    pub async fn prepare_visual_job(
        &self,
        owner: i64,
        replacement: VisualReplacement,
    ) -> Result<Arc<VisualJobWrite>, FfiSendError> {
        let command = VisualActionCommand::from(replacement);
        let write = self
            .core_client()
            .sending()
            .prepare_visual_job(owner, command.into())
            .await?;
        Ok(Arc::new(VisualJobWrite(Mutex::new(Some(write)))))
    }

    pub async fn reopen_visual_job(
        &self,
        record: ProtectedVisualJob,
    ) -> Result<Arc<VisualJobIntent>, FfiSendError> {
        self.restore_visual_job(record, None).await
    }

    /// Only independently proven originals from a drained writer. Never a missing mirror.
    pub async fn adopt_visual_job(
        &self,
        record: ProtectedVisualJob,
        progress: ProtectedPhotoProgress,
    ) -> Result<Arc<VisualJobIntent>, FfiSendError> {
        let progress = match progress {
            ProtectedPhotoProgress::Unconfirmed => ProfilePhotoProgress::Unconfirmed,
            ProtectedPhotoProgress::Pending { revision } => ProfilePhotoProgress::Pending(revision),
            ProtectedPhotoProgress::Processing { revision } => {
                ProfilePhotoProgress::Processing(revision)
            }
        };
        self.restore_visual_job(record, Some(progress)).await
    }
}
