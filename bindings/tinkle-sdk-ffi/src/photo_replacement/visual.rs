//! Completed upload declarations, not file grants. No inline previews or journal payloads.
use crate::{FfiOutgoingState, FfiSendError, FfiThumbnailSource, TinkleClient};
use tinkle_sdk::photo_replacement::VisualAction;
use tinkle_sdk_schema::proto as p;

/// Preserve the caller's choice of shorthand or full photo source.
#[derive(Clone, Copy, uniffi::Enum)]
pub enum ChatPhotoInput {
    File {
        file_id: i64,
    },
    Photo {
        file_id: i64,
        thumbnail: Option<FfiThumbnailSource>,
    },
}

#[derive(Clone, Copy, uniffi::Enum)]
pub enum ProfilePhotoFormat {
    Png,
    Webp,
}

/// Declares a static STRICT_LOSSLESS v1 upload.
#[derive(Clone, Copy, uniffi::Record)]
pub struct ProfilePhotoInput {
    pub file_id: i64,
    pub width: u32,
    pub height: u32,
    pub format: ProfilePhotoFormat,
    pub thumbnail: Option<FfiThumbnailSource>,
}

#[derive(Clone, uniffi::Enum)]
pub enum StickerAssetKind {
    Sticker,
    CustomEmoji { fallback_text: String },
}

#[derive(Clone, Copy, uniffi::Enum)]
pub enum StickerAssetFormat {
    Png,
    Webp,
    AnimatedWebp { duration_ms: u64, frame_count: u32 },
}

/// Declares a STRICT_LOSSLESS v1 sticker or custom emoji upload.
#[derive(Clone, uniffi::Record)]
pub struct StickerAssetInput {
    pub file_id: i64,
    pub width: u32,
    pub height: u32,
    pub format: StickerAssetFormat,
    pub emoji: String,
    pub thumbnail: Option<FfiThumbnailSource>,
}

#[derive(Clone, uniffi::Enum)]
pub enum VisualActionCommand {
    EditChatPhoto {
        chat_id: i64,
        operation_id: i64,
        photo: ChatPhotoInput,
    },
    EditChannelPhoto {
        channel_id: i64,
        request_id: String,
        photo: ChatPhotoInput,
    },
    SetProfilePhoto {
        request_id: String,
        expected_revision: u64,
        source: ProfilePhotoInput,
    },
    CreateStickerAsset {
        request_id: String,
        kind: StickerAssetKind,
        source: StickerAssetInput,
    },
    UpdateStickerAsset {
        request_id: String,
        asset_id: i64,
        expected_version: u64,
        source: Option<StickerAssetInput>,
        fallback_text: Option<String>,
    },
}

fn thumbnail(t: FfiThumbnailSource) -> p::ThumbnailSource {
    p::ThumbnailSource {
        file_id: t.file_id,
        width: t.width,
        height: t.height,
    }
}

fn strict_lossless() -> p::MediaValidation {
    p::MediaValidation {
        profile: p::MediaValidationProfile::StrictLossless as i32,
        version: 1,
    }
}

impl From<ChatPhotoInput> for p::ChatPhotoSource {
    fn from(photo: ChatPhotoInput) -> Self {
        use p::chat_photo_source::Input;
        let input = match photo {
            ChatPhotoInput::File { file_id } => Input::FileId(file_id),
            ChatPhotoInput::Photo {
                file_id,
                thumbnail: t,
            } => Input::Photo(p::PhotoSource {
                file_id,
                thumbnail: t.map(thumbnail),
                ..Default::default()
            }),
        };
        Self { input: Some(input) }
    }
}

impl From<ProfilePhotoInput> for p::ProfilePhotoSource {
    fn from(photo: ProfilePhotoInput) -> Self {
        let format = match photo.format {
            ProfilePhotoFormat::Png => p::ImageFormat::Png,
            ProfilePhotoFormat::Webp => p::ImageFormat::Webp,
        };
        Self {
            file_id: photo.file_id,
            metadata: Some(p::ImageMetadata {
                width: photo.width,
                height: photo.height,
                format: format as i32,
                animated: false,
                validation: Some(strict_lossless()),
            }),
            thumbnail: photo.thumbnail.map(thumbnail),
            inline_preview: None,
        }
    }
}

impl From<StickerAssetInput> for p::StickerAssetSource {
    fn from(asset: StickerAssetInput) -> Self {
        use StickerAssetFormat::*;
        let (format, duration_ms, frame_count) = match asset.format {
            Png => (p::StickerFormat::Png, None, None),
            Webp => (p::StickerFormat::Webp, None, None),
            AnimatedWebp {
                duration_ms,
                frame_count,
            } => (p::StickerFormat::Webp, Some(duration_ms), Some(frame_count)),
        };
        Self {
            file_id: asset.file_id,
            metadata: Some(p::StickerMetadata {
                width: asset.width,
                height: asset.height,
                emoji: asset.emoji,
                format: format as i32,
                animated: duration_ms.is_some(),
                duration_ms,
                frame_count,
                validation: Some(strict_lossless()),
            }),
            thumbnail: asset.thumbnail.map(thumbnail),
            inline_preview: None,
        }
    }
}

impl From<VisualActionCommand> for VisualAction {
    fn from(command: VisualActionCommand) -> Self {
        use VisualActionCommand::*;
        match command {
            EditChatPhoto {
                chat_id,
                operation_id,
                photo,
            } => Self::EditChatPhoto(p::EditChatPhotoRequest {
                chat_id,
                operation_id,
                photo: Some(photo.into()),
            }),
            EditChannelPhoto {
                channel_id,
                request_id,
                photo,
            } => Self::EditChannelPhoto(p::EditPhotoRequest {
                channel_id,
                request_id,
                photo: Some(photo.into()),
            }),
            SetProfilePhoto {
                request_id,
                expected_revision,
                source,
            } => Self::SetProfilePhoto(p::SetProfilePhotoRequest {
                request_id,
                expected_revision,
                source: Some(source.into()),
            }),
            CreateStickerAsset {
                request_id,
                kind,
                source,
            } => {
                let (kind, fallback_text) = match kind {
                    StickerAssetKind::Sticker => (p::StickerKind::Sticker, String::new()),
                    StickerAssetKind::CustomEmoji { fallback_text } => {
                        (p::StickerKind::CustomEmoji, fallback_text)
                    }
                };
                Self::CreateStickerAsset(p::CreateStickerAssetRequest {
                    request_id,
                    kind: kind as i32,
                    fallback_text,
                    source: Some(source.into()),
                })
            }
            UpdateStickerAsset {
                request_id,
                asset_id,
                expected_version,
                source,
                fallback_text,
            } => Self::UpdateStickerAsset(p::UpdateStickerAssetRequest {
                request_id,
                asset_id,
                expected_version,
                source: source.map(Into::into),
                fallback_text,
            }),
        }
    }
}

/// Local outbox state, not a disclosure or a server gallery/asset revision.
#[derive(Debug, uniffi::Record)]
pub struct VisualActionSummary {
    pub job_id: String,
    pub revision: i64,
    pub state: FfiOutgoingState,
}

impl From<tinkle_sdk::sending::OutgoingJobSummary> for VisualActionSummary {
    fn from(job: tinkle_sdk::sending::OutgoingJobSummary) -> Self {
        Self {
            job_id: job.job_id,
            revision: job.revision,
            state: job.state.into(),
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Freeze the original command and its keys in the enrolled owner's SQLite outbox.
    pub async fn sending_enqueue_visual_action(
        &self,
        owner: i64,
        job_id: String,
        command: VisualActionCommand,
    ) -> Result<VisualActionSummary, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .enqueue_visual_action(owner, job_id, command.into())
            .await?
            .into())
    }

    /// Dispatch only an exact prepared match. Interruption is not domain cancellation.
    pub async fn sending_dispatch_visual_action(
        &self,
        owner: i64,
        job_id: String,
        revision: i64,
        command: VisualActionCommand,
    ) -> Result<VisualActionSummary, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .dispatch_visual_action(owner, job_id, revision, command.into())
            .await?
            .into())
    }
}
