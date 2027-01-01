//! Attachment sends retain request bytes and legacy operation keys in Rust.
use crate::{FfiOutgoingState, FfiSendError, FfiThumbnailSource, TargetSub, TinkleClient};
use prost::Message;
use tinkle_sdk::sending::attachments::{Command, Lane, LegacySelector};
use tinkle_sdk_schema::proto as p;

/// Completed native uploads only. Ownership and actual content remain server checks.
#[derive(Clone, Copy, uniffi::Enum)]
pub enum PreparedVisualMedia {
    Photo {
        file_id: i64,
        thumbnail: Option<FfiThumbnailSource>,
    },
    Video {
        file_id: i64,
        thumbnail: Option<FfiThumbnailSource>,
    },
}

impl TryFrom<PreparedVisualMedia> for p::MediaSource {
    type Error = FfiSendError;

    fn try_from(value: PreparedVisualMedia) -> Result<Self, Self::Error> {
        use p::media_source::Media;
        let (file_id, thumbnail) = match value {
            PreparedVisualMedia::Photo { file_id, thumbnail }
            | PreparedVisualMedia::Video { file_id, thumbnail } => (file_id, thumbnail),
        };
        if file_id <= 0
            || thumbnail.is_some_and(|t| {
                t.file_id <= 0
                    || t.file_id == file_id
                    || !(1..=320).contains(&t.width)
                    || !(1..=320).contains(&t.height)
            })
        {
            return Err(FfiSendError::InvalidRequest);
        }
        let thumbnail = thumbnail.map(|t| p::ThumbnailSource {
            file_id: t.file_id,
            width: t.width,
            height: t.height,
        });
        let media = match value {
            PreparedVisualMedia::Photo { .. } => Media::Photo(p::PhotoSource {
                file_id,
                thumbnail,
                ..Default::default()
            }),
            PreparedVisualMedia::Video { .. } => Media::Video(p::VideoSource {
                file_id,
                thumbnail,
                ..Default::default()
            }),
        };
        Ok(Self { media: Some(media) })
    }
}

/// Check cardinality before allocating the ordered protobuf sources.
pub(crate) fn prepared_sources(
    items: Vec<PreparedVisualMedia>,
    count: std::ops::RangeInclusive<usize>,
) -> Result<Vec<p::MediaSource>, FfiSendError> {
    if !count.contains(&items.len()) {
        return Err(FfiSendError::InvalidRequest);
    }
    items.into_iter().map(TryInto::try_into).collect()
}

/// Destination of an immediate album in the admitted owner's media lane.
#[derive(uniffi::Enum)]
pub enum AlbumTarget {
    User { user_id: i64 },
    Room { chat_id: i64 },
}

impl TryFrom<AlbumTarget> for p::Target {
    type Error = FfiSendError;

    fn try_from(value: AlbumTarget) -> Result<Self, Self::Error> {
        let kind = match value {
            AlbumTarget::User { user_id } if user_id > 0 => p::target::Kind::UserId(user_id),
            AlbumTarget::Room { chat_id } if chat_id > 0 => p::target::Kind::ChatId(chat_id),
            _ => return Err(FfiSendError::InvalidRequest),
        };
        Ok(Self { kind: Some(kind) })
    }
}

#[derive(uniffi::Enum)]
pub enum ChatAttachmentLane {
    Media,
    Sticker,
}
impl From<ChatAttachmentLane> for Lane {
    fn from(value: ChatAttachmentLane) -> Self {
        match value {
            ChatAttachmentLane::Media => Lane::Media,
            ChatAttachmentLane::Sticker => Lane::Sticker,
        }
    }
}

#[derive(uniffi::Record)]
pub struct ChatAttachmentSelector {
    pub job_id: String,
    pub keys: Vec<i64>,
    pub sticker_asset: Option<i64>,
}

fn peer(t: TargetSub) -> Result<p::Target, FfiSendError> {
    tinkle_sdk_schema::sync::target_from_parts(&t.target_kind, t.target_id)
        .map_err(|_| FfiSendError::InvalidRequest)
}

impl TinkleClient {
    async fn attachment_command(
        &self,
        owner: i64,
        target: TargetSub,
        lane: ChatAttachmentLane,
        command: Command,
    ) -> Result<Option<FfiOutgoingState>, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .chat_attachment(owner, peer(target)?, lane.into(), command)
            .await?
            .map(Into::into))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Only the drained native provider can authenticate an old item or attest non-use.
    pub async fn admit_attachment_writer(
        &self,
        origin: crate::authored_sends::ProtectedAuthoredOrigin,
        target: TargetSub,
        sticker: bool,
        record: Option<Vec<u8>>,
        receipt_only: bool,
    ) -> Result<(), FfiSendError> {
        let trust = origin
            .trust
            .core()
            .map_err(|_| FfiSendError::InvalidRequest)?;
        let original = tinkle_sdk::photo_replacement::ProfilePhotoOrigin {
            owner: origin.owner,
            trust: &trust,
            endpoint: (&origin.host, origin.port),
            wire_epoch: &origin.wire_epoch,
            database: &origin.database,
            incarnation: origin.incarnation,
        };
        self.core_client()
            .sending()
            .admit_attachment_writer(
                original,
                peer(target)?,
                if sticker { Lane::Sticker } else { Lane::Media },
                record.as_deref(),
                receipt_only,
            )
            .await?;
        Ok(())
    }

    /// Import is a local transaction; success permits removing exactly this legacy account.
    pub async fn import_attachment(
        &self,
        owner: i64,
        target: TargetSub,
        lane: ChatAttachmentLane,
        selector: ChatAttachmentSelector,
    ) -> Result<(), FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .adopt_chat_selector(
                owner,
                peer(target)?,
                lane.into(),
                LegacySelector {
                    id: selector.job_id,
                    keys: selector.keys,
                    asset: selector.sticker_asset,
                },
            )
            .await?)
    }
    /// Accept canonical ordered MediaSource descriptors from native preparation, not file contents.
    pub async fn send_media(
        &self,
        owner: i64,
        target: TargetSub,
        sources: Vec<Vec<u8>>,
    ) -> Result<FfiOutgoingState, FfiSendError> {
        if !(1..=10).contains(&sources.len())
            || !sources
                .iter()
                .try_fold(0usize, |n, v| n.checked_add(v.len()))
                .is_some_and(|n| n <= 262144)
        {
            return Err(FfiSendError::InvalidRequest);
        }
        let sources = sources
            .into_iter()
            .map(|v| {
                let s = p::MediaSource::decode(v.as_slice())
                    .map_err(|_| FfiSendError::InvalidRequest)?;
                if s.encode_to_vec() != v {
                    return Err(FfiSendError::InvalidRequest);
                }
                Ok(s)
            })
            .collect::<Result<_, _>>()?;
        Ok(self
            .core_client()
            .sending()
            .send_chat_media(owner, peer(target)?, sources)
            .await?
            .into())
    }
    /// Submit 2–10 ordered uploads. An occupied lane returns its retained state;
    /// use retry_attachment only for prepared work, never to replace it.
    pub async fn send_album(
        &self,
        owner: i64,
        target: AlbumTarget,
        items: Vec<PreparedVisualMedia>,
    ) -> Result<FfiOutgoingState, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .send_chat_media(owner, target.try_into()?, prepared_sources(items, 2..=10)?)
            .await?
            .into())
    }
    /// Resolve an exact authored asset version in the authenticated scope.
    pub async fn send_sticker(
        &self,
        owner: i64,
        target: TargetSub,
        asset: i64,
        version: u64,
    ) -> Result<FfiOutgoingState, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .send_chat_sticker(owner, peer(target)?, asset, version)
            .await?
            .into())
    }
    /// Offline snapshot, including prepared work after process loss.
    pub async fn inspect_attachment(
        &self,
        owner: i64,
        target: TargetSub,
        lane: ChatAttachmentLane,
    ) -> Result<Option<FfiOutgoingState>, FfiSendError> {
        self.attachment_command(owner, target, lane, Command::Inspect)
            .await
    }
    /// Only queries original keys; never dispatches prepared work.
    pub async fn query_attachment(
        &self,
        owner: i64,
        target: TargetSub,
        lane: ChatAttachmentLane,
    ) -> Result<Option<FfiOutgoingState>, FfiSendError> {
        self.attachment_command(owner, target, lane, Command::Query)
            .await
    }
    /// Explicitly dispatch only a prepared, retained request.
    pub async fn retry_attachment(
        &self,
        owner: i64,
        target: TargetSub,
        lane: ChatAttachmentLane,
    ) -> Result<Option<FfiOutgoingState>, FfiSendError> {
        self.attachment_command(owner, target, lane, Command::Retry)
            .await
    }
    /// Local prepared cancel or remote cancellation decision.
    pub async fn cancel_attachment(
        &self,
        owner: i64,
        target: TargetSub,
        lane: ChatAttachmentLane,
    ) -> Result<Option<FfiOutgoingState>, FfiSendError> {
        self.attachment_command(owner, target, lane, Command::Cancel)
            .await
    }
}

#[cfg(test)]
mod tests;
