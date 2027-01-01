//! On inspection the caller receives only a local selector and its current options.
use super::Chat;
use crate::FfiSendError;
use tinkle_sdk::sending::attachments::{self as core, Command, Lane};
use tinkle_sdk::OutgoingState;

#[derive(uniffi::Enum)]
pub enum AttachmentState {
    Prepared,
    Unconfirmed,
    Pending,
    Processing,
    Accepted,
    Failed,
    Canceled,
}

#[derive(uniffi::Record)]
pub struct AttachmentSnapshot {
    pub operation_id: String,
    pub revision: i64,
    pub state: AttachmentState,
    pub can_retry: bool,
}

impl TryFrom<core::AttachmentSnapshot> for AttachmentSnapshot {
    type Error = FfiSendError;
    fn try_from(value: core::AttachmentSnapshot) -> Result<Self, Self::Error> {
        use AttachmentState::*;
        let state = match value.state {
            OutgoingState::ActionPrepared => Prepared,
            OutgoingState::ActionDispatching | OutgoingState::ActionUnconfirmed => Unconfirmed,
            OutgoingState::ActionPending => Pending,
            OutgoingState::ActionProcessing => Processing,
            OutgoingState::ActionSucceeded => Accepted,
            OutgoingState::ActionFailed => Failed,
            OutgoingState::ActionCanceled => Canceled,
            _ => return Err(FfiSendError::Conflict),
        };
        Ok(Self {
            operation_id: value.operation_id,
            revision: value.revision,
            state,
            can_retry: value.can_retry,
        })
    }
}
fn lane(sticker: bool) -> Lane {
    if sticker {
        Lane::Sticker
    } else {
        Lane::Media
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub async fn local_attachment(
        &self,
        sticker: bool,
    ) -> Result<Option<AttachmentSnapshot>, FfiSendError> {
        self.inner
            .local_attachment(lane(sticker))
            .await?
            .map(TryInto::try_into)
            .transpose()
    }
    pub async fn send_attachments(
        &self,
        handles: Vec<String>,
    ) -> Result<AttachmentSnapshot, FfiSendError> {
        self.inner.send_attachments(handles).await?.try_into()
    }
    pub async fn send_sticker(
        &self,
        asset_id: i64,
        version: u64,
    ) -> Result<AttachmentSnapshot, FfiSendError> {
        self.inner.send_sticker(asset_id, version).await?.try_into()
    }
    pub async fn check_attachment(
        &self,
        sticker: bool,
        operation_id: String,
        revision: i64,
    ) -> Result<AttachmentSnapshot, FfiSendError> {
        self.inner
            .attachment_action(lane(sticker), operation_id, revision, Command::Query)
            .await?
            .try_into()
    }
    pub async fn retry_attachment(
        &self,
        sticker: bool,
        operation_id: String,
        revision: i64,
    ) -> Result<AttachmentSnapshot, FfiSendError> {
        self.inner
            .attachment_action(lane(sticker), operation_id, revision, Command::Retry)
            .await?
            .try_into()
    }
    pub async fn cancel_attachment(
        &self,
        sticker: bool,
        operation_id: String,
        revision: i64,
    ) -> Result<AttachmentSnapshot, FfiSendError> {
        self.inner
            .attachment_action(lane(sticker), operation_id, revision, Command::Cancel)
            .await?
            .try_into()
    }
}
