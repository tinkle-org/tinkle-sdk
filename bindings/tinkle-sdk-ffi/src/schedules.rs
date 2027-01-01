//! Typed authored schedule operations. No selectors or retained message bodies escape.
use crate::{FfiSendError, TargetSub, TinkleClient};
use tinkle_sdk::sending::{ScheduleJobState as State, ScheduleSnapshot as Snapshot};

/// Job status is independent of delivered history and peer receipt.
#[derive(uniffi::Enum)]
pub enum ScheduleJobState {
    Unknown,
    Pending,
    Processing,
    Delivered,
    Canceled,
    Failed,
}

/// Persisted job status and options for this revision only.
#[derive(uniffi::Record)]
pub struct ScheduleSnapshot {
    pub operation_id: String,
    pub revision: i64,
    pub state: ScheduleJobState,
    pub due: Option<i32>,
    pub requested_due: Option<i32>,
    pub cancel_requested: bool,
    pub can_change: bool,
    pub can_dismiss: bool,
}

impl From<Snapshot> for ScheduleSnapshot {
    fn from(value: Snapshot) -> Self {
        Self {
            operation_id: value.operation_id,
            revision: value.revision,
            state: match value.state {
                State::Unknown => ScheduleJobState::Unknown,
                State::Pending => ScheduleJobState::Pending,
                State::Processing => ScheduleJobState::Processing,
                State::Delivered => ScheduleJobState::Delivered,
                State::Canceled => ScheduleJobState::Canceled,
                State::Failed => ScheduleJobState::Failed,
            },
            due: value.due,
            requested_due: value.requested_due,
            cancel_requested: value.cancel_requested,
            can_change: value.can_change,
            can_dismiss: value.can_dismiss,
        }
    }
}

fn target(peer: TargetSub) -> Result<tinkle_sdk_schema::proto::Target, FfiSendError> {
    tinkle_sdk_schema::sync::target_from_parts(&peer.target_kind, peer.target_id)
        .map_err(|_| FfiSendError::InvalidRequest)
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Read local state only, including an interrupted change.
    pub async fn schedule_inspect(
        &self,
        owner: i64,
        peer: TargetSub,
        operation_id: String,
    ) -> Result<ScheduleSnapshot, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .schedule_inspect(owner, target(peer)?, operation_id)
            .await?
            .into())
    }

    /// Explicitly check the original job. On error inspect again for the new revision.
    pub async fn schedule_lookup(
        &self,
        owner: i64,
        peer: TargetSub,
        operation_id: String,
        revision: i64,
    ) -> Result<ScheduleSnapshot, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .schedule_lookup(owner, target(peer)?, operation_id, revision)
            .await?
            .into())
    }

    /// Cancel once. A confirmed cancellation still requires lookup before dismissal.
    pub async fn schedule_cancel(
        &self,
        owner: i64,
        peer: TargetSub,
        operation_id: String,
        revision: i64,
    ) -> Result<ScheduleSnapshot, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .schedule_cancel(owner, target(peer)?, operation_id, revision)
            .await?
            .into())
    }

    /// Replace the pending job's due time in Unix seconds once.
    pub async fn schedule_reschedule(
        &self,
        owner: i64,
        peer: TargetSub,
        operation_id: String,
        revision: i64,
        due: i32,
    ) -> Result<ScheduleSnapshot, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .schedule_reschedule(owner, target(peer)?, operation_id, revision, due)
            .await?
            .into())
    }

    /// Retire the displayed terminal record locally without deleting history.
    pub async fn schedule_dismiss(
        &self,
        owner: i64,
        peer: TargetSub,
        operation_id: String,
        revision: i64,
    ) -> Result<(), FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .schedule_dismiss(owner, target(peer)?, operation_id, revision)
            .await?)
    }
}
