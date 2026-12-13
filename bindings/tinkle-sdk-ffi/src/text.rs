//! Ordinary text uses the shared outgoing coordinator, not raw RPC adapters.
use crate::{FfiSendError, TargetSub, TinkleClient};
use prost::Message;
use tinkle_sdk::sending::{TextOutcome, TextResult};

#[derive(uniffi::Enum)]
pub enum ComposerTextState {
    Prepared,
    Unconfirmed,
    Transient,
    Rejected,
    Accepted,
    AcceptedWithheld,
}

#[derive(uniffi::Record)]
pub struct ComposerTextResult {
    pub operation_id: String,
    pub state: ComposerTextState,
    /// Accepted identity only when the server disclosed it, independently of body disclosure.
    pub message_id: Option<i64>,
    /// A disclosed SendMessageResponse only; never the retained request.
    pub response: Option<Vec<u8>>,
}

impl From<TextResult> for ComposerTextResult {
    fn from(result: TextResult) -> Self {
        use ComposerTextState as S;
        let (state, message_id, response) = match result.outcome {
            TextOutcome::Accepted(r) => (
                S::Accepted,
                r.message.as_ref().map(|m| m.message_id),
                Some(r.encode_to_vec()),
            ),
            TextOutcome::AcceptedWithheld(id) => (S::AcceptedWithheld, id, None),
            TextOutcome::Transient => (S::Transient, None, None),
            TextOutcome::Prepared => (S::Prepared, None, None),
            TextOutcome::Rejected => (S::Rejected, None, None),
            TextOutcome::Unconfirmed => (S::Unconfirmed, None, None),
        };
        Self {
            operation_id: result.operation_id,
            state,
            message_id,
            response,
        }
    }
}

fn peer(target: TargetSub) -> Result<tinkle_sdk_schema::proto::Target, FfiSendError> {
    tinkle_sdk_schema::sync::target_from_parts(&target.target_kind, target.target_id)
        .map_err(|_| FfiSendError::InvalidRequest)
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn composer_send_text(
        &self,
        target: TargetSub,
        text: String,
    ) -> Result<ComposerTextResult, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .send_text(peer(target)?, text)
            .await?
            .into())
    }
    pub async fn composer_pending_text(
        &self,
        target: TargetSub,
    ) -> Result<Vec<String>, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .pending_text(peer(target)?)
            .await?)
    }
    pub async fn composer_resume_text(
        &self,
        target: TargetSub,
        operation_id: String,
    ) -> Result<ComposerTextResult, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .resume_text(peer(target)?, operation_id)
            .await?
            .into())
    }
}
