use super::Chat;
use crate::{AuthoredSendSnapshot, FfiSendError, TextSendResult};
use tinkle_sdk::{chats::AuthoredLane, sending::AuthoredSendInput};

#[derive(uniffi::Record)]
pub struct PendingText {
    pub operations: Vec<String>,
}

/// Native inventory selector only. This is not a grant to inspect or submit the operation.
#[derive(uniffi::Record)]
pub struct AuthoredSubject {
    pub lane: String,
    pub daily_id: Option<i64>,
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub fn authored_subject(&self, operation_id: String) -> Result<AuthoredSubject, FfiSendError> {
        let lane = tinkle_sdk_storage::authored_send_lane(&operation_id)
            .ok_or(FfiSendError::InvalidRequest)?;
        if let Some(daily) = lane.strip_prefix("daily-") {
            let id = daily.parse().map_err(|_| FfiSendError::InvalidRequest)?;
            return Ok(AuthoredSubject {
                lane: "daily".into(),
                daily_id: Some(id),
            });
        }
        Ok(AuthoredSubject {
            lane: lane.into(),
            daily_id: None,
        })
    }
    pub async fn send_text(&self, text: String) -> Result<TextSendResult, FfiSendError> {
        Ok(self.inner.send_text(text).await?.into())
    }
    pub async fn pending_text(&self) -> Result<PendingText, FfiSendError> {
        Ok(PendingText {
            operations: self.inner.pending_text().await?,
        })
    }
    pub async fn resume_text(&self, operation_id: String) -> Result<TextSendResult, FfiSendError> {
        Ok(self.inner.resume_text(operation_id).await?.into())
    }

    pub async fn local_authored_send(
        &self,
        lane: String,
        daily_id: Option<i64>,
    ) -> Result<Option<AuthoredSendSnapshot>, FfiSendError> {
        let lane = match (lane.as_str(), daily_id) {
            ("reply", None) => AuthoredLane::Reply,
            ("poll", None) => AuthoredLane::Poll,
            ("schedule", None) => AuthoredLane::Schedule,
            ("daily", Some(id @ 1..)) => AuthoredLane::Daily(id),
            _ => return Err(FfiSendError::InvalidRequest),
        };
        Ok(self.inner.local_authored_send(lane).await?.map(Into::into))
    }

    pub async fn send_reply(
        &self,
        text: String,
        message_id: i64,
        root_id: Option<i64>,
    ) -> Result<AuthoredSendSnapshot, FfiSendError> {
        Ok(self
            .inner
            .send_authored(AuthoredSendInput::Reply {
                text,
                message_id,
                thread_root_id: root_id,
            })
            .await?
            .into())
    }
    pub async fn send_poll(
        &self,
        question: String,
        answers: Vec<String>,
    ) -> Result<AuthoredSendSnapshot, FfiSendError> {
        Ok(self
            .inner
            .send_authored(AuthoredSendInput::Poll { question, answers })
            .await?
            .into())
    }
    pub async fn send_scheduled_text(
        &self,
        text: String,
        due: i32,
    ) -> Result<AuthoredSendSnapshot, FfiSendError> {
        Ok(self
            .inner
            .send_authored(AuthoredSendInput::ScheduledText { text, due })
            .await?
            .into())
    }
    pub async fn send_daily_reply(
        &self,
        text: String,
        daily_id: i64,
    ) -> Result<AuthoredSendSnapshot, FfiSendError> {
        Ok(self.inner.send_daily_reply(text, daily_id).await?.into())
    }
}
