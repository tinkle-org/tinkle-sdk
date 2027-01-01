//! Owned application inputs and local options; no protobuf status interpretation in hosts.
mod handoff;
use crate::{FfiSendError, TargetSub, TinkleClient};
pub(crate) use handoff::ProtectedAuthoredOrigin;
use tinkle_sdk::sending::{
    AuthoredSendInput as Input, AuthoredSendSnapshot as Snapshot, AuthoredSendState as State,
};

#[derive(uniffi::Enum)]
pub enum AuthoredSendInput {
    Reply {
        text: String,
        message_id: i64,
        thread_root_id: Option<i64>,
    },
    Poll {
        question: String,
        answers: Vec<String>,
    },
    ScheduledText {
        text: String,
        due: i32,
    },
    DailyReply {
        text: String,
        author_id: i64,
        daily_id: i64,
    },
}

#[derive(uniffi::Enum)]
pub enum AuthoredSendState {
    Prepared,
    Unconfirmed,
    Transient,
    Rejected,
    Accepted,
    AcceptedWithheld,
    Scheduled,
}

#[derive(uniffi::Record)]
pub struct AuthoredSendSnapshot {
    pub operation_id: String,
    pub revision: i64,
    pub state: AuthoredSendState,
    pub can_retry: bool,
    pub can_dismiss: bool,
}

impl From<AuthoredSendInput> for Input {
    fn from(input: AuthoredSendInput) -> Self {
        match input {
            AuthoredSendInput::Reply {
                text,
                message_id,
                thread_root_id,
            } => Self::Reply {
                text,
                message_id,
                thread_root_id,
            },
            AuthoredSendInput::Poll { question, answers } => Self::Poll { question, answers },
            AuthoredSendInput::ScheduledText { text, due } => Self::ScheduledText { text, due },
            AuthoredSendInput::DailyReply {
                text,
                author_id,
                daily_id,
            } => Self::DailyReply {
                text,
                author_id,
                daily_id,
            },
        }
    }
}

impl From<Snapshot> for AuthoredSendSnapshot {
    fn from(value: Snapshot) -> Self {
        Self {
            operation_id: value.operation_id,
            revision: value.revision,
            can_retry: value.can_retry,
            can_dismiss: value.can_dismiss,
            state: match value.state {
                State::Prepared => AuthoredSendState::Prepared,
                State::Unconfirmed => AuthoredSendState::Unconfirmed,
                State::Transient => AuthoredSendState::Transient,
                State::Rejected => AuthoredSendState::Rejected,
                State::Accepted => AuthoredSendState::Accepted,
                State::AcceptedWithheld => AuthoredSendState::AcceptedWithheld,
                State::Scheduled => AuthoredSendState::Scheduled,
            },
        }
    }
}

fn target(value: TargetSub) -> Result<tinkle_sdk_schema::proto::Target, FfiSendError> {
    tinkle_sdk_schema::sync::target_from_parts(&value.target_kind, value.target_id)
        .map_err(|_| FfiSendError::InvalidRequest)
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Freeze only. Existing platform writers must be drained/adopted before using this API.
    pub async fn authored_send_prepare(
        &self,
        owner: i64,
        peer: TargetSub,
        gesture_id: String,
        input: AuthoredSendInput,
    ) -> Result<AuthoredSendSnapshot, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .prepare_authored_send(owner, target(peer)?, gesture_id, input.into())
            .await?
            .into())
    }
    pub async fn authored_send_inspect(
        &self,
        owner: i64,
        peer: TargetSub,
    ) -> Result<Vec<AuthoredSendSnapshot>, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .authored_sends(owner, target(peer)?)
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }
    pub async fn authored_send_retry(
        &self,
        owner: i64,
        peer: TargetSub,
        operation_id: String,
        revision: i64,
    ) -> Result<AuthoredSendSnapshot, FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .retry_authored_send(owner, target(peer)?, operation_id, revision, None)
            .await?
            .into())
    }
    pub async fn authored_send_dismiss(
        &self,
        owner: i64,
        peer: TargetSub,
        operation_id: String,
        revision: i64,
    ) -> Result<(), FfiSendError> {
        Ok(self
            .core_client()
            .sending()
            .dismiss_authored_send(owner, target(peer)?, operation_id, revision)
            .await?)
    }
}
