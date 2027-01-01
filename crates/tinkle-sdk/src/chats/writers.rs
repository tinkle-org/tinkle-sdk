//! Explicit authoring on an already admitted chat. A snapshot never authorizes a new send.
use super::{snapshots::canonical, Chat};
use crate::sending::{AuthoredSendInput, AuthoredSendSnapshot, SendError, TextResult};
use tinkle_sdk_schema::proto as p;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthoredLane {
    Reply,
    Poll,
    Schedule,
    Daily(i64),
}

#[cfg(tinkle_async_actions)]
use crate::sending::attachments::{AttachmentSnapshot, Command, Lane};

#[cfg(tinkle_async_actions)]
impl Chat {
    pub async fn local_attachment(
        &self,
        lane: Lane,
    ) -> Result<Option<AttachmentSnapshot>, SendError> {
        let result = self
            .client
            .sending()
            .local_attachment(self.scope.owner, self.writer_target()?, lane)
            .await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    pub async fn send_attachments(
        &self,
        keys: Vec<String>,
    ) -> Result<AttachmentSnapshot, SendError> {
        let target = self.writer_target()?;
        let snapshot = self
            .client
            .sending()
            .send_prepared_attachments(self.scope.owner, target, keys)
            .await?;
        self.scope.check(&self.client)?;
        Ok(snapshot)
    }

    pub async fn send_sticker(
        &self,
        asset_id: i64,
        version: u64,
    ) -> Result<AttachmentSnapshot, SendError> {
        let target = self.writer_target()?;
        let snapshot = self
            .client
            .sending()
            .submit_sticker(self.scope.owner, target, asset_id, version, true)
            .await?;
        self.scope.check(&self.client)?;
        Ok(snapshot)
    }

    pub async fn attachment_action(
        &self,
        lane: Lane,
        operation_id: String,
        revision: i64,
        command: Command,
    ) -> Result<AttachmentSnapshot, SendError> {
        let target = self.writer_target()?;
        let state = self
            .client
            .sending()
            .attachment_at(
                self.scope.owner,
                target,
                lane,
                command,
                Some((&operation_id, revision)),
            )
            .await?;
        self.local_attachment(lane)
            .await?
            .filter(|s| {
                Some(s.state) == state && s.operation_id == operation_id && s.revision >= revision
            })
            .ok_or(SendError::Conflict)
    }
}

impl Chat {
    fn writer_target(&self) -> Result<p::Target, SendError> {
        self.scope.check(&self.client)?;
        canonical(&self.key).map_err(|_| SendError::InvalidRequest)
    }

    pub async fn send_text(&self, text: String) -> Result<TextResult, SendError> {
        let result = self
            .client
            .sending()
            .send_text(self.writer_target()?, text)
            .await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    pub async fn pending_text(&self) -> Result<Vec<String>, SendError> {
        let result = self
            .client
            .sending()
            .pending_text(self.writer_target()?)
            .await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    pub async fn resume_text(&self, operation_id: String) -> Result<TextResult, SendError> {
        let result = self
            .client
            .sending()
            .resume_text(self.writer_target()?, operation_id)
            .await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    pub async fn local_authored_send(
        &self,
        lane: AuthoredLane,
    ) -> Result<Option<AuthoredSendSnapshot>, SendError> {
        let target = self.writer_target()?;
        let lane = match lane {
            AuthoredLane::Reply => "reply".into(),
            AuthoredLane::Poll => "poll".into(),
            AuthoredLane::Schedule => "schedule".into(),
            AuthoredLane::Daily(id)
                if id > 0
                    && matches!(target.kind,Some(p::target::Kind::UserId(author)) if author!=self.scope.owner) =>
            {
                format!("daily-{id}")
            }
            _ => return Err(SendError::InvalidRequest),
        };
        let result = self
            .client
            .sending()
            .local_authored(self.scope.owner, target, lane)
            .await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    /// The provider must first drain competing writers and establish the original protected inventory.
    pub async fn send_authored(
        &self,
        input: AuthoredSendInput,
    ) -> Result<AuthoredSendSnapshot, SendError> {
        let target = self.writer_target()?;
        let result = self
            .client
            .sending()
            .submit_authored(self.scope.owner, target, input)
            .await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    /// A private reply is addressed to the author, never to another publication or a room.
    pub async fn send_daily_reply(
        &self,
        text: String,
        daily_id: i64,
    ) -> Result<AuthoredSendSnapshot, SendError> {
        let Some(p::target::Kind::UserId(author_id)) = self.writer_target()?.kind else {
            return Err(SendError::InvalidRequest);
        };
        self.send_authored(AuthoredSendInput::DailyReply {
            text,
            author_id,
            daily_id,
        })
        .await
    }
}
