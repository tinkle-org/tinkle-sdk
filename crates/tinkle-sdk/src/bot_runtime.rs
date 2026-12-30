//! Native headless bot runtime. Keep the store, token and host in protected
//! Rust code. The server must check the current bot generation on every call
//! and current human recipient, grant and blocks at each DM effect/disclosure.
//! IDs and earlier responses never authorize later access. No mutation is
//! replayed automatically, including after a cancelled initialization.
//!
//! On a new protected installation use `sign_in_bot` once. Keep that store
//! across restarts. When a response is lost, recover rather than issuing a new
//! operation. A pending operation that was never received can be resubmitted
//! explicitly with the identical credential (or `rotate` for a rotation).
//!
//! ```no_run
//! use tinkle_sdk::bot_runtime::{BotCheckpoint, BotError, BotHost, BotToken};
//!
//! async fn connect(host: &mut BotHost, initial: Option<BotToken>) -> Result<i64, BotError> {
//!     let checkpoint = match host.checkpoint().await? {
//!         None => {
//!             host.sign_in_bot(initial.ok_or(BotError::Invalid)?).await?;
//!             BotCheckpoint::Staged
//!         }
//!         Some(BotCheckpoint::Pending) => host.resume().await?,
//!         Some(state) => state,
//!     };
//!     match checkpoint {
//!         BotCheckpoint::Staged => host.activate().await,
//!         BotCheckpoint::Active => host.restore().await,
//!         BotCheckpoint::Pending => Err(BotError::Conflict),
//!     }
//! }
//! ```
//!
//! There is no raw service adapter:
//!
//! ```compile_fail
//! async fn bypass(host: &mut tinkle_sdk::bot_runtime::BotHost) {
//!     host.call_raw("/tinkle.v1.MessagesService/GetHistory", vec![], 30000).await;
//! }
//! ```
pub use crate::enrollment::bot::inbox::{BotDelivery, BotInbox, BotInboxStorage, BotMessage};
pub use crate::enrollment::bot::{BotCheckpoint, BotHost, BotSnapshot, BotStore, BotToken};
use crate::sending::direct::bots as validate;
use tinkle_sdk_schema::{
    methods::{botsservice as bots, messagesservice as dm},
    proto as p,
};
pub(crate) mod transport;

/// No server messages, untrusted diagnostic text, tokens or protected records.
/// Errors after dispatch never imply rollback or authorize automatic retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BotError {
    /// Uniform credential denial; not permanent retirement evidence.
    #[error("authentication denied")]
    Denied,
    /// Exact permanent retirement was confirmed and the protected slot cleared.
    #[error("bot enrollment retired")]
    Retired,
    /// The authority could not decide. Retain recovery state.
    #[error("authority unavailable")]
    Unavailable,
    /// Other remote status, including permissions and preconditions.
    #[error("request rejected: {0:?}")]
    Rejected(syntra_core::ErrorCode),
    /// Failed pin, proof, dial, shutdown or uncertain transport outcome.
    #[error("secure transport failed")]
    Transport,
    /// Restore a fresh Returning connection and resume from the protected inbox.
    #[error("direct message recovery required")]
    RecoveryNeeded,
    /// No fresh authenticated Returning channel for this installation.
    #[error("bot admission required")]
    NotAdmitted,
    /// Input is not an approved bot operation.
    #[error("invalid bot request")]
    Invalid,
    /// Conflicting operation, credential or lifecycle state.
    #[error("bot operation conflict")]
    Conflict,
    /// Malformed or uncorrelated delivery; do not use it.
    #[error("invalid bot response")]
    InvalidReply,
    /// Storage failed, changed concurrently, or was bound to different trust.
    #[error("protected bot storage unavailable")]
    Storage,
}

fn require(valid: bool) -> Result<(), BotError> {
    valid.then_some(()).ok_or(BotError::Invalid)
}

impl BotHost {
    /// Read the authenticated bot's commands for one exact scope and language.
    pub async fn get_commands(
        &mut self,
        r: p::GetCommandsRequest,
    ) -> Result<Vec<p::BotCommand>, BotError> {
        require(r.bot_id == 0 && validate::scope(r.scope) && validate::language(&r.language_tag))?;
        let reply: p::GetCommandsResponse = self.command(bots::GET_COMMANDS, &r).await?;
        if !validate::commands(&reply.commands) {
            return Err(BotError::InvalidReply);
        }
        Ok(reply.commands)
    }

    /// Replace the selected list. Only the command outcome is returned, never sibling updates.
    pub async fn set_commands(&mut self, r: p::SetCommandsRequest) -> Result<bool, BotError> {
        require(
            r.bot_id == 0
                && validate::scope(r.scope)
                && validate::language(&r.language_tag)
                && validate::commands(&r.commands),
        )?;
        let reply: p::SetCommandsResponse = self.command(bots::SET_COMMANDS, &r).await?;
        Ok(reply.success)
    }

    /// Clear only the selected command list, not all scopes or languages.
    pub async fn clear_commands(&mut self, r: p::ClearCommandsRequest) -> Result<bool, BotError> {
        require(r.bot_id == 0 && validate::scope(r.scope) && validate::language(&r.language_tag))?;
        let reply: p::ClearCommandsResponse = self.command(bots::CLEAR_COMMANDS, &r).await?;
        Ok(reply.success)
    }

    /// Read a localized bot-self profile and its requested defaults, not admin grants.
    pub async fn get_bot_profile(
        &mut self,
        r: p::GetBotProfileRequest,
    ) -> Result<p::GetBotProfileResponse, BotError> {
        require(r.bot_id == 0 && validate::language(&r.language_tag))?;
        let reply: p::GetBotProfileResponse = self.command(bots::GET_BOT_PROFILE, &r).await?;
        if !reply.profile.as_ref().is_none_or(validate::profile) {
            return Err(BotError::InvalidReply);
        }
        Ok(reply)
    }

    /// Patch bot-self text, preserving the distinction between omitted and empty.
    pub async fn update_bot_profile(
        &mut self,
        r: p::UpdateBotProfileRequest,
    ) -> Result<bool, BotError> {
        require(
            r.bot_id == 0
                && validate::language(&r.language_tag)
                && (r.display_name.is_some()
                    || r.profile_summary.is_some()
                    || r.start_screen_description.is_some())
                && r.display_name
                    .as_ref()
                    .is_none_or(|s| s.chars().count() <= 64)
                && r.profile_summary
                    .as_ref()
                    .is_none_or(|s| s.chars().count() <= 120)
                && r.start_screen_description
                    .as_ref()
                    .is_none_or(|s| s.chars().count() <= 512),
        )?;
        let reply: p::UpdateBotProfileResponse = self.command(bots::UPDATE_BOT_PROFILE, &r).await?;
        Ok(reply.success)
    }

    /// Read the global launch target. Per-user overrides are human-owner only.
    pub async fn get_launch_target(&mut self) -> Result<p::BotLaunchTarget, BotError> {
        let reply: p::GetLaunchTargetResponse = self
            .command(
                bots::GET_LAUNCH_TARGET,
                &p::GetLaunchTargetRequest::default(),
            )
            .await?;
        reply
            .launch_target
            .filter(|v| validate::launch(Some(v)))
            .ok_or(BotError::InvalidReply)
    }

    /// Set the global target with both selectors fixed to zero.
    pub async fn set_launch_target(
        &mut self,
        target: p::BotLaunchTarget,
    ) -> Result<bool, BotError> {
        require(validate::launch(Some(&target)))?;
        let reply: p::SetLaunchTargetResponse = self
            .command(
                bots::SET_LAUNCH_TARGET,
                &p::SetLaunchTargetRequest {
                    launch_target: Some(target),
                    ..Default::default()
                },
            )
            .await?;
        Ok(reply.success)
    }

    /// Set requested group defaults; cannot change any room's grants.
    pub async fn set_requested_group_scopes(
        &mut self,
        scopes: p::ChatAdminScopes,
    ) -> Result<bool, BotError> {
        let reply: p::SetRequestedGroupScopesResponse = self
            .command(
                bots::SET_REQUESTED_GROUP_SCOPES,
                &p::SetRequestedGroupScopesRequest {
                    bot_id: 0,
                    admin_scopes: Some(scopes),
                },
            )
            .await?;
        Ok(reply.success)
    }

    /// Set requested broadcast defaults; cannot confer broadcast access.
    pub async fn set_requested_broadcast_scopes(
        &mut self,
        scopes: p::ChatAdminScopes,
    ) -> Result<bool, BotError> {
        let reply: p::SetRequestedBroadcastScopesResponse = self
            .command(
                bots::SET_REQUESTED_BROADCAST_SCOPES,
                &p::SetRequestedBroadcastScopesRequest {
                    bot_id: 0,
                    admin_scopes: Some(scopes),
                },
            )
            .await?;
        Ok(reply.success)
    }

    fn dm(&self, human: i64) -> Result<p::Target, BotError> {
        require(human > 0 && human != self.owner()?)?;
        Ok(p::Target {
            kind: Some(p::target::Kind::UserId(human)),
        })
    }

    /// Send plain immediate text. Preserve the same nonzero key, peer and
    /// text for an explicit retry. Only a correlated message ID is returned;
    /// the accepted body and identity can both be withheld.
    pub async fn send_text(
        &mut self,
        human: i64,
        text: String,
        key: i64,
    ) -> Result<Option<i64>, BotError> {
        require(text.len() <= 256 * 1024)?;
        let request = p::SendMessageRequest {
            target: Some(self.dm(human)?),
            message: text,
            idempotency_key: key,
            ..Default::default()
        };
        crate::services::validate_send(&request).map_err(|_| BotError::Invalid)?;
        let reply: p::SendMessageResponse = self.command(dm::SEND_MESSAGE, &request).await?;
        let mut id = None;
        if let Some(body) = reply.message {
            if body.target != request.target
                || body.from_id != self.owner()?
                || body.message_id <= 0
                || body.message != request.message
                || body.media.is_some()
                || !body.entities.is_empty()
                || body.reply_to.is_some()
                || body.album_id.is_some()
                || body.call_summary.is_some()
                || body.edit_date.is_some()
                || body.body_revision.is_some_and(|v| v <= 0)
                || body.schedule_date.is_some()
                || !matches!(body.accept_seq, Some(1..))
                || !matches!(
                    body.scheduled_state(),
                    p::MessageScheduledState::Unspecified | p::MessageScheduledState::NotScheduled
                )
            {
                return Err(BotError::InvalidReply);
            }
            id = Some(body.message_id);
        } else if !reply.users.is_empty() || !reply.chats.is_empty() {
            return Err(BotError::InvalidReply);
        }
        for update in reply.updates {
            if let Some(p::update::Change::MessageAccepted(a)) = update.change {
                if a.target != request.target
                    || a.idempotency_key != key
                    || a.message_id <= 0
                    || id.is_some_and(|v| v != a.message_id)
                {
                    return Err(BotError::InvalidReply);
                }
                id = Some(a.message_id);
            }
        }
        Ok(id)
    }

    /// One authorized DM lookup, 1–100 distinct known positive IDs. No ranges,
    /// paging, sidecars, recipient-wide catch-up or local disclosure cache.
    pub async fn get_messages(
        &mut self,
        human: i64,
        ids: Vec<i64>,
    ) -> Result<Vec<p::Message>, BotError> {
        require((1..=tinkle_sdk_schema::sync::MAX_MESSAGE_IDS_PER_REQUEST).contains(&ids.len()))?;
        let mut remaining = std::collections::HashSet::new();
        require(ids.iter().all(|&id| id > 0 && remaining.insert(id)))?;
        let request = p::GetMessagesRequest {
            target: Some(self.dm(human)?),
            message_ids: ids,
        };
        let reply: p::GetMessagesResponse = self.command(dm::GET_MESSAGES, &request).await?;
        let bot = self.owner()?;
        for body in &reply.messages {
            use p::MessageScheduledState::{NotScheduled, Sent, Unspecified};
            if body.target != request.target
                || !remaining.remove(&body.message_id)
                || ![human, bot].contains(&body.from_id)
                || !matches!(body.accept_seq, Some(1..))
                || !matches!(
                    (
                        p::MessageScheduledState::try_from(body.scheduled_state),
                        body.schedule_date
                    ),
                    (Ok(Unspecified | NotScheduled), None) | (Ok(Sent), Some(1..))
                )
                || body.body_revision.is_some_and(|v| v <= 0)
                || tinkle_sdk_schema::representations::validate_message_representations(body)
                    .is_err()
            {
                return Err(BotError::InvalidReply);
            }
        }
        Ok(reply.messages)
    }
}
