//! Commands are single attempts. Only a fresh, independently authorized read
//! can restore the local roster or settings after an attempt.
use super::{
    closed, snapshots::canonical, ChannelRestrictions, Chat, ChatId, ChatKind, Client,
    GroupRestriction, GroupRestrictions, RoomAdminRights, RoomDetails, RoomRole, TinkleError,
};
use crate::service_catalog::mutation_response::exact_fields;
use prost::Message;
use std::sync::{
    atomic::{AtomicBool, Ordering::SeqCst},
    Arc,
};
use tinkle_sdk_schema::{
    methods::{channelsservice as channel, messagesservice as group},
    proto as p,
};

/// A creation or join receipt is not a membership snapshot.
#[derive(Clone, PartialEq, Eq)]
pub struct ChannelIdentity {
    pub id: i64,
    pub title: String,
    pub broadcast: bool,
}

/// Only explicitly identified outcomes are listed. Omission never proves membership.
#[derive(Clone, PartialEq, Eq)]
pub struct RoomInvitation {
    pub invited: Vec<i64>,
    pub missing: Vec<i64>,
}

/// Neither the count nor an incomplete result authorizes replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParticipantHistoryDeletion {
    pub processed_count: u64,
    pub completed: bool,
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid room action or result".into())
}

fn unavailable() -> TinkleError {
    TinkleError::Configuration("room action unavailable".into())
}

fn confirmed(success: bool) -> Result<(), TinkleError> {
    success
        .then_some(())
        .ok_or_else(|| TinkleError::Sync("room change not confirmed".into()))
}

#[derive(Clone)]
pub(crate) struct RoomDispatch {
    owner: i64,
    method: &'static str,
    authority: Option<(Arc<RoomDetails>, Right)>,
    started: Arc<AtomicBool>,
}

impl RoomDispatch {
    pub(crate) async fn before_dispatch(
        &self,
        caller: &Client,
        method: &str,
    ) -> Result<(), TinkleError> {
        // A receipt may also cause a separate, authorized metadata repair.
        if method != self.method {
            return Ok(());
        }
        caller.check_read_owner(self.owner)?;
        // A role can expire or be withdrawn by a committed repair while the
        // operation waits for initialization. An unrelated room is immaterial.
        if let Some((basis, right)) = &self.authority {
            let latest = caller
                .chat(ChatId::Room(basis.id))?
                .room_authority()
                .await?
                .ok_or_else(unavailable)?;
            if latest.kind != basis.kind
                || latest.owner_id != basis.owner_id
                || latest.viewer != basis.viewer
                || !latest.permits(self.owner, *right)
            {
                return Err(unavailable());
            }
        }
        caller.check_read_owner(self.owner)?;
        if self.started.swap(true, SeqCst) {
            return Err(closed());
        }
        Ok(())
    }
}

struct Attempt {
    caller: Client,
    room: Option<i64>,
}

impl Attempt {
    async fn capture(
        client: &Client,
        owner: i64,
        method: &'static str,
        room: Option<i64>,
    ) -> Result<Self, TinkleError> {
        let mut caller = client.own_dialog_scope(owner).await?;
        caller.check_read_owner(owner)?;
        caller.room_dispatch = Some(RoomDispatch {
            owner,
            method,
            authority: None,
            started: Arc::default(),
        });
        Ok(Self { caller, room })
    }

    fn identity(&mut self, chat: Option<p::Chat>) -> Result<ChannelIdentity, TinkleError> {
        let chat = chat.ok_or_else(invalid)?;
        self.room = Some(chat.chat_id);
        Ok(ChannelIdentity {
            id: chat.chat_id,
            broadcast: chat.chat_type == p::ChatType::Broadcast as i32,
            title: chat.title,
        })
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        let (Some(action), Some(generation)) = (
            &self.caller.room_dispatch,
            self.caller.bound_transfer_generation(),
        ) else {
            return;
        };
        if action.method == channel::CHECK_USERNAME || !action.started.load(SeqCst) {
            return;
        }
        // Covers cancellation and a lost response with no update envelope.
        if let Some(id) = self.room {
            generation.activity.fence_management();
            generation.room_demand.changed(id);
        }
        if matches!(
            action.method,
            channel::CREATE_CHANNEL
                | channel::JOIN_CHANNEL
                | channel::LEAVE_CHANNEL
                | channel::DELETE_CHANNEL
        ) {
            generation.dialogs.hint(&[]);
        }
    }
}

impl Client {
    /// Submit once. After an uncertain result, consult the committed list, not a title match.
    pub async fn create_channel(
        &self,
        title: String,
        about: String,
        broadcast: bool,
    ) -> Result<ChannelIdentity, TinkleError> {
        let mut attempt =
            Attempt::capture(self, self.chat_owner()?, channel::CREATE_CHANNEL, None).await?;
        let reply = attempt
            .caller
            .channels()
            .create_channel(p::CreateChannelRequest {
                title,
                about,
                broadcast,
                ttl_period: None,
            })
            .await?;
        attempt.identity(reply.chat)
    }

    /// Joining a public channel is an explicit intent, independent of list visibility.
    pub async fn join_channel(&self, channel_id: i64) -> Result<ChannelIdentity, TinkleError> {
        if channel_id <= 0 {
            return Err(invalid());
        }
        let mut attempt = Attempt::capture(
            self,
            self.chat_owner()?,
            channel::JOIN_CHANNEL,
            Some(channel_id),
        )
        .await?;
        let reply = attempt
            .caller
            .channels()
            .join_channel(p::JoinChannelRequest { channel_id })
            .await?;
        attempt.identity(reply.chat)
    }
}

#[derive(Clone, Copy)]
enum Right {
    GroupOwner,
    ChangeInfo,
    Invite,
    ManageParticipants,
    Promote,
    DeleteMessages,
    CheckUsername,
    Leave,
    Delete,
}

impl RoomDetails {
    fn permits(&self, viewer: i64, right: Right) -> bool {
        let Some(actor) = self.viewer.as_ref().filter(|v| {
            v.user_id == viewer
                && v.channel_restrictions.is_none()
                && v.group_restrictions.is_none()
                && self.owner_id.is_some()
                && (v.role == RoomRole::Owner) == (Some(viewer) == self.owner_id)
        }) else {
            return false;
        };
        let owner = self.owner_id == Some(viewer);
        if self.kind == ChatKind::Group {
            return owner
                && self.ttl_seconds.is_some()
                && matches!(right, Right::GroupOwner | Right::ChangeInfo);
        }
        let Some(settings) = self
            .channel
            .as_ref()
            .filter(|_| matches!(self.kind, ChatKind::Channel | ChatKind::Broadcast))
        else {
            return false;
        };
        let member = matches!(actor.role, RoomRole::Admin | RoomRole::Member);
        let admin = actor.admin_rights.filter(|_| actor.role == RoomRole::Admin);
        match right {
            Right::GroupOwner => false,
            Right::CheckUsername => settings.can_set_username && (owner || member),
            Right::Leave => !owner && member,
            Right::Delete => owner,
            Right::ChangeInfo => owner || admin.is_some_and(|a| a.change_info),
            Right::Invite => owner || admin.is_some_and(|a| a.invite_users),
            Right::ManageParticipants => owner || admin.is_some_and(|a| a.manage_participants),
            Right::Promote => owner || admin.is_some_and(|a| a.promote_participants),
            Right::DeleteMessages => owner || admin.is_some_and(|a| a.delete_messages),
        }
    }
}

struct Action {
    attempt: Attempt,
    details: Arc<RoomDetails>,
    owner: i64,
}

impl Action {
    fn channel(&self) -> Result<i64, TinkleError> {
        self.details
            .channel
            .map(|_| self.details.id)
            .ok_or_else(unavailable)
    }

    fn subject(&self, id: i64) -> Result<(), TinkleError> {
        if id <= 0 || id == self.owner || Some(id) == self.details.owner_id {
            return Err(invalid());
        }
        Ok(())
    }

    fn api(&self) -> crate::Channels<'_> {
        self.attempt.caller.channels()
    }
}

impl Chat {
    async fn action(&self, method: &'static str, right: Right) -> Result<Action, TinkleError> {
        let Some(p::target::Kind::ChatId(id)) = canonical(&self.key)?.kind else {
            return Err(invalid());
        };
        self.scope.check(&self.client)?;
        let owner = self.scope.owner;
        let mut attempt = Attempt::capture(&self.client, owner, method, Some(id)).await?;
        let details = Arc::new(self.room_authority().await?.ok_or_else(unavailable)?);
        if details.id != id || !details.permits(owner, right) {
            return Err(unavailable());
        }
        attempt.caller.check_read_owner(owner)?;
        attempt
            .caller
            .room_dispatch
            .as_mut()
            .ok_or_else(closed)?
            .authority = Some((details.clone(), right));
        Ok(Action {
            attempt,
            details,
            owner,
        })
    }

    /// Choose the service using the committed room kind, never a name or a caller flag.
    pub async fn rename_room(&self, title: String) -> Result<(), TinkleError> {
        let mut action = self
            .action(group::EDIT_CHAT_TITLE, Right::ChangeInfo)
            .await?;
        let id = action.details.id;
        if action.details.kind == ChatKind::Group {
            let result = action
                .attempt
                .caller
                .messages()
                .edit_chat_title(p::EditChatTitleRequest { chat_id: id, title })
                .await?;
            return confirmed(result.success);
        }
        action
            .attempt
            .caller
            .room_dispatch
            .as_mut()
            .ok_or_else(closed)?
            .method = channel::EDIT_TITLE;
        let result = action
            .api()
            .edit_title(p::EditTitleRequest {
                channel_id: id,
                title,
            })
            .await?;
        confirmed(result.success)
    }

    /// An empty description explicitly clears the group description.
    pub async fn set_group_description(&self, about: String) -> Result<(), TinkleError> {
        let action = self
            .action(group::UPDATE_CHAT_DESCRIPTION, Right::GroupOwner)
            .await?;
        let result = action
            .attempt
            .caller
            .messages()
            .update_chat_description(p::UpdateChatDescriptionRequest {
                chat_id: action.details.id,
                description: about,
            })
            .await?;
        confirmed(result.success)
    }

    /// Zero disables the timer. This does not change historical visibility.
    pub async fn set_history_ttl(&self, seconds: i32) -> Result<(), TinkleError> {
        let action = self
            .action(group::SET_HISTORY_TTL, Right::ChangeInfo)
            .await?;
        let result = action
            .attempt
            .caller
            .messages()
            .set_history_ttl(p::SetHistoryTtlRequest {
                target: Some(canonical(&self.key)?),
                period: seconds,
            })
            .await?;
        confirmed(result.success)
    }

    /// Invite without forwarding prior messages. No retry or inferred membership.
    pub async fn add_group_member(&self, user_id: i64) -> Result<RoomInvitation, TinkleError> {
        let action = self
            .action(group::ADD_CHAT_PARTICIPANT, Right::GroupOwner)
            .await?;
        action.subject(user_id)?;
        let result = action
            .attempt
            .caller
            .messages()
            .add_chat_participant(p::AddChatParticipantRequest {
                chat_id: action.details.id,
                user_id,
                forward_limit: 0,
                operation_id: 0,
            })
            .await?;
        Ok(RoomInvitation {
            invited: vec![],
            missing: result.missing.into_iter().map(|v| v.user_id).collect(),
        })
    }

    pub async fn remove_group_member(&self, user_id: i64) -> Result<(), TinkleError> {
        let action = self
            .action(group::REMOVE_CHAT_PARTICIPANT, Right::GroupOwner)
            .await?;
        action.subject(user_id)?;
        let result = action
            .attempt
            .caller
            .messages()
            .remove_chat_participant(p::RemoveChatParticipantRequest {
                chat_id: action.details.id,
                user_id,
            })
            .await?;
        confirmed(result.success)
    }

    pub async fn set_group_admin(&self, user_id: i64, admin: bool) -> Result<(), TinkleError> {
        let action = self
            .action(group::EDIT_CHAT_ADMIN, Right::GroupOwner)
            .await?;
        action.subject(user_id)?;
        let result = action
            .attempt
            .caller
            .messages()
            .edit_chat_admin(p::EditChatAdminRequest {
                chat_id: action.details.id,
                user_id,
                is_admin: admin,
            })
            .await?;
        confirmed(result.success)
    }

    /// Replace the full selected set and its original deadline. Empty clears all restrictions.
    pub async fn set_group_restrictions(
        &self,
        user_id: i64,
        restrictions: GroupRestrictions,
    ) -> Result<(), TinkleError> {
        let action = self
            .action(group::EDIT_CHAT_RESTRICTED_SCOPES, Right::GroupOwner)
            .await?;
        action.subject(user_id)?;
        let until_date = deadline(restrictions.until_seconds, restrictions.until_nanos)?;
        if restrictions.scopes.is_empty() && until_date.is_some() {
            return Err(invalid());
        }
        let result = action
            .attempt
            .caller
            .messages()
            .edit_chat_restricted_scopes(p::EditChatRestrictedScopesRequest {
                chat_id: action.details.id,
                user_id,
                restricted_scopes: restrictions.scopes.into_iter().map(scope_number).collect(),
                until_date,
            })
            .await?;
        confirmed(result.success)
    }
}

fn deadline(
    seconds: Option<i64>,
    nanos: Option<i32>,
) -> Result<Option<prost_types::Timestamp>, TinkleError> {
    match (seconds, nanos) {
        (None, None) => Ok(None),
        (Some(seconds @ 1..=253402300799), Some(nanos @ 0..=999999999)) => {
            Ok(Some(prost_types::Timestamp { seconds, nanos }))
        }
        _ => Err(invalid()),
    }
}

fn scope_number(scope: GroupRestriction) -> i32 {
    use p::ChatRestrictedScope as Wire;
    use GroupRestriction::*;
    let value = match scope {
        ViewMessage => Wire::ViewMessage,
        SendMessage => Wire::SendMessage,
        SendMedia => Wire::SendMedia,
        SendStickers => Wire::SendStickers,
        SendGifs => Wire::SendGifs,
        SendGames => Wire::SendGames,
        SendInline => Wire::SendInline,
        EmbedLinks => Wire::EmbedLinks,
        SendPolls => Wire::SendPolls,
        ChangeInfo => Wire::ChangeInfo,
        InviteUsers => Wire::InviteUsers,
        PinMessages => Wire::PinMessages,
        SendText => Wire::SendText,
        SendPhoto => Wire::SendPhoto,
        SendVideo => Wire::SendVideo,
        SendAudio => Wire::SendAudio,
        SendVoice => Wire::SendVoice,
        SendDocument => Wire::SendDocument,
    };
    value as i32
}

impl RoomAdminRights {
    fn subset_of(&self, other: &Self) -> bool {
        (!self.change_info || other.change_info)
            && (!self.post_messages || other.post_messages)
            && (!self.edit_messages || other.edit_messages)
            && (!self.delete_messages || other.delete_messages)
            && (!self.manage_participants || other.manage_participants)
            && (!self.invite_users || other.invite_users)
            && (!self.pin_messages || other.pin_messages)
            && (!self.manage_topics || other.manage_topics)
            && (!self.promote_participants || other.promote_participants)
            && (!self.manage_chat || other.manage_chat)
            && (!self.manage_video_chats || other.manage_video_chats)
            && (!self.anonymous || other.anonymous)
    }
}

impl From<RoomAdminRights> for p::ChatAdminScopes {
    fn from(a: RoomAdminRights) -> Self {
        Self {
            change_info: a.change_info,
            post_messages: a.post_messages,
            edit_messages: a.edit_messages,
            delete_messages: a.delete_messages,
            manage_participants: a.manage_participants,
            invite_users: a.invite_users,
            pin_messages: a.pin_messages,
            manage_topics: a.manage_topics,
            promote_participants: a.promote_participants,
            manage_chat: a.manage_chat,
            manage_video_chats: a.manage_video_chats,
            anonymous: a.anonymous,
        }
    }
}

impl Chat {
    pub async fn delete_channel(&self) -> Result<(), TinkleError> {
        let action = self.action(channel::DELETE_CHANNEL, Right::Delete).await?;
        let result = action
            .api()
            .delete_channel(p::DeleteChannelRequest {
                channel_id: action.channel()?,
            })
            .await?;
        confirmed(result.success)
    }

    pub async fn leave_channel(&self) -> Result<(), TinkleError> {
        let action = self.action(channel::LEAVE_CHANNEL, Right::Leave).await?;
        let result = action
            .api()
            .leave_channel(p::LeaveChannelRequest {
                channel_id: action.channel()?,
            })
            .await?;
        confirmed(result.success)
    }

    pub async fn invite_to_channel(
        &self,
        user_ids: Vec<i64>,
    ) -> Result<RoomInvitation, TinkleError> {
        let action = self
            .action(channel::INVITE_TO_CHANNEL, Right::Invite)
            .await?;
        for &id in &user_ids {
            action.subject(id)?;
        }
        let result = action
            .api()
            .invite_to_channel(p::InviteToChannelRequest {
                channel_id: action.channel()?,
                user_ids,
            })
            .await?;
        let outcome = result.invited_users.ok_or_else(invalid)?;
        Ok(RoomInvitation {
            invited: outcome
                .users
                .iter()
                .map(crate::files::user_entity_id)
                .collect(),
            missing: outcome
                .missing_invitees
                .into_iter()
                .map(|v| v.user_id)
                .collect(),
        })
    }

    /// Empty rights demote. An administrator may not delegate more than their own scopes.
    pub async fn set_channel_admin(
        &self,
        user_id: i64,
        rights: RoomAdminRights,
        rank: String,
    ) -> Result<(), TinkleError> {
        let action = self.action(channel::EDIT_ADMIN, Right::Promote).await?;
        action.subject(user_id)?;
        if action.details.owner_id != Some(action.owner)
            && !action
                .details
                .viewer
                .as_ref()
                .and_then(|v| v.admin_rights)
                .is_some_and(|a| rights.subset_of(&a))
        {
            return Err(unavailable());
        }
        let result = action
            .api()
            .edit_admin(p::EditAdminRequest {
                channel_id: action.channel()?,
                user_id,
                admin_scopes: Some(rights.into()),
                rank,
            })
            .await?;
        confirmed(result.success)
    }

    /// An explicit empty set removes restrictions; an omitted or malformed timestamp is never coerced.
    pub async fn set_channel_restrictions(
        &self,
        user_id: i64,
        restrictions: ChannelRestrictions,
    ) -> Result<(), TinkleError> {
        let action = self
            .action(channel::EDIT_BANNED, Right::ManageParticipants)
            .await?;
        action.subject(user_id)?;
        let r = restrictions;
        let rights = p::ChatBannedRights {
            view_messages: r.view_messages,
            send_messages: r.send_messages,
            send_media: r.send_media,
            send_stickers: r.send_stickers,
            send_gifs: r.send_gifs,
            send_polls: r.send_polls,
            embed_links: r.embed_links,
            invite_users: r.invite_users,
            change_info: r.change_info,
            until_date: deadline(r.until_seconds, r.until_nanos)?,
        };
        let result = action
            .api()
            .edit_banned(p::EditBannedRequest {
                channel_id: action.channel()?,
                user_id,
                banned_rights: Some(rights),
            })
            .await?;
        confirmed(result.success)
    }

    pub async fn delete_participant_history(
        &self,
        user_id: i64,
    ) -> Result<ParticipantHistoryDeletion, TinkleError> {
        let action = self
            .action(channel::DELETE_PARTICIPANT_HISTORY, Right::DeleteMessages)
            .await?;
        action.subject(user_id)?;
        let result = action
            .api()
            .delete_participant_history(p::DeleteParticipantHistoryRequest {
                channel_id: action.channel()?,
                user_id,
            })
            .await?;
        let affected = result.affected.ok_or_else(invalid)?;
        confirmed(affected.success)?;
        Ok(ParticipantHistoryDeletion {
            processed_count: affected.processed_count,
            completed: affected.completed.ok_or_else(invalid)?,
        })
    }

    pub async fn set_participants_hidden(&self, hidden: bool) -> Result<(), TinkleError> {
        let action = self
            .action(channel::TOGGLE_PARTICIPANTS_HIDDEN, Right::ChangeInfo)
            .await?;
        let result = action
            .api()
            .toggle_participants_hidden(p::ToggleParticipantsHiddenRequest {
                channel_id: action.channel()?,
                enabled: hidden,
            })
            .await?;
        confirmed(result.success)
    }

    pub async fn set_pre_history_hidden(&self, hidden: bool) -> Result<(), TinkleError> {
        let action = self
            .action(channel::TOGGLE_PRE_HISTORY_HIDDEN, Right::ChangeInfo)
            .await?;
        let result = action
            .api()
            .toggle_pre_history_hidden(p::TogglePreHistoryHiddenRequest {
                channel_id: action.channel()?,
                enabled: hidden,
            })
            .await?;
        confirmed(result.success)
    }

    pub async fn set_slow_mode(&self, seconds: i32) -> Result<(), TinkleError> {
        let action = self
            .action(channel::TOGGLE_SLOW_MODE, Right::ChangeInfo)
            .await?;
        let result = action
            .api()
            .toggle_slow_mode(p::ToggleSlowModeRequest {
                channel_id: action.channel()?,
                seconds,
            })
            .await?;
        confirmed(result.success)
    }

    pub async fn set_join_approval(&self, enabled: bool) -> Result<(), TinkleError> {
        let action = self
            .action(channel::TOGGLE_JOIN_REQUEST, Right::ChangeInfo)
            .await?;
        let result = action
            .api()
            .toggle_join_request(p::ToggleJoinRequestRequest {
                channel_id: action.channel()?,
                enabled,
            })
            .await?;
        confirmed(result.success)
    }

    pub async fn review_join_request(
        &self,
        user_id: i64,
        approved: bool,
    ) -> Result<(), TinkleError> {
        let action = self
            .action(channel::HIDE_JOIN_REQUEST, Right::Invite)
            .await?;
        action.subject(user_id)?;
        let result = action
            .api()
            .hide_join_request(p::HideJoinRequestRequest {
                channel_id: action.channel()?,
                user_id,
                approved,
            })
            .await?;
        confirmed(result.success)
    }

    /// Applies to the server selection, not just the currently visible page.
    pub async fn review_all_join_requests(&self, approved: bool) -> Result<(), TinkleError> {
        let action = self
            .action(channel::HIDE_ALL_JOIN_REQUESTS, Right::Invite)
            .await?;
        let result = action
            .api()
            .hide_all_join_requests(p::HideAllJoinRequestsRequest {
                channel_id: action.channel()?,
                approved,
            })
            .await?;
        confirmed(result.success)
    }

    /// An explicit availability query. It never assigns, activates or reserves a name.
    pub async fn check_channel_username(&self, username: String) -> Result<bool, TinkleError> {
        let name = username.as_bytes();
        if !(5..=32).contains(&name.len())
            || !name[0].is_ascii_alphabetic()
            || !name.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'_')
            || name.last() == Some(&b'_')
        {
            return Err(invalid());
        }
        let action = self
            .action(channel::CHECK_USERNAME, Right::CheckUsername)
            .await?;
        let channel_id = action.channel()?;
        let caller = &action.attempt.caller;
        let request = p::CheckUsernameRequest {
            channel_id,
            username,
        };
        let raw = caller
            .call_initialized(
                channel::CHECK_USERNAME,
                request.encode_to_vec(),
                30_000,
                &crate::CancelToken::new(),
            )
            .await
            .map_err(|mut e| {
                if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut e {
                    *message = "channel username check failed".into();
                }
                e
            })?;
        exact_fields(".tinkle.v1.CheckUsernameResponse", &raw)?;
        let result = p::CheckUsernameResponse::decode(&*raw).map_err(|_| invalid())?;
        if !self.room_authority().await?.is_some_and(|latest| {
            latest.id == channel_id
                && latest.kind == action.details.kind
                && latest.owner_id == action.details.owner_id
                && latest.viewer == action.details.viewer
                && latest.permits(action.owner, Right::CheckUsername)
        }) {
            return Err(unavailable());
        }
        caller.check_read_owner(action.owner)?;
        Ok(result.available)
    }
}
