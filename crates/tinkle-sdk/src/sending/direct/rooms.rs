//! A room command can confirm an effect, not the viewer's current membership or rights.
use super::*;
use p::target::Kind::{ChatId, UserId};
use std::collections::HashSet;
use tinkle_sdk_schema::methods::channelsservice as ch;

mod channels;
pub(crate) use channels::check_settings;

pub(crate) fn owns(path: &str) -> bool {
    matches!(
        path,
        m::CREATE_CHAT
            | m::ADD_CHAT_PARTICIPANT
            | m::REMOVE_CHAT_PARTICIPANT
            | m::EDIT_CHAT_TITLE
            | m::UPDATE_CHAT_DESCRIPTION
            | m::EDIT_CHAT_ADMIN
            | m::EDIT_CHAT_RESTRICTED_SCOPES
            | m::SET_HISTORY_TTL
            | m::START_BOT
    ) || tinkle_sdk_schema::methods::is_channel_command(path)
}

pub(super) enum Command {
    Create(p::CreateChatRequest),
    CreateChannel(p::CreateChannelRequest),
    Join(i64),
    Settings(i64),
    InviteChannel(p::InviteToChannelRequest),
    ParticipantHistory(i64),
    Invite(i64, i64),
    Start(p::StartBotRequest),
    Acknowledge(p::Target),
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid room command or receipt".into())
}

pub(crate) async fn retained<R: prost::Message + Default>(
    caller: &Client,
    method: &str,
    original: &[u8],
) -> Result<R, TinkleError> {
    let (_, receipt) = Box::pin(call(
        caller,
        command(method).ok_or_else(invalid)?,
        Payload::RetainedRoom(original.to_vec()),
        30_000,
        &crate::CancelToken::new(),
        |bytes| R::decode(bytes).map_err(|_| invalid()),
    ))
    .await?;
    Ok(receipt)
}

pub(crate) fn title(value: &str) -> bool {
    !value.trim().is_empty() && !value.contains('\0') && value.chars().count() <= 255
}

/// Channel metadata has the same limits on the receipt and its current read.
pub(crate) fn channel_metadata(chat: &p::Chat) -> bool {
    chat.owner_id > 0
        && chat.participants_count >= 0
        && title(&chat.title)
        && !chat.about.contains('\0')
        && chat.about.chars().count() <= 1000
}

fn room(id: i64) -> p::Target {
    p::Target {
        kind: Some(ChatId(id)),
    }
}

impl Command {
    pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        macro_rules! parse {
            ($ty:ident, $r:ident, $valid:expr, $command:expr) => {{
                let $r = p::$ty::decode(bytes).map_err(|_| invalid())?;
                if !($valid) {
                    return Err(invalid());
                }
                let encoded = $r.encode_to_vec();
                Ok(($command, encoded))
            }};
        }
        const YEAR: i32 = 365 * 86400;
        match method {
            m::CREATE_CHAT => parse!(
                CreateChatRequest,
                r,
                title(&r.title)
                    && (1..=100).contains(&r.user_ids.len())
                    && r.user_ids.iter().all(|&id| id > 0)
                    && r.user_ids.iter().collect::<HashSet<_>>().len() == r.user_ids.len()
                    && (0..=YEAR).contains(&r.ttl_period.unwrap_or(0))
                    && r.operation_id >= 0
                    && (r.ttl_period.unwrap_or(0) == 0 || r.operation_id > 0),
                Self::Create(r)
            ),
            m::ADD_CHAT_PARTICIPANT => parse!(
                AddChatParticipantRequest,
                r,
                r.chat_id > 0
                    && r.user_id > 0
                    && (0..=100).contains(&r.forward_limit)
                    && r.operation_id >= 0
                    && (r.forward_limit == 0 || r.operation_id > 0),
                Self::Invite(r.chat_id, r.user_id)
            ),
            m::EDIT_CHAT_TITLE => parse!(
                EditChatTitleRequest,
                r,
                r.chat_id > 0 && title(&r.title),
                Self::Acknowledge(room(r.chat_id))
            ),
            m::UPDATE_CHAT_DESCRIPTION => parse!(
                UpdateChatDescriptionRequest,
                r,
                r.chat_id > 0
                    && !r.description.contains('\0')
                    && r.description.chars().count() <= 2000,
                Self::Acknowledge(room(r.chat_id))
            ),
            m::EDIT_CHAT_ADMIN => parse!(
                EditChatAdminRequest,
                r,
                r.chat_id > 0 && r.user_id > 0,
                Self::Acknowledge(room(r.chat_id))
            ),
            m::REMOVE_CHAT_PARTICIPANT => parse!(
                RemoveChatParticipantRequest,
                r,
                r.chat_id > 0 && r.user_id > 0,
                Self::Acknowledge(room(r.chat_id))
            ),
            m::EDIT_CHAT_RESTRICTED_SCOPES => parse!(
                EditChatRestrictedScopesRequest,
                r,
                r.chat_id > 0
                    && r.user_id > 0
                    && r.restricted_scopes.len() <= 18
                    && !r.restricted_scopes.contains(&0)
                    && r.restricted_scopes.iter().collect::<HashSet<_>>().len()
                        == r.restricted_scopes.len()
                    && r.until_date
                        .is_none_or(|t| (-62135596800..=253402300799).contains(&t.seconds)),
                Self::Acknowledge(room(r.chat_id))
            ),
            m::SET_HISTORY_TTL => parse!(
                SetHistoryTtlRequest,
                r,
                crate::services::validate_target(r.target.as_ref()).is_ok()
                    && (0..=YEAR).contains(&r.period),
                Self::Acknowledge(r.target.ok_or_else(invalid)?)
            ),
            m::START_BOT => parse!(
                StartBotRequest,
                r,
                matches!(r.bot.and_then(|t| t.kind), Some(UserId(1..)))
                    && (r.target == r.bot
                        || matches!(r.target.and_then(|t| t.kind), Some(ChatId(1..))))
                    && r.idempotency_key != 0
                    && r.start_param.len() <= 256
                    && !r
                        .start_param
                        .chars()
                        .any(|c| c.is_control() || c.is_whitespace()),
                Self::Start(r)
            ),
            _ => channels::decode(method, bytes),
        }
    }

    pub(super) fn target(&self) -> Option<p::Target> {
        match self {
            Self::Create(_) | Self::CreateChannel(_) => None,
            Self::Settings(id) | Self::Join(id) | Self::ParticipantHistory(id) => Some(room(*id)),
            Self::InviteChannel(r) => Some(room(r.channel_id)),
            Self::Invite(id, _) => Some(room(*id)),
            Self::Start(r) => r.target,
            Self::Acknowledge(target) => Some(*target),
        }
    }

    pub(super) fn carries_users(&self) -> bool {
        matches!(
            self,
            Self::Create(_) | Self::Invite(..) | Self::Start(_) | Self::InviteChannel(_)
        )
    }

    pub(super) fn actor(&self, principal: &str) -> Result<i64, TinkleError> {
        let actor = principal
            .strip_prefix("user:")
            .and_then(|s| s.parse().ok())
            .filter(|&id| id > 0)
            .ok_or_else(closed)?;
        let conflict = match self {
            Self::Create(r) => r.user_ids.contains(&actor),
            Self::InviteChannel(r) => r.user_ids.contains(&actor),
            Self::Invite(_, id) => *id == actor,
            Self::Start(r) => r.bot.and_then(|t| t.kind) == Some(UserId(actor)),
            Self::Acknowledge(_)
            | Self::CreateChannel(_)
            | Self::Settings(_)
            | Self::Join(_)
            | Self::ParticipantHistory(_) => false,
        };
        if conflict {
            return Err(invalid());
        }
        Ok(actor)
    }

    pub(super) fn validate(
        &self,
        method: &str,
        owner: i64,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
    ) -> Result<Checked, TinkleError> {
        let wire = if matches!(self, Self::Settings(_)) {
            mutation_response::exact_fields(".tinkle.v1.GetFullChannelResponse", raw)?;
            raw.to_vec()
        } else if matches!(self, Self::Start(_)) {
            mutation_response::send_receipt(method, raw, entries)?
        } else {
            mutation_response::action_receipt(method, raw, entries)?
        };
        let mut bodies = vec![];
        let bytes = match self {
            Self::Settings(id) => {
                let full = p::GetFullChannelResponse::decode(raw)
                    .map_err(|_| invalid())?
                    .full_channel
                    .ok_or_else(invalid)?;
                check_settings(*id, &full)?;
                channels::check_chat(full.chat.as_ref().ok_or_else(invalid)?, &[])?;
                wire
            }
            Self::CreateChannel(r) => {
                channels::create(r, owner, &wire, entries)?;
                wire
            }
            Self::Join(id) => {
                let reply = p::JoinChannelResponse::decode(&*wire).map_err(|_| invalid())?;
                let chat = reply.chat.ok_or_else(invalid)?;
                channels::check_chat(&chat, entries)?;
                if chat.chat_id != *id {
                    return Err(invalid());
                }
                wire
            }
            Self::InviteChannel(r) => channels::invite(r, &wire, entries)?,
            Self::ParticipantHistory(_) => {
                channels::history(&wire, entries)?;
                wire
            }
            Self::Create(r) => {
                let mut reply = p::CreateChatResponse::decode(&*wire).map_err(|_| invalid())?;
                let chat = reply.chat.as_ref().ok_or_else(invalid)?;
                if chat.chat_id <= 0
                    || chat.owner_id != owner
                    || chat.chat_type != p::ChatType::Group as i32
                    || chat.title != r.title
                    || chat.participants_count < 0
                    || chat
                        .photo
                        .as_ref()
                        .is_some_and(|p| !actions::chat_photo::valid_representation(p))
                    || withdrawn(room(chat.chat_id), entries)
                {
                    return Err(invalid());
                }
                invitees(
                    &r.user_ids,
                    &reply.missing,
                    &mut reply.users,
                    entries.iter(),
                )?;
                reply.encode_to_vec()
            }
            Self::Invite(id, user) => {
                let mut reply =
                    p::AddChatParticipantResponse::decode(&*wire).map_err(|_| invalid())?;
                invitees(&[*user], &reply.missing, &mut reply.users, entries.iter())?;
                if withdrawn(room(*id), entries) {
                    reply.users.clear();
                }
                reply.encode_to_vec()
            }
            Self::Start(r) => {
                let mut reply = p::StartBotResponse::decode(&*wire).map_err(|_| invalid())?;
                let body = reply.message.as_ref().ok_or_else(invalid)?;
                let seq = body.accept_seq.filter(|&v| v > 0).ok_or_else(invalid)?;
                if body.target != r.target
                    || body.from_id != owner
                    || body.message_id <= 0
                    || body.schedule_date.is_some()
                    || !matches!(body.scheduled_state, 0 | 1)
                    || body.album_id.is_some()
                    || body.call_summary.is_some()
                    || body.reply_to.is_some()
                    || body.media.is_some()
                    || body.body_revision.is_some_and(|v| v <= 0)
                    || !start_text(body, &r.start_param)
                    || body.ttl_period < 0
                    || !crate::chats::engagement::valid_engagement(body)
                    || tinkle_sdk_schema::representations::validate_message_representations(body)
                        .is_err()
                    || receipt::revoked(body, entries)
                {
                    return Err(invalid());
                }
                receipt::identity(r.target, r.idempotency_key, None, Some(body), entries)
                    .map_err(|_| invalid())?;
                bodies.push((body.message_id, seq, body.body_revision));
                let Some(UserId(bot)) = r.bot.and_then(|t| t.kind) else {
                    return Err(invalid());
                };
                invitees(&[bot, owner], &[], &mut reply.users, entries.iter())?;
                // An unversioned room sidecar cannot prove current access.
                reply.chats.clear();
                reply.encode_to_vec()
            }
            Self::Acknowledge(target) => {
                // These receipts have just one bool after update extraction.
                let ack = p::EditChatTitleResponse::decode(&*wire).map_err(|_| invalid())?;
                if !ack.success {
                    entries.retain(|entry| !positive(entry));
                } else if matches!(method, ch::UPDATE_USERNAME | ch::TOGGLE_USERNAME) {
                    let Some(ChatId(chat_id)) = target.kind else {
                        return Err(invalid());
                    };
                    if !entries.iter().any(|u|matches!(&u.change,Some(Change::ChatSettingsChanged(h)) if h.chat_id==chat_id)){
                        entries.push(p::Update{change:Some(Change::ChatSettingsChanged(p::ChatSettingsChanged{chat_id}))});
                    }
                } else if method == ch::EDIT_TITLE {
                    // Even a hintless acknowledgment leaves the current title unknown.
                    let Some(ChatId(chat_id)) = target.kind else {
                        return Err(invalid());
                    };
                    entries.push(p::Update {
                        change: Some(Change::ChatChanged(p::ChatChanged { chat_id })),
                    });
                }
                ack.encode_to_vec()
            }
        };
        // A body carried alongside a room decision is not a history read.
        // Schedule scoped history repair instead of restoring it from this reply.
        Ok(Checked {
            bytes,
            bodies,
            positives: vec![],
        })
    }
}

fn start_text(body: &p::Message, parameter: &str) -> bool {
    if let Some(edited) = body.edit_date {
        return edited.seconds > 0
            && edited.seconds <= 253402300799
            && body
                .date
                .is_none_or(|sent| (edited.seconds, edited.nanos) >= (sent.seconds, sent.nanos))
            && !body.message.trim().is_empty();
    }
    if parameter.is_empty() {
        body.message == "/start"
    } else {
        body.message.strip_prefix("/start ") == Some(parameter)
    }
}

pub(super) struct Disclosure {
    pub(super) room: Option<i64>,
    pub(super) channel_kind: Option<i32>,
    pub(super) withheld_management: bool,
    pub(super) bytes: Vec<u8>,
}

// Profiles are independently committed by the directory owner. Neither a raw
// caller nor a generic decoder may observe uncommitted or superseded fields.
pub(super) fn disclosure(
    method: &str,
    bytes: &[u8],
    target: Option<p::Target>,
) -> Result<Option<Disclosure>, TinkleError> {
    let mut room = target.and_then(|v| match v.kind {
        Some(ChatId(id)) => Some(id),
        _ => None,
    });
    let mut channel_kind = None;
    let mut withheld_management = false;
    let bytes = match method {
        ch::GET_FULL_CHANNEL => {
            let full = p::GetFullChannelResponse::decode(bytes)
                .map_err(|_| invalid())?
                .full_channel
                .ok_or_else(invalid)?;
            channel_kind = full.chat.map(|c| c.chat_type);
            withheld_management = !full.can_set_username;
            #[cfg(tinkle_channel_usernames)]
            {
                withheld_management |= full.usernames.is_none();
            }
            bytes.to_vec()
        }
        ch::CREATE_CHANNEL | ch::JOIN_CHANNEL => {
            let chat = if method == ch::CREATE_CHANNEL {
                p::CreateChannelResponse::decode(bytes)
                    .map_err(|_| invalid())?
                    .chat
            } else {
                p::JoinChannelResponse::decode(bytes)
                    .map_err(|_| invalid())?
                    .chat
            }
            .ok_or_else(invalid)?;
            room = Some(chat.chat_id);
            channel_kind = Some(chat.chat_type);
            bytes.to_vec()
        }
        ch::INVITE_TO_CHANNEL => {
            let mut r = p::InviteToChannelResponse::decode(bytes).map_err(|_| invalid())?;
            // Preserve only the validated successful slots. Empty means an
            // inactive account, not a redacted active account.
            for user in &mut r.invited_users.as_mut().ok_or_else(invalid)?.users {
                let Some(p::user::UserType::Data(data)) = &mut user.user_type else {
                    return Err(invalid());
                };
                *data = p::user::UserData {
                    id: data.id,
                    ..Default::default()
                };
            }
            r.encode_to_vec()
        }
        m::CREATE_CHAT => {
            let mut r = p::CreateChatResponse::decode(bytes).map_err(|_| invalid())?;
            room = r.chat.as_ref().map(|c| c.chat_id);
            r.users.clear();
            r.encode_to_vec()
        }
        m::ADD_CHAT_PARTICIPANT => {
            let mut r = p::AddChatParticipantResponse::decode(bytes).map_err(|_| invalid())?;
            r.users.clear();
            r.encode_to_vec()
        }
        m::START_BOT => {
            let mut r = p::StartBotResponse::decode(bytes).map_err(|_| invalid())?;
            r.users.clear();
            r.encode_to_vec()
        }
        _ => return Ok(None),
    };
    Ok(Some(Disclosure {
        room,
        channel_kind,
        withheld_management,
        bytes,
    }))
}

pub(super) fn repair(
    caller: &Client,
    entries: &mut Vec<p::Update>,
    owner: i64,
    valid: bool,
) -> Result<(), TinkleError> {
    let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
    entries.retain(|u| crate::response_updates::valid_action_sibling(owner, u));
    // A typed action schedules its own scoped read on every exit. A settings
    // acknowledgment alone must not restart unrelated account discovery.
    if caller.room_dispatch.is_none() {
        generation.dialogs.hint(&[]);
    }
    generation.profile_hint(entries);
    repair_body_hints(entries, valid);
    Ok(())
}

/// A sibling body is not a history read or evidence of sender acceptance.
pub(super) fn repair_body_hints(entries: &mut Vec<p::Update>, valid: bool) {
    entries.retain_mut(|entry| {
        let body = match &entry.change {
            Some(Change::MessageAdded(x)) => &x.message,
            Some(Change::MessageEdited(x)) => &x.message,
            Some(Change::PollChanged(x)) => &x.message,
            Some(Change::MessageReactionsChanged(x)) => &x.message,
            Some(Change::MessageAccepted(_)) => return false,
            _ => return true,
        };
        let Some(body) = body else { return false };
        if !valid
            || body.message_id <= 0
            || crate::services::validate_target(body.target.as_ref()).is_err()
        {
            return false;
        }
        entry.change = Some(Change::HistoryChanged(p::HistoryChanged {
            target: body.target,
        }));
        true
    });
}

fn withdrawn(target: p::Target, entries: &[p::Update]) -> bool {
    entries.iter().any(|entry| match &entry.change {
        Some(Change::ChatRemoved(x)) => target == room(x.chat_id),
        Some(Change::ConversationAccessChanged(x)) => x.target == Some(target),
        _ => false,
    })
}

fn positive(entry: &p::Update) -> bool {
    matches!(
        entry.change,
        Some(
            Change::MessageAdded(_)
                | Change::MessageEdited(_)
                | Change::PollChanged(_)
                | Change::MessageReactionsChanged(_)
        )
    )
}

pub(super) fn roster_hint(entry: &p::Update) -> bool {
    matches!(
        entry.change,
        Some(Change::ChatMembersChanged(_) | Change::ChatMemberPermissionsChanged(_))
    )
}

fn invitees<'a>(
    requested: &[i64],
    missing: &[p::MissingInvitee],
    users: &mut Vec<p::User>,
    entries: impl IntoIterator<Item = &'a p::Update>,
) -> Result<(), TinkleError> {
    let mut seen = HashSet::new();
    for id in missing
        .iter()
        .map(|v| v.user_id)
        .chain(users.iter().map(crate::files::user_entity_id))
    {
        if !requested.contains(&id) || !seen.insert(id) {
            return Err(invalid());
        }
    }
    for entry in entries {
        match &entry.change {
            Some(Change::UserChanged(x)) => {
                users.retain(|u| crate::files::user_entity_id(u) != x.user_id)
            }
            Some(Change::PeerBlockChanged(x)) => {
                users.retain(|u| crate::files::user_entity_id(u) != x.user_id)
            }
            Some(
                Change::ReconciliationRequired(_)
                | Change::ContactsChanged(_)
                | Change::ChatMembersChanged(_)
                | Change::ChatMemberPermissionsChanged(_),
            ) => users.clear(),
            _ => (),
        }
    }
    Ok(())
}
