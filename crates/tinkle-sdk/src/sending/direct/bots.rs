//! Human management and recipient consent. Acknowledgments are not current
//! settings, ownership, room permissions or authority to send a message.
use super::*;
use crate::liveness::LiveGeneration;
use p::bot_command_scope::Scope;
use std::collections::HashSet;
use tinkle_sdk_schema::methods::botsservice as rpc;

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid bot setting or response".into())
}

// Preserve the exact selector. Unsupported extensions never select a fallback.
pub(crate) fn language(tag: &str) -> bool {
    if tag.is_empty() {
        return true;
    }
    if tag.len() > 63 {
        return false;
    }
    let alpha = |s: &str| s.bytes().all(|b| b.is_ascii_alphabetic());
    let mut parts = tag.split('-').peekable();
    let Some(first) = parts.next() else {
        return false;
    };
    if !(2..=8).contains(&first.len()) || !alpha(first) {
        return false;
    }
    parts.next_if(|s| s.len() == 4 && alpha(s));
    parts.next_if(|s| {
        s.len() == 2 && alpha(s) || s.len() == 3 && s.bytes().all(|b| b.is_ascii_digit())
    });
    let mut seen = HashSet::new();
    parts.all(|s| {
        ((5..=8).contains(&s.len()) || s.len() == 4 && s.as_bytes()[0].is_ascii_digit())
            && s.bytes().all(|b| b.is_ascii_alphanumeric())
            && seen.insert(s.to_ascii_lowercase())
    })
}

pub(crate) fn scope(scope: Option<p::BotCommandScope>) -> bool {
    match scope.and_then(|s| s.scope) {
        Some(Scope::Chat(v)) => v.chat_id > 0,
        Some(Scope::ChatParticipant(v)) => v.chat_id > 0 && v.user_id > 0,
        Some(Scope::Fallback(_) | Scope::DirectChats(_) | Scope::GroupChats(_))
        | Some(Scope::ChatAdministrators(_)) => true,
        None => false,
    }
}

pub(crate) fn commands(list: &[p::BotCommand]) -> bool {
    let mut names = HashSet::new();
    list.len() <= 100
        && list.iter().all(|cmd| {
            (1..=32).contains(&cmd.name.len())
                && cmd
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                && names.insert(&cmd.name)
                && (3..=256).contains(&cmd.description.chars().count())
                && !cmd.description.trim().is_empty()
        })
}

pub(crate) fn launch(value: Option<&p::BotLaunchTarget>) -> bool {
    use p::bot_launch_target::Target;
    match value.and_then(|v| v.target.as_ref()) {
        None => false,
        Some(Target::PlatformDefault(_) | Target::CommandList(_)) => true,
        Some(Target::MiniApp(app)) => {
            let Some(host) = app
                .url
                .strip_prefix("https://")
                .and_then(|s| s.split(['/', '?', '#']).next())
            else {
                return false;
            };
            !app.label.trim().is_empty()
                && app.label.chars().count() <= 64
                && app.url.len() <= 4096
                && !app
                    .url
                    .contains(|c: char| c.is_control() || c.is_whitespace() || c == '\\')
                && host.len() <= 253
                && host.split('.').all(|s| {
                    (1..=63).contains(&s.len())
                        && !s.starts_with('-')
                        && !s.ends_with('-')
                        && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
                })
        }
    }
}

fn alias(name: &str) -> bool {
    (1..=64).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn ordered(names: &[String], seen: &mut HashSet<String>) -> bool {
    names.len() <= 100
        && names
            .iter()
            .all(|s| alias(s) && seen.insert(s.to_ascii_lowercase()))
}

pub(crate) fn owned(list: &[p::OwnedBot], owner: i64) -> bool {
    let mut names = HashSet::new();
    let mut ids = HashSet::new();
    list.len() <= 256
        && list.iter().all(|bot| {
            bot.bot_id > 0
                && bot.bot_id != owner
                && ids.insert(bot.bot_id)
                && bot.name.chars().count() <= 64
                && bot.active_usernames.first().map_or("", String::as_str) == bot.username
                && ordered(&bot.active_usernames, &mut names)
        })
}

pub(crate) fn profile(value: &p::LocalizedBotProfile) -> bool {
    value.display_name.chars().count() <= 64
        && value.profile_summary.chars().count() <= 120
        && value.start_screen_description.chars().count() <= 512
}

pub(super) struct Selection {
    bot: Option<i64>,
    read: bool,
}

// Fence overlapping reads even when a dispatched writer loses its waiter.
// This clock is neither a persisted revision nor proof that the write won.
pub(crate) struct Fence<'a> {
    generation: &'a LiveGeneration,
    read_at: Option<u64>,
}

impl<'a> Fence<'a> {
    pub(crate) fn writer(generation: &'a LiveGeneration) -> Self {
        generation.bot_writers.fetch_add(1, Ordering::SeqCst);
        Self {
            generation,
            read_at: None,
        }
    }

    pub(super) fn check(&self) -> Result<(), TinkleError> {
        if self.read_at.is_some_and(|v| !current(self.generation, v)) {
            return Err(TinkleError::Sync("bot settings changed during read".into()));
        }
        Ok(())
    }
}

pub(crate) fn current(generation: &LiveGeneration, revision: u64) -> bool {
    generation.bot_writers.load(Ordering::SeqCst) == 0
        && generation.bot_settings.load(Ordering::SeqCst) == revision
}

impl Drop for Fence<'_> {
    fn drop(&mut self) {
        if self.read_at.is_none() {
            self.generation.bot_demand.invalidate_all();
            self.generation
                .bot_observations
                .fetch_add(1, Ordering::SeqCst);
            self.generation.bot_settings.fetch_add(1, Ordering::SeqCst);
            self.generation.bot_writers.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Selection {
    pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        macro_rules! parse {
            ($ty:ident, $r:ident, $valid:expr) => {{
                let $r = p::$ty::decode(bytes).map_err(|_| invalid())?;
                if $r.bot_id <= 0 || !($valid) {
                    return Err(invalid());
                }
                (Some($r.bot_id), $r.encode_to_vec())
            }};
        }
        let (bot, encoded) = match method {
            rpc::SET_COMMANDS => parse!(
                SetCommandsRequest,
                r,
                scope(r.scope) && language(&r.language_tag) && commands(&r.commands)
            ),
            rpc::CLEAR_COMMANDS => parse!(
                ClearCommandsRequest,
                r,
                scope(r.scope) && language(&r.language_tag)
            ),
            rpc::GET_COMMANDS => parse!(
                GetCommandsRequest,
                r,
                scope(r.scope) && language(&r.language_tag)
            ),
            rpc::SET_LAUNCH_TARGET => parse!(
                SetLaunchTargetRequest,
                r,
                r.user_id >= 0 && launch(r.launch_target.as_ref())
            ),
            rpc::GET_LAUNCH_TARGET => parse!(GetLaunchTargetRequest, r, r.user_id >= 0),
            rpc::SET_REQUESTED_GROUP_SCOPES => {
                parse!(SetRequestedGroupScopesRequest, r, r.admin_scopes.is_some())
            }
            rpc::SET_REQUESTED_BROADCAST_SCOPES => parse!(
                SetRequestedBroadcastScopesRequest,
                r,
                r.admin_scopes.is_some()
            ),
            rpc::UPDATE_BOT_PROFILE => parse!(
                UpdateBotProfileRequest,
                r,
                language(&r.language_tag)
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
                        .is_none_or(|s| s.chars().count() <= 512)
            ),
            rpc::GET_BOT_PROFILE => parse!(GetBotProfileRequest, r, language(&r.language_tag)),
            rpc::SET_USERNAME_ACTIVE => parse!(SetUsernameActiveRequest, r, alias(&r.username)),
            rpc::SET_USERNAME_ORDER => parse!(
                SetUsernameOrderRequest,
                r,
                ordered(&r.usernames, &mut HashSet::new())
            ),
            rpc::LIST_OWNED_BOTS if bytes.is_empty() => (None, vec![]),
            rpc::ALLOW_MESSAGES_FROM => parse!(AllowMessagesFromRequest, r, true),
            rpc::CAN_MESSAGE_ME => parse!(CanMessageMeRequest, r, true),
            _ => return Err(invalid()),
        };
        let read = matches!(
            method,
            rpc::GET_COMMANDS
                | rpc::GET_LAUNCH_TARGET
                | rpc::GET_BOT_PROFILE
                | rpc::LIST_OWNED_BOTS
                | rpc::CAN_MESSAGE_ME
        );
        Ok((Self { bot, read }, encoded))
    }

    pub(super) fn bind<'a>(&self, caller: &'a Client) -> Result<Fence<'a>, TinkleError> {
        if self.bot == Some(caller.check_owner_read(None)?) {
            return Err(invalid());
        }
        let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
        if !self.read {
            return Ok(Fence::writer(generation));
        }
        let fence = Fence {
            generation,
            read_at: Some(generation.bot_settings.load(Ordering::SeqCst)),
        };
        fence.check()?;
        Ok(fence)
    }

    pub(super) fn validate(
        self,
        rpc: &MethodInfo,
        caller: &Client,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
    ) -> Result<Checked, TinkleError> {
        let bytes = if self.read {
            let owner = caller.check_owner_read(None)?;
            if raw.len() > 128 * 1024 {
                return Err(invalid());
            }
            mutation_response::exact_fields(rpc.output_type, raw)?;
            macro_rules! read {
                ($ty:ident, $r:ident, $valid:expr) => {{
                    let $r = p::$ty::decode(raw).map_err(|_| invalid())?;
                    if !($valid) {
                        return Err(invalid());
                    }
                    $r.encode_to_vec()
                }};
            }
            match rpc.path {
                rpc::GET_COMMANDS => read!(GetCommandsResponse, r, commands(&r.commands)),
                rpc::GET_LAUNCH_TARGET => {
                    read!(GetLaunchTargetResponse, r, launch(r.launch_target.as_ref()))
                }
                rpc::GET_BOT_PROFILE => read!(
                    GetBotProfileResponse,
                    r,
                    r.profile.as_ref().is_none_or(profile)
                ),
                rpc::LIST_OWNED_BOTS => read!(ListOwnedBotsResponse, r, owned(&r.bots, owner)),
                rpc::CAN_MESSAGE_ME => read!(CanMessageMeResponse, r, true),
                _ => return Err(invalid()),
            }
        } else {
            // Never forward another user's launch selector or treat an
            // unversioned hint as evidence of the caller's requested change.
            let receipt = mutation_response::action_receipt(rpc.path, raw, entries)
                .and_then(|wire| acknowledgment(rpc.path, &wire));
            entries.retain(|u| match &u.change {
                Some(
                    Change::BotCommandsChanged(_)
                    | Change::BotLaunchTargetChanged(_)
                    | Change::BotChanged(_)
                    | Change::BotPermissionsChanged(_),
                ) => false,
                Some(Change::MessagesRemoved(x)) => {
                    crate::response_updates::valid_removals(x)
                        && crate::services::validate_target(x.target.as_ref()).is_ok()
                }
                _ => true,
            });
            rooms::repair_body_hints(entries, matches!(receipt, Ok((true, _))));
            receipt?.1
        };
        Ok(Checked {
            bytes,
            positives: vec![],
            bodies: vec![],
        })
    }
}

fn acknowledgment(method: &str, wire: &[u8]) -> Result<(bool, Vec<u8>), TinkleError> {
    macro_rules! ack {
        ($ty:ident) => {{
            let reply = p::$ty::decode(wire).map_err(|_| invalid())?;
            Ok((reply.success, reply.encode_to_vec()))
        }};
    }
    match method {
        rpc::SET_COMMANDS => ack!(SetCommandsResponse),
        rpc::CLEAR_COMMANDS => ack!(ClearCommandsResponse),
        rpc::SET_LAUNCH_TARGET => ack!(SetLaunchTargetResponse),
        rpc::SET_REQUESTED_GROUP_SCOPES => ack!(SetRequestedGroupScopesResponse),
        rpc::SET_REQUESTED_BROADCAST_SCOPES => ack!(SetRequestedBroadcastScopesResponse),
        rpc::UPDATE_BOT_PROFILE => ack!(UpdateBotProfileResponse),
        rpc::SET_USERNAME_ACTIVE => ack!(SetUsernameActiveResponse),
        rpc::SET_USERNAME_ORDER => ack!(SetUsernameOrderResponse),
        rpc::ALLOW_MESSAGES_FROM => ack!(AllowMessagesFromResponse),
        _ => Err(invalid()),
    }
}
