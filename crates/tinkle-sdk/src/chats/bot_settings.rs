//! Human settings only. No observation authorizes a send or a room action.
use super::*;
use crate::sending::direct::bots as settings;
use p::bot_command_scope::Scope;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Mutex,
};

#[derive(Default)]
pub(crate) struct BotDemand {
    pub(crate) serial: AtomicU64,
    pub(crate) published: AtomicU64,
    /// Also fences a repeated directory scan with no intervening hint.
    pub(crate) withdrawals: AtomicU64,
    pub(crate) pending: Mutex<Vec<p::Update>>,
    /// A directory read cannot enumerate every localized command or private override.
    pub(crate) incomplete: AtomicBool,
}

impl BotDemand {
    pub(crate) fn invalidate_all(&self) {
        self.serial.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn hints(&self, updates: &[p::Update]) {
        use p::update::Change::*;
        for u in updates {
            match &u.change {
                Some(
                    BotChanged(_)
                    | BotCommandsChanged(_)
                    | BotPermissionsChanged(_)
                    | BotLaunchTargetChanged(_),
                ) => {
                    let mut queue = self.pending.lock().unwrap_or_else(|p| p.into_inner());
                    let bounded = match &u.change {
                        Some(BotCommandsChanged(v)) => {
                            v.bot_id > 0
                                && settings::language(&v.language_tag)
                                && settings::scope(v.scope)
                        }
                        Some(BotChanged(v)) => {
                            v.bot_id > 0 && v.language_tag.as_deref().is_none_or(settings::language)
                        }
                        Some(BotLaunchTargetChanged(v)) => v.bot_id > 0 && v.user_id >= 0,
                        Some(BotPermissionsChanged(v)) => v.bot_id > 0,
                        _ => false,
                    };
                    if bounded && !queue.contains(u) {
                        if queue.len() < tinkle_sdk_storage::bot_settings::MAX_WATCHES {
                            queue.push(u.clone());
                        } else {
                            // The old value is hidden now. Do not advertise a complete
                            // sweep when this socket cannot retain another selector.
                            self.incomplete.store(true, Ordering::SeqCst);
                        }
                    }
                    self.invalidate_all();
                }
                Some(PeerBlockChanged(_) | ReconciliationRequired(_)) => self.invalidate_all(),
                _ => {}
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BotSettingSection {
    Commands,
    LaunchTarget,
    Profile,
    Rights,
    Permission,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BotAudience {
    Fallback,
    DirectChats,
    GroupChats,
    ChatAdministrators,
    Chat,
    ChatParticipant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BotLaunchKind {
    PlatformDefault,
    CommandList,
    MiniApp,
}

/// Commands and profiles need an explicit language (empty for the default).
/// A launch target needs a user ID (zero for global). Unrelated fields are rejected.
#[derive(Clone)]
pub struct BotSettingKey {
    pub bot_id: i64,
    pub section: BotSettingSection,
    pub language_tag: Option<String>,
    pub scope: Option<BotAudience>,
    pub chat_id: Option<i64>,
    pub user_id: Option<i64>,
}

pub struct BotCommandEntry {
    pub name: String,
    pub description: String,
}
pub struct BotDirectoryEntry {
    pub bot_id: i64,
    pub name: String,
    pub username: String,
    pub active_usernames: Vec<String>,
}
pub struct LocalOwnedBots {
    pub revision: i64,
    pub bots: Option<Vec<BotDirectoryEntry>>,
}
pub struct BotProfileText {
    pub display_name: String,
    pub profile_summary: String,
    pub start_screen_description: String,
}
pub struct BotLaunchChoice {
    pub kind: BotLaunchKind,
    pub label: Option<String>,
    pub url: Option<String>,
}
#[derive(Default)]
pub struct LocalBotSettings {
    pub revision: i64,
    pub commands: Option<Vec<BotCommandEntry>>,
    pub profile: Option<BotProfileText>,
    pub launch: Option<BotLaunchChoice>,
    pub group: Option<BotAdminRights>,
    pub broadcast: Option<BotAdminRights>,
    pub can_send: Option<bool>,
}

macro_rules! rights {
    ($($field:ident),*)=>{
        pub struct BotAdminRights {$(pub $field:bool),*}
        impl From<p::ChatAdminScopes> for BotAdminRights {
            fn from(r:p::ChatAdminScopes)->Self{ Self{$($field:r.$field),*} }
        }
        impl From<BotAdminRights> for p::ChatAdminScopes {
            fn from(r:BotAdminRights)->Self{ Self{$($field:r.$field),*} }
        }
    }
}
rights!(
    change_info,
    post_messages,
    edit_messages,
    delete_messages,
    manage_participants,
    invite_users,
    pin_messages,
    manage_topics,
    promote_participants,
    manage_chat,
    manage_video_chats,
    anonymous
);

fn invalid() -> TinkleError {
    TinkleError::Configuration("invalid bot selection".into())
}

impl BotSettingKey {
    pub(crate) fn commands(&self) -> Result<p::GetCommandsRequest, TinkleError> {
        if self.section != BotSettingSection::Commands {
            return Err(invalid());
        }
        let scope = match (self.scope, self.chat_id, self.user_id) {
            (Some(BotAudience::Fallback), None, None) => Scope::Fallback(Default::default()),
            (Some(BotAudience::DirectChats), None, None) => Scope::DirectChats(Default::default()),
            (Some(BotAudience::GroupChats), None, None) => Scope::GroupChats(Default::default()),
            (Some(BotAudience::ChatAdministrators), None, None) => {
                Scope::ChatAdministrators(Default::default())
            }
            (Some(BotAudience::Chat), Some(chat_id), None) => {
                Scope::Chat(p::BotCommandScopeChat { chat_id })
            }
            (Some(BotAudience::ChatParticipant), Some(chat_id), Some(user_id)) => {
                Scope::ChatParticipant(p::BotCommandScopeChatParticipant { chat_id, user_id })
            }
            _ => return Err(invalid()),
        };
        let scope = Some(p::BotCommandScope { scope: Some(scope) });
        let language_tag = self.language_tag.clone().ok_or_else(invalid)?;
        if !settings::scope(scope) || !settings::language(&language_tag) {
            return Err(invalid());
        }
        Ok(p::GetCommandsRequest {
            bot_id: self.bot_id,
            scope,
            language_tag,
        })
    }

    pub fn new(bot_id: i64, section: BotSettingSection) -> Self {
        Self {
            bot_id,
            section,
            language_tag: None,
            scope: None,
            chat_id: None,
            user_id: None,
        }
    }
}

impl Client {
    // No prior session may answer a private query, even on the same account.
    pub(crate) async fn unknown_bot_revision(&self, user: i64) -> Result<i64, TinkleError> {
        let scope = super::revisions::ChatScope::capture(
            self,
            user,
            tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS,
        )?;
        let source = scope.check(self)?;
        let db = self.sqlite_storage().ok_or_else(closed)?;
        let principal = scope.principal.clone();
        let revision = read_db(move || {
            let cache = db.principal_cache_incarnation(&principal)?;
            db.chat_revision(&principal, cache, None)?
                .ok_or(StorageError::CacheScopeChanged)
        })
        .await?;
        if scope.check(self)? != source {
            return Err(closed());
        }
        Ok(revision)
    }

    pub async fn local_owned_bots(&self) -> Result<LocalOwnedBots, TinkleError> {
        self.bot_directory(self.chat_owner()?).await
    }

    pub async fn local_bot_settings(
        &self,
        selection: BotSettingKey,
    ) -> Result<LocalBotSettings, TinkleError> {
        self.bot_snapshot(self.chat_owner()?, selection).await
    }

    /// Explicit tracking intent. A local miss never schedules this.
    pub async fn request_bot_settings(&self, selection: BotSettingKey) -> Result<(), TinkleError> {
        if !self.foreground_sync_enabled() {
            return Err(TinkleError::NotConnected("foreground sync required".into()));
        }
        let owner = self.chat_owner()?;
        let caller = self.own_dialog_scope(owner).await?;
        caller.track_bot(owner, selection).await?;
        caller.check_read_owner(owner)
    }

    async fn bot_writer(&self, key: BotSettingKey) -> Result<Client, TinkleError> {
        let owner = self.bot_target_owner(key.bot_id)?;
        let caller = self.own_dialog_scope(owner).await?;
        caller.track_bot(owner, key).await?;
        caller.check_owner_read(Some(owner))?;
        Ok(caller)
    }

    pub async fn set_bot_commands(
        &self,
        selection: BotSettingKey,
        commands: Vec<BotCommandEntry>,
    ) -> Result<bool, TinkleError> {
        let q = selection.commands()?;
        let commands = commands
            .into_iter()
            .map(|c| p::BotCommand {
                name: c.name,
                description: c.description,
            })
            .collect::<Vec<_>>();
        if !settings::commands(&commands) {
            return Err(invalid());
        }
        Ok(self
            .bot_writer(selection)
            .await?
            .bots()
            .set_commands(p::SetCommandsRequest {
                bot_id: q.bot_id,
                scope: q.scope,
                language_tag: q.language_tag,
                commands,
            })
            .await?
            .success)
    }

    pub async fn clear_bot_commands(&self, selection: BotSettingKey) -> Result<bool, TinkleError> {
        let q = selection.commands()?;
        Ok(self
            .bot_writer(selection)
            .await?
            .bots()
            .clear_commands(p::ClearCommandsRequest {
                bot_id: q.bot_id,
                scope: q.scope,
                language_tag: q.language_tag,
            })
            .await?
            .success)
    }

    pub async fn set_bot_launch_target(
        &self,
        bot_id: i64,
        user_id: i64,
        kind: BotLaunchKind,
        label: Option<String>,
        url: Option<String>,
    ) -> Result<bool, TinkleError> {
        use p::bot_launch_target::Target;
        if user_id < 0 {
            return Err(invalid());
        }
        let target = match (kind, label, url) {
            (BotLaunchKind::MiniApp, Some(label), Some(url)) => {
                Target::MiniApp(p::BotLaunchTargetMiniApp { label, url })
            }
            (BotLaunchKind::CommandList, None, None) => Target::CommandList(Default::default()),
            (BotLaunchKind::PlatformDefault, None, None) => {
                Target::PlatformDefault(Default::default())
            }
            _ => return Err(invalid()),
        };
        let launch_target = Some(p::BotLaunchTarget {
            target: Some(target),
        });
        if !settings::launch(launch_target.as_ref()) {
            return Err(invalid());
        }
        let key = BotSettingKey {
            user_id: Some(user_id),
            ..BotSettingKey::new(bot_id, BotSettingSection::LaunchTarget)
        };
        Ok(self
            .bot_writer(key)
            .await?
            .bots()
            .set_launch_target(p::SetLaunchTargetRequest {
                bot_id,
                user_id,
                launch_target,
            })
            .await?
            .success)
    }

    pub async fn edit_bot_profile(
        &self,
        bot_id: i64,
        language_tag: String,
        display_name: Option<String>,
        profile_summary: Option<String>,
        start_screen_description: Option<String>,
    ) -> Result<bool, TinkleError> {
        if !settings::language(&language_tag) {
            return Err(invalid());
        }
        let key = BotSettingKey {
            language_tag: Some(language_tag.clone()),
            ..BotSettingKey::new(bot_id, BotSettingSection::Profile)
        };
        Ok(self
            .bot_writer(key)
            .await?
            .bots()
            .update_bot_profile(p::UpdateBotProfileRequest {
                bot_id,
                language_tag,
                display_name,
                profile_summary,
                start_screen_description,
            })
            .await?
            .success)
    }

    pub async fn set_bot_group_rights(
        &self,
        bot_id: i64,
        rights: BotAdminRights,
    ) -> Result<bool, TinkleError> {
        if rights.post_messages || rights.edit_messages {
            return Err(invalid());
        }
        Ok(self
            .bot_writer(BotSettingKey::new(bot_id, BotSettingSection::Rights))
            .await?
            .bots()
            .set_requested_group_scopes(p::SetRequestedGroupScopesRequest {
                bot_id,
                admin_scopes: Some(rights.into()),
            })
            .await?
            .success)
    }
    pub async fn set_bot_broadcast_rights(
        &self,
        bot_id: i64,
        rights: BotAdminRights,
    ) -> Result<bool, TinkleError> {
        if rights.manage_topics {
            return Err(invalid());
        }
        Ok(self
            .bot_writer(BotSettingKey::new(bot_id, BotSettingSection::Rights))
            .await?
            .bots()
            .set_requested_broadcast_scopes(p::SetRequestedBroadcastScopesRequest {
                bot_id,
                admin_scopes: Some(rights.into()),
            })
            .await?
            .success)
    }
    pub async fn set_bot_username_active(
        &self,
        bot_id: i64,
        username: String,
        active: bool,
    ) -> Result<bool, TinkleError> {
        Ok(self
            .bot_alias_writer(bot_id)
            .await?
            .bots()
            .set_username_active(p::SetUsernameActiveRequest {
                bot_id,
                username,
                active,
            })
            .await?
            .success)
    }
    pub async fn set_bot_username_order(
        &self,
        bot_id: i64,
        usernames: Vec<String>,
    ) -> Result<bool, TinkleError> {
        Ok(self
            .bot_alias_writer(bot_id)
            .await?
            .bots()
            .set_username_order(p::SetUsernameOrderRequest { bot_id, usernames })
            .await?
            .success)
    }
    pub async fn allow_bot_messages(&self, bot_id: i64) -> Result<bool, TinkleError> {
        Ok(self
            .bot_writer(BotSettingKey::new(bot_id, BotSettingSection::Permission))
            .await?
            .bots()
            .allow_messages_from(p::AllowMessagesFromRequest { bot_id })
            .await?
            .success)
    }

    // Alias readback is the full owner directory, not a localized selector.
    async fn bot_alias_writer(&self, bot_id: i64) -> Result<Client, TinkleError> {
        let owner = self.bot_target_owner(bot_id)?;
        let caller = self.own_dialog_scope(owner).await?;
        caller.check_read_owner(owner)?;
        Ok(caller)
    }

    fn bot_target_owner(&self, bot_id: i64) -> Result<i64, TinkleError> {
        let owner = self.chat_owner()?;
        if bot_id <= 0 || bot_id == owner {
            return Err(invalid());
        }
        Ok(owner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{session_review_tests::support, Enrollment, InMemoryCursorStore, TrustSource};

    #[tokio::test]
    async fn invalid_bot_mutation_selectors_fail_before_connection_checks() {
        let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new(
            support::config("127.0.0.1:1".parse().unwrap()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            InMemoryCursorStore::new(),
        );
        for bot_id in [-1, 0, 42] {
            assert!(matches!(
                client.allow_bot_messages(bot_id).await,
                Err(TinkleError::Configuration(_))
            ));
        }
        let launch = |user_id| {
            client.set_bot_launch_target(72, user_id, BotLaunchKind::CommandList, None, None)
        };
        let profile = |language: &str| {
            client.edit_bot_profile(72, language.into(), Some("Bot".into()), None, None)
        };
        assert!(matches!(
            launch(-1).await,
            Err(TinkleError::Configuration(_))
        ));
        assert!(matches!(
            profile("en_US").await,
            Err(TinkleError::Configuration(_))
        ));
        assert!(matches!(launch(0).await, Err(TinkleError::NotConnected(_))));
        assert!(matches!(
            profile("").await,
            Err(TinkleError::NotConnected(_))
        ));
    }
}
