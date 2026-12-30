use crate::{FfiError, TinkleClient};
pub use tinkle_sdk::chats::{
    BotAdminRights, BotAudience, BotCommandEntry, BotDirectoryEntry, BotLaunchChoice,
    BotLaunchKind, BotProfileText, BotSettingKey, BotSettingSection, LocalBotSettings,
    LocalOwnedBots,
};

#[uniffi::remote(Enum)]
enum BotSettingSection {
    Commands,
    LaunchTarget,
    Profile,
    Rights,
    Permission,
}

#[uniffi::remote(Enum)]
enum BotAudience {
    Fallback,
    DirectChats,
    GroupChats,
    ChatAdministrators,
    Chat,
    ChatParticipant,
}

#[uniffi::remote(Enum)]
enum BotLaunchKind {
    PlatformDefault,
    CommandList,
    MiniApp,
}

#[uniffi::remote(Record)]
struct BotSettingKey {
    bot_id: i64,
    section: BotSettingSection,
    language_tag: Option<String>,
    scope: Option<BotAudience>,
    chat_id: Option<i64>,
    user_id: Option<i64>,
}
#[uniffi::remote(Record)]
struct BotCommandEntry {
    name: String,
    description: String,
}
#[uniffi::remote(Record)]
struct BotAdminRights {
    change_info: bool,
    post_messages: bool,
    edit_messages: bool,
    delete_messages: bool,
    manage_participants: bool,
    invite_users: bool,
    pin_messages: bool,
    manage_topics: bool,
    promote_participants: bool,
    manage_chat: bool,
    manage_video_chats: bool,
    anonymous: bool,
}
#[uniffi::remote(Record)]
struct BotDirectoryEntry {
    bot_id: i64,
    name: String,
    username: String,
    active_usernames: Vec<String>,
}
#[uniffi::remote(Record)]
struct LocalOwnedBots {
    revision: i64,
    bots: Option<Vec<BotDirectoryEntry>>,
}
#[uniffi::remote(Record)]
struct BotProfileText {
    display_name: String,
    profile_summary: String,
    start_screen_description: String,
}
#[uniffi::remote(Record)]
struct BotLaunchChoice {
    kind: BotLaunchKind,
    label: Option<String>,
    url: Option<String>,
}
#[uniffi::remote(Record)]
struct LocalBotSettings {
    revision: i64,
    commands: Option<Vec<BotCommandEntry>>,
    profile: Option<BotProfileText>,
    launch: Option<BotLaunchChoice>,
    group: Option<BotAdminRights>,
    broadcast: Option<BotAdminRights>,
    can_send: Option<bool>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_owned_bots(&self) -> Result<LocalOwnedBots, FfiError> {
        Ok(self.core_client().local_owned_bots().await?)
    }
    pub async fn local_bot_settings(
        &self,
        selection: BotSettingKey,
    ) -> Result<LocalBotSettings, FfiError> {
        Ok(self.core_client().local_bot_settings(selection).await?)
    }
    pub async fn request_bot_settings(&self, selection: BotSettingKey) -> Result<(), FfiError> {
        Ok(self.core_client().request_bot_settings(selection).await?)
    }
    pub async fn set_bot_commands(
        &self,
        selection: BotSettingKey,
        commands: Vec<BotCommandEntry>,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .set_bot_commands(selection, commands)
            .await?)
    }
    pub async fn clear_bot_commands(&self, selection: BotSettingKey) -> Result<bool, FfiError> {
        Ok(self.core_client().clear_bot_commands(selection).await?)
    }
    pub async fn set_bot_launch_target(
        &self,
        bot_id: i64,
        user_id: i64,
        kind: BotLaunchKind,
        label: Option<String>,
        url: Option<String>,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .set_bot_launch_target(bot_id, user_id, kind, label, url)
            .await?)
    }
    pub async fn set_bot_group_rights(
        &self,
        bot_id: i64,
        rights: BotAdminRights,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .set_bot_group_rights(bot_id, rights)
            .await?)
    }
    pub async fn set_bot_broadcast_rights(
        &self,
        bot_id: i64,
        rights: BotAdminRights,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .set_bot_broadcast_rights(bot_id, rights)
            .await?)
    }
    pub async fn edit_bot_profile(
        &self,
        bot_id: i64,
        language_tag: String,
        display_name: Option<String>,
        profile_summary: Option<String>,
        start_screen_description: Option<String>,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .edit_bot_profile(
                bot_id,
                language_tag,
                display_name,
                profile_summary,
                start_screen_description,
            )
            .await?)
    }
    pub async fn set_bot_username_active(
        &self,
        bot_id: i64,
        username: String,
        active: bool,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .set_bot_username_active(bot_id, username, active)
            .await?)
    }
    pub async fn set_bot_username_order(
        &self,
        bot_id: i64,
        usernames: Vec<String>,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .set_bot_username_order(bot_id, usernames)
            .await?)
    }
    pub async fn allow_bot_messages(&self, bot_id: i64) -> Result<bool, FfiError> {
        Ok(self.core_client().allow_bot_messages(bot_id).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;

    #[test]
    fn bot_audiences_and_withheld_values_survive_round_trip() {
        let key = BotSettingKey {
            bot_id: (1 << 53) + 1,
            section: BotSettingSection::Commands,
            language_tag: Some(String::new()),
            scope: Some(BotAudience::ChatParticipant),
            chat_id: Some(7),
            user_id: Some(i64::MAX),
        };
        let wire = <BotSettingKey as Lower<Tag>>::lower(key);
        let lifted = <BotSettingKey as Lift<Tag>>::try_lift(wire).unwrap();
        assert_eq!(lifted.bot_id, (1 << 53) + 1);
        assert_eq!(lifted.section, BotSettingSection::Commands);
        assert_eq!(lifted.scope, Some(BotAudience::ChatParticipant));
        assert_eq!(lifted.language_tag.as_deref(), Some(""));
        assert_eq!((lifted.chat_id, lifted.user_id), (Some(7), Some(i64::MAX)));

        for can_send in [None, Some(false), Some(true)] {
            let snapshot = LocalBotSettings {
                revision: i64::MAX,
                can_send,
                ..Default::default()
            };
            let wire = <LocalBotSettings as Lower<Tag>>::lower(snapshot);
            let value = <LocalBotSettings as Lift<Tag>>::try_lift(wire).unwrap();
            assert_eq!(value.revision, i64::MAX);
            assert_eq!(value.can_send, can_send);
            assert!(value.commands.is_none() && value.group.is_none() && value.broadcast.is_none());
        }
    }
}
