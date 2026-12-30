//! Local group and channel state. A visible role is not authority for a later operation.
use super::{ChatKind, LocalCoverage};

mod demand;
mod local;
mod projection;
pub(crate) use demand::RoomDemand;
pub(crate) use projection::{RoomList, RoomProjection, RoomRow};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoomRole {
    Owner,
    Admin,
    Member,
    Restricted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoomMemberFilter {
    All,
    Admins,
    Restricted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GroupRestriction {
    ViewMessage,
    SendMessage,
    SendMedia,
    SendStickers,
    SendGifs,
    SendGames,
    SendInline,
    EmbedLinks,
    SendPolls,
    ChangeInfo,
    InviteUsers,
    PinMessages,
    SendText,
    SendPhoto,
    SendVideo,
    SendAudio,
    SendVoice,
    SendDocument,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RoomAdminRights {
    pub change_info: bool,
    pub post_messages: bool,
    pub edit_messages: bool,
    pub delete_messages: bool,
    pub manage_participants: bool,
    pub invite_users: bool,
    pub pin_messages: bool,
    pub manage_topics: bool,
    pub promote_participants: bool,
    pub manage_chat: bool,
    pub manage_video_chats: bool,
    pub anonymous: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChannelRestrictions {
    pub view_messages: bool,
    pub send_messages: bool,
    pub send_media: bool,
    pub send_stickers: bool,
    pub send_gifs: bool,
    pub send_polls: bool,
    pub embed_links: bool,
    pub invite_users: bool,
    pub change_info: bool,
    pub until_seconds: Option<i64>,
    pub until_nanos: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupRestrictions {
    pub scopes: Vec<GroupRestriction>,
    pub until_seconds: Option<i64>,
    pub until_nanos: Option<i32>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct RoomMember {
    pub user_id: i64,
    pub name: Option<String>,
    pub role: RoomRole,
    pub rank: Option<String>,
    pub admin_rights: Option<RoomAdminRights>,
    pub group_restrictions: Option<GroupRestrictions>,
    pub channel_restrictions: Option<ChannelRestrictions>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelSettings {
    pub admin_count: i32,
    pub restricted_count: i32,
    pub can_view_participants: bool,
    pub can_set_username: bool,
    pub slow_mode_seconds: i32,
    pub join_request_enabled: bool,
    pub pre_history_hidden: bool,
    pub participants_hidden: bool,
}

/// Stable photo identity, not a URL or a download grant.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RoomPhoto {
    pub photo_id: i64,
    pub main_id: i64,
}

#[derive(Clone, PartialEq, Eq)]
pub struct RoomDetails {
    pub id: i64,
    pub kind: ChatKind,
    pub owner_id: Option<i64>,
    pub title: String,
    /// Absence is withheld. An explicitly empty description is a current value.
    pub about: Option<String>,
    pub member_count: i32,
    pub photo: Option<RoomPhoto>,
    pub ttl_seconds: Option<i32>,
    pub channel: Option<ChannelSettings>,
    pub viewer: Option<RoomMember>,
}

/// A missing room or viewer conveys no permissions. Basic metadata may outlive private details.
#[derive(Clone, PartialEq, Eq)]
pub struct LocalRoomDetails {
    pub revision: i64,
    pub details: Option<RoomDetails>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct LocalRoomMember {
    pub revision: i64,
    pub member: Option<RoomMember>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct LocalRoomMembers {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub members: Vec<RoomMember>,
    pub next: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct JoinRequest {
    pub user_id: i64,
    pub name: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct LocalJoinRequests {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub requests: Vec<JoinRequest>,
    pub next: Option<String>,
}
