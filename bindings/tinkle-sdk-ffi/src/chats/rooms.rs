//! Application records only. No authorization evidence or server pagination crosses this boundary.
use super::{Chat, ChatKind, FfiError, LocalCoverage, TinkleClient};
pub use tinkle_sdk::chats::{
    ChannelIdentity, ChannelRestrictions, ChannelSettings, GroupRestriction, GroupRestrictions,
    JoinRequest, LocalJoinRequests, LocalRoomDetails, LocalRoomMember, LocalRoomMembers,
    ParticipantHistoryDeletion, RoomAdminRights, RoomDetails, RoomInvitation, RoomMember,
    RoomMemberFilter, RoomPhoto, RoomRole,
};

#[uniffi::remote(Enum)]
enum RoomRole {
    Owner,
    Admin,
    Member,
    Restricted,
}

#[uniffi::remote(Enum)]
enum RoomMemberFilter {
    All,
    Admins,
    Restricted,
}

#[uniffi::remote(Enum)]
enum GroupRestriction {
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

#[uniffi::remote(Record)]
struct RoomAdminRights {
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
struct ChannelRestrictions {
    view_messages: bool,
    send_messages: bool,
    send_media: bool,
    send_stickers: bool,
    send_gifs: bool,
    send_polls: bool,
    embed_links: bool,
    invite_users: bool,
    change_info: bool,
    until_seconds: Option<i64>,
    until_nanos: Option<i32>,
}

#[uniffi::remote(Record)]
struct GroupRestrictions {
    scopes: Vec<GroupRestriction>,
    until_seconds: Option<i64>,
    until_nanos: Option<i32>,
}

#[uniffi::remote(Record)]
struct RoomMember {
    user_id: i64,
    name: Option<String>,
    role: RoomRole,
    rank: Option<String>,
    admin_rights: Option<RoomAdminRights>,
    group_restrictions: Option<GroupRestrictions>,
    channel_restrictions: Option<ChannelRestrictions>,
}

#[uniffi::remote(Record)]
struct ChannelSettings {
    admin_count: i32,
    restricted_count: i32,
    can_view_participants: bool,
    can_set_username: bool,
    slow_mode_seconds: i32,
    join_request_enabled: bool,
    pre_history_hidden: bool,
    participants_hidden: bool,
}

#[uniffi::remote(Record)]
struct RoomPhoto {
    photo_id: i64,
    main_id: i64,
}

#[uniffi::remote(Record)]
struct RoomDetails {
    id: i64,
    kind: ChatKind,
    owner_id: Option<i64>,
    title: String,
    about: Option<String>,
    member_count: i32,
    photo: Option<RoomPhoto>,
    ttl_seconds: Option<i32>,
    channel: Option<ChannelSettings>,
    viewer: Option<RoomMember>,
}

#[uniffi::remote(Record)]
struct LocalRoomDetails {
    revision: i64,
    details: Option<RoomDetails>,
}

#[uniffi::remote(Record)]
struct LocalRoomMember {
    revision: i64,
    member: Option<RoomMember>,
}

#[uniffi::remote(Record)]
struct LocalRoomMembers {
    revision: i64,
    coverage: LocalCoverage,
    members: Vec<RoomMember>,
    next: Option<String>,
}

#[uniffi::remote(Record)]
struct JoinRequest {
    user_id: i64,
    name: Option<String>,
}

#[uniffi::remote(Record)]
struct LocalJoinRequests {
    revision: i64,
    coverage: LocalCoverage,
    requests: Vec<JoinRequest>,
    next: Option<String>,
}

#[uniffi::remote(Record)]
struct ChannelIdentity {
    id: i64,
    title: String,
    broadcast: bool,
}

#[uniffi::remote(Record)]
struct RoomInvitation {
    invited: Vec<i64>,
    missing: Vec<i64>,
}

#[uniffi::remote(Record)]
struct ParticipantHistoryDeletion {
    processed_count: u64,
    completed: bool,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn create_channel(
        &self,
        title: String,
        about: String,
        broadcast: bool,
    ) -> Result<ChannelIdentity, FfiError> {
        Ok(self
            .core_client()
            .create_channel(title, about, broadcast)
            .await?)
    }

    pub async fn join_channel(&self, channel_id: i64) -> Result<ChannelIdentity, FfiError> {
        Ok(self.core_client().join_channel(channel_id).await?)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub async fn local_room_details(&self) -> Result<LocalRoomDetails, FfiError> {
        Ok(self.inner.local_room_details().await?)
    }

    pub async fn local_room_member(&self, user_id: i64) -> Result<LocalRoomMember, FfiError> {
        Ok(self.inner.local_room_member(user_id).await?)
    }

    pub async fn local_room_members(
        &self,
        filter: RoomMemberFilter,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalRoomMembers, FfiError> {
        Ok(self.inner.local_room_members(filter, cursor, limit).await?)
    }

    pub async fn local_join_requests(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalJoinRequests, FfiError> {
        Ok(self.inner.local_join_requests(cursor, limit).await?)
    }

    pub async fn rename_room(&self, title: String) -> Result<(), FfiError> {
        Ok(self.inner.rename_room(title).await?)
    }

    pub async fn set_group_description(&self, about: String) -> Result<(), FfiError> {
        Ok(self.inner.set_group_description(about).await?)
    }

    pub async fn set_history_ttl(&self, seconds: i32) -> Result<(), FfiError> {
        Ok(self.inner.set_history_ttl(seconds).await?)
    }

    pub async fn add_group_member(&self, user_id: i64) -> Result<RoomInvitation, FfiError> {
        Ok(self.inner.add_group_member(user_id).await?)
    }

    pub async fn remove_group_member(&self, user_id: i64) -> Result<(), FfiError> {
        Ok(self.inner.remove_group_member(user_id).await?)
    }

    pub async fn set_group_admin(&self, user_id: i64, admin: bool) -> Result<(), FfiError> {
        Ok(self.inner.set_group_admin(user_id, admin).await?)
    }

    pub async fn set_group_restrictions(
        &self,
        user_id: i64,
        restrictions: GroupRestrictions,
    ) -> Result<(), FfiError> {
        Ok(self
            .inner
            .set_group_restrictions(user_id, restrictions)
            .await?)
    }

    pub async fn delete_channel(&self) -> Result<(), FfiError> {
        Ok(self.inner.delete_channel().await?)
    }

    pub async fn leave_channel(&self) -> Result<(), FfiError> {
        Ok(self.inner.leave_channel().await?)
    }

    pub async fn invite_to_channel(&self, user_ids: Vec<i64>) -> Result<RoomInvitation, FfiError> {
        Ok(self.inner.invite_to_channel(user_ids).await?)
    }

    pub async fn set_channel_admin(
        &self,
        user_id: i64,
        rights: RoomAdminRights,
        rank: String,
    ) -> Result<(), FfiError> {
        Ok(self.inner.set_channel_admin(user_id, rights, rank).await?)
    }

    pub async fn set_channel_restrictions(
        &self,
        user_id: i64,
        restrictions: ChannelRestrictions,
    ) -> Result<(), FfiError> {
        Ok(self
            .inner
            .set_channel_restrictions(user_id, restrictions)
            .await?)
    }

    pub async fn delete_participant_history(
        &self,
        user_id: i64,
    ) -> Result<ParticipantHistoryDeletion, FfiError> {
        Ok(self.inner.delete_participant_history(user_id).await?)
    }

    pub async fn set_participants_hidden(&self, hidden: bool) -> Result<(), FfiError> {
        Ok(self.inner.set_participants_hidden(hidden).await?)
    }

    pub async fn set_pre_history_hidden(&self, hidden: bool) -> Result<(), FfiError> {
        Ok(self.inner.set_pre_history_hidden(hidden).await?)
    }

    pub async fn set_slow_mode(&self, seconds: i32) -> Result<(), FfiError> {
        Ok(self.inner.set_slow_mode(seconds).await?)
    }

    pub async fn set_join_approval(&self, enabled: bool) -> Result<(), FfiError> {
        Ok(self.inner.set_join_approval(enabled).await?)
    }

    pub async fn review_join_request(&self, user_id: i64, approved: bool) -> Result<(), FfiError> {
        Ok(self.inner.review_join_request(user_id, approved).await?)
    }

    pub async fn review_all_join_requests(&self, approved: bool) -> Result<(), FfiError> {
        Ok(self.inner.review_all_join_requests(approved).await?)
    }

    pub async fn check_channel_username(&self, username: String) -> Result<bool, FfiError> {
        Ok(self.inner.check_channel_username(username).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;

    #[test]
    fn room_members_preserve_private_fields_and_full_width_ids() {
        let snapshot = LocalRoomMembers {
            revision: (1 << 53) + 1,
            coverage: LocalCoverage::Partial,
            next: Some("local:page".into()),
            members: vec![RoomMember {
                user_id: i64::MAX,
                role: RoomRole::Member,
                name: None,
                rank: None,
                admin_rights: None,
                channel_restrictions: None,
                group_restrictions: Some(GroupRestrictions {
                    scopes: vec![GroupRestriction::SendPhoto, GroupRestriction::SendText],
                    until_seconds: Some(4_102_444_800),
                    until_nanos: Some(0),
                }),
            }],
        };
        let wire = <LocalRoomMembers as Lower<Tag>>::lower(snapshot.clone());
        assert!(<LocalRoomMembers as Lift<Tag>>::try_lift(wire).unwrap() == snapshot);
        let progress = ParticipantHistoryDeletion {
            processed_count: u64::MAX,
            completed: false,
        };
        let wire = <ParticipantHistoryDeletion as Lower<Tag>>::lower(progress);
        assert_eq!(
            <ParticipantHistoryDeletion as Lift<Tag>>::try_lift(wire).unwrap(),
            progress
        );
    }
}
