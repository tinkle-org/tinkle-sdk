//! Reduced, sealed storage format. No User, invite, username, file capability
//! or opaque RPC payload is retained here.
use super::*;
use prost::Message;
use tinkle_sdk_schema::proto::{self as p, ChannelParticipantRole as Role};
use tinkle_sdk_storage::StorageError::{self, CacheScopeChanged};

#[derive(Message)]
pub(crate) struct RoomProjection {
    #[prost(message, required, tag = "1")]
    pub chat: p::Chat,
    #[prost(int32, optional, tag = "2")]
    pub ttl: Option<i32>,
    #[prost(message, optional, tag = "3")]
    pub settings: Option<p::ChannelFull>,
    #[prost(message, repeated, tag = "4")]
    pub exact: Vec<RoomRow>,
    #[prost(message, optional, tag = "5")]
    pub members: Option<RoomList>,
    #[prost(message, optional, tag = "6")]
    pub restricted: Option<RoomList>,
    #[prost(message, optional, tag = "7")]
    pub requests: Option<RoomList>,
    #[prost(int64, tag = "8")]
    pub observed: i64,
    #[prost(int64, tag = "9")]
    pub expires: i64,
}

#[derive(Message)]
pub(crate) struct RoomList {
    #[prost(message, repeated, tag = "1")]
    pub rows: Vec<RoomRow>,
    #[prost(int64, tag = "2")]
    pub next: i64,
    #[prost(bool, tag = "3")]
    pub complete: bool,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct RoomRow {
    #[prost(int64, tag = "1")]
    pub id: i64,
    #[prost(enumeration = "Role", tag = "2")]
    pub role: i32,
    #[prost(string, tag = "3")]
    pub rank: String,
    #[prost(message, optional, tag = "4")]
    pub rights: Option<p::ChatAdminScopes>,
    #[prost(message, optional, tag = "5")]
    pub banned: Option<p::ChatBannedRights>,
    #[prost(message, optional, tag = "6")]
    pub group: Option<p::RestrictedUser>,
}

impl TryFrom<p::ChatRestrictedScope> for GroupRestriction {
    type Error = StorageError;
    fn try_from(value: p::ChatRestrictedScope) -> Result<Self, Self::Error> {
        use p::ChatRestrictedScope::*;
        Ok(match value {
            Unspecified => return Err(CacheScopeChanged),
            ViewMessage => Self::ViewMessage,
            SendMessage => Self::SendMessage,
            SendMedia => Self::SendMedia,
            SendStickers => Self::SendStickers,
            SendGifs => Self::SendGifs,
            SendGames => Self::SendGames,
            SendInline => Self::SendInline,
            EmbedLinks => Self::EmbedLinks,
            SendPolls => Self::SendPolls,
            ChangeInfo => Self::ChangeInfo,
            InviteUsers => Self::InviteUsers,
            PinMessages => Self::PinMessages,
            SendText => Self::SendText,
            SendPhoto => Self::SendPhoto,
            SendVideo => Self::SendVideo,
            SendAudio => Self::SendAudio,
            SendVoice => Self::SendVoice,
            SendDocument => Self::SendDocument,
        })
    }
}

impl RoomRow {
    pub(crate) fn until(&self) -> Option<prost_types::Timestamp> {
        self.banned
            .and_then(|v| v.until_date)
            .or_else(|| self.group.as_ref()?.until_date)
    }

    pub(super) fn member(&self) -> Result<RoomMember, StorageError> {
        let until = self.until();
        let until_seconds = until.map(|t| t.seconds);
        let until_nanos = until.map(|t| t.nanos);
        let group_restrictions = if let Some(v) = &self.group {
            let scopes = v
                .restricted_scopes
                .iter()
                .map(|&n| {
                    p::ChatRestrictedScope::try_from(n)
                        .map_err(|_| CacheScopeChanged)?
                        .try_into()
                })
                .collect::<Result<_, _>>()?;
            Some(GroupRestrictions {
                scopes,
                until_seconds,
                until_nanos,
            })
        } else {
            None
        };
        Ok(RoomMember {
            user_id: self.id,
            name: None,
            role: match self.role() {
                Role::Owner => RoomRole::Owner,
                Role::Admin => RoomRole::Admin,
                Role::Member => RoomRole::Member,
                Role::Banned => RoomRole::Restricted,
                Role::Unspecified => return Err(CacheScopeChanged),
            },
            rank: (!self.rank.is_empty()).then(|| self.rank.clone()),
            admin_rights: self.rights.map(|v| RoomAdminRights {
                change_info: v.change_info,
                post_messages: v.post_messages,
                edit_messages: v.edit_messages,
                delete_messages: v.delete_messages,
                manage_participants: v.manage_participants,
                invite_users: v.invite_users,
                pin_messages: v.pin_messages,
                manage_topics: v.manage_topics,
                promote_participants: v.promote_participants,
                manage_chat: v.manage_chat,
                manage_video_chats: v.manage_video_chats,
                anonymous: v.anonymous,
            }),
            group_restrictions,
            channel_restrictions: self.banned.map(|v| ChannelRestrictions {
                view_messages: v.view_messages,
                send_messages: v.send_messages,
                send_media: v.send_media,
                send_stickers: v.send_stickers,
                send_gifs: v.send_gifs,
                send_polls: v.send_polls,
                embed_links: v.embed_links,
                invite_users: v.invite_users,
                change_info: v.change_info,
                until_seconds,
                until_nanos,
            }),
        })
    }
}

impl RoomProjection {
    /// Seed a single protected dialog for encrypted command fixtures. Use a
    /// dedicated cache: this starts its own foreground pass.
    #[cfg(test)]
    pub(crate) async fn seed(mut self, client: &crate::Client) {
        let g = client.session_generation().unwrap();
        let owner = g.profile.get().unwrap().owner;
        let db = client.sqlite_storage().unwrap();
        let session = client
            .session_state
            .preference_epoch(&g)
            .unwrap()
            .0
            .to_be_bytes();
        let deployment = format!(
            "{}:{}",
            client.recipient_deployment().await.unwrap(),
            g.profile.get().unwrap().account_digest()
        );
        let pass = tinkle_sdk_storage::cloud::Pass {
            principal: format!("user:{owner}"),
            incarnation: *g.account_incarnation.get().unwrap(),
            id: 23,
        };
        pass.begin(&db).unwrap();
        let id = self.chat.chat_id;
        db.upsert_chat(
            &pass.principal,
            &crate::cache_projector::encode_chat_row(&self.chat).unwrap(),
        )
        .unwrap();
        db.upsert_dialog(
            &pass.principal,
            &tinkle_sdk_storage::DialogRow {
                peer_kind: "room".into(),
                peer_id: id,
                top_message: 0,
                unread_count: 0,
                read_inbox_max_id: 0,
                read_outbox_max_id: 0,
                pinned: false,
                proto: p::Dialog {
                    target: Some(p::Target {
                        kind: Some(p::target::Kind::ChatId(id)),
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
                origin_stream: String::new(),
                read_state_pending: false,
            },
        )
        .unwrap();
        self.observed = Self::now().unwrap();
        self.expires = self.observed + 300_000;
        let (epoch, ids) = g.room_demand.pending().unwrap();
        db.withdraw_room_state(&pass, ids.as_deref(), || true)
            .unwrap();
        assert!(g.room_demand.flushed(epoch));
        let claim = db
            .claim_room(&pass, deployment, session, id - 1, self.observed, || true)
            .unwrap()
            .unwrap();
        assert_eq!(claim.id, id);
        let value = g.room_demand.seal(id, &self).unwrap();
        claim
            .finish(&db, Some(value), self.expires, self.expires, || true)
            .unwrap();
    }

    pub(crate) fn now() -> Result<i64, StorageError> {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| CacheScopeChanged)?
            .as_millis()
            .try_into()
            .map_err(|_| CacheScopeChanged)
    }

    pub(crate) fn more(&self) -> bool {
        [&self.members, &self.restricted, &self.requests]
            .into_iter()
            .flatten()
            .any(|l| l.next > 0)
    }

    pub(super) fn details(&self, owner: i64) -> Result<RoomDetails, StorageError> {
        let c = &self.chat;
        let channel = self.settings.as_ref().map(|v| ChannelSettings {
            admin_count: v.admins_count,
            restricted_count: v.banned_count,
            can_view_participants: v.can_view_participants,
            can_set_username: v.can_set_username,
            slow_mode_seconds: v.slow_mode_seconds,
            join_request_enabled: v.join_request_enabled,
            pre_history_hidden: v.pre_history_hidden,
            participants_hidden: v.participants_hidden,
        });
        Ok(RoomDetails {
            id: c.chat_id,
            kind: match c.chat_type() {
                p::ChatType::Group => ChatKind::Group,
                p::ChatType::Channel => ChatKind::Channel,
                p::ChatType::Broadcast => ChatKind::Broadcast,
                _ => return Err(CacheScopeChanged),
            },
            title: c.title.clone(),
            about: (self.ttl.is_some() || self.settings.is_some()).then(|| c.about.clone()),
            owner_id: (c.owner_id > 0).then_some(c.owner_id),
            member_count: c.participants_count,
            photo: c
                .photo
                .as_ref()
                .filter(|p| p.photo_id > 0)
                .map(|p| RoomPhoto {
                    photo_id: p.photo_id,
                    main_id: p.file_id,
                }),
            ttl_seconds: self.ttl,
            channel,
            viewer: self
                .exact
                .iter()
                .find(|r| r.id == owner)
                .map(RoomRow::member)
                .transpose()?,
        })
    }
}
