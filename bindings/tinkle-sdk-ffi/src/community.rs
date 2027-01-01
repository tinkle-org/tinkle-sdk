use crate::{publications::PublicationKind, FfiSendError, TinkleClient};
use tinkle_sdk::{publications::Kind, SendError};
use tinkle_sdk_schema::proto as p;

pub(crate) fn scoped_only() -> crate::FfiError {
    crate::FfiError::Codec("use the scoped community command".into())
}

#[derive(uniffi::Record)]
pub struct CreatedGroup {
    pub id: i64,
    pub title: String,
    pub missing: Vec<i64>,
}
#[derive(uniffi::Enum)]
pub enum BoostSelection {
    Group { id: i64 },
    Channel { id: i64 },
    Release,
}
#[derive(uniffi::Record)]
pub struct LocalBoostChange {
    pub revision: i64,
    pub owner_revision: Option<u64>,
    pub group_id: Option<i64>,
    pub channel_id: Option<i64>,
}
#[derive(uniffi::Record)]
pub struct PublicationPolicy {
    pub mode: i32,
    pub user_ids: Vec<i64>,
}

impl From<PublicationKind> for Kind {
    fn from(k: PublicationKind) -> Self {
        match k {
            PublicationKind::Daily => Self::Daily,
            PublicationKind::Post => Self::Post,
        }
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn delete_own_history(
        &self,
        owner: i64,
        chat: String,
    ) -> Result<Option<u64>, FfiSendError> {
        let t = crate::own_dialog::target(&chat).map_err(|_| SendError::InvalidRequest)?;
        Ok(self.core_client().delete_own_history(owner, t).await?)
    }
    pub async fn start_private_bot(&self, owner: i64, bot: i64) -> Result<(), FfiSendError> {
        Ok(self.core_client().start_private_bot(owner, bot).await?)
    }
    pub async fn set_message_reaction(
        &self,
        owner: i64,
        chat: String,
        message: i64,
        emoji: Option<String>,
        recent: bool,
    ) -> Result<(), FfiSendError> {
        let t = crate::own_dialog::target(&chat).map_err(|_| SendError::InvalidRequest)?;
        Ok(self
            .core_client()
            .set_message_reaction(owner, t, message, emoji, recent)
            .await?)
    }
    pub async fn create_owned_group(
        &self,
        owner: i64,
        title: String,
        members: Vec<i64>,
    ) -> Result<CreatedGroup, FfiSendError> {
        let (id, title, missing) = self
            .core_client()
            .create_owned_group(owner, title, members)
            .await?;
        Ok(CreatedGroup { id, title, missing })
    }
    pub async fn local_boost_change(&self) -> Result<LocalBoostChange, crate::FfiError> {
        use tinkle_sdk::chats::BoostRoom;
        let change = self.core_client().local_boost_change().await?;
        let (group_id, channel_id) = match change.pending.and_then(|item| item.destination) {
            Some(BoostRoom::Group(id)) => (Some(id), None),
            Some(BoostRoom::Channel(id)) => (None, Some(id)),
            None => (None, None),
        };
        Ok(LocalBoostChange {
            revision: change.revision,
            owner_revision: change.pending.map(|item| item.owner_revision),
            group_id,
            channel_id,
        })
    }

    pub async fn submit_boost_assignment(
        &self,
        owner: i64,
        owner_revision: u64,
        selection: BoostSelection,
        retry: bool,
    ) -> Result<(), FfiSendError> {
        use tinkle_sdk::chats::BoostRoom;
        let destination = match selection {
            BoostSelection::Group { id } => Some(BoostRoom::Group(id)),
            BoostSelection::Channel { id } => Some(BoostRoom::Channel(id)),
            BoostSelection::Release => None,
        };
        Ok(self
            .core_client()
            .submit_boost_assignment(owner, owner_revision, destination, retry)
            .await?)
    }

    pub async fn change_boost_assignment(
        &self,
        owner: i64,
        revision: u64,
        selection: BoostSelection,
    ) -> Result<(), FfiSendError> {
        use p::{apply_boosts_request::Assignment, room_query_target::Room};
        let target = |room| Assignment::Target(p::RoomQueryTarget { room: Some(room) });
        let a = match selection {
            BoostSelection::Release => Assignment::Release(()),
            BoostSelection::Group { id } => target(Room::ChatId(id)),
            BoostSelection::Channel { id } => target(Room::ChannelId(id)),
        };
        Ok(self
            .core_client()
            .change_boost_assignment(owner, revision, a)
            .await?)
    }
    pub async fn set_publication_like(
        &self,
        owner: i64,
        post: i64,
        liked: bool,
    ) -> Result<(), FfiSendError> {
        Ok(self
            .core_client()
            .set_publication_like(owner, post, liked)
            .await?)
    }
    pub async fn mark_viewed_daily(&self, owner: i64, daily: i64) -> Result<(), FfiSendError> {
        Ok(self.core_client().mark_viewed_daily(owner, daily).await?)
    }
    pub async fn save_owned_daily(&self, owner: i64, daily: i64) -> Result<i64, FfiSendError> {
        Ok(self.core_client().save_owned_daily(owner, daily).await?)
    }
    pub async fn delete_owned_publication(
        &self,
        owner: i64,
        kind: PublicationKind,
        item: i64,
    ) -> Result<(), FfiSendError> {
        Ok(self
            .core_client()
            .delete_owned_publication(owner, kind.into(), item)
            .await?)
    }
    pub async fn edit_owned_publication(
        &self,
        owner: i64,
        kind: PublicationKind,
        item: i64,
        caption: Option<String>,
        policy: Option<PublicationPolicy>,
    ) -> Result<(), FfiSendError> {
        Ok(self
            .core_client()
            .edit_owned_publication(
                owner,
                kind.into(),
                item,
                caption,
                policy.map(|s| p::SocialAudience {
                    mode: s.mode,
                    user_ids: s.user_ids,
                }),
            )
            .await?)
    }
}
