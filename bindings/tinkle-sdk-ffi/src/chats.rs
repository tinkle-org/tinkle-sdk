//! Local chat queries, committed revisions and scoped chat operations.
use crate::{thread_messages::ThreadReadError, FfiError, FfiOutgoingState, TinkleClient};
use std::sync::Arc;
use tinkle_sdk::chats::{
    self as core, ChatKind, ChatListItem, ChatMessage, ChatMessageKind, ChatOperation, ChatRevision,
};
use tinkle_sdk::ChatId;

pub mod activity;
#[cfg(tinkle_async_actions)]
pub mod attachments;
pub mod bot_settings;
pub mod call_history;
pub mod engagement;
mod history_deletion;
mod local;
mod mutations;
mod participants;
pub mod rooms;
pub mod sticker_commands;
pub mod sticker_packs;
mod unread;
mod writers;
pub use local::*;
pub use mutations::*;
pub use participants::{LocalReactorPage, LocalVoterPage, Reactor};
pub use unread::{LocalReadState, LocalUnreadPage};
pub use writers::{AuthoredSubject, PendingText};

/// A local invalidation for the owner's chat snapshots, not a replay cursor.
#[uniffi::remote(Record)]
struct ChatRevision {
    revision: i64,
}

#[derive(uniffi::Object)]
pub struct ChatRevisionSubscription {
    inner: core::ChatRevisionSubscription,
}

#[uniffi::export(async_runtime = "tokio")]
impl ChatRevisionSubscription {
    /// One outstanding pull. None is terminal; discard the previous scope's data.
    pub async fn next(&self) -> Result<Option<ChatRevision>, FfiError> {
        Ok(self.inner.next().await?)
    }

    /// Wake a pending pull and stop only this observer.
    pub fn stop(&self) {
        self.inner.stop();
    }
}

#[uniffi::remote(Enum)]
enum ChatKind {
    User,
    Group,
    Channel,
    Broadcast,
    UnknownRoom,
}

#[uniffi::remote(Enum)]
enum ChatMessageKind {
    Text,
    Photo,
    Document,
    Sticker,
    Video,
    Audio,
    Voice,
    Contact,
    Poll,
    Location,
    Call,
    Unknown,
}

#[uniffi::remote(Record)]
struct ChatMessage {
    target_key: String,
    message_id: i64,
    accept_seq: i64,
    body_revision: Option<i64>,
    from_id: i64,
    sender_name: String,
    date_seconds: Option<i64>,
    date_nanos: i32,
    kind: ChatMessageKind,
    text: String,
    file_id: Option<i64>,
    sticker_emoji: Option<String>,
    album_id: Option<i64>,
    edited: bool,
    pinned: bool,
}

#[uniffi::remote(Record)]
struct ChatListItem {
    target_key: String,
    peer_id: i64,
    kind: ChatKind,
    title: String,
    member_count: Option<i32>,
    muted: bool,
    pinned: bool,
    space_id: i64,
    unread_count: i32,
    unread_mention_count: Option<i64>,
    unread_reaction_count: Option<i64>,
    read_inbox_max_id: i64,
    read_outbox_max_id: Option<i64>,
    read_state_pending: bool,
    top_message: i64,
    preview: Option<ChatMessage>,
}

#[uniffi::remote(Enum)]
enum ChatOperation {
    SendMessage,
    SendMedia,
    SendAlbum,
}

#[derive(uniffi::Record)]
pub struct ChatOutboxSummary {
    pub operation_id: String,
    pub target_key: String,
    pub operation: ChatOperation,
    pub state: FfiOutgoingState,
    pub revision: i64,
}

impl From<core::ChatOutboxSummary> for ChatOutboxSummary {
    fn from(job: core::ChatOutboxSummary) -> Self {
        Self {
            operation_id: job.operation_id,
            target_key: job.target_key,
            operation: job.operation,
            state: job.state.into(),
            revision: job.revision,
        }
    }
}

#[derive(uniffi::Record)]
pub struct ChatListSnapshot {
    pub revision: i64,
    pub chats: Vec<ChatListItem>,
    pub outbox: Vec<ChatOutboxSummary>,
}

#[derive(uniffi::Record)]
pub struct ChatHistorySnapshot {
    pub revision: i64,
    pub target_key: String,
    pub messages: Vec<ChatMessage>,
    pub outbox: Vec<ChatOutboxSummary>,
}

impl From<core::ChatListSnapshot> for ChatListSnapshot {
    fn from(snapshot: core::ChatListSnapshot) -> Self {
        Self {
            revision: snapshot.revision,
            chats: snapshot.chats,
            outbox: snapshot.outbox.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<core::ChatHistorySnapshot> for ChatHistorySnapshot {
    fn from(snapshot: core::ChatHistorySnapshot) -> Self {
        Self {
            revision: snapshot.revision,
            target_key: snapshot.target_key,
            messages: snapshot.messages,
            outbox: snapshot.outbox.into_iter().map(Into::into).collect(),
        }
    }
}

#[uniffi::remote(Enum)]
enum ChatId {
    User(i64),
    Room(i64),
}

#[derive(uniffi::Object)]
pub struct Chat {
    inner: Arc<tinkle_sdk::Chat>,
}

#[derive(uniffi::Object)]
pub struct MessageThread {
    inner: tinkle_sdk::MessageThread,
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub async fn local_messages(&self, limit: u32) -> Result<ChatHistorySnapshot, FfiError> {
        Ok(self.inner.local_messages(limit).await?.into())
    }

    pub fn thread(&self, root_id: i64) -> Result<Arc<MessageThread>, ThreadReadError> {
        Ok(Arc::new(MessageThread {
            inner: self.inner.thread(root_id)?,
        }))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub fn chat(&self, id: ChatId) -> Result<Arc<Chat>, FfiError> {
        Ok(Arc::new(Chat {
            inner: self.core_client().chat(id)?,
        }))
    }

    pub async fn local_chats(&self, limit: u32) -> Result<ChatListSnapshot, FfiError> {
        Ok(self.core_client().local_chats(limit).await?.into())
    }

    /// Observe the initial and subsequent coalesced SQLite revisions without connecting.
    pub async fn subscribe_chat_revisions(
        &self,
        owner: i64,
    ) -> Result<Arc<ChatRevisionSubscription>, FfiError> {
        Ok(Arc::new(ChatRevisionSubscription {
            inner: self.core_client().subscribe_chat_revisions(owner).await?,
        }))
    }

    /// Replace the chat list from 1–100 cached heads for the installed owner.
    pub async fn chat_list_snapshot(
        &self,
        owner: i64,
        limit: u32,
    ) -> Result<ChatListSnapshot, FfiError> {
        let snapshot = self.core_client().chat_list_snapshot(owner, limit).await?;
        Ok(snapshot.into())
    }

    /// Read the newest 1–200 cached candidates, in ascending acceptance order.
    pub async fn chat_history_snapshot(
        &self,
        owner: i64,
        target_key: String,
        limit: u32,
    ) -> Result<ChatHistorySnapshot, FfiError> {
        let snapshot = self
            .core_client()
            .chat_history_snapshot(owner, target_key, limit)
            .await?;
        Ok(snapshot.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn chat_revision_preserves_full_width_and_rejects_uninstalled_owner() {
        let c = crate::client::disconnected_test_client();
        assert!(c.subscribe_chat_revisions(42).await.is_err());
        for revision in [0, (1 << 53) + 1, i64::MAX] {
            let bytes =
                <ChatRevision as uniffi::Lower<crate::UniFfiTag>>::lower(ChatRevision { revision });
            let event = <ChatRevision as uniffi::Lift<crate::UniFfiTag>>::try_lift(bytes).unwrap();
            assert_eq!(event.revision, revision);
        }
    }

    #[tokio::test]
    async fn local_reads_reject_invalid_limits_and_aliases_before_admission() {
        let client = crate::client::disconnected_test_client();
        for limit in [0, 101] {
            assert!(matches!(
                client.local_chat_page(None, None, limit).await,
                Err(FfiError::Codec(_))
            ));
        }
        assert!(matches!(
            client
                .chat_history_snapshot(42, "target:chat:7".into(), 20)
                .await,
            Err(FfiError::Codec(_))
        ));
    }

    #[tokio::test]
    async fn snapshots_propagate_admission_errors_instead_of_empty_results() {
        let c = crate::client::disconnected_test_client();
        assert!(c.chat(ChatId::Room(7)).is_err());
        assert!(c.local_chats(1).await.is_err());
        assert!(c.chat_list_snapshot(42, 1).await.is_err());
        assert!(c
            .chat_history_snapshot(42, "target:user:7".into(), 1)
            .await
            .is_err());
    }

    #[test]
    fn snapshots_round_trip_preview_and_typed_operation_without_narrowing() {
        use uniffi::{Lift, Lower};
        type Tag = crate::UniFfiTag;
        let key = "target:room:7";
        let preview = ChatMessage {
            target_key: key.into(),
            message_id: i64::MAX,
            accept_seq: (1 << 53) + 1,
            body_revision: None,
            from_id: 42,
            sender_name: "Alice".into(),
            date_seconds: Some(0),
            date_nanos: 23,
            kind: ChatMessageKind::Sticker,
            text: String::new(),
            file_id: Some(i64::MAX),
            sticker_emoji: Some("🎈".into()),
            album_id: None,
            edited: false,
            pinned: true,
        };
        let chat = ChatListItem {
            target_key: key.into(),
            peer_id: 7,
            kind: ChatKind::Group,
            title: "group".into(),
            member_count: None,
            muted: false,
            pinned: true,
            space_id: i64::MAX,
            unread_count: 3,
            unread_mention_count: None,
            unread_reaction_count: Some(0),
            read_inbox_max_id: 1,
            read_outbox_max_id: None,
            read_state_pending: true,
            top_message: i64::MAX,
            preview: Some(preview),
        };
        let bytes = <ChatListSnapshot as Lower<Tag>>::lower(ChatListSnapshot {
            revision: i64::MAX,
            chats: vec![chat],
            outbox: vec![],
        });
        let mut list = <ChatListSnapshot as Lift<Tag>>::try_lift(bytes).unwrap();
        let chat = list.chats.pop().unwrap();
        assert_eq!(
            (
                chat.kind,
                chat.unread_mention_count,
                chat.unread_reaction_count
            ),
            (ChatKind::Group, None, Some(0))
        );
        let job = core::ChatOutboxSummary {
            operation_id: "send".into(),
            target_key: key.into(),
            operation: ChatOperation::SendAlbum,
            state: tinkle_sdk::sending::OutgoingState::ActionUnconfirmed,
            revision: i64::MAX - 1,
        };
        let bytes = <ChatHistorySnapshot as Lower<Tag>>::lower(ChatHistorySnapshot {
            revision: list.revision,
            target_key: key.into(),
            messages: vec![chat.preview.unwrap()],
            outbox: vec![job.into()],
        });
        let history = <ChatHistorySnapshot as Lift<Tag>>::try_lift(bytes).unwrap();
        let message = &history.messages[0];
        assert_eq!(
            (history.revision, message.accept_seq, message.body_revision),
            (i64::MAX, (1 << 53) + 1, None)
        );
        assert_eq!(
            (
                message.kind,
                message.file_id,
                message.sticker_emoji.as_deref()
            ),
            (ChatMessageKind::Sticker, Some(i64::MAX), Some("🎈"))
        );
        let job = &history.outbox[0];
        assert_eq!(
            (job.operation, job.revision),
            (ChatOperation::SendAlbum, i64::MAX - 1)
        );
        assert!(matches!(job.state, FfiOutgoingState::ActionUnconfirmed));
    }

    #[test]
    fn dialog_state_and_identity_survive_local_chat_page_round_trip() {
        let cases = [
            (9, 0, None, Some(0)),
            (1, i64::MAX, Some(0), None),
            (7, 42, Some((1 << 53) + 1), Some(i64::MAX)),
        ];
        let chats = cases
            .into_iter()
            .map(
                |(peer_id, space_id, unread_mention_count, unread_reaction_count)| ChatListItem {
                    target_key: format!("target:room:{peer_id}"),
                    kind: ChatKind::Group,
                    peer_id,
                    space_id,
                    unread_mention_count,
                    unread_reaction_count,
                    title: "room".into(),
                    preview: None,
                    member_count: None,
                    muted: false,
                    top_message: 15,
                    unread_count: 3,
                    read_inbox_max_id: 11,
                    read_outbox_max_id: Some(12),
                    pinned: false,
                    read_state_pending: false,
                },
            )
            .collect();
        let buffer = <LocalChatPage as uniffi::Lower<crate::UniFfiTag>>::lower(LocalChatPage {
            revision: i64::MAX,
            coverage: LocalCoverage::Partial,
            chats,
            next: Some("opaque+/=".into()),
        });
        let lifted = <LocalChatPage as uniffi::Lift<crate::UniFfiTag>>::try_lift(buffer).unwrap();
        assert_eq!(lifted.revision, i64::MAX);
        assert_eq!(lifted.coverage, LocalCoverage::Partial);
        assert_eq!(lifted.next.as_deref(), Some("opaque+/="));
        assert_eq!(lifted.chats.len(), cases.len());
        for (d, expected) in lifted.chats.iter().zip(cases) {
            assert_eq!(d.target_key, format!("target:room:{}", expected.0));
            assert!(d.preview.is_none());
            assert_eq!(
                (
                    d.peer_id,
                    d.space_id,
                    d.unread_mention_count,
                    d.unread_reaction_count
                ),
                expected
            );
            assert_eq!(
                (
                    d.kind,
                    d.top_message,
                    d.unread_count,
                    d.read_inbox_max_id,
                    d.read_outbox_max_id,
                    d.read_state_pending
                ),
                (ChatKind::Group, 15, 3, 11, Some(12), false)
            );
        }
    }
}
