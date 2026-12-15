//! Owned app windows. Opening and pulling a window only observes local state.
use crate::{
    thread_messages::{ThreadPage, ThreadReadError},
    FfiError, FfiOutgoingJobSummary, FfiOutgoingState, TinkleClient,
};
use std::sync::Arc;
pub use tinkle_sdk::views::ChatDraft;
use tinkle_sdk::views::{
    self as core, ChatKind, ChatListItem, ChatMessage, ChatMessageKind, ChatOperation, ChatRevision,
};
use tinkle_sdk::ChatId;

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

// Mirror the SDK's display-only types directly. Classic records retain their string tags.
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

#[uniffi::remote(Record)]
struct ChatDraft {
    target_key: String,
    plain_text: Option<String>,
    reply_to_message_id: i64,
    date_seconds: Option<i64>,
    date_nanos: i32,
}

/// Opaque, scoped list continuation. Release when no longer paging.
#[derive(uniffi::Object)]
pub struct OlderChats {
    inner: Arc<core::OlderChats>,
}

/// Opaque, scoped history continuation. Release when no longer paging.
#[derive(uniffi::Object)]
pub struct OlderMessages {
    inner: Arc<core::OlderMessages>,
}

/// Newly disclosed chats and draft previews at one committed revision.
#[derive(uniffi::Record)]
pub struct ChatListPage {
    pub owner: i64,
    pub snapshot: ChatListSnapshot,
    pub drafts: Vec<ChatDraft>,
    pub older: Option<Arc<OlderChats>>,
}

/// A single acceptance-ordered window. Missing more_available means unknown.
#[derive(uniffi::Record)]
pub struct ChatHistoryPage {
    pub owner: i64,
    pub snapshot: ChatHistorySnapshot,
    pub total_count: i32,
    pub more_available: Option<bool>,
    pub older: Option<Arc<OlderMessages>>,
}

/// Matches and missing IDs in request order. Missing is not proof of deletion.
#[derive(uniffi::Record)]
pub struct ChatMessageLookup {
    pub owner: i64,
    pub snapshot: ChatHistorySnapshot,
    pub missing_ids: Vec<i64>,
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
    /// Request 1–100 messages, starting with no continuation. Does not mark read.
    pub async fn load_messages(
        &self,
        before: Option<Arc<OlderMessages>>,
        limit: u32,
    ) -> Result<ChatHistoryPage, FfiError> {
        let page = self
            .inner
            .load_messages(before.map(|v| v.inner.clone()), limit)
            .await?;
        Ok(ChatHistoryPage {
            owner: page.owner,
            snapshot: page.snapshot.into(),
            total_count: page.total_count,
            more_available: page.more_available,
            older: page.older.map(|inner| Arc::new(OlderMessages { inner })),
        })
    }

    /// Request 1–100 distinct positive IDs in this chat, without acknowledging them.
    pub async fn lookup_messages(
        &self,
        message_ids: Vec<i64>,
    ) -> Result<ChatMessageLookup, FfiError> {
        let result = self.inner.lookup_messages(message_ids).await?;
        Ok(ChatMessageLookup {
            owner: result.owner,
            snapshot: result.snapshot.into(),
            missing_ids: result.missing_ids,
        })
    }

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
impl MessageThread {
    pub async fn load_messages(
        &self,
        before: Option<i64>,
        limit: i32,
    ) -> Result<ThreadPage, ThreadReadError> {
        Ok(self.inner.load_messages(before, limit).await?.into())
    }
}

/// A renderable body or dialog preview identified by conversation and message.
#[derive(uniffi::Record)]
pub struct AppViewBody {
    pub sender_name: String,
    pub sticker_emoji: Option<String>,
    pub date_nanos: i32,
    pub target_key: String,
    pub message_id: i64,
    pub from_id: i64,
    pub text: String,
    pub kind: String,
    pub file_id: Option<i64>,
    pub date_seconds: Option<i64>,
    pub body_revision: Option<i64>,
}
/// Dialog state; a missing head body in `messages` means no visible preview is cached.
#[derive(uniffi::Record)]
pub struct AppViewDialog {
    pub title: String,
    pub room_type: i32,
    pub member_count: Option<i32>,
    pub muted: bool,
    pub peer_kind: String,
    pub peer_id: i64,
    pub top_message: i64,
    pub unread_count: i32,
    pub read_inbox_max_id: i64,
    pub read_outbox_max_id: i64,
    pub pinned: bool,
    pub read_state_pending: bool,
    /// Space reported by the core dialog.
    pub space_id: i64,
    /// Absent when the core has no mention count; zero is a reported count.
    pub unread_mention_count: Option<i64>,
    /// Absent when the core has no reaction count; zero is a reported count.
    pub unread_reaction_count: Option<i64>,
}
/// Always replace the entire prior window, including when a list becomes empty.
#[derive(uniffi::Record)]
pub struct AppViewReset {
    pub can_load_older: bool,
    pub revision: i64,
    pub before_id: Option<i64>,
    pub dialogs: Vec<AppViewDialog>,
    pub messages: Vec<AppViewBody>,
    pub outbox: Vec<FfiOutgoingJobSummary>,
}
impl From<tinkle_sdk::views::Reset> for AppViewReset {
    fn from(r: tinkle_sdk::views::Reset) -> Self {
        Self {
            can_load_older: r.can_load_older,
            revision: r.revision,
            before_id: r.before_id,
            dialogs: r
                .dialogs
                .into_iter()
                .map(|d| AppViewDialog {
                    muted: d.muted,
                    room_type: d.room_type,
                    member_count: d.member_count,
                    title: d.title,
                    peer_kind: d.peer_kind,
                    peer_id: d.peer_id,
                    top_message: d.top_message,
                    unread_count: d.unread_count,
                    read_inbox_max_id: d.read_inbox_max_id,
                    read_outbox_max_id: d.read_outbox_max_id,
                    pinned: d.pinned,
                    read_state_pending: d.read_state_pending,
                    space_id: d.space_id,
                    unread_mention_count: d.unread_mention_count,
                    unread_reaction_count: d.unread_reaction_count,
                })
                .collect(),
            messages: r
                .messages
                .into_iter()
                .map(|m| AppViewBody {
                    sender_name: m.sender_name,
                    sticker_emoji: m.sticker_emoji,
                    date_nanos: m.date_nanos,
                    target_key: m.target_key,
                    message_id: m.message_id,
                    from_id: m.from_id,
                    text: m.text,
                    kind: m.kind,
                    file_id: m.file_id,
                    date_seconds: m.date_seconds,
                    body_revision: m.body_revision,
                })
                .collect(),
            outbox: r.outbox.into_iter().map(Into::into).collect(),
        }
    }
}
/// One independently cancellable consumer of a bounded local window.
#[derive(uniffi::Object)]
pub struct AppViewSubscription {
    inner: tinkle_sdk::views::AppViewSubscription,
}
#[uniffi::export(async_runtime = "tokio")]
impl AppViewSubscription {
    /// First pull is immediate. None terminates this handle and invalidates its contents.
    pub async fn next(&self) -> Result<Option<AppViewReset>, FfiError> {
        Ok(self.inner.next().await?.map(Into::into))
    }
    /// Explicitly hydrate the newest page, without sending any mutation.
    pub async fn refresh(&self) -> Result<(), FfiError> {
        Ok(self.inner.refresh().await?)
    }
    /// Select the preceding conversation page using its Rust-owned anchor.
    pub async fn load_older(&self) -> Result<(), FfiError> {
        Ok(self.inner.load_older().await?)
    }
    /// Wake pending pulls and end this subscription.
    pub fn stop(&self) {
        self.inner.stop();
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Fetch 1–100 chats for this owner. Follow older even after an empty window.
    pub async fn load_chats(
        &self,
        owner: i64,
        before: Option<Arc<OlderChats>>,
        limit: u32,
    ) -> Result<ChatListPage, FfiError> {
        let page = self
            .core_client()
            .load_chats(owner, before.map(|v| v.inner.clone()), limit)
            .await?;
        Ok(ChatListPage {
            owner: page.owner,
            snapshot: page.snapshot.into(),
            drafts: page.drafts,
            older: page.older.map(|inner| Arc::new(OlderChats { inner })),
        })
    }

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

    /// Open dialogs for the current principal, with a limit of 1 through 100.
    pub async fn open_dialogs_view(
        &self,
        principal: String,
        limit: u32,
    ) -> Result<Arc<AppViewSubscription>, FfiError> {
        Ok(Arc::new(AppViewSubscription {
            inner: self
                .core_client()
                .open_dialogs_view(principal, limit)
                .await?,
        }))
    }
    /// Open conversation history for one canonical target and the current principal.
    pub async fn open_conversation_view(
        &self,
        principal: String,
        target_key: String,
        limit: u32,
    ) -> Result<Arc<AppViewSubscription>, FfiError> {
        Ok(Arc::new(AppViewSubscription {
            inner: self
                .core_client()
                .open_conversation_view(principal, target_key, limit)
                .await?,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinkle_sdk::views::{Dialog, Reset};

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
    async fn typed_chat_reads_reject_invalid_or_unadmitted_requests() {
        let client = crate::client::disconnected_test_client();
        assert!(matches!(
            client.load_chats(42, None, 101).await,
            Err(FfiError::Codec(_))
        ));
        assert!(client.load_chats(42, None, 1).await.is_err());
    }

    #[test]
    fn typed_chat_pages_round_trip_absence_and_wide_ids() {
        use uniffi::{Lift, Lower};
        type Tag = crate::UniFfiTag;
        let snapshot = || ChatHistorySnapshot {
            revision: i64::MAX,
            target_key: "target:room:7".into(),
            messages: vec![],
            outbox: vec![],
        };
        let bytes = <ChatHistoryPage as Lower<Tag>>::lower(ChatHistoryPage {
            owner: 42,
            snapshot: snapshot(),
            total_count: 7,
            more_available: None,
            older: None,
        });
        let page = <ChatHistoryPage as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(page.snapshot.revision, i64::MAX);
        assert_eq!(page.more_available, None);
        assert!(page.older.is_none());
        let bytes = <ChatMessageLookup as Lower<Tag>>::lower(ChatMessageLookup {
            owner: 42,
            snapshot: snapshot(),
            missing_ids: vec![i64::MAX],
        });
        let lookup = <ChatMessageLookup as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(lookup.missing_ids, [i64::MAX]);
        let bytes = <ChatListPage as Lower<Tag>>::lower(ChatListPage {
            owner: 42,
            snapshot: ChatListSnapshot {
                revision: 7,
                chats: vec![],
                outbox: vec![],
            },
            drafts: vec![ChatDraft {
                target_key: "target:user:7".into(),
                plain_text: None,
                reply_to_message_id: i64::MAX,
                date_seconds: Some(0),
                date_nanos: 3,
            }],
            older: None,
        });
        let list = <ChatListPage as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(list.drafts[0].reply_to_message_id, i64::MAX);
        assert_eq!(list.drafts[0].date_seconds, Some(0));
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
    fn dialog_state_and_identity_survive_uniffi_reset_round_trip() {
        let cases = [
            (9, 0, None, Some(0)),
            (1, i64::MAX, Some(0), None),
            (7, 42, Some((1 << 53) + 1), Some(i64::MAX)),
        ];
        let dialogs = cases
            .into_iter()
            .map(
                |(peer_id, space_id, unread_mention_count, unread_reaction_count)| Dialog {
                    peer_kind: "room".into(),
                    peer_id,
                    space_id,
                    unread_mention_count,
                    unread_reaction_count,
                    title: "room".into(),
                    room_type: 0,
                    member_count: None,
                    muted: false,
                    top_message: 15,
                    unread_count: 3,
                    read_inbox_max_id: 11,
                    read_outbox_max_id: 12,
                    pinned: false,
                    read_state_pending: true,
                },
            )
            .collect();
        let reset = AppViewReset::from(Reset {
            can_load_older: true,
            revision: 8,
            before_id: None,
            dialogs,
            messages: vec![],
            outbox: vec![],
        });
        let buffer = <AppViewReset as uniffi::Lower<crate::UniFfiTag>>::lower(reset);
        let lifted = <AppViewReset as uniffi::Lift<crate::UniFfiTag>>::try_lift(buffer).unwrap();
        assert_eq!(lifted.dialogs.len(), cases.len());
        for (d, expected) in lifted.dialogs.iter().zip(cases) {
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
                    d.peer_kind.as_str(),
                    d.top_message,
                    d.unread_count,
                    d.read_inbox_max_id,
                    d.read_outbox_max_id,
                    d.read_state_pending
                ),
                ("room", 15, 3, 11, 12, true)
            );
        }
    }
}
