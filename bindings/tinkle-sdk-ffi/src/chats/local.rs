//! Cache-only operations. No server cursors or load policy cross this boundary.
use super::{
    Chat, ChatListItem, ChatMessage, ChatMessageKind, FfiError, MessageThread, TinkleClient,
};
pub use tinkle_sdk::chats::{
    LocalChatPage, LocalCoverage, LocalMessageLookup, LocalMessagePage, LocalMessageSearch,
    LocalThreadPage,
};
use tinkle_sdk::ChatId;

#[uniffi::remote(Enum)]
enum LocalCoverage {
    Unknown,
    Partial,
    Complete,
}

#[uniffi::remote(Record)]
struct LocalChatPage {
    revision: i64,
    coverage: LocalCoverage,
    chats: Vec<ChatListItem>,
    next: Option<String>,
}

#[uniffi::remote(Record)]
struct LocalMessagePage {
    revision: i64,
    coverage: LocalCoverage,
    messages: Vec<ChatMessage>,
    older: Option<String>,
    newer: Option<String>,
}

#[uniffi::remote(Record)]
struct LocalMessageLookup {
    revision: i64,
    messages: Vec<Option<ChatMessage>>,
}

#[uniffi::remote(Record)]
struct LocalMessageSearch {
    chat: Option<ChatId>,
    root_id: Option<i64>,
    text: String,
    sender_id: Option<i64>,
    kind: Option<ChatMessageKind>,
    min_date: Option<i64>,
    max_date: Option<i64>,
}

#[uniffi::remote(Record)]
struct LocalThreadPage {
    revision: i64,
    coverage: LocalCoverage,
    root_id: i64,
    root: Option<ChatMessage>,
    replies: Vec<ChatMessage>,
    total_count: Option<i32>,
    read_inbox_max_id: Option<i64>,
    read_outbox_max_id: Option<i64>,
    older: Option<String>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_chat_page(
        &self,
        space_id: Option<i64>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalChatPage, FfiError> {
        Ok(self
            .core_client()
            .local_chat_page(space_id, cursor, limit)
            .await?)
    }

    pub async fn search_local_chats(
        &self,
        query: String,
        space_id: Option<i64>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalChatPage, FfiError> {
        Ok(self
            .core_client()
            .search_local_chats(query, space_id, cursor, limit)
            .await?)
    }

    pub async fn search_local_messages(
        &self,
        query: LocalMessageSearch,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalMessagePage, FfiError> {
        Ok(self
            .core_client()
            .search_local_messages(query, cursor, limit)
            .await?)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub async fn local_summary(&self) -> Result<LocalChatPage, FfiError> {
        Ok(self.inner.local_summary().await?)
    }

    pub async fn local_message_page(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalMessagePage, FfiError> {
        Ok(self.inner.local_message_page(cursor, limit).await?)
    }

    pub async fn local_message(&self, id: i64) -> Result<LocalMessageLookup, FfiError> {
        Ok(self.inner.local_message(id).await?)
    }

    pub async fn local_messages_by_id(
        &self,
        ids: Vec<i64>,
    ) -> Result<LocalMessageLookup, FfiError> {
        Ok(self.inner.local_messages_by_id(ids).await?)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl MessageThread {
    pub async fn local_summary(&self) -> Result<LocalThreadPage, FfiError> {
        Ok(self.inner.local_summary().await?)
    }

    pub async fn local_messages(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalThreadPage, FfiError> {
        Ok(self.inner.local_messages(cursor, limit).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;

    fn message(message_id: i64, accept_seq: i64) -> ChatMessage {
        ChatMessage {
            target_key: "target:room:7".into(),
            message_id,
            accept_seq,
            body_revision: None,
            from_id: 7,
            sender_name: String::new(),
            date_seconds: Some(0),
            date_nanos: 3,
            kind: ChatMessageKind::Text,
            text: "  你好  ".into(),
            file_id: None,
            sticker_emoji: None,
            album_id: None,
            edited: false,
            pinned: false,
        }
    }

    #[test]
    fn local_pages_preserve_separate_cursors_and_nullable_slots() {
        let page = LocalMessagePage {
            revision: i64::MAX,
            coverage: LocalCoverage::Partial,
            messages: vec![],
            older: Some("older".into()),
            newer: Some("newer".into()),
        };
        let bytes = <LocalMessagePage as Lower<Tag>>::lower(page);
        let page = <LocalMessagePage as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(page.revision, i64::MAX);
        assert_eq!(page.coverage, LocalCoverage::Partial);
        assert_eq!(page.older.as_deref(), Some("older"));
        assert_eq!(page.newer.as_deref(), Some("newer"));

        let bytes = <LocalMessageLookup as Lower<Tag>>::lower(LocalMessageLookup {
            revision: 0,
            messages: vec![
                Some(message(i64::MAX, 1)),
                None,
                Some(message(7, 2)),
                Some(message(i64::MAX, 1)),
            ],
        });
        let lookup = <LocalMessageLookup as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(lookup.revision, 0);
        let ids: Vec<_> = lookup
            .messages
            .into_iter()
            .map(|slot| slot.map(|m| m.message_id))
            .collect();
        assert_eq!(ids, [Some(i64::MAX), None, Some(7), Some(i64::MAX)]);

        let bytes = <LocalThreadPage as Lower<Tag>>::lower(LocalThreadPage {
            revision: 1,
            coverage: LocalCoverage::Unknown,
            root_id: i64::MAX,
            root: None,
            replies: vec![],
            total_count: None,
            read_inbox_max_id: None,
            read_outbox_max_id: None,
            older: None,
        });
        let thread = <LocalThreadPage as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(thread.root_id, i64::MAX);
        assert!(thread.root.is_none() && thread.total_count.is_none());
        assert_eq!(thread.coverage, LocalCoverage::Unknown);
    }

    #[test]
    fn local_thread_round_trip_keeps_reply_text_markers_and_opaque_cursor() {
        let root_id = i64::MAX - 1;
        let bytes = <LocalThreadPage as Lower<Tag>>::lower(LocalThreadPage {
            revision: i64::MAX,
            coverage: LocalCoverage::Partial,
            root_id,
            root: Some(message(root_id, 1)),
            replies: vec![message(i64::MAX, i64::MAX - 2)],
            total_count: Some(91),
            read_inbox_max_id: Some(0),
            read_outbox_max_id: None,
            older: Some("opaque+/=".into()),
        });
        let page = <LocalThreadPage as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(page.revision, i64::MAX);
        assert_eq!(page.coverage, LocalCoverage::Partial);
        assert_eq!(page.root_id, root_id);
        assert_eq!(page.root.unwrap().message_id, root_id);
        assert_eq!(page.total_count, Some(91));
        assert_eq!(page.older.as_deref(), Some("opaque+/="));
        assert_eq!(
            (page.read_inbox_max_id, page.read_outbox_max_id),
            (Some(0), None)
        );
        let reply = &page.replies[0];
        assert_eq!(reply.target_key, "target:room:7");
        assert_eq!(
            (reply.message_id, reply.accept_seq),
            (i64::MAX, i64::MAX - 2)
        );
        assert_eq!(reply.text, "  你好  ");
        assert_eq!(reply.body_revision, None);
    }

    #[tokio::test]
    async fn local_queries_require_an_admitted_cache() {
        let client = crate::client::disconnected_test_client();
        assert!(client.local_chat_page(None, None, 1).await.is_err());
        assert!(client
            .search_local_chats("name".into(), Some(0), None, 1)
            .await
            .is_err());
        assert!(client
            .search_local_messages(LocalMessageSearch::default(), None, 1)
            .await
            .is_err());
    }
}
