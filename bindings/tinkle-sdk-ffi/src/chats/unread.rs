//! Local snapshots and explicit acknowledgments on the existing scoped objects.
use super::{Chat, ChatMessage, FfiError, LocalCoverage, MessageThread};
pub use tinkle_sdk::chats::{LocalReadState, LocalUnreadPage};

#[uniffi::remote(Record)]
struct LocalReadState {
    revision: i64,
    read_inbox_max_id: Option<i64>,
    read_inbox_accept_seq: Option<i64>,
    read_outbox_max_id: Option<i64>,
    read_outbox_accept_seq: Option<i64>,
    unread_count: Option<i32>,
    unread_mention_count: Option<i64>,
    unread_reaction_count: Option<i64>,
}

#[uniffi::remote(Record)]
struct LocalUnreadPage {
    revision: i64,
    coverage: LocalCoverage,
    total_count: Option<i64>,
    messages: Vec<ChatMessage>,
    older: Option<String>,
}

macro_rules! scoped_reads {
    ($object:ident) => {
        #[uniffi::export(async_runtime = "tokio")]
        impl $object {
            pub async fn local_read_state(&self) -> Result<LocalReadState, FfiError> {
                Ok(self.inner.local_read_state().await?)
            }

            pub async fn local_unread_mentions(
                &self,
                cursor: Option<String>,
                limit: u32,
            ) -> Result<LocalUnreadPage, FfiError> {
                Ok(self.inner.local_unread_mentions(cursor, limit).await?)
            }

            pub async fn local_unread_reactions(
                &self,
                cursor: Option<String>,
                limit: u32,
            ) -> Result<LocalUnreadPage, FfiError> {
                Ok(self.inner.local_unread_reactions(cursor, limit).await?)
            }

            pub async fn read_through(&self, message_id: i64) -> Result<bool, FfiError> {
                Ok(self.inner.read_through(message_id).await?)
            }

            pub async fn acknowledge_mentions(&self) -> Result<bool, FfiError> {
                Ok(self.inner.acknowledge_mentions().await?)
            }

            pub async fn acknowledge_reactions(&self) -> Result<bool, FfiError> {
                Ok(self.inner.acknowledge_reactions().await?)
            }
        }
    };
}
scoped_reads!(Chat);
scoped_reads!(MessageThread);

#[test]
fn unread_records_preserve_unknown_zero_large_ids_and_cursor() {
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;
    let state = <LocalReadState as Lift<Tag>>::try_lift(<LocalReadState as Lower<Tag>>::lower(
        LocalReadState {
            read_inbox_max_id: Some(i64::MAX),
            read_inbox_accept_seq: Some(3),
            read_outbox_max_id: Some(0),
            unread_reaction_count: Some(0),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(state.read_inbox_max_id, Some(i64::MAX));
    assert_eq!(state.read_inbox_accept_seq, Some(3));
    assert_eq!(state.read_outbox_max_id, Some(0));
    assert_eq!(state.unread_mention_count, None);
    assert_eq!(state.unread_reaction_count, Some(0));
    let page = <LocalUnreadPage as Lift<Tag>>::try_lift(<LocalUnreadPage as Lower<Tag>>::lower(
        LocalUnreadPage {
            revision: 7,
            coverage: LocalCoverage::Partial,
            total_count: None,
            messages: vec![],
            older: Some("opaque".into()),
        },
    ))
    .unwrap();
    assert_eq!(page.older.as_deref(), Some("opaque"));
    assert_eq!(page.total_count, None);
}
