//! Owned application values only. The foreign future owns the read and its cancellation.
use crate::{FfiError, TinkleClient};
use tinkle_sdk::thread_messages as core;

#[derive(uniffi::Record)]
pub struct ThreadReply {
    pub message_id: i64,
    pub from_id: i64,
    pub accept_seq: i64,
    pub body_revision: Option<i64>,
    pub plain_text: Option<String>,
}

#[derive(uniffi::Record)]
pub struct ThreadPage {
    pub owner: i64,
    pub target_key: String,
    pub root_id: i64,
    pub replies: Vec<ThreadReply>,
    pub total_count: i32,
    pub read_inbox_max_id: Option<i64>,
    pub read_outbox_max_id: Option<i64>,
    pub older_before_id: Option<i64>,
}

impl From<core::ThreadPage> for ThreadPage {
    fn from(page: core::ThreadPage) -> Self {
        Self {
            owner: page.owner,
            target_key: page.target_key,
            root_id: page.root_id,
            replies: page
                .replies
                .into_iter()
                .map(|r| ThreadReply {
                    message_id: r.message_id,
                    from_id: r.from_id,
                    accept_seq: r.accept_seq,
                    body_revision: r.body_revision,
                    plain_text: r.plain_text,
                })
                .collect(),
            total_count: page.total_count,
            read_inbox_max_id: page.read_inbox_max_id,
            read_outbox_max_id: page.read_outbox_max_id,
            older_before_id: page.older_before_id,
        }
    }
}

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum ThreadReadError {
    #[error("invalid thread owner, conversation, root or page")]
    InvalidRequest,
    #[error("thread owner does not match the active account")]
    OwnerMismatch,
    #[error("thread read scope changed")]
    ScopeChanged,
    #[error("invalid thread response")]
    InvalidResponse,
    #[error("thread read cancelled")]
    Cancelled,
    #[error("thread read failed: {error}")]
    Client { error: FfiError },
}

impl From<core::ThreadReadError> for ThreadReadError {
    fn from(error: core::ThreadReadError) -> Self {
        use core::ThreadReadError as E;
        match error {
            E::InvalidRequest => Self::InvalidRequest,
            E::OwnerMismatch => Self::OwnerMismatch,
            E::ScopeChanged => Self::ScopeChanged,
            E::InvalidResponse => Self::InvalidResponse,
            E::Cancelled => Self::Cancelled,
            E::Client(error) => Self::Client {
                error: error.into(),
            },
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Load one page for the displayed account and canonical conversation. Pass
    /// no boundary initially, then the prior page's older edge for this thread.
    pub async fn load_thread_messages(
        &self,
        owner: i64,
        target_key: String,
        root_id: i64,
        before_message_id: Option<i64>,
        limit: i32,
    ) -> Result<ThreadPage, ThreadReadError> {
        Ok(self
            .core_client()
            .load_thread_messages(owner, target_key, root_id, before_message_id, limit, None)
            .await?
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UniFfiTag;
    use uniffi::{Lift, Lower};

    #[tokio::test]
    async fn export_rejects_aliases_before_connection_admission() {
        let client = crate::client::disconnected_test_client();
        assert!(matches!(
            client
                .load_thread_messages(42, "target:chat:7".into(), 11, None, 20)
                .await,
            Err(ThreadReadError::InvalidRequest)
        ));
        assert!(matches!(
            client
                .load_thread_messages(42, "target:room:7".into(), 11, None, 20)
                .await,
            Err(ThreadReadError::Client {
                error: FfiError::NotConnected
            })
        ));
    }

    #[test]
    fn page_round_trip_keeps_wide_ids_text_and_marker_presence() {
        let page = ThreadPage::from(core::ThreadPage {
            owner: 42,
            target_key: "target:room:7".into(),
            root_id: i64::MAX - 1,
            replies: vec![core::ThreadReply {
                message_id: i64::MAX,
                from_id: 7,
                accept_seq: i64::MAX - 2,
                body_revision: None,
                plain_text: Some("  你好  ".into()),
            }],
            total_count: 91,
            read_inbox_max_id: Some(0),
            read_outbox_max_id: None,
            older_before_id: Some(i64::MAX),
        });
        let bytes = <ThreadPage as Lower<UniFfiTag>>::lower(page);
        let page = <ThreadPage as Lift<UniFfiTag>>::try_lift(bytes).unwrap();
        assert_eq!(
            (page.owner, &*page.target_key, page.root_id),
            (42, "target:room:7", i64::MAX - 1)
        );
        assert_eq!(
            (page.read_inbox_max_id, page.read_outbox_max_id),
            (Some(0), None)
        );
        assert_eq!(
            (page.total_count, page.older_before_id),
            (91, Some(i64::MAX))
        );
        let reply = &page.replies[0];
        assert_eq!(
            (reply.message_id, reply.accept_seq),
            (i64::MAX, i64::MAX - 2)
        );
        assert_eq!(reply.plain_text.as_deref(), Some("  你好  "));
    }
}
