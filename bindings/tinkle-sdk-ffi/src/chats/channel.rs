use super::{token, Arc, Chat, FfiError, MessageMutationControl};
pub use tinkle_sdk::chats::ChannelHistoryScope;

/// Shared clearing requires the server's administrative authorization.
#[uniffi::remote(Enum)]
enum ChannelHistoryScope {
    ForMe,
    ForEveryone,
}

#[test]
fn channel_history_scopes_are_distinct_and_round_trip() {
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;
    for scope in [ChannelHistoryScope::ForMe, ChannelHistoryScope::ForEveryone] {
        let bytes = <ChannelHistoryScope as Lower<Tag>>::lower(scope);
        let lifted = <ChannelHistoryScope as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(lifted, scope);
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    /// Acknowledge through a visible channel message, independently of browsing.
    pub async fn read_channel_through(&self, message_id: i64) -> Result<bool, FfiError> {
        Ok(self.inner.read_channel_through(message_id).await?)
    }

    /// Request removal of 1–100 distinct IDs and return the caller's affected count.
    pub async fn delete_channel_messages(
        &self,
        message_ids: Vec<i64>,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<u32, FfiError> {
        Ok(self
            .inner
            .delete_channel_messages(message_ids, token(control)?)
            .await?)
    }

    /// Clear through the selected message with explicit personal or shared scope.
    pub async fn clear_channel_history(
        &self,
        max_id: i64,
        scope: ChannelHistoryScope,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<bool, FfiError> {
        Ok(self
            .inner
            .clear_channel_history(max_id, scope, token(control)?)
            .await?)
    }
}
