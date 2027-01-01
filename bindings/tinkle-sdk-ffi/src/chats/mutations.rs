use super::{Chat, FfiError, MessageThread};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
pub use tinkle_sdk::chats::{MessageContentEdit, MessageEntity, MessageEntityKind};
pub use tinkle_sdk::chats::{MessageEdit, MessagePinScope, MessagePins, RemovalMode};
use tinkle_sdk::CancelToken;

#[path = "channel.rs"]
mod channel;
pub use channel::ChannelHistoryScope;

#[uniffi::remote(Record)]
struct MessageEdit {
    text: Option<String>,
    suppress_link_preview: Option<bool>,
}

#[uniffi::remote(Record)]
struct MessageContentEdit {
    text: Option<String>,
    entities: Vec<MessageEntity>,
    suppress_link_preview: Option<bool>,
    replacement_attachment_key: Option<String>,
}

#[uniffi::remote(Record)]
struct MessageEntity {
    offset_utf16: i32,
    length_utf16: i32,
    kind: MessageEntityKind,
}

#[uniffi::remote(Enum)]
enum MessageEntityKind {
    Bold,
    Italic,
    Underline,
    Strikethrough,
    Code,
    Pre {
        language: String,
    },
    Url,
    TextUrl {
        url: String,
    },
    Mention,
    MentionName {
        user_id: i64,
    },
    Phone,
    Email,
    Hashtag,
    Cashtag,
    BotCommand,
    CustomEmoji {
        asset_id: i64,
        version: u64,
        fallback: String,
    },
    Spoiler,
    Blockquote,
}

#[uniffi::remote(Enum)]
enum RemovalMode {
    ForMe,
    RevokeOwn,
}

#[uniffi::remote(Enum)]
enum MessagePinScope {
    Personal,
    Shared,
}

#[uniffi::remote(Record)]
struct MessagePins {
    body_revision: Option<i64>,
    shared: bool,
    personal: Option<bool>,
}

/// One command per control. Cancelling stops the wait, not a remote commit.
#[derive(uniffi::Object, Default)]
pub struct MessageMutationControl {
    token: CancelToken,
    used: AtomicBool,
}

#[uniffi::export]
impl MessageMutationControl {
    #[uniffi::constructor]
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    pub fn cancel(&self) {
        self.token.cancel();
    }
}

pub(crate) fn token(
    control: Option<Arc<MessageMutationControl>>,
) -> Result<Option<CancelToken>, FfiError> {
    let Some(control) = control else {
        return Ok(None);
    };
    if control.used.swap(true, Ordering::AcqRel) {
        return Err(FfiError::Codec("message control already used".into()));
    }
    Ok(Some(control.token.clone()))
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub async fn local_message_pins(
        &self,
        message_id: i64,
    ) -> Result<Option<MessagePins>, FfiError> {
        Ok(self.inner.local_message_pins(message_id).await?)
    }

    pub async fn edit_message(
        &self,
        message_id: i64,
        patch: MessageEdit,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<i64, FfiError> {
        Ok(self
            .inner
            .edit_message(message_id, patch, token(control)?)
            .await?)
    }

    pub async fn edit_message_content(
        &self,
        message_id: i64,
        patch: MessageContentEdit,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<i64, FfiError> {
        Ok(self
            .inner
            .edit_message_content(message_id, patch, token(control)?)
            .await?)
    }

    pub async fn delete_messages(
        &self,
        message_ids: Vec<i64>,
        mode: RemovalMode,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<i32, FfiError> {
        Ok(self
            .inner
            .delete_messages(message_ids, mode, token(control)?)
            .await?)
    }

    pub async fn set_message_pin(
        &self,
        message_id: i64,
        scope: MessagePinScope,
        pinned: bool,
        silent: Option<bool>,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<(), FfiError> {
        Ok(self
            .inner
            .set_message_pin(message_id, scope, pinned, silent, token(control)?)
            .await?)
    }

    pub async fn clear_shared_pins(
        &self,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<i32, FfiError> {
        Ok(self.inner.clear_shared_pins(token(control)?).await?)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl MessageThread {
    pub async fn clear_shared_pins(
        &self,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<i32, FfiError> {
        Ok(self.inner.clear_shared_pins(token(control)?).await?)
    }
}

#[test]
fn mutation_control_is_one_use_and_keeps_pre_cancellation() {
    let control = MessageMutationControl::new();
    control.cancel();
    assert!(token(Some(control.clone()))
        .unwrap()
        .unwrap()
        .is_cancelled());
    assert!(token(Some(control)).is_err());
    assert!(!token(Some(MessageMutationControl::new()))
        .unwrap()
        .unwrap()
        .is_cancelled());
}
