use super::{core, Arc, Chat, ChatKind, FfiError, MessageThread};
pub use core::{
    ChatActivity, ChatActivityAction, ChatActivitySnapshot, ChatOnlineCountSample,
    ChatOnlineCountSnapshot,
};

#[uniffi::remote(Enum)]
enum ChatActivityAction {
    Typing,
    RecordAudio,
    UploadPhoto,
    UploadDocument,
    RecordVideo,
    UploadVideo,
    RecordRound,
    UploadRound,
    ChooseSticker,
    Cancel,
}

#[uniffi::remote(Record)]
struct ChatActivity {
    actor_id: i64,
    action: ChatActivityAction,
    expires_at_seconds: i64,
    expires_at_nanos: i32,
}

#[uniffi::remote(Record)]
struct ChatActivitySnapshot {
    owner: i64,
    target_key: String,
    thread_root_id: Option<i64>,
    activities: Vec<ChatActivity>,
}

#[uniffi::remote(Record)]
struct ChatOnlineCountSample {
    count: i32,
    sampled_at_seconds: i64,
    sampled_at_nanos: i32,
}

#[uniffi::remote(Record)]
struct ChatOnlineCountSnapshot {
    owner: i64,
    target_key: String,
    kind: ChatKind,
    sample: Option<ChatOnlineCountSample>,
}

#[derive(uniffi::Object)]
pub struct ChatActivitySubscription(core::ChatActivitySubscription);

#[derive(uniffi::Object)]
pub struct ChatOnlineCountSubscription(core::ChatOnlineCountSubscription);

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub async fn send_activity(&self, action: ChatActivityAction) -> Result<bool, FfiError> {
        Ok(self.inner.send_activity(action).await?)
    }

    pub async fn observe_activity(&self) -> Result<Arc<ChatActivitySubscription>, FfiError> {
        Ok(Arc::new(ChatActivitySubscription(
            self.inner.observe_activity().await?,
        )))
    }

    pub async fn observe_online_count(&self) -> Result<Arc<ChatOnlineCountSubscription>, FfiError> {
        Ok(Arc::new(ChatOnlineCountSubscription(
            self.inner.observe_online_count().await?,
        )))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl MessageThread {
    pub async fn send_activity(&self, action: ChatActivityAction) -> Result<bool, FfiError> {
        Ok(self.inner.send_activity(action).await?)
    }

    pub async fn observe_activity(&self) -> Result<Arc<ChatActivitySubscription>, FfiError> {
        Ok(Arc::new(ChatActivitySubscription(
            self.inner.observe_activity().await?,
        )))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl ChatActivitySubscription {
    pub fn is_current(&self, snapshot: ChatActivitySnapshot) -> bool {
        self.0.is_current(&snapshot)
    }

    pub async fn next(&self) -> Result<Option<ChatActivitySnapshot>, FfiError> {
        Ok(self.0.next().await?)
    }

    pub fn stop(&self) {
        self.0.stop();
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl ChatOnlineCountSubscription {
    pub fn is_current(&self, snapshot: ChatOnlineCountSnapshot) -> bool {
        self.0.is_current(&snapshot)
    }

    pub async fn next(&self) -> Result<Option<ChatOnlineCountSnapshot>, FfiError> {
        Ok(self.0.next().await?)
    }

    pub fn stop(&self) {
        self.0.stop();
    }
}

#[test]
fn activity_delivery_checks_accept_owned_snapshots_synchronously() {
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;
    let _: fn(&ChatActivitySubscription, ChatActivitySnapshot) -> bool =
        ChatActivitySubscription::is_current;
    let _: fn(&ChatOnlineCountSubscription, ChatOnlineCountSnapshot) -> bool =
        ChatOnlineCountSubscription::is_current;
    let snapshot = ChatActivitySnapshot {
        owner: i64::MAX,
        target_key: "target:room:7".into(),
        thread_root_id: Some(i64::MAX - 1),
        activities: vec![ChatActivity {
            actor_id: 9,
            action: ChatActivityAction::RecordAudio,
            expires_at_seconds: 10,
            expires_at_nanos: 123,
        }],
    };
    let bytes = <ChatActivitySnapshot as Lower<Tag>>::lower(snapshot.clone());
    let lifted = <ChatActivitySnapshot as Lift<Tag>>::try_lift(bytes).unwrap();
    assert_eq!(lifted, snapshot);
    for sample in [
        None,
        Some(ChatOnlineCountSample {
            count: 0,
            sampled_at_seconds: 12,
            sampled_at_nanos: 456,
        }),
    ] {
        let row = ChatOnlineCountSnapshot {
            owner: snapshot.owner,
            target_key: snapshot.target_key.clone(),
            kind: ChatKind::Channel,
            sample,
        };
        let bytes = <ChatOnlineCountSnapshot as Lower<Tag>>::lower(row.clone());
        let lifted = <ChatOnlineCountSnapshot as Lift<Tag>>::try_lift(bytes).unwrap();
        assert_eq!(lifted, row);
    }
}
