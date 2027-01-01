use crate::{FfiError, TinkleClient};
use tinkle_sdk::chats::{LocalPublications, PublicationBody, PublicationMedia};

#[uniffi::remote(Record)]
struct PublicationMedia {
    file: i64,
    video: bool,
}
#[uniffi::remote(Record)]
struct PublicationBody {
    id: i64,
    author_id: i64,
    body_revision: u64,
    caption: Option<String>,
    media: Vec<PublicationMedia>,
    expires_at_millis: Option<i64>,
    seen: Option<bool>,
    likes: Option<u64>,
    liked: Option<bool>,
    audience_mode: Option<i32>,
    audience_users: Vec<i64>,
}
#[uniffi::remote(Record)]
struct LocalPublications {
    revision: i64,
    total: Option<i64>,
    rows: Vec<PublicationBody>,
    next: Option<String>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_dailies(
        &self,
        author: i64,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, FfiError> {
        Ok(self
            .core_client()
            .local_dailies(author, cursor, limit)
            .await?)
    }
    pub async fn local_daily_archive(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, FfiError> {
        Ok(self
            .core_client()
            .local_daily_archive(cursor, limit)
            .await?)
    }
    pub async fn local_posts(
        &self,
        author: i64,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, FfiError> {
        Ok(self
            .core_client()
            .local_posts(author, cursor, limit)
            .await?)
    }
    pub async fn local_post_feed(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, FfiError> {
        Ok(self.core_client().local_post_feed(cursor, limit).await?)
    }
}
