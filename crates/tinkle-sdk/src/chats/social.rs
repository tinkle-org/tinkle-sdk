//! Local, viewer-relative publication pages on the committed display clock.
use super::*;
use prost::Message;
use std::sync::atomic::Ordering;
use tinkle_sdk_schema::methods::socialservice as rpc;
use tinkle_sdk_storage::daily_tray::social::Collection;
use StorageError::CacheScopeChanged;

pub struct PublicationMedia {
    pub file: i64,
    pub video: bool,
}
pub struct PublicationBody {
    pub id: i64,
    pub author_id: i64,
    pub body_revision: u64,
    pub caption: Option<String>,
    pub media: Vec<PublicationMedia>,
    pub expires_at_millis: Option<i64>,
    pub seen: Option<bool>,
    pub likes: Option<u64>,
    pub liked: Option<bool>,
    pub audience_mode: Option<i32>,
    pub audience_users: Vec<i64>,
}
pub struct LocalPublications {
    pub revision: i64,
    pub total: Option<i64>,
    pub rows: Vec<PublicationBody>,
    pub next: Option<String>,
}

fn body(
    list: Collection,
    bytes: &[u8],
    seen: bool,
    owner: i64,
) -> Result<PublicationBody, StorageError> {
    let (
        id,
        author_id,
        body_revision,
        caption,
        media,
        expires_at_millis,
        seen,
        likes,
        liked,
        audience,
    ) = match list {
        Collection::Active(_) | Collection::Archive => {
            let v = p::Daily::decode(bytes).map_err(|_| CacheScopeChanged)?;
            let t = v.expires_at.ok_or(CacheScopeChanged)?;
            (
                v.daily_id,
                v.author_id,
                v.revision,
                v.caption,
                vec![v.media.ok_or(CacheScopeChanged)?],
                Some(t.seconds * 1000 + i64::from(t.nanos / 1_000_000)),
                Some(seen),
                None,
                None,
                v.audience,
            )
        }
        _ => {
            let v = p::Post::decode(bytes).map_err(|_| CacheScopeChanged)?;
            (
                v.post_id,
                v.author_id,
                v.revision,
                v.caption,
                v.media,
                None,
                None,
                Some(v.like_count),
                Some(v.liked_by_me),
                v.audience,
            )
        }
    };
    if audience.is_some() != (author_id == owner)
        || match list {
            Collection::Archive => author_id != owner,
            Collection::Active(author) | Collection::Profile(author) => author_id != author,
            Collection::Feed => false,
        }
    {
        return Err(CacheScopeChanged);
    }
    Ok(PublicationBody {
        id,
        author_id,
        body_revision,
        caption: caption.map(|c| c.text),
        media: media
            .into_iter()
            .map(|m| PublicationMedia {
                file: m.file_id,
                video: matches!(m.kind, Some(p::social_media::Kind::Video(_))),
            })
            .collect(),
        expires_at_millis,
        seen,
        likes,
        liked,
        audience_mode: audience.as_ref().map(|a| a.mode),
        audience_users: audience.map(|a| a.user_ids).unwrap_or_default(),
    })
}

impl Client {
    pub async fn local_dailies(
        &self,
        author: i64,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, TinkleError> {
        self.publication_page(Collection::Active(author), cursor, limit)
            .await
    }
    pub async fn local_daily_archive(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, TinkleError> {
        self.publication_page(Collection::Archive, cursor, limit)
            .await
    }
    pub async fn local_posts(
        &self,
        author: i64,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, TinkleError> {
        self.publication_page(Collection::Profile(author), cursor, limit)
            .await
    }
    pub async fn local_post_feed(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, TinkleError> {
        self.publication_page(Collection::Feed, cursor, limit).await
    }
    async fn publication_page(
        &self,
        list: Collection,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalPublications, TinkleError> {
        let method = match list {
            Collection::Active(id) if id > 0 => rpc::LIST_DAILIES,
            Collection::Profile(id) if id > 0 => rpc::LIST_POSTS,
            Collection::Archive => rpc::LIST_DAILY_ARCHIVE,
            Collection::Feed => rpc::LIST_POST_FEED,
            _ => return Err(closed()),
        };
        if !(1..=100).contains(&limit) {
            return Err(closed());
        }
        let owner = self.chat_owner()?;
        let scope = ChatScope::capture(self, owner, method)?;
        let source = scope.check(self)?;
        let account = self
            .local_collection_account(owner)?
            .ok_or(TinkleError::SecureStore)?;
        let deployment = self.recipient_deployment().await?;
        let lease = || {
            let g = self.session_generation().ok()?;
            let session = self.session_state.preference_epoch(&g)?.0;
            (!g.daily_pending()).then(|| (session, g.daily_revision.load(Ordering::SeqCst)))
        };
        let current = lease();
        let expected = account.clone();
        let result = self
            .chat_snapshot(owner, method, move |cache, revision| {
                let mut result = LocalPublications {
                    revision,
                    total: None,
                    rows: Vec::new(),
                    next: None,
                };
                let Some((session, epoch)) = current else {
                    return Ok(result);
                };
                let binding = format!("social:{list:?}:{revision}:{session}:{epoch}");
                let offset = cache
                    .pages
                    .resolve::<usize>(cursor.as_deref(), binding.as_bytes())?
                    .unwrap_or_default();
                let Some(page) = cache.db.social_rows(
                    (cache.principal, &deployment, &expected, session),
                    revision,
                    list,
                    offset,
                    limit as usize,
                )?
                else {
                    return Ok(result);
                };
                result.total = Some(page.total as i64);
                for (bytes, seen) in page.rows {
                    cache.charge(bytes.len())?;
                    result.rows.push(body(list, &bytes, seen, owner)?);
                }
                let end = offset + result.rows.len();
                if end < page.total {
                    result.next = Some(cache.pages.issue(binding.as_bytes(), end)?)
                }
                Ok(result)
            })
            .await?;
        if scope.check(self)? != source
            || current != lease()
            || self.local_collection_account(owner)?.as_ref() != Some(&account)
        {
            return Err(closed());
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| closed())?
            .as_millis() as i64;
        if result.rows.iter().any(|r| {
            r.expires_at_millis
                .is_some_and(|end| (end <= now) != matches!(list, Collection::Archive))
        }) {
            return Err(closed());
        }
        Ok(result)
    }
}
