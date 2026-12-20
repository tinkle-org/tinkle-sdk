use super::{peer, snapshots::canonical, Chat, ChatListItem, Client, LocalCoverage, TinkleError};
use prost::Message;
use tinkle_sdk_schema::{methods::messagesservice::GET_DIALOGS, proto as p};
use tinkle_sdk_storage::{DialogFilter, DialogMatch, DialogPosition, StorageError};

#[cfg(test)]
mod tests;

/// A committed local window. Only `next` determines whether to keep paging.
pub struct LocalChatPage {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub chats: Vec<ChatListItem>,
    pub next: Option<String>,
}

impl Client {
    /// Read cached heads in list order. None selects all spaces; zero selects the default.
    pub async fn local_chat_page(
        &self,
        space_id: Option<i64>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalChatPage, TinkleError> {
        self.read_chat_list(None, space_id, None, cursor, limit)
            .await
    }

    /// Literal, case-insensitive search over disclosed room titles and peer names.
    /// A bounded scan may return an empty window with a continuation.
    pub async fn search_local_chats(
        &self,
        query: String,
        space_id: Option<i64>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalChatPage, TinkleError> {
        if query.len() > 512 || query.trim().is_empty() {
            return Err(TinkleError::Codec("invalid chat search query".into()));
        }
        self.read_chat_list(Some(query), space_id, None, cursor, limit)
            .await
    }

    async fn read_chat_list(
        &self,
        query: Option<String>,
        space_id: Option<i64>,
        exact: Option<(String, i64)>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalChatPage, TinkleError> {
        if !(1..=100).contains(&limit) || space_id.is_some_and(|id| id < 0) {
            return Err(TinkleError::Codec("invalid local chat page".into()));
        }
        self.chat_snapshot(self.chat_owner()?, GET_DIALOGS, move |cache, revision| {
            let binding = format!(
                "chats:{}:{revision}:{exact:?}:{space_id:?}:{query:?}",
                cache.source
            );
            let after = cache
                .pages
                .resolve::<DialogPosition>(cursor.as_deref(), binding.as_bytes())?;
            let filter = match &exact {
                Some((kind, id)) => DialogFilter::Peer(kind, *id),
                None => DialogFilter::Space(space_id),
            };
            let needle = query.map(|s| s.to_lowercase());
            let test = |kind: &str, id, bytes: &[u8]| {
                matches_peer(kind, id, bytes, needle.as_deref().unwrap_or_default())
            };
            let page = cache.db.local_dialog_page(
                cache.principal,
                cache.source,
                filter,
                needle.is_some().then_some(&test as &DialogMatch<'_>),
                after.as_ref(),
                limit,
            )?;
            let chats = cache.project_heads(page.heads, |_| true)?;
            if space_id.is_some_and(|space| chats.iter().any(|item| item.space_id != space)) {
                return Err(StorageError::Corrupt("inconsistent dialog space".into()));
            }
            let next = page
                .next
                .map(|position| cache.pages.issue(binding.as_bytes(), position))
                .transpose()?;
            Ok(LocalChatPage {
                revision,
                coverage: match page.complete {
                    None => LocalCoverage::Unknown,
                    Some(false) => LocalCoverage::Partial,
                    Some(true) => LocalCoverage::Complete,
                },
                chats,
                next,
            })
        })
        .await
    }
}

impl Chat {
    /// Return just this membership and its exact visible preview, or no item.
    pub async fn local_summary(&self) -> Result<LocalChatPage, TinkleError> {
        self.scope.check(&self.client)?;
        let exact = peer(canonical(&self.key)?).ok_or_else(super::closed)?;
        let page = self
            .client
            .read_chat_list(None, None, Some(exact), None, 1)
            .await?;
        self.scope.check(&self.client)?;
        Ok(page)
    }
}

fn matches_peer(kind: &str, id: i64, bytes: &[u8], needle: &str) -> Result<bool, StorageError> {
    let invalid = || StorageError::Corrupt("invalid chat entity".into());
    let matches = |s: &str| s.to_lowercase().contains(needle);
    if kind == "room" {
        let room = p::Chat::decode(bytes).map_err(|_| invalid())?;
        if room.chat_id != id {
            return Err(invalid());
        }
        return Ok(matches(&room.title));
    }
    let user = p::User::decode(bytes).map_err(|_| invalid())?;
    if crate::files::user_entity_id(&user) != id {
        return Err(invalid());
    }
    Ok(
        matches!(user.user_type, Some(p::user::UserType::Data(d)) if d.deleted != Some(true)
        && (d.name.as_deref().is_some_and(matches) || d.username.as_deref().is_some_and(matches))),
    )
}
