//! Local accepted messages. Continuations advance over candidates, not just disclosures.
use super::{
    snapshots::{canonical, Cache},
    Chat, ChatId, ChatMessage, ChatMessageKind, LocalCoverage,
};
use crate::{Client, TinkleError};
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tinkle_sdk_storage::{SearchCandidate, SearchPosition, StorageError};

/// History is ascending within a chat. Search is newest first within each chat,
/// with its sole continuation in `older`. Empty pages can have continuations.
pub struct LocalMessagePage {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub messages: Vec<ChatMessage>,
    pub older: Option<String>,
    pub newer: Option<String>,
}

/// One slot per requested ID. Absence and withholding are indistinguishable.
pub struct LocalMessageLookup {
    pub revision: i64,
    pub messages: Vec<Option<ChatMessage>>,
}

/// Literal, Unicode-lowercased infix of disclosed text. An empty string imposes
/// no text constraint. Dates are inclusive instants in Unix seconds.
#[derive(Clone, Default)]
pub struct LocalMessageSearch {
    pub chat: Option<ChatId>,
    pub root_id: Option<i64>,
    pub text: String,
    pub sender_id: Option<i64>,
    pub kind: Option<ChatMessageKind>,
    pub min_date: Option<i64>,
    pub max_date: Option<i64>,
}

#[derive(Clone)]
enum Boundary {
    Older(SearchPosition),
    Newer(SearchPosition),
}

impl Chat {
    /// Seek from either returned boundary, or read the newest 1–200 candidates.
    pub async fn local_message_page(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalMessagePage, TinkleError> {
        if !(1..=200).contains(&limit) {
            return Err(TinkleError::Codec("invalid history limit".into()));
        }
        self.scope.check(&self.client)?;
        let key = self.key.clone();
        let select = move |cache: &mut Cache<'_>, revision| {
            let binding = format!("history:{key}");
            let boundary = cache
                .pages
                .resolve::<Boundary>(cursor.as_deref(), binding.as_bytes())?;
            let (after, ascending) = match &boundary {
                None => (None, false),
                Some(Boundary::Older(pos)) => (Some(pos), false),
                Some(Boundary::Newer(pos)) => (Some(pos), true),
            };
            let snapshot = cache.db.capture_search_snapshot(cache.principal)?;
            let (mut rows, more) = cache.db.local_message_candidates(
                &snapshot,
                Some(&key),
                after,
                ascending,
                limit,
                cache.remaining,
            )?;
            if !ascending {
                rows.reverse();
            }
            let mut page = cache.message_page(revision, Some(&key))?;
            for row in &rows {
                if let Some(m) = cache.candidate_message(row, None)? {
                    page.messages.push(m);
                }
            }
            let (older, newer) = if ascending {
                (true, more)
            } else {
                (more, after.is_some())
            };
            let issue = |pos| cache.pages.issue(binding.as_bytes(), pos);
            if let Some(row) = rows.first().filter(|_| older) {
                page.older = Some(issue(Boundary::Older(row.position.clone()))?);
            }
            if let Some(row) = rows.last().filter(|_| newer) {
                page.newer = Some(issue(Boundary::Newer(row.position.clone()))?);
            }
            Ok(page)
        };
        let result = self
            .client
            .chat_snapshot(self.scope.owner, rpc::GET_HISTORY, select)
            .await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    /// Read one exact local identity, without fetching a missing body.
    pub async fn local_message(&self, id: i64) -> Result<LocalMessageLookup, TinkleError> {
        self.local_messages_by_id(vec![id]).await
    }

    /// Read 1–100 positive IDs in request order, including duplicates.
    pub async fn local_messages_by_id(
        &self,
        ids: Vec<i64>,
    ) -> Result<LocalMessageLookup, TinkleError> {
        if !(1..=100).contains(&ids.len()) || ids.iter().any(|&id| id <= 0) {
            return Err(TinkleError::Codec("invalid local message IDs".into()));
        }
        self.scope.check(&self.client)?;
        let key = self.key.clone();
        let target = canonical(&key)?;
        let select = move |cache: &mut Cache<'_>, revision| {
            let messages = ids
                .into_iter()
                .map(|id| cache.exact_message(&key, target, id))
                .collect::<Result<_, _>>()?;
            Ok(LocalMessageLookup { revision, messages })
        };
        let result = self
            .client
            .chat_snapshot(self.scope.owner, rpc::GET_MESSAGES, select)
            .await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }
}

impl Client {
    /// Return an already disclosed message for media access, or `None` for a
    /// missing or withheld body. The lookup never schedules history work.
    pub(crate) async fn media_message(
        &self,
        owner: i64,
        chat: ChatId,
        id: i64,
    ) -> Result<Option<p::Message>, TinkleError> {
        let key = chat.key()?;
        let target = canonical(&key)?;
        self.chat_snapshot(owner, rpc::GET_MESSAGES, move |cache, _| {
            let Some(row) =
                cache
                    .db
                    .local_message_candidate(cache.principal, &key, id, cache.remaining)?
            else {
                return Ok(None);
            };
            cache.visible_message(target, id, row.sender_id, Some(row.accept_seq), &row.proto)
        })
        .await
    }

    /// Search SQLite only. Request 1–100 matches; a call examines at most 128
    /// candidates. Global traversal groups chats by key, never by shared rank.
    pub async fn search_local_messages(
        &self,
        query: LocalMessageSearch,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalMessagePage, TinkleError> {
        if !(1..=100).contains(&limit)
            || query.text.len() > 1024
            || query
                .root_id
                .is_some_and(|id| id <= 0 || query.chat.is_none())
            || query.sender_id.is_some_and(|id| id <= 0)
            || query
                .min_date
                .zip(query.max_date)
                .is_some_and(|(a, b)| a > b)
        {
            return Err(TinkleError::Codec("invalid local message search".into()));
        }
        let key = query.chat.map(ChatId::key).transpose()?;
        self.chat_snapshot(self.chat_owner()?, rpc::SEARCH, move |cache, revision| {
            cache.search_page(revision, key.as_deref(), query, cursor.as_deref(), limit)
        })
        .await
    }
}

impl Cache<'_> {
    fn message_page(
        &self,
        revision: i64,
        history: Option<&str>,
    ) -> Result<LocalMessagePage, StorageError> {
        let proof = history
            .map(|key| self.db.history_coverage(self.principal, key))
            .transpose()?
            .flatten();
        Ok(LocalMessagePage {
            revision,
            coverage: match proof {
                Some(true) => LocalCoverage::Complete,
                Some(false) => LocalCoverage::Partial,
                None => LocalCoverage::Unknown,
            },
            messages: Vec::new(),
            older: None,
            newer: None,
        })
    }

    fn candidate_message(
        &mut self,
        row: &SearchCandidate,
        thread: Option<i64>,
    ) -> Result<Option<ChatMessage>, StorageError> {
        let target = canonical(&row.target_key)
            .map_err(|_| StorageError::Corrupt("invalid message target".into()))?;
        let Some(m) = self.visible_message(
            target,
            row.message_id,
            row.sender_id,
            Some(row.accept_seq),
            &row.proto,
        )?
        else {
            return Ok(None);
        };
        if let Some(root) = thread {
            if !belongs(&m, root)
                || !self
                    .db
                    .matches_thread_candidate(self.principal, row, m.body_revision, root)?
            {
                return Ok(None);
            }
        }
        self.project_message(&row.target_key, m).map(Some)
    }

    fn search_page(
        &mut self,
        revision: i64,
        key: Option<&str>,
        query: LocalMessageSearch,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<LocalMessagePage, StorageError> {
        // The sole free-form field comes last. Page size isn't a predicate.
        let binding = format!(
            "message-search:{key:?}:{:?}:{:?}:{:?}:{:?}:{:?}:{}",
            query.root_id, query.sender_id, query.kind, query.min_date, query.max_date, query.text
        );
        let mut after = self
            .pages
            .resolve::<SearchPosition>(cursor, binding.as_bytes())?;
        // Conversation history alone cannot establish thread or global coverage.
        let mut page = self.message_page(revision, key.filter(|_| query.root_id.is_none()))?;
        if let (Some(key), Some(id)) = (key, query.root_id) {
            let Some(root) =
                self.db
                    .local_message_candidate(self.principal, key, id, self.remaining)?
            else {
                return Ok(page);
            };
            if self.candidate_message(&root, Some(id))?.is_none() {
                return Ok(page);
            }
            page.coverage = LocalCoverage::Partial;
        }
        let snapshot = self.db.capture_search_snapshot(self.principal)?;
        let needle = query.text.to_lowercase();
        let mut left = 128;
        loop {
            let batch = left.min(limit - page.messages.len() as u32);
            let (rows, more) = self.db.local_message_candidates(
                &snapshot,
                key,
                after.as_ref(),
                false,
                batch,
                self.remaining,
            )?;
            for row in rows {
                left -= 1;
                if query.root_id == Some(row.message_id) {
                    // The root was already charged and validated, and isn't a reply.
                    after = Some(row.position);
                    continue;
                }
                let body = self.candidate_message(&row, query.root_id)?;
                after = Some(row.position);
                if let Some(body) = body.filter(|m| query.matches(m, &needle)) {
                    page.messages.push(body);
                }
            }
            if !more {
                return Ok(page);
            }
            if left == 0 || page.messages.len() == limit as usize {
                page.older = after
                    .map(|pos| self.pages.issue(binding.as_bytes(), pos))
                    .transpose()?;
                return Ok(page);
            }
        }
    }
}

fn belongs(m: &p::Message, root: i64) -> bool {
    if m.message_id == root {
        return m.reply_to.as_ref().is_none_or(|h| h.thread_root_id == 0);
    }
    m.reply_to.as_ref().is_some_and(|h| {
        h.thread_root_id == root
            && h.daily_id.is_none()
            && h.reply_to_peer_id == 0
            && h.reply_to_message_id >= 0
            && h.reply_to_message_id != m.message_id
    })
}

impl LocalMessageSearch {
    fn matches(&self, m: &ChatMessage, needle: &str) -> bool {
        self.sender_id.is_none_or(|id| m.from_id == id)
            && self.kind.is_none_or(|kind| m.kind == kind)
            && self
                .min_date
                .is_none_or(|min| m.date_seconds.is_some_and(|s| s >= min))
            && self.max_date.is_none_or(|max| {
                m.date_seconds
                    .is_some_and(|s| (s, m.date_nanos) <= (max, 0))
            })
            && (needle.is_empty() || m.text.to_lowercase().contains(needle))
    }
}

#[cfg(test)]
mod tests;
