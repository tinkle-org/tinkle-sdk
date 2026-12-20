//! Committed thread reads. Conversation history does not establish thread coverage.
use super::{snapshots::canonical, ChatMessage, LocalCoverage, MessageThread};
use crate::TinkleError;
use prost::Message;
use tinkle_sdk_schema::{methods::messagesservice::LIST_THREAD_MESSAGES, proto as p};
use tinkle_sdk_storage::{
    thread_messages::{ThreadBody, ThreadPosition},
    StorageError,
};

/// One local revision. A missing root withholds both the summary and all replies.
pub struct LocalThreadPage {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub root_id: i64,
    pub root: Option<ChatMessage>,
    pub replies: Vec<ChatMessage>,
    pub total_count: Option<i32>,
    pub read_inbox_max_id: Option<i64>,
    pub read_outbox_max_id: Option<i64>,
    pub older: Option<String>,
}

impl MessageThread {
    /// Read the visible root and any authorized summary without paging replies.
    pub async fn local_summary(&self) -> Result<LocalThreadPage, TinkleError> {
        self.local_page(None, 0).await
    }

    /// Read up to 100 cached candidates in descending acceptance order. The next
    /// cursor advances past withheld candidates too, even on an empty page.
    pub async fn local_messages(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalThreadPage, TinkleError> {
        if !(1..=100).contains(&limit) {
            return Err(TinkleError::Codec("thread limit must be 1..=100".into()));
        }
        self.local_page(cursor, limit).await
    }

    async fn local_page(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalThreadPage, TinkleError> {
        let chat = &self.chat;
        chat.scope.check(&chat.client)?;
        let deployment = chat.client.recipient_deployment().await?;
        let key = chat.key.clone();
        let target = canonical(&key)?;
        let root_id = self.root_id;
        let owner = chat.scope.owner;
        let page = chat
            .client
            .chat_snapshot(owner, LIST_THREAD_MESSAGES, move |cache, revision| {
                let binding = format!("thread:{deployment}:{key}:{root_id}");
                let before = cache
                    .pages
                    .resolve::<ThreadPosition>(cursor.as_deref(), binding.as_bytes())?;
                let mut page = LocalThreadPage {
                    revision,
                    coverage: LocalCoverage::Unknown,
                    root_id,
                    root: None,
                    replies: Vec::new(),
                    total_count: None,
                    read_inbox_max_id: None,
                    read_outbox_max_id: None,
                    older: None,
                };
                let Some(root) = cache.exact_message(&key, target, root_id)? else {
                    return Ok(page);
                };
                let Some(rows) = cache.db.local_thread(
                    cache.principal,
                    &deployment,
                    &key,
                    root_id,
                    before,
                    limit,
                )?
                else {
                    return Ok(page);
                };
                if root.body_revision != rows.root.revision || !belongs(&rows.root, root_id)? {
                    return Ok(page);
                }
                page.root = Some(root);
                // Neither a matching count nor exhaustion of local candidates proves completeness.
                page.coverage = LocalCoverage::Partial;
                let mut reply = |row: ThreadBody| -> Result<Option<ChatMessage>, StorageError> {
                    if !belongs(&row, root_id)? {
                        return Ok(None);
                    }
                    let seq = Some(row.sequence);
                    Ok(cache
                        .message(&key, target, row.id, row.sender, seq, &row.proto)?
                        .filter(|m| m.body_revision == row.revision))
                };
                for row in rows.replies {
                    if let Some(message) = reply(row)? {
                        page.replies.push(message);
                    }
                }
                if let Some(summary) = rows.summary {
                    let mut extra = Vec::new();
                    for marker in summary.markers {
                        if let Some(message) = reply(marker)? {
                            extra.push(message.message_id);
                        }
                    }
                    let visible = |id| {
                        id == 0
                            || extra.contains(&id)
                            || page.replies.iter().any(|m| m.message_id == id)
                    };
                    if summary.inbox.is_none_or(visible)
                        && summary.outbox.is_none_or(visible)
                        && page.replies.len() + extra.len() <= summary.count as usize
                    {
                        page.total_count = Some(summary.count);
                        page.read_inbox_max_id = summary.inbox;
                        page.read_outbox_max_id = summary.outbox;
                    }
                }
                if let Some(position) = rows.older {
                    page.older = Some(cache.pages.issue(binding.as_bytes(), position)?);
                }
                Ok(page)
            })
            .await?;
        chat.scope.check(&chat.client)?;
        Ok(page)
    }
}

// Check the actual reply header before projection discards it. A direct parent or
// a stale membership index alone does not establish the thread.
#[derive(Message)]
struct Membership {
    #[prost(message, optional, tag = "8")]
    reply_to: Option<p::MessageReplyHeader>,
}

fn belongs(row: &ThreadBody, root: i64) -> Result<bool, StorageError> {
    let header = Membership::decode(row.proto.as_slice())
        .map_err(|_| StorageError::Corrupt("invalid thread membership".into()))?
        .reply_to;
    if row.id == root {
        return Ok(header.is_none_or(|h| h.thread_root_id == 0));
    }
    Ok(header.is_some_and(|h| {
        h.thread_root_id == root
            && h.daily_id.is_none()
            && h.reply_to_peer_id == 0
            && h.reply_to_message_id >= 0
            && h.reply_to_message_id != row.id
    }))
}

#[cfg(test)]
mod tests;
