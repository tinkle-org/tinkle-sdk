//! Lightweight conversation references tied to the admitted account, not a socket.
use super::{revisions::ChatScope, ChatHistorySnapshot, ChatListSnapshot};
use crate::{thread_messages::ThreadReadError, Client, TinkleError, TrustSource};
use std::sync::Arc;
use tinkle_sdk_schema::methods::messagesservice as rpc;

/// Direct chats use the other user's ID. Groups and channels share the room namespace.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ChatId {
    User(i64),
    Room(i64),
}

impl ChatId {
    pub(super) fn key(self) -> Result<String, TinkleError> {
        match self {
            Self::User(id @ 1..) => Ok(format!("target:user:{id}")),
            Self::Room(id @ 1..) => Ok(format!("target:room:{id}")),
            _ => Err(TinkleError::Configuration(
                "positive chat ID required".into(),
            )),
        }
    }
}

/// A chat does not start a connection, subscribe, or acknowledge messages.
pub struct Chat {
    pub(super) client: Client,
    pub(super) scope: ChatScope,
    pub(super) key: String,
}

/// A reply stream identified by a root within one chat.
pub struct MessageThread {
    pub(super) chat: Arc<Chat>,
    pub(super) root_id: i64,
}

impl Client {
    pub(super) fn chat_owner(&self) -> Result<i64, TinkleError> {
        let source = self.trust_source.try_read().map_err(|_| super::closed())?;
        match &*source {
            TrustSource::Returning { enrollment, .. } => enrollment
                .active_user_id
                .filter(|id| *id > 0)
                .ok_or(TinkleError::SignedOut),
            _ => Err(TinkleError::SignedOut),
        }
    }

    /// Read the latest committed chat list without network I/O.
    pub async fn local_chats(&self, limit: u32) -> Result<ChatListSnapshot, TinkleError> {
        self.chat_list_snapshot(self.chat_owner()?, limit).await
    }

    /// Bind a chat to this account. The reference grants no access to its content.
    pub fn chat(&self, id: ChatId) -> Result<Arc<Chat>, TinkleError> {
        let key = id.key()?;
        let (epoch, revision) = self.transfer_application_fence()?;
        let client = self.for_read_scope(epoch, revision);
        let scope = ChatScope::capture(&client, client.chat_owner()?, rpc::GET_HISTORY)?;
        scope.check(&client)?;
        Ok(Arc::new(Chat { client, scope, key }))
    }
}

impl Chat {
    /// Read up to 200 recent candidates, in conversation order, without fetching.
    pub async fn local_messages(&self, limit: u32) -> Result<ChatHistorySnapshot, TinkleError> {
        self.scope.check(&self.client)?;
        let page = self
            .client
            .chat_history_snapshot(self.scope.owner, self.key.clone(), limit)
            .await?;
        self.scope.check(&self.client)?;
        Ok(page)
    }

    /// Select a thread. Its root is checked for visibility when loading replies.
    pub fn thread(self: &Arc<Self>, root_id: i64) -> Result<MessageThread, ThreadReadError> {
        if root_id <= 0 {
            return Err(ThreadReadError::InvalidRequest);
        }
        self.scope
            .check(&self.client)
            .map_err(|_| ThreadReadError::ScopeChanged)?;
        Ok(MessageThread {
            chat: self.clone(),
            root_id,
        })
    }
}

#[cfg(test)]
impl MessageThread {
    /// Request one authorized page without marking replies as read.
    pub(crate) async fn load_messages(
        &self,
        before: Option<i64>,
        limit: i32,
    ) -> Result<crate::thread_messages::ThreadPage, ThreadReadError> {
        let chat = &self.chat;
        let check = || {
            chat.scope
                .check(&chat.client)
                .map_err(|_| ThreadReadError::ScopeChanged)
        };
        check()?;
        let result = chat
            .client
            .load_thread_messages(
                chat.scope.owner,
                chat.key.clone(),
                self.root_id,
                before,
                limit,
                None,
            )
            .await;
        check()?;
        result
    }
}
