//! List membership is owner-relative. Only matching exact bodies can publish it.
use super::*;
use tinkle_sdk_schema::methods::messagesservice::{
    GET_MESSAGES, GET_UNREAD_MENTIONS, GET_UNREAD_REACTIONS, LIST_THREAD_MESSAGES,
};

#[derive(Clone, PartialEq, Message)]
pub(in super::super) struct Unread {
    #[prost(int64, repeated, tag = "1")]
    pub ids: Vec<i64>,
    #[prost(int32, optional, tag = "2")]
    count: Option<i32>,
    #[prost(int64, tag = "3")]
    last: i64,
    #[prost(bool, tag = "4")]
    done: bool,
}

impl Scan {
    fn pending(&self) -> Option<(&'static str, i64)> {
        [
            (GET_UNREAD_MENTIONS, &self.mentions),
            (GET_UNREAD_REACTIONS, &self.reactions),
        ]
        .into_iter()
        .find_map(|(method, list)| {
            let list = list.as_ref()?;
            (!list.done).then(|| (method, list.ids.last().copied().unwrap_or(0)))
        })
    }

    pub fn ready(&self) -> bool {
        self.listed && self.pending().is_none()
    }

    pub(super) fn reset_limit(&mut self) {
        self.estimate = 0;
        self.limit = if self.ready() {
            tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST as i32
        } else {
            32
        };
    }

    pub async fn fetch(
        &self,
        client: &Client,
        principal: &str,
        t: p::Target,
        root: i64,
    ) -> Result<Vec<u8>, TinkleError> {
        let target = Some(t);
        let limit = self.limit;
        let thread_root_id = Some(root);
        if !self.listed {
            client.cache_read_admission(LIST_THREAD_MESSAGES, principal)?;
            let request = p::ListThreadMessagesRequest {
                target,
                message_id: root,
                offset_id: self.edge,
                limit,
                ..Default::default()
            };
            client.update_rpc(LIST_THREAD_MESSAGES, &request).await
        } else if let Some((method, offset_id)) = self.pending() {
            use tinkle_sdk_storage::unread::Kind;
            let kind = if method == GET_UNREAD_MENTIONS {
                Kind::Mentions
            } else {
                Kind::Reactions
            };
            client
                .unread_wire(principal, t, thread_root_id, kind, offset_id, limit)
                .await
        } else {
            client.cache_read_admission(GET_MESSAGES, principal)?;
            let request = p::GetMessagesRequest {
                target,
                message_ids: self.batch().iter().map(|item| item.id).collect(),
            };
            client.update_rpc(GET_MESSAGES, &request).await
        }
    }

    pub(super) fn discover_unread(
        &mut self,
        bytes: &[u8],
        t: p::Target,
        owner: i64,
        root: i64,
    ) -> Result<Vec<(i64, i64, Option<i64>)>, TinkleError> {
        let (method, _) = self.pending().ok_or_else(invalid)?;
        let limits = [self.limit, 200, 100, 1];
        let (list, count, messages) = if method == GET_UNREAD_MENTIONS {
            let page: p::GetUnreadMentionsResponse = decode_list(bytes, &limits)?;
            (&mut self.mentions, page.count, page.messages)
        } else {
            let page: p::GetUnreadReactionsResponse = decode_list(bytes, &limits)?;
            (&mut self.reactions, page.count, page.messages)
        };
        let list = list.as_mut().ok_or_else(invalid)?;
        if !(0..=self.count).contains(&count)
            || count as usize > SELECTORS
            || *list.count.get_or_insert(count) != count
            || list.ids.len() + messages.len() > count as usize
        {
            return Err(invalid());
        }
        if messages.is_empty() {
            if list.ids.len() != count as usize {
                return Err(invalid());
            }
            list.done = true;
            self.reset_limit();
            return Ok(Vec::new());
        }
        let mut rows = Vec::with_capacity(messages.len());
        for m in &messages {
            let seq = m.accept_seq.ok_or_else(invalid)?;
            if m.message_id == root || list.last != 0 && seq >= list.last {
                return Err(invalid());
            }
            list.last = seq;
            list.ids.push(m.message_id);
            rows.push((m.message_id, seq, m.body_revision));
        }
        for m in messages {
            self.merge(&m, t, owner, root, Source::Unread)?;
        }
        self.estimate = bytes.len() as u32;
        Ok(rows)
    }
}
