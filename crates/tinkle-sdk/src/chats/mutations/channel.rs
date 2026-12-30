//! Channel history commands. A room ID alone does not distinguish groups from channels.
use super::{cancelled, canonical, invalid, p, CancelToken, Chat, Message, Selection, TinkleError};
use std::collections::HashSet;
use tinkle_sdk_schema::{methods::channelsservice as rpc, MAX_MESSAGE_IDS_PER_REQUEST};
use tinkle_sdk_storage::{updates::ChannelReads, ChatRow};

/// The server checks administrative rights for a shared history deletion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelHistoryScope {
    ForMe,
    ForEveryone,
}

pub(crate) fn is_channel(row: &ChatRow) -> Option<bool> {
    // A merged room kind must neither authorize a command nor retire a pending read.
    crate::service_catalog::mutation_response::exact_fields(".tinkle.v1.Chat", &row.proto).ok()?;
    let room = p::Chat::decode(row.proto.as_slice()).ok()?;
    if room.chat_id != row.chat_id {
        return None;
    }
    match room.chat_type() {
        p::ChatType::Group => Some(false),
        p::ChatType::Channel | p::ChatType::Broadcast => Some(true),
        _ => None,
    }
}

impl Chat {
    async fn channel_selection(
        &self,
        ids: &[i64],
        method: &'static str,
        cancel: Option<&CancelToken>,
    ) -> Result<(i64, Selection), TinkleError> {
        let mut seen = HashSet::new();
        if !(1..=MAX_MESSAGE_IDS_PER_REQUEST).contains(&ids.len())
            || ids.iter().any(|&id| id <= 0 || !seen.insert(id))
        {
            return Err(invalid());
        }
        let target = canonical(&self.key)?;
        let Some(p::target::Kind::ChatId(id)) = target.kind else {
            return Err(invalid());
        };
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return Err(cancelled());
        }
        self.scope.check(&self.client)?;
        let generation = self.client.session_generation()?;
        if self
            .client
            .bound_transfer_generation()
            .is_some_and(|bound| !std::sync::Arc::ptr_eq(bound, &generation))
        {
            return Err(super::closed());
        }
        let key = self.key.clone();
        let through = (method != rpc::DELETE_CHANNEL_MESSAGES).then_some(ids[0]);
        let select = move |cache: &mut super::super::snapshots::Cache<'_>, _| {
            let row = cache.db.get_chat(cache.principal, id)?;
            if row.as_ref().and_then(is_channel) != Some(true)
                || !cache.db.stream_state(cache.principal, &key)?.valid
            {
                return Ok(None);
            }
            let mut through_seq = None;
            if let Some(mid) = through {
                let Some(anchor) = cache.exact_message(&key, target, mid)? else {
                    return Ok(None);
                };
                if method == rpc::DELETE_CHANNEL_HISTORY {
                    through_seq = Some(anchor.accept_seq);
                }
            }
            let proof = cache.db.capture_dialog_scope(cache.principal)?;
            Ok(Some((proof, through_seq)))
        };
        let snapshot = self
            .client
            .chat_snapshot(self.scope.owner, super::rpc::GET_HISTORY, select);
        let token = cancel.cloned().unwrap_or_default();
        let (proof, through_seq) = tokio::select! { biased;
            _ = token.cancelled() => return Err(cancelled()),
            _ = generation.closed.cancelled() => return Err(super::closed()),
            result = snapshot => result?.ok_or_else(invalid)?,
        };
        Ok((
            id,
            Selection {
                proof,
                generation,
                channel_reads: Some(ChannelReads {
                    ids: ids.to_vec(),
                    through_seq,
                }),
            },
        ))
    }

    /// Explicitly acknowledge through a visible channel message. No local cursor arithmetic.
    pub async fn read_channel_through(&self, message_id: i64) -> Result<bool, TinkleError> {
        let (channel_id, selected) = self
            .channel_selection(&[message_id], rpc::READ_CHANNEL_HISTORY, None)
            .await?;
        self.mutate(
            rpc::READ_CHANNEL_HISTORY,
            &p::ReadChannelHistoryRequest {
                channel_id,
                max_id: message_id,
            },
            None,
            Some(selected),
            |r: &mut p::ReadChannelHistoryResponse| &mut r.updates,
            |r| Ok(r.success),
        )
        .await
    }

    /// Return the number newly removed for this caller, not a list of successful IDs.
    pub async fn delete_channel_messages(
        &self,
        message_ids: Vec<i64>,
        cancel: Option<CancelToken>,
    ) -> Result<u32, TinkleError> {
        let (channel_id, selected) = self
            .channel_selection(&message_ids, rpc::DELETE_CHANNEL_MESSAGES, cancel.as_ref())
            .await?;
        let count = message_ids.len();
        self.mutate(
            rpc::DELETE_CHANNEL_MESSAGES,
            &p::DeleteChannelMessagesRequest {
                channel_id,
                message_ids,
            },
            cancel,
            Some(selected),
            |r: &mut p::DeleteChannelMessagesResponse| {
                // Both envelopes can contain withdrawals even when the count is invalid.
                if let Some(affected) = &mut r.affected {
                    r.updates.append(&mut affected.updates);
                }
                &mut r.updates
            },
            |r| {
                let n = r.affected.as_ref().ok_or_else(invalid)?.deleted_count;
                u32::try_from(n)
                    .ok()
                    .filter(|&n| n as usize <= count)
                    .ok_or_else(invalid)
            },
        )
        .await
    }

    /// Clear through a visible reference. Never widen or downgrade the requested scope.
    pub async fn clear_channel_history(
        &self,
        max_id: i64,
        scope: ChannelHistoryScope,
        cancel: Option<CancelToken>,
    ) -> Result<bool, TinkleError> {
        let (channel_id, selected) = self
            .channel_selection(&[max_id], rpc::DELETE_CHANNEL_HISTORY, cancel.as_ref())
            .await?;
        self.mutate(
            rpc::DELETE_CHANNEL_HISTORY,
            &p::DeleteChannelHistoryRequest {
                channel_id,
                max_id,
                for_everyone: Some(scope == ChannelHistoryScope::ForEveryone),
            },
            cancel,
            Some(selected),
            |r: &mut p::DeleteChannelHistoryResponse| &mut r.updates,
            |r| Ok(r.success),
        )
        .await
    }
}
