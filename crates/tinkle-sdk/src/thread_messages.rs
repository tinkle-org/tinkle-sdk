//! Single-attempt, caller-owned thread reads. No history hydration or read acknowledgement.
use crate::{
    client::{parse_target_key, target_key_of},
    directory::{carriers, UserIngress},
    CancelToken, Client, SessionAuthorization, TinkleError, TrustSource,
};
use prost::Message;
use std::{collections::HashSet, future::Future, sync::Arc};
use tinkle_sdk_schema::{methods::messagesservice::LIST_THREAD_MESSAGES, proto as p};
use tinkle_sdk_storage::StorageError;

/// A reply in the page's conversation and thread. Use the message ID as the display
/// fallback when a body can't be shown safely without a richer renderer.
pub struct ThreadReply {
    pub message_id: i64,
    pub from_id: i64,
    pub accept_seq: i64,
    pub body_revision: Option<i64>,
    pub plain_text: Option<String>,
}

/// One live page in server order. Read markers belong only to this thread.
pub struct ThreadPage {
    pub owner: i64,
    pub target_key: String,
    pub root_id: i64,
    pub replies: Vec<ThreadReply>,
    pub total_count: i32,
    pub read_inbox_max_id: Option<i64>,
    pub read_outbox_max_id: Option<i64>,
    /// Pass back as `before_message_id` for the same thread. Even a short page
    /// can have older replies; this edge does not promise another nonempty page.
    pub older_before_id: Option<i64>,
}

#[derive(Debug, thiserror::Error)]
pub enum ThreadReadError {
    #[error("invalid thread owner, conversation, root or page")]
    InvalidRequest,
    #[error("thread owner does not match the active account")]
    OwnerMismatch,
    #[error("thread read scope changed")]
    ScopeChanged,
    #[error("invalid thread response")]
    InvalidResponse,
    #[error("thread read cancelled")]
    Cancelled,
    #[error(transparent)]
    Client(#[from] TinkleError),
}

use ThreadReadError as E;

const RESPONSE_LIMIT: usize = 2 * 1024 * 1024;

impl Client {
    /// Load 1–100 replies for `target:user:<id>` or `target:room:<id>` on the
    /// current ACTIVE Returning connection. `owner` asserts the displayed account.
    /// Start with no boundary. Drop the future or cancel its token to stop waiting.
    pub async fn load_thread_messages(
        &self,
        owner: i64,
        target_key: String,
        root_id: i64,
        before_message_id: Option<i64>,
        limit: i32,
        cancel: Option<CancelToken>,
    ) -> Result<ThreadPage, ThreadReadError> {
        let target = parse_target_key(&target_key).map_err(|_| E::InvalidRequest)?;
        if owner <= 0
            || target_key_of(&target)? != target_key
            || target.kind == Some(p::target::Kind::UserId(owner))
            || root_id <= 0
            || before_message_id.is_some_and(|id| id <= 0 || id == root_id)
            || !(1..=100).contains(&limit)
        {
            return Err(E::InvalidRequest);
        }
        let cancel = cancel.unwrap_or_default();
        if cancel.is_cancelled() {
            return Err(E::Cancelled);
        }
        let authority = self.authorization.generation()?;
        let (epoch, revision) = self.transfer_application_fence()?;
        let generation = self.session_generation()?;
        if self
            .bound_transfer_generation()
            .is_some_and(|bound| !Arc::ptr_eq(bound, &generation))
        {
            return Err(E::ScopeChanged);
        }
        let caller = self
            .for_application_scope(epoch, revision)
            .for_session_generation(generation.clone());
        let principal = format!("user:{owner}");
        let close = caller.view_close.subscribe();
        let check = || {
            authority.check(&caller)?;
            let _install = caller
                .enrollment_lock
                .try_lock()
                .map_err(|_| E::ScopeChanged)?;
            if caller.is_locally_suspended()
                || caller.owner_gone().is_cancelled()
                || close.has_changed().unwrap_or(true)
                || caller.retirement.has_pending_loss()
                || caller.transfer_application_fence().is_err()
                || generation.source_revision != revision
                || !caller.session_state.active_on(&generation)
            {
                return Err(E::ScopeChanged);
            }
            if !matches!(&*caller.trust_source.try_read().map_err(|_| E::ScopeChanged)?,
                TrustSource::Returning { enrollment, .. } if enrollment.active_user_id == Some(owner))
            {
                return Err(E::OwnerMismatch);
            }
            caller.cache_read_admission(LIST_THREAD_MESSAGES, &principal)?;
            Ok(())
        };

        // Subscribe before the first wait. A denial can withdraw authorization
        // without closing the socket, even while queued behind InitConnect.
        let auth = caller.subscribe_authorization();
        let withdrawn = async {
            while let Some(state) = auth.next().await {
                if state.authorization != SessionAuthorization::Active {
                    break;
                }
            }
        };
        let load = async {
            if caller.principal().await != principal {
                return Err(E::OwnerMismatch);
            }
            check()?;
            let cache = if let Some(db) = caller.sqlite_storage() {
                let p = principal.clone();
                let key = target_key.clone();
                let store = db.clone();
                let scope =
                    thread_db(move || store.capture_thread_scope(&p, &key, root_id)).await?;
                Some((db, scope))
            } else {
                None
            };
            let request = p::ListThreadMessagesRequest {
                target: Some(target),
                message_id: root_id,
                offset_id: before_message_id,
                limit,
                ..Default::default()
            };
            let ingress = Box::pin(UserIngress::capture(&caller)).await?;
            let call = caller.call_raw_cancellable(
                LIST_THREAD_MESSAGES,
                request.encode_to_vec(),
                30_000,
                &cancel,
            );
            tokio::pin!(call);
            // Recheck before resuming a queued call, including after initialization
            // and transport admission waits. Never retain a lock across a poll.
            let bytes = std::future::poll_fn(|cx| {
                check()?;
                call.as_mut().poll(cx).map(|result| {
                    carriers::received(LIST_THREAD_MESSAGES, result, ingress.as_ref())
                        .map_err(rpc_error)
                })
            })
            .await?;
            check()?;
            if cancel.is_cancelled() {
                return Err(E::Cancelled);
            }
            let reject = |_: &E| {
                let bounded = (bytes.len() <= RESPONSE_LIMIT).then_some(bytes.as_slice());
                carriers::retain_rejected(LIST_THREAD_MESSAGES, bounded, ingress.as_ref());
            };
            let page = project(owner, target_key, request, &bytes).inspect_err(reject)?;
            if let Some((db, scope)) = cache {
                let rows: Vec<_> = page
                    .replies
                    .iter()
                    .map(|r| (r.message_id, r.accept_seq, r.body_revision))
                    .collect();
                thread_db(move || db.check_thread_page(&scope, &rows))
                    .await
                    .inspect_err(reject)?;
            }
            check()?;
            if cancel.is_cancelled() {
                return Err(E::Cancelled);
            }
            Box::pin(carriers::finish(
                &caller,
                LIST_THREAD_MESSAGES,
                &request.encode_to_vec(),
                &bytes,
                ingress,
            ))
            .await;
            check()?;
            Ok(page)
        };
        tokio::select! { biased;
            _ = generation.closed.cancelled() => Err(E::ScopeChanged),
            _ = withdrawn => Err(E::ScopeChanged),
            result = load => result,
            _ = cancel.cancelled() => Err(E::Cancelled),
        }
    }
}

fn rpc_error(mut error: TinkleError) -> E {
    match &mut error {
        TinkleError::Syntra(syntra_core::SyntraError::Cancelled(_)) => return E::Cancelled,
        TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) => {
            *message = "thread read failed".into();
        }
        _ => {}
    }
    E::Client(error)
}

// A cancelled SQLite worker retains only its permit, store and identity checks.
async fn thread_db<T: Send + 'static>(
    read: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
) -> Result<T, E> {
    static READS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
    let permit = READS.acquire().await.map_err(|_| E::ScopeChanged)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        read()
    })
    .await
    .map_err(|_| TinkleError::CursorStore("thread worker failed".into()))?
    .map_err(|error| match error {
        StorageError::CacheScopeChanged => E::ScopeChanged,
        _ => E::Client(TinkleError::CursorStore("thread scope read failed".into())),
    })
}

// Inspect only the pinned envelope and identity fields before prost can merge
// duplicate selectors or allocate a large Vec of empty submessages.
fn inspect(mut wire: &[u8], mut visit: impl FnMut(u32, &[u8]) -> Result<(), E>) -> Result<(), E> {
    use prost::encoding::{decode_key, decode_varint, skip_field, WireType};
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| E::InvalidResponse)?;
        if kind == WireType::LengthDelimited {
            let len = decode_varint(&mut wire).map_err(|_| E::InvalidResponse)?;
            let len = usize::try_from(len).map_err(|_| E::InvalidResponse)?;
            let (body, rest) = wire.split_at_checked(len).ok_or(E::InvalidResponse)?;
            visit(tag, body)?;
            wire = rest;
        } else {
            visit(tag, &[])?;
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| E::InvalidResponse)?;
        }
    }
    Ok(())
}

fn inspect_message(bytes: &[u8]) -> Result<(), E> {
    let mut seen = HashSet::new();
    inspect(bytes, |tag, body| {
        if matches!(tag, 1..=3 | 5 | 8 | 13 | 14 | 16 | 18) && !seen.insert(tag) {
            return Err(E::InvalidResponse);
        }
        match tag {
            2 => {
                let mut selected = false;
                inspect(body, |kind, _| {
                    if selected || !matches!(kind, 1 | 2) {
                        return Err(E::InvalidResponse);
                    }
                    selected = true;
                    Ok(())
                })
            }
            8 => {
                let mut header = HashSet::new();
                inspect(body, |field, _| {
                    if matches!(field, 1..=3 | 6) && !header.insert(field) {
                        return Err(E::InvalidResponse);
                    }
                    Ok(())
                })
            }
            _ => Ok(()),
        }
    })
}

fn decode(bytes: &[u8], limit: usize) -> Result<p::ListThreadMessagesResponse, E> {
    if bytes.len() > RESPONSE_LIMIT {
        return Err(E::InvalidResponse);
    }
    let mut remaining = [limit, 200, 100, 1, 1, 1];
    inspect(bytes, |tag, body| {
        let n = remaining
            .get_mut((tag - 1) as usize)
            .ok_or(E::InvalidResponse)?;
        *n = n.checked_sub(1).ok_or(E::InvalidResponse)?;
        if tag == 1 {
            inspect_message(body)?;
        }
        Ok(())
    })?;
    p::ListThreadMessagesResponse::decode(bytes).map_err(|_| E::InvalidResponse)
}

fn project(
    owner: i64,
    target_key: String,
    request: p::ListThreadMessagesRequest,
    bytes: &[u8],
) -> Result<ThreadPage, E> {
    use p::MessageScheduledState::{NotScheduled, Sent, Unspecified};
    let response = decode(bytes, request.limit as usize)?;
    if response.count < response.messages.len() as i32
        || response.read_inbox_max_id.is_some_and(|id| id < 0)
        || response.read_outbox_max_id.is_some_and(|id| id < 0)
    {
        return Err(E::InvalidResponse);
    }
    let mut seen = HashSet::new();
    let mut replies = Vec::with_capacity(response.messages.len());
    let mut previous = None;
    for m in response.messages {
        let header = m.reply_to.ok_or(E::InvalidResponse)?;
        let seq = m.accept_seq.filter(|&s| s > 0).ok_or(E::InvalidResponse)?;
        // The direct parent can itself be a reply. Only the explicit root proves
        // membership; a quote, Daily or alternate source does not.
        if m.target != request.target
            || header.thread_root_id != request.message_id
            || header.daily_id.is_some()
            || header.reply_to_peer_id != 0
            || header.reply_to_message_id < 0
            || header.reply_to_message_id == m.message_id
            || m.message_id <= 0
            || m.message_id == request.message_id
            || Some(m.message_id) == request.offset_id
            || !seen.insert(m.message_id)
            || m.from_id <= 0
            || matches!(request.target.and_then(|t| t.kind), Some(p::target::Kind::UserId(peer)) if m.from_id != owner && m.from_id != peer)
            || previous.is_some_and(|last| seq >= last)
            || m.body_revision.is_some_and(|v| v <= 0)
            || m.ttl_period != 0
            || !matches!(
                p::MessageScheduledState::try_from(m.scheduled_state),
                Ok(Unspecified | NotScheduled | Sent)
            )
        {
            return Err(E::InvalidResponse);
        }
        previous = Some(seq);
        // Never flatten spoilers or substitute a media caption, quote or call payload.
        let plain = m.entities.is_empty() && m.media.is_none() && m.call_summary.is_none();
        replies.push(ThreadReply {
            message_id: m.message_id,
            from_id: m.from_id,
            accept_seq: seq,
            body_revision: m.body_revision,
            plain_text: (plain && !m.message.is_empty()).then_some(m.message),
        });
    }
    Ok(ThreadPage {
        owner,
        target_key,
        root_id: request.message_id,
        older_before_id: replies.last().map(|r| r.message_id),
        replies,
        total_count: response.count,
        read_inbox_max_id: response.read_inbox_max_id,
        read_outbox_max_id: response.read_outbox_max_id,
    })
}

#[cfg(test)]
mod tests;
