//! Delivered-message commands. Only authoritative disclosures change local bodies;
//! neither a count nor successful dispatch identifies a changed message.
use super::{
    closed, read_db,
    snapshots::{canonical, visible_for},
    Arc, CancelToken, Chat, LiveGeneration, MessageThread, TinkleError,
};
use prost::Message;
use std::{collections::HashSet, sync::atomic::Ordering};
use syntra_core::SyntraError;
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tinkle_sdk_storage::{updates::ChannelReads, DialogCacheFence};
use tokio::sync::{oneshot, Semaphore};

mod channel;
mod content;
pub(crate) use channel::is_channel;
pub use channel::ChannelHistoryScope;
pub use content::{MessageContentEdit, MessageEntity, MessageEntityKind};

/// None keeps the field. Some("") replaces the caption with an empty caption.
#[derive(Clone, Default)]
pub struct MessageEdit {
    pub text: Option<String>,
    pub suppress_link_preview: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalMode {
    ForMe,
    /// Incoming messages are still removed only for the caller.
    RevokeOwn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessagePinScope {
    Personal,
    Shared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessagePins {
    pub body_revision: Option<i64>,
    pub shared: bool,
    /// None means unreported, not unpinned.
    pub personal: Option<bool>,
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid message command or receipt".into())
}

fn cancelled() -> TinkleError {
    TinkleError::Syntra(SyntraError::Cancelled("message command cancelled".into()))
}

fn sanitized(mut error: TinkleError) -> TinkleError {
    if let TinkleError::Syntra(SyntraError::Rpc { message, .. }) = &mut error {
        *message = "message command rejected".into();
    }
    error
}

// Only a request for authoritative reads may survive its socket. Keep the chat's
// original application fence and SQLite proof, never a replacement admission.
pub(super) struct MessageRepair {
    client: crate::Client,
    admission: (u64, u64, u64),
    principal: String,
    deployment: String,
    target: String,
    proof: DialogCacheFence,
    channel_reads: Option<ChannelReads>,
}

impl MessageRepair {
    fn current(&self) -> bool {
        let (authority, epoch, revision) = self.admission;
        self.client
            .authorization
            .generation()
            .is_ok_and(|a| a.generation == authority)
            && self
                .client
                .transfer_application_fence()
                .is_ok_and(|f| f == (epoch, revision))
    }

    pub(super) async fn rearm(self) -> Result<(), TinkleError> {
        self.rearm_with_engagement(None).await
    }

    pub(super) async fn rearm_with_engagement(
        self,
        engagement: Option<(i64, tinkle_sdk_storage::updates::EngagementRead)>,
    ) -> Result<(), TinkleError> {
        let client = self.client.background_clone();
        let db = client.sqlite_storage().ok_or_else(closed)?;
        let guard = client.checkpoint_save.clone().lock_owned().await;
        if !self.current()
            || client.principal().await != self.principal
            || client.recipient_deployment().await? != self.deployment
        {
            return Err(closed());
        }
        read_db(move || {
            let _guard = guard;
            if let Some((id, read)) = engagement {
                self.proof.reserve_engagement_read(
                    &db,
                    &self.deployment,
                    &self.target,
                    id,
                    read,
                    || self.current(),
                )?;
            }
            if let Some(reads) = &self.channel_reads {
                return self.proof.reserve_channel_work(
                    &db,
                    &self.deployment,
                    &self.target,
                    reads,
                    false,
                    || self.current(),
                );
            }
            self.proof.persist_delivery(
                &db,
                &self.deployment,
                &[],
                std::slice::from_ref(&self.target),
                &[],
                || self.current(),
            )
        })
        .await?;
        // A reconnect may have already checked its queue. Wake its reader only;
        // no reply data or command is passed to the new connection.
        if let Ok(mgr) = client.live_mgr().await {
            if client.transfer_application_fence().is_ok() {
                mgr.cloud_hints.fetch_add(1, Ordering::SeqCst);
            }
        }
        Ok(())
    }
}

impl Chat {
    pub(super) fn message_repair(
        &self,
        deployment: String,
        proof: DialogCacheFence,
    ) -> MessageRepair {
        MessageRepair {
            client: self.client.background_clone(),
            admission: self.scope.admission(),
            principal: self.scope.principal.clone(),
            deployment,
            target: self.key.clone(),
            proof,
            channel_reads: None,
        }
    }

    async fn accepted_body(
        &self,
        id: i64,
    ) -> Result<(DialogCacheFence, Option<p::Message>), TinkleError> {
        if id <= 0 {
            return Err(invalid());
        }
        self.scope.check(&self.client)?;
        let key = self.key.clone();
        let target = canonical(&key)?;
        let body = self
            .client
            .chat_snapshot(self.scope.owner, rpc::GET_MESSAGES, move |cache, _| {
                let proof = cache.db.capture_dialog_scope(cache.principal)?;
                let Some(row) =
                    cache
                        .db
                        .local_message_candidate(cache.principal, &key, id, cache.remaining)?
                else {
                    return Ok((proof, None));
                };
                let body = cache.visible_message(
                    target,
                    id,
                    row.sender_id,
                    Some(row.accept_seq),
                    &row.proto,
                )?;
                Ok((proof, body))
            })
            .await?;
        self.scope.check(&self.client)?;
        Ok(body)
    }

    /// Read both pin scopes from the same committed body, without retrieval.
    pub async fn local_message_pins(&self, id: i64) -> Result<Option<MessagePins>, TinkleError> {
        Ok(self.accepted_body(id).await?.1.map(|m| MessagePins {
            shared: m.pinned,
            personal: m.personal_pin,
            body_revision: m.body_revision,
        }))
    }

    /// Edit delivered text or a caption. Returns the server's body revision, not
    /// a cache cursor. There is no conditional write or scheduled edit here.
    pub async fn edit_message(
        &self,
        message_id: i64,
        patch: MessageEdit,
        cancel: Option<CancelToken>,
    ) -> Result<i64, TinkleError> {
        self.edit_message_content(
            message_id,
            MessageContentEdit {
                text: patch.text,
                suppress_link_preview: patch.suppress_link_preview,
                ..Default::default()
            },
            cancel,
        )
        .await
    }

    /// Replace delivered text and its entities, the prepared attachment, or both.
    /// An omitted attachment never triggers a file read, upload or removal.
    pub async fn edit_message_content(
        &self,
        message_id: i64,
        patch: MessageContentEdit,
        cancel: Option<CancelToken>,
    ) -> Result<i64, TinkleError> {
        let token = cancel.unwrap_or_default();
        if token.is_cancelled() {
            return Err(cancelled());
        }
        let key = patch.replacement_attachment_key.clone();
        let mut request = patch.request(canonical(&self.key)?, message_id)?;
        if request.encoded_len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
            return Err(invalid());
        }
        let generation = self.client.session_generation()?;
        let (proof, before) = tokio::select! { biased;
            _ = token.cancelled() => return Err(cancelled()),
            body = self.accepted_body(message_id) => body?,
        };
        let before = before.ok_or_else(invalid)?;
        if let Some(key) = key {
            let caller = self.client.for_session_generation(generation.clone());
            self.scope.check(&caller)?;
            if !caller.session_state.active_on(&generation) {
                return Err(closed());
            }
            let sending = caller.sending();
            request.media = Some(tokio::select! { biased;
                _ = token.cancelled() => return Err(cancelled()),
                _ = generation.closed.cancelled() => return Err(closed()),
                result = sending.retained_edit_media(self.scope.owner, proof.incarnation(), key) => result.map_err(sanitized)?,
            });
        }
        self.mutate(
            rpc::EDIT_MESSAGE,
            &request,
            Some(token),
            Some(Selection {
                proof,
                generation,
                channel_reads: None,
            }),
            |r: &mut p::EditMessageResponse| &mut r.updates,
            |r| {
                let body = r.message.take().ok_or_else(invalid)?;
                let revision = body.body_revision.filter(|&v| v > 0).ok_or_else(invalid)?;
                content::validate(&body.message, &body.entities)?;
                if body.target != request.target
                    || body.message_id != message_id
                    || body.accept_seq != before.accept_seq
                    || body.from_id != before.from_id
                    || !visible_for(&self.scope.principal, &body)
                    || request.message.as_ref().is_some_and(|text| {
                        text != &body.message
                            || request.entities.len() != body.entities.len()
                            || !request.entities.iter().all(|e| body.entities.contains(e))
                    })
                    // An absent response flag is unreported, not confirmation of either value.
                    || request
                        .suppress_link_preview
                        .is_some_and(|requested| body.suppress_link_preview != Some(requested))
                    || request
                        .media
                        .as_ref()
                        .is_some_and(|media| !content::matches_media(media, &body))
                    || before
                        .body_revision
                        .is_some_and(|old| revision < old || revision == old && before != body)
                {
                    return Err(invalid());
                }
                crate::cache_projector::project_message_to_ops(&self.key, &body)
                    .map_err(|_| invalid())?;
                r.updates.push(p::Update {
                    change: Some(p::update::Change::MessageEdited(p::MessageEdited {
                        message: Some(body),
                    })),
                });
                Ok(revision)
            },
        )
        .await
    }

    /// Returns only the number newly removed for this caller. Authorization and
    /// personal vs shared removal are decided separately by the server per item.
    pub async fn delete_messages(
        &self,
        message_ids: Vec<i64>,
        mode: RemovalMode,
        cancel: Option<CancelToken>,
    ) -> Result<i32, TinkleError> {
        let mut seen = HashSet::new();
        if !(1..=tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST).contains(&message_ids.len())
            || message_ids.iter().any(|&id| id <= 0 || !seen.insert(id))
        {
            return Err(invalid());
        }
        let request = p::DeleteMessagesRequest {
            target: Some(canonical(&self.key)?),
            message_ids,
            revoke: Some(mode == RemovalMode::RevokeOwn),
        };
        self.mutate(
            rpc::DELETE_MESSAGES,
            &request,
            cancel,
            None,
            |r: &mut p::DeleteMessagesResponse| &mut r.updates,
            |r| {
                if !(0..=seen.len() as i32).contains(&r.deleted_count) {
                    return Err(invalid());
                }
                Ok(r.deleted_count)
            },
        )
        .await
    }

    /// Change just one pin scope. Personal changes never notify participants.
    pub async fn set_message_pin(
        &self,
        message_id: i64,
        scope: MessagePinScope,
        pinned: bool,
        silent: Option<bool>,
        cancel: Option<CancelToken>,
    ) -> Result<(), TinkleError> {
        if message_id <= 0 {
            return Err(invalid());
        }
        let pin_scope = match scope {
            MessagePinScope::Shared => p::PinScope::Shared,
            MessagePinScope::Personal => p::PinScope::Personal,
        };
        let request = p::SetMessagePinRequest {
            target: Some(canonical(&self.key)?),
            message_id,
            silent: if scope == MessagePinScope::Shared {
                silent
            } else {
                None
            },
            unpin: Some(!pinned),
            pin_scope: Some(pin_scope as i32),
        };
        self.mutate(
            rpc::SET_MESSAGE_PIN,
            &request,
            cancel,
            None,
            |r: &mut p::SetMessagePinResponse| &mut r.updates,
            |r| r.success.then_some(()).ok_or_else(invalid),
        )
        .await
    }

    pub async fn clear_shared_pins(&self, cancel: Option<CancelToken>) -> Result<i32, TinkleError> {
        self.clear_pins(None, cancel).await
    }

    async fn clear_pins(
        &self,
        thread_root_id: Option<i64>,
        cancel: Option<CancelToken>,
    ) -> Result<i32, TinkleError> {
        let request = p::UnpinAllMessagesRequest {
            target: Some(canonical(&self.key)?),
            thread_root_id,
        };
        self.mutate(
            rpc::UNPIN_ALL_MESSAGES,
            &request,
            cancel,
            None,
            |r: &mut p::UnpinAllMessagesResponse| &mut r.updates,
            |r| {
                if r.unpinned_count < 0 {
                    return Err(invalid());
                }
                Ok(r.unpinned_count)
            },
        )
        .await
    }

    // Only the request future can dispatch. A bounded finalizer retains read
    // demand even when a foreign caller drops that future mid-flight.
    async fn mutate<T, R: Message + Default>(
        &self,
        method: &'static str,
        request: &impl Message,
        cancel: Option<CancelToken>,
        selected: Option<Selection>,
        entries: fn(&mut R) -> &mut Vec<p::Update>,
        receipt: impl FnOnce(&mut R) -> Result<T, TinkleError>,
    ) -> Result<T, TinkleError> {
        static SLOTS: Semaphore = Semaphore::const_new(8);
        let token = cancel.unwrap_or_default();
        if token.is_cancelled() {
            return Err(cancelled());
        }
        self.scope.check(&self.client)?;
        if request.encoded_len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
            return Err(invalid());
        }
        let (selected, generation, channel_reads) = match selected {
            Some(s) => (Some(s.proof), s.generation, s.channel_reads),
            None => (None, self.client.session_generation()?, None),
        };
        let permit = tokio::select! { biased;
            _ = token.cancelled() => return Err(cancelled()),
            _ = generation.closed.cancelled() => return Err(closed()),
            permit = SLOTS.acquire() => permit.map_err(|_| closed())?,
        };
        let caller = self.client.for_session_generation(generation.clone());
        let check = || {
            self.scope.check(&caller)?;
            if generation.source_revision != caller.transfer_application_fence()?.1
                || !caller.session_state.active_on(&generation)
            {
                return Err(closed());
            }
            Ok(())
        };
        check()?;
        let producer = caller.account_producer()?;
        let mgr = caller.live_mgr().await?;
        let (owner, proof) = caller.message_update_scope().await?.ok_or_else(closed)?;
        if owner != self.scope.owner || selected.is_some_and(|original| original != proof) {
            return Err(closed());
        }
        let deployment = caller.recipient_deployment().await?;
        let mut repair = self.message_repair(deployment.clone(), proof.clone());
        let channel = channel_reads.is_some();
        let dispatch = if channel {
            Some(tokio::select! { biased;
                _ = token.cancelled() => return Err(cancelled()),
                _ = generation.closed.cancelled() => return Err(closed()),
                guard = generation.channel_dispatch.clone().read_owned() => guard,
            })
        } else {
            None
        };
        repair.channel_reads.clone_from(&channel_reads);
        let db = caller.sqlite_storage().ok_or_else(closed)?;
        let store = db.clone();
        let key = self.key.clone();
        let fence = proof.clone();
        let origin = caller.background_clone();
        let socket = generation.clone();
        // Persist before dispatch for process loss. Reassert on every exit, as a
        // racing scan may have claimed this demand before the server committed.
        read_db(move || {
            let current = || {
                origin.transfer_application_fence().is_ok()
                    && origin.session_state.active_on(&socket)
            };
            if let Some(reads) = channel_reads {
                fence.reserve_channel_work(&store, &deployment, &key, &reads, true, current)
            } else {
                fence.commit_message_updates(&store, &deployment, &[], &[key], current)
            }
        })
        .await?;
        let incarnation = proof.incarnation();
        let (send, receive) = oneshot::channel::<Vec<p::Update>>();
        let worker = caller.background_clone();
        let socket = generation.clone();
        let finish = tokio::spawn(async move {
            let _keep = (permit, producer, dispatch);
            let updates = tokio::select! { biased;
                result = receive => result.unwrap_or_default(),
                _ = socket.closed.cancelled() => Vec::new(),
            };
            if !updates.is_empty() {
                worker
                    .apply_message_updates(Some((owner, proof)), &updates, &mgr)
                    .await;
            }
            repair.rearm().await?;
            if channel {
                socket.dialogs.hint(&[]);
            }
            crate::service_catalog::route_message_hints(&worker, &socket, &updates).await
        });
        check()?;
        let mut updates = Vec::new();
        let result = tokio::select! { biased;
            _ = token.cancelled() => return Err(cancelled()),
            _ = generation.closed.cancelled() => return Err(closed()),
            r = crate::services::call_with_withdrawals(&caller, method, request, 30_000, &mut updates) => r,
        };
        let value = match result {
            Ok(mut reply) => {
                let value = check().and_then(|_| receipt(&mut reply));
                updates = std::mem::take(entries(&mut reply));
                value
            }
            Err(error) if updates.is_empty() => return Err(sanitized(error)),
            Err(error) => Err(sanitized(error)),
        };
        // Only withdrawals are independent of receipt validity. Apply the transient
        // ones before any SQLite wait and never to a newly admitted socket.
        if check().is_ok() {
            generation.activity.withdraw(&updates);
        }
        if value.is_err() {
            use p::update::Change;
            updates.retain(|u| {
                matches!(
                    u.change,
                    Some(Change::MessagesRemoved(_) | Change::ConversationAccessChanged(_))
                )
            });
        }
        send.send(updates).map_err(|_| closed())?;
        tokio::select! { biased;
            _ = token.cancelled() => return Err(cancelled()),
            _ = generation.closed.cancelled() => return Err(closed()),
            result = finish => result.map_err(|_| closed())??,
        }
        let principal = self.scope.principal.clone();
        if read_db(move || db.cache_principal_incarnation(&principal)).await? != incarnation {
            return Err(closed());
        }
        check()?;
        value
    }
}

struct Selection {
    proof: DialogCacheFence,
    generation: Arc<LiveGeneration>,
    channel_reads: Option<ChannelReads>,
}

impl MessageThread {
    pub async fn clear_shared_pins(&self, cancel: Option<CancelToken>) -> Result<i32, TinkleError> {
        self.chat.clear_pins(Some(self.root_id), cancel).await
    }
}
