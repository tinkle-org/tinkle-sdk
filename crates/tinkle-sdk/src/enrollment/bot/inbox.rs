//! One protected host processes one FIFO. Reading work never sends a reply.
use super::{BotError, BotHost};
use crate::{
    client::incoming::wire::{Binding, Database, Failure, Recipient, Stream},
    DirectMessageStart, Storage,
};
use std::{
    path::Path,
    sync::{Arc, Weak},
};
use tinkle_sdk_schema::direct_messages;
use tinkle_sdk_storage::{
    incoming::{bot::Work, Consumer, Inbox, Phase},
    BotInboxDatabase, StorageError,
};
use tokio::task::JoinHandle;

#[cfg(test)]
mod tests;

/// Dedicated SQLite work journal for one protected bot installation.
///
/// The host must protect the database directory (including SQLite sidecars)
/// and retain the same file and exclusive host lease across worker restarts.
#[derive(Clone)]
pub struct BotInboxStorage(BotInboxDatabase);

impl BotInboxStorage {
    /// Create the journal at a new file path. Never replaces an existing file.
    /// A failure after publication leaves the initialized journal in place.
    /// This is blocking I/O.
    pub fn create(path: &Path) -> Result<Self, BotError> {
        tinkle_sdk_storage::create_bot_inbox(path)
            .map(Self)
            .map_err(|_| BotError::Storage)
    }

    /// Reopen the journal without creating or relabelling it. The host must
    /// verify that this is the retained file for this bot; the format marker
    /// cannot detect a copied or replaced bot file. This is blocking I/O.
    pub fn open_existing(path: &Path) -> Result<Self, BotError> {
        tinkle_sdk_storage::reopen_bot_inbox(path)
            .map(Self)
            .map_err(|_| BotError::Storage)
    }
}

/// An unresolved interval requires a conscious decision by the bot operator.
/// A message stays at the head until explicitly finished or its reply succeeds.
pub enum BotDelivery {
    Gap { gap_id: i64 },
    Message(BotMessage),
}

/// A single arrival, bound to this worker. `text()` is absent when the body
/// is withheld or the work already has an unconfirmed reply.
pub struct BotMessage {
    owner: Weak<Binding>,
    work: Work,
    text: Option<String>,
}

impl BotMessage {
    pub fn peer_id(&self) -> i64 {
        self.work.peer
    }
    pub fn message_id(&self) -> i64 {
        self.work.message_id
    }
    pub fn text(&self) -> Option<&str> {
        self.text.as_deref()
    }
    pub fn reply_pending(&self) -> bool {
        self.work.reply_pending
    }
}

/// Owns the admitted bot connection for the duration of the borrow. After a
/// transport failure, drop the inbox, restore the host and resume the same file.
/// Keep the protected database and enrollment under one exclusive host lease.
pub struct BotInbox<'a> {
    host: &'a mut BotHost,
    version: u64,
    binding: Arc<Binding>,
    stream: Option<Stream>,
    attached: bool,
    revoked: crate::CancelToken,
    _worker: Worker,
}

// Cancellation during construction must also fence a blocked claim.
struct Worker(crate::CancelToken);

impl Drop for Worker {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[derive(Default)]
pub(super) struct Claims {
    owner: Option<i64>,
    pending: Option<(i64, JoinHandle<Result<Inbox, StorageError>>)>,
}

impl Claims {
    /// Keep ownership if the waiter is dropped: the commit may already have won.
    pub(super) async fn finish(&mut self) -> Result<Option<Inbox>, BotError> {
        let Some((owner, pending)) = self.pending.as_mut() else {
            return Ok(None);
        };
        let owner = *owner;
        let result = pending.await;
        self.pending = None;
        let inbox = result
            .map_err(|_| BotError::Storage)?
            .map_err(|_| BotError::Storage)?;
        self.owner = Some(owner);
        Ok(Some(inbox))
    }
}

impl Drop for BotInbox<'_> {
    fn drop(&mut self) {
        // A recovery route cannot be replaced on an initialized connection.
        // Leave its join owner with the host for close or restore.
        if self.attached {
            self.stream.take();
            self.host.admitted = None;
            self.host.transport.retire_incoming();
        }
    }
}

fn error(failure: Failure) -> BotError {
    match failure {
        Failure::Denied => BotError::Denied,
        Failure::Invalid => BotError::InvalidReply,
        Failure::Retry => BotError::RecoveryNeeded,
        Failure::Storage => BotError::Storage,
        Failure::Unavailable => BotError::Unavailable,
        Failure::Gap => BotError::Conflict,
    }
}

impl BotHost {
    /// Claim this bot's dedicated, host-protected work database.
    /// `NewConsumer` is only for the first logical worker; restore with `Resume`.
    pub async fn direct_messages(
        &mut self,
        db: BotInboxStorage,
        start: DirectMessageStart,
    ) -> Result<BotInbox<'_>, BotError> {
        let _ = self.inbox_claims.finish().await;
        let owner = self.owner()?;
        let (version, status) = self.admitted.as_ref().ok_or(BotError::NotAdmitted)?;
        let (version, expires) = (*version, status.expires_at);
        self.current(version).await?;
        let conn = self.transport.incoming()?;
        let revoked = self
            .store
            .inbox_retirement(version)
            .ok_or(BotError::Unavailable)?;
        let worker = Worker(crate::CancelToken::new());
        let current = {
            let stopped = worker.0.clone();
            let revoked = revoked.clone();
            let channel = conn.clone();
            Arc::new(move || {
                !revoked.is_cancelled()
                    && !stopped.is_cancelled()
                    && !channel.is_closed()
                    && crate::enrollment::unexpired(expires)
            })
        };
        let deployment = self.trust.outbox_namespace();
        let scope = format!("{deployment}:bot:{owner}").into_bytes();
        let fresh =
            self.inbox_claims.owner != Some(owner) && start == DirectMessageStart::NewConsumer;
        let db = db.0;
        let storage = db.clone();
        let claim = tokio::task::spawn_blocking(move || {
            let storage = storage.storage();
            let cache = storage.cache_principal_incarnation(&format!("user:{owner}"))?;
            Inbox::claim(
                storage,
                owner,
                &deployment,
                Consumer::Bot(current),
                cache,
                fresh,
                || !conn.is_closed() && crate::enrollment::unexpired(expires),
            )
        });
        self.inbox_claims.pending = Some((owner, claim));
        let inbox = self.inbox_claims.finish().await?.ok_or(BotError::Storage)?;
        self.current(version).await?;
        let binding = Arc::new(Binding {
            db: Database::Bot(db),
            inbox,
            owner,
            scope,
            recipient: Recipient::Bot {
                store: self.store.clone(),
                version,
                expires,
            },
        });
        Ok(BotInbox {
            host: self,
            version,
            binding,
            stream: None,
            attached: false,
            revoked,
            _worker: worker,
        })
    }
}

impl BotInbox<'_> {
    async fn check(&self) -> Result<(), BotError> {
        self.host.current(self.version).await?;
        self.host.transport.incoming()?;
        if self.host.owner()? != self.binding.owner || !self.binding.inbox.active() {
            return Err(BotError::NotAdmitted);
        }
        Ok(())
    }

    async fn local<T: Send + 'static>(
        &self,
        op: impl FnOnce(&Inbox, &Storage) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, BotError> {
        self.check().await?;
        let binding = self.binding.clone();
        let result = tokio::task::spawn_blocking(move || op(&binding.inbox, binding.storage()))
            .await
            .map_err(|_| BotError::Storage)?
            .map_err(|e| match e {
                StorageError::IntentConflict | StorageError::CacheScopeChanged => {
                    BotError::Conflict
                }
                StorageError::InvalidInput(_) => BotError::Invalid,
                _ => BotError::Storage,
            })?;
        self.check().await?;
        Ok(result)
    }

    async fn readable(&mut self, work: &Work) -> Result<Option<String>, BotError> {
        let mut bodies = match self
            .host
            .get_messages(work.peer, vec![work.message_id])
            .await
        {
            Ok(bodies) => bodies,
            Err(BotError::Rejected(
                crate::ErrorCode::PermissionDenied | crate::ErrorCode::NotFound,
            )) => return Ok(None),
            Err(error) => return Err(error),
        };
        let Some(body) = bodies.pop() else {
            return Ok(None);
        };
        if !direct_messages::incoming(&body, self.binding.owner)
            || body.accept_seq != Some(work.accept_seq)
            || work
                .body_revision
                .is_some_and(|v| body.body_revision.is_none_or(|r| r < v))
        {
            return Err(BotError::InvalidReply);
        }
        Ok(Some(body.message))
    }

    /// Return a persisted gap first, then unfinished work before waiting for
    /// another arrival. Redelivery is intentional: effects outside the journal
    /// require application deduplication.
    /// After cancellation during stream processing, restore the host and resume.
    pub async fn next(&mut self) -> Result<BotDelivery, BotError> {
        let revoked = self.revoked.clone();
        tokio::select! { biased;
            _ = revoked.cancelled() => Err(BotError::NotAdmitted),
            result = self.receive() => result,
        }
    }

    async fn receive(&mut self) -> Result<BotDelivery, BotError> {
        loop {
            self.check().await?;
            if let Phase::Gap(gap_id) = self.binding.record().await.map_err(error)?.phase {
                return Ok(BotDelivery::Gap { gap_id });
            }
            if let Some(work) = self.local(Inbox::next_work).await? {
                // Resolving uncertainty must not require disclosure of the
                // incoming body. Only a new explicit send checks readability.
                let text = if work.reply_pending {
                    None
                } else {
                    self.readable(&work).await?
                };
                self.verify_head(&work).await?;
                return Ok(BotDelivery::Message(BotMessage {
                    owner: Arc::downgrade(&self.binding),
                    work,
                    text,
                }));
            }
            // Take ownership before polling. Cancellation can occur after an
            // offer was selected; waiting on that handle again would strand it.
            let result = match self.stream.take() {
                Some(mut stream) => stream.receive().await.map(|()| stream),
                None if self.attached => return Err(BotError::RecoveryNeeded),
                None => {
                    self.attached = true;
                    Stream::open(self.host.transport.incoming()?, self.binding.clone()).await
                }
            };
            match result {
                Ok(stream) => self.stream = Some(stream),
                Err(Failure::Gap) => {
                    let gap_id = self.binding.gap().await.map_err(error)?;
                    return Ok(BotDelivery::Gap { gap_id });
                }
                Err(failure) => return Err(error(failure)),
            }
        }
    }

    /// Reserve a reset using this exact outstanding decision. Reopen with a
    /// fresh Returning connection before requesting the replacement baseline.
    pub async fn accept_gap(&mut self, gap_id: i64) -> Result<(), BotError> {
        let conn = self.host.transport.incoming()?;
        self.local(move |inbox, db| inbox.accept_gap(db, gap_id, || !conn.is_closed()))
            .await
    }

    fn own(&self, m: &BotMessage) -> Result<Work, BotError> {
        if !m.owner.ptr_eq(&Arc::downgrade(&self.binding)) {
            return Err(BotError::Conflict);
        }
        Ok(m.work.clone())
    }

    async fn verify_head(&self, work: &Work) -> Result<(), BotError> {
        if self.local(Inbox::next_work).await?.as_ref() != Some(work) {
            return Err(BotError::Conflict);
        }
        Ok(())
    }

    /// Settle without sending. An uncertain reply cannot be discarded this way.
    pub async fn finish(&mut self, message: &BotMessage) -> Result<(), BotError> {
        let work = self.own(message)?;
        self.local(move |inbox, db| inbox.finish_work(db, &work))
            .await
    }

    /// Permanently stop retrying an uncertain reply. The journal retains the
    /// original key and an unconfirmed disposition, not a delivery receipt.
    pub async fn dismiss_unconfirmed_reply(
        &mut self,
        message: &BotMessage,
    ) -> Result<(), BotError> {
        let work = self.own(message)?;
        if !work.reply_pending {
            return Err(BotError::Conflict);
        }
        self.local(move |inbox, db| inbox.dismiss_unconfirmed_reply(db, &work))
            .await
    }

    /// Save the exact text, peer and original nonzero send key before dispatch.
    /// A successful response may withhold the accepted message ID.
    pub async fn reply(
        &mut self,
        message: &BotMessage,
        text: String,
    ) -> Result<Option<i64>, BotError> {
        let work = self.own(message)?;
        if work.reply_pending || message.text.is_none() {
            return Err(BotError::Conflict);
        }
        if text.trim().is_empty() || crate::services::entities(&text, &[]).is_err() {
            return Err(BotError::Invalid);
        }
        self.verify_head(&work).await?;
        if self.readable(&work).await? != message.text {
            return Err(BotError::Conflict);
        }
        let key = rand::random::<i64>();
        if key == 0 {
            return Err(BotError::Unavailable);
        }
        let pending = work.clone();
        self.local(move |inbox, db| inbox.prepare_reply(db, &pending, &text, key))
            .await?;
        self.dispatch(work).await
    }

    /// An explicit retry cannot substitute new input or infer consent from the arrival.
    pub async fn retry_reply(&mut self, message: &BotMessage) -> Result<Option<i64>, BotError> {
        let work = self.own(message)?;
        if !work.reply_pending {
            return Err(BotError::Conflict);
        }
        self.verify_head(&work).await?;
        if self.readable(&work).await?.is_none() {
            return Err(BotError::Conflict);
        }
        self.dispatch(work).await
    }

    async fn dispatch(&mut self, work: Work) -> Result<Option<i64>, BotError> {
        let pending = work.clone();
        let reply = self
            .local(move |inbox, db| inbox.pending_reply(db, &pending))
            .await?;
        let key = reply.key;
        let response = tokio::select! { biased;
            _ = self.revoked.cancelled() => return Err(BotError::NotAdmitted),
            result = self.host.send_text(work.peer, reply.text, key) => result?,
        };
        self.local(move |inbox, db| inbox.confirm_reply(db, &work, key))
            .await?;
        Ok(response)
    }
}
