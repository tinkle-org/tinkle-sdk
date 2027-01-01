//! An observation is local. Only a user command may inspect a remote upload or abort it.
use super::{disk, transfer_error, upload_snapshot, verify_file_proof, TransferScope};
use crate::{
    cache_read::{closed, read_db},
    chats::ChatScope,
    CancelToken, Client, Storage, TinkleError, TrustSource,
};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tinkle_sdk_schema::{
    methods::filesservice as rpc,
    proto::{AbortUploadRequest, AbortUploadResponse, UploadStatus},
};
use tinkle_sdk_storage::media_transfers::Progress;

#[cfg(test)]
mod tests;

pub(crate) fn namespace(source: &TrustSource, principal: &str) -> String {
    let mut hash = Sha256::new();
    let trust = match source {
        TrustSource::Returning { trust, enrollment } => {
            let (handle, epoch) = enrollment.binding();
            hash.update(handle);
            hash.update(epoch.to_be_bytes());
            trust
        }
        TrustSource::Bootstrap(t) | TrustSource::SignedOut(t) => t,
    };
    hash.update(trust.outbox_namespace());
    hash.update(principal);
    format!("{:x}", hash.finalize())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferPhase {
    Starting,
    Uploading,
    Downloading,
    Completing,
    AbortUnconfirmed,
    Aborted,
    Expired,
    Complete,
}

/// A transfer ID is an opaque local selector. It is neither the upload ID nor an idempotency key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileTransfer {
    pub id: String,
    pub revision: i64,
    pub upload: bool,
    pub phase: TransferPhase,
    pub confirmed_bytes: i64,
    pub total_bytes: i64,
    pub representation_revision: Option<u64>,
    pub available: bool,
    pub can_abort: bool,
}

impl TryFrom<Progress> for FileTransfer {
    type Error = TinkleError;
    fn try_from(p: Progress) -> Result<Self, Self::Error> {
        use TransferPhase::*;
        let phase = match (p.upload, p.state.as_str(), p.abort_pending) {
            (true, "begin", false) => Starting,
            (true, "active", false) => Uploading,
            (true, "completing", false) => Completing,
            (true, "active" | "completing", true) => AbortUnconfirmed,
            (true, "aborted", false) => Aborted,
            (true, "expired", false) => Expired,
            (false, "active", false) => Downloading,
            (_, "complete", false) if p.confirmed == p.total => Complete,
            _ => return Err(transfer_error("invalid transfer observation")),
        };
        Ok(Self {
            id: p.token,
            revision: p.revision,
            upload: p.upload,
            phase,
            confirmed_bytes: p.confirmed,
            total_bytes: p.total,
            representation_revision: p.representation,
            available: p.available,
            can_abort: p.can_abort,
        })
    }
}

/// Up to 100 transfers, with unfinished work first. Replace the previous window on refresh.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalTransfers {
    pub revision: i64,
    pub transfers: Vec<FileTransfer>,
}

struct LocalScope {
    client: Client,
    scope: ChatScope,
    db: Arc<Storage>,
    principal: String,
    deployment: String,
    incarnation: u64,
}

impl LocalScope {
    async fn capture(client: &Client, owner: i64) -> Result<Self, TinkleError> {
        let scope = ChatScope::capture(client, owner, rpc::GET_FILE_INFO)?;
        scope.check(client)?;
        let principal = format!("user:{owner}");
        let deployment = namespace(
            &*client.trust_source.try_read().map_err(|_| closed())?,
            &principal,
        );
        let db = client.sqlite_storage().ok_or_else(closed)?;
        let store = db.clone();
        let p = principal.clone();
        let incarnation = read_db(move || store.cache_principal_incarnation(&p)).await?;
        scope.check(client)?;
        Ok(Self {
            client: client.background_clone(),
            scope,
            db,
            principal,
            deployment,
            incarnation,
        })
    }

    async fn revision(&self) -> Result<i64, TinkleError> {
        self.scope.check(&self.client)?;
        let (db, p, d, i) = (
            self.db.clone(),
            self.principal.clone(),
            self.deployment.clone(),
            self.incarnation,
        );
        let result = read_db(move || db.transfer_revision(&p, &d, i)).await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    async fn window(&self, id: Option<String>) -> Result<LocalTransfers, TinkleError> {
        let (db, p, d, i) = (
            self.db.clone(),
            self.principal.clone(),
            self.deployment.clone(),
            self.incarnation,
        );
        let (revision, rows) =
            read_db(move || db.transfer_progress(&p, &d, i, id.as_deref())).await?;
        let transfers = rows
            .into_iter()
            .map(FileTransfer::try_from)
            .collect::<Result<_, _>>()?;
        if self.revision().await? != revision {
            return Err(closed());
        }
        Ok(LocalTransfers {
            revision,
            transfers,
        })
    }
}

/// A single consumer of committed transfer revisions. Stopping a consumer does not abort work.
pub struct TransferSubscription {
    scope: LocalScope,
    stop: CancelToken,
    last: tokio::sync::Mutex<Option<i64>>,
}

impl TransferSubscription {
    pub fn stop(&self) {
        self.stop.cancel();
    }
    pub async fn next(&self) -> Result<Option<i64>, TinkleError> {
        let mut last = self
            .last
            .try_lock()
            .map_err(|_| transfer_error("transfer observation pending"))?;
        let mut wake = self.scope.db.chat_wakes();
        let mut closed = self.scope.client.read_scope_closed.subscribe();
        let gone = self.scope.client.owner_gone();
        loop {
            wake.borrow_and_update();
            let revision = tokio::select! { biased;
                _ = self.stop.cancelled() => return Ok(None),
                _ = closed.changed() => return Ok(None),
                _ = gone.cancelled() => return Ok(None),
                result = self.scope.revision() => match result {
                    Err(TinkleError::SignedOut | TinkleError::Sync(_)) => return Ok(None),
                    other => other?,
                }
            };
            if *last != Some(revision) {
                *last = Some(revision);
                return Ok(*last);
            }
            tokio::select! {
                _ = self.stop.cancelled() => return Ok(None),
                _ = closed.changed() => return Ok(None),
                _ = gone.cancelled() => return Ok(None),
                _ = wake.changed() => {},
                _ = tokio::time::sleep(Duration::from_millis(250)) => {},
            }
        }
    }
}

// Reserve cleanup capacity before changing SQLite. The disk worker can finish
// selection after its waiter disappears, so it must construct the guard itself.
static ABORT_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);

struct AbortReservation {
    db: Arc<Storage>,
    scope: Arc<TransferScope>,
    token: String,
    revision: i64,
    handed_off: Arc<AtomicBool>,
    runtime: tokio::runtime::Handle,
    slot: Option<tokio::sync::SemaphorePermit<'static>>,
}

impl AbortReservation {
    async fn select(
        db: Arc<Storage>,
        proof: Arc<TransferScope>,
        token: String,
        abort: Option<i64>,
    ) -> Result<(tinkle_sdk_storage::media_transfers::Upload, Option<Self>), TinkleError> {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| transfer_error("transfer runtime unavailable"))?;
        let slot = abort
            .map(|revision| {
                ABORT_SLOTS
                    .try_acquire()
                    .map(|permit| (revision, permit))
                    .map_err(|_| transfer_error("abort admission full"))
            })
            .transpose()?;
        disk(move || {
            proof.commit(|| {
                let upload = db
                    .select_upload(
                        &proof.principal,
                        &proof.namespace,
                        proof.incarnation,
                        &token,
                        abort,
                    )
                    .map_err(|_| transfer_error("upload selection changed"))?;
                let reservation = slot.map(|(revision, permit)| Self {
                    db,
                    scope: proof.clone(),
                    token,
                    revision,
                    handed_off: Arc::default(),
                    runtime,
                    slot: Some(permit),
                });
                Ok((upload, reservation))
            })
        })
        .await
    }

    fn release(&mut self) -> Option<tokio::task::JoinHandle<Result<(), TinkleError>>> {
        let slot = self.slot.take()?;
        let db = self.db.clone();
        let scope = self.scope.clone();
        let token = self.token.clone();
        let revision = self.revision;
        Some(self.runtime.spawn_blocking(move || {
            let _slot = slot;
            db.release_upload_abort(
                &scope.principal,
                &scope.namespace,
                scope.incarnation,
                &token,
                revision,
            )
            .map_err(|_| transfer_error("abort reservation changed"))
        }))
    }

    async fn dispatch(
        mut self,
        caller: &Client,
        owner: i64,
        upload_id: String,
    ) -> Result<bool, TinkleError> {
        let result = async {
            let mut attempt = caller.message_read_scope(rpc::ABORT_UPLOAD).await?;
            attempt.track_handoff(self.handed_off.clone());
            attempt.caller.check_owner_read(Some(owner))?;
            let payload = AbortUploadRequest { upload_id }.encode_to_vec();
            let bytes = attempt
                .channel_attempt(payload, 30_000, &CancelToken::new())
                .await?;
            crate::service_catalog::mutation_response::validate(rpc::ABORT_UPLOAD, &bytes)?;
            AbortUploadResponse::decode(&*bytes)
                .map(|receipt| receipt.aborted)
                .map_err(|_| transfer_error("invalid abort response"))
        }
        .await;
        if let Err(error) = &result {
            use syntra_core::{ErrorCode as C, SyntraError};
            let refused = matches!(error, TinkleError::Syntra(SyntraError::Rpc { code, .. })
                if !error.is_unknown_outcome() && !matches!(code, C::Unspecified | C::DataLoss));
            if !self.handed_off.load(Ordering::SeqCst) || refused {
                if let Some(cleanup) = self.release() {
                    cleanup
                        .await
                        .map_err(|_| transfer_error("abort cleanup failed"))??;
                }
            } else if error.is_unknown_outcome() {
                return Ok(false);
            }
        }
        result
    }
}

impl Drop for AbortReservation {
    fn drop(&mut self) {
        if !self.handed_off.load(Ordering::SeqCst) {
            drop(self.release());
        }
    }
}

impl Client {
    /// Remove unpinned, inactive copies in access order. This does not cancel transfers.
    pub async fn trim_media_cache(&self, owner: i64, max_bytes: u64) -> Result<u64, TinkleError> {
        let local = LocalScope::capture(self, owner).await?;
        let db = local.db.clone();
        let principal = local.principal.clone();
        let deployment = local.deployment.clone();
        let incarnation = local.incarnation;
        let size = read_db(move || {
            let root = db
                .preparation_directory(&principal)?
                .join("downloads")
                .join(&deployment);
            db.trim_downloads(&principal, &deployment, incarnation, &root, max_bytes)
        })
        .await?;
        local.scope.check(self)?;
        Ok(size)
    }

    pub async fn local_transfers(&self, owner: i64) -> Result<LocalTransfers, TinkleError> {
        LocalScope::capture(self, owner).await?.window(None).await
    }
    pub async fn subscribe_transfers(
        &self,
        owner: i64,
    ) -> Result<TransferSubscription, TinkleError> {
        Ok(TransferSubscription {
            scope: LocalScope::capture(self, owner).await?,
            stop: CancelToken::new(),
            last: Default::default(),
        })
    }

    /// Query the original session only. This cannot start, resume, abort or complete an upload.
    pub async fn check_file_upload(
        &self,
        owner: i64,
        id: String,
    ) -> Result<FileTransfer, TinkleError> {
        self.upload_action(owner, id, None).await
    }

    /// Reserve the displayed operation before issuing one abort. Check again after interruption.
    pub async fn abort_file_upload(
        &self,
        owner: i64,
        id: String,
        revision: i64,
    ) -> Result<FileTransfer, TinkleError> {
        self.upload_action(owner, id, Some(revision)).await
    }

    async fn upload_action(
        &self,
        owner: i64,
        id: String,
        abort: Option<i64>,
    ) -> Result<FileTransfer, TinkleError> {
        if id.len() != 32
            || !id.bytes().all(|b| b.is_ascii_hexdigit())
            || abort.is_some_and(|v| v <= 0)
        {
            return Err(transfer_error("invalid transfer selector"));
        }
        let local = LocalScope::capture(self, owner).await?;
        let scope = TransferScope::capture(self).await?;
        let caller = scope.caller();
        caller.check_owner_read(Some(owner))?;
        if local.incarnation != scope.incarnation || local.deployment != scope.namespace {
            return Err(closed());
        }
        let (upload, reservation) =
            AbortReservation::select(local.db.clone(), scope.clone(), id.clone(), abort).await?;
        local.scope.check(self)?;
        caller.check_owner_read(Some(owner))?;
        let mut intent = upload.checkpoint;
        let mut job = intent.job.clone();
        let aborted = if let Some(reservation) = reservation {
            reservation
                .dispatch(&caller, owner, job.upload_id.clone())
                .await?
        } else {
            false
        };
        let mut confirmed = 0;
        if aborted {
            job.state = "aborted".into();
        } else {
            caller.check_owner_read(Some(owner))?;
            let status =
                upload_snapshot(&caller, &job.upload_id, upload.total, upload.part_size).await?;
            if let Some(file) = status.completed {
                verify_file_proof(&file, upload.total, &upload.digest)?;
                job.file_id = file.file_id;
                job.state = "complete".into();
                confirmed = upload.total;
            } else if let Some(outcome) = status.terminal {
                job.state = if outcome == UploadStatus::Expired {
                    "expired"
                } else {
                    "aborted"
                }
                .into();
            } else {
                (job.resume_offset, confirmed) = status.progress(upload.part_size, upload.total);
                let snapshot = local
                    .window(Some(id.clone()))
                    .await?
                    .transfers
                    .pop()
                    .ok_or_else(closed)?;
                if snapshot.phase == TransferPhase::AbortUnconfirmed {
                    // Active status can predate an uncertain abort. It also contradicts
                    // a validated `aborted: false`, which means completed or expired.
                    // Neither case authorizes renewed dispatch.
                    return Ok(snapshot);
                }
            }
        }
        caller.check_owner_read(Some(owner))?;
        job.updated_at = super::now_secs();
        scope.save_upload_job(job, &mut intent, confirmed).await?;
        local
            .window(Some(id))
            .await?
            .transfers
            .pop()
            .ok_or_else(closed)
    }
}
