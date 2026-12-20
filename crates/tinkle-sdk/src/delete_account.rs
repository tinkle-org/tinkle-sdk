//! Irreversible, non-keyed account mutation. Only positive evidence starts local cleanup.
use super::{CallProgress, Client};
use crate::{Account, CancelToken, TinkleError, TrustSource};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{sync::atomic::Ordering, sync::Arc};
use tinkle_sdk_schema::{methods::accountservice::DELETE_ACCOUNT, proto as p};
use zeroize::Zeroizing;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum DeleteAccountOutcome {
    Deleted,
    NotDeleted,
    Unconfirmed,
}

impl Client {
    // Use only public enrollment identity and the captured namespace, even after sign-out.
    async fn deletion_scope(&self) -> Option<(String, [u8; 32])> {
        let source = self.trust_source.read().await;
        let TrustSource::Returning { trust, enrollment } = &*source else {
            return None;
        };
        let owner = enrollment.active_user_id.filter(|id| *id > 0)?;
        let (handle, epoch) = enrollment.binding();
        let mut hash = Sha256::new();
        hash.update(trust.outbox_namespace());
        hash.update(handle);
        hash.update(epoch.to_be_bytes());
        if let Some(binding) = self.retirement.current() {
            if let Some(incarnation) = self.authorization.store_incarnation(binding.store.as_ref())
            {
                hash.update(binding.reference.encode_to_vec());
                hash.update(incarnation.as_bytes());
            }
        }
        Some((format!("user:{owner}"), hash.finalize().into()))
    }

    pub(crate) async fn deletion_blocks_logout(&self) -> Result<bool, TinkleError> {
        if self.logout_cleanup.deletion_blocks_logout() {
            return Ok(true);
        }
        let Some(db) = self.sqlite_storage() else {
            return Ok(false);
        };
        let Some((principal, scope)) = self.deletion_scope().await else {
            return Ok(false);
        };
        crate::cache_read::read_db(move || db.account_deletion_pending(&principal, &scope)).await
    }
}

impl Account<'_> {
    /// Submit once. Dropping a waiter after admission leaves the bounded attempt and
    /// any confirmed cleanup running. Never infer deletion from a closed channel.
    pub async fn delete_account(&self) -> Result<DeleteAccountOutcome, TinkleError> {
        let c = self.client;
        let generation = c.session_generation()?;
        let (epoch, revision) = c.transfer_application_fence()?;
        let principal = c.principal().await;
        let budget = c.call_budget(3_000)?;
        let caller = c
            .for_application_scope(epoch, revision)
            .for_session_generation(generation.clone());
        // No await between reserving this slot and transferring ownership to the task.
        c.logout_cleanup.reserve_deletion()?;
        tokio::spawn(async move {
            let progress = CallProgress::default();
            let mut reservation = None;
            let result = async {
                // Revalidate the protected namespace before taking the installation lock.
                if caller.sqlite_storage().is_some() {
                    if let Some(binding) = caller.retirement.current().filter(|binding| {
                        caller.authorization.store_incarnation(binding.store.as_ref()).is_some()
                    }) {
                        tokio::select! {
                            biased;
                            _ = budget.expired() => return Err(Client::call_budget_elapsed()),
                            checked = super::self_profile::account_scope(&caller, binding.user_id) => { checked?; }
                        }
                    }
                }
                // Serialize with account/source installations. A queued operation never
                // acquires authority over the principal or socket it waited behind.
                let (_flow, _conn) = tokio::select! {
                    biased;
                    _ = budget.expired() => return Err(Client::call_budget_elapsed()),
                    locks = async {
                        let flow = caller.enrollment_lock.write().await;
                        (flow, caller.connect_lock.lock().await)
                    } => locks,
                };
                caller.transfer_application_fence()?;
                let (owner, scope) = caller.deletion_scope().await.ok_or_else(|| {
                    TinkleError::Configuration("deletion requires ACTIVE enrollment".into())
                })?;
                if revision != generation.source_revision
                    || !Arc::ptr_eq(&caller.session_generation()?, &generation)
                    || caller.principal().await != principal
                    || owner != principal
                {
                    return Err(TinkleError::Configuration(
                        "deletion requires the bound ACTIVE principal".into(),
                    ));
                }
                if let Some(db) = caller.sqlite_storage() {
                    let writer = db.clone();
                    let incarnation = crate::cache_read::read_db(move || {
                        writer.reserve_account_deletion(&owner, &scope)
                    })
                    .await?
                    .ok_or_else(|| {
                        TinkleError::Configuration("account deletion pending or unconfirmed".into())
                    })?;
                    reservation = Some((db, scope, incarnation));
                    caller.transfer_application_fence()?;
                }
                let bytes = caller
                    .call_initialized_with_budget(
                        DELETE_ACCOUNT,
                        Zeroizing::new(p::DeleteAccountRequest {}.encode_to_vec()),
                        &budget,
                        &CancelToken::new(),
                        Some(&progress),
                        None,
                    )
                    .await?;
                let response = p::DeleteAccountResponse::decode(bytes.as_slice())
                    .map_err(|_| TinkleError::Codec("invalid deletion response".into()))?;
                if !response.deleted {
                    return Ok(None);
                }
                caller.transfer_application_fence()?;
                Ok(Some(caller.logout_cleanup.join_deleted(
                    caller.background_clone(),
                    principal.clone(),
                )))
            }
            .await;
            let outcome = match result {
                Ok(Some(cleanup)) => {
                    cleanup.await?;
                    return Ok(DeleteAccountOutcome::Deleted);
                }
                Ok(None) => Ok(DeleteAccountOutcome::NotDeleted),
                Err(error)
                    if !progress.dispatched.load(Ordering::SeqCst)
                        || (matches!(
                            error,
                            TinkleError::Syntra(syntra_core::SyntraError::Rpc { .. })
                        ) && !error.is_unknown_outcome()) =>
                {
                    Err(error)
                }
                Err(_) => return Ok(DeleteAccountOutcome::Unconfirmed),
            };
            if let Some((db, scope, incarnation)) = reservation {
                crate::cache_read::read_db(move || {
                    db.release_account_deletion(&principal, &scope, incarnation)
                })
                .await?;
            }
            caller.logout_cleanup.release_deletion();
            outcome
        })
        .await
        .map_err(|_| TinkleError::Sync("account deletion owner interrupted".into()))?
    }
}
