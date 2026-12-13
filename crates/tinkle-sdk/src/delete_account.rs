//! Irreversible, non-keyed account mutation. Only positive evidence starts local cleanup.
use super::{CallProgress, Client};
use crate::{Account, CancelToken, TinkleError, TrustSource};
use prost::Message;
use std::{sync::atomic::Ordering, sync::Arc};
use tinkle_sdk_schema::{methods::accountservice::DELETE_ACCOUNT, proto as p};
use zeroize::Zeroizing;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum DeleteAccountOutcome {
    Deleted,
    NotDeleted,
    Unconfirmed,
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
        c.logout_cleanup.reserve_deletion(&principal)?;
        tokio::spawn(async move {
            let progress = CallProgress::default();
            let result = async {
                // Serialize with account/source installations. A queued operation never
                // acquires authority over the principal or socket it waited behind.
                let (_flow, _conn) = tokio::select! {
                    biased;
                    _ = budget.expired() => return Err(Client::call_budget_elapsed()),
                    locks = async {
                        let flow = caller.enrollment_lock.lock().await;
                        (flow, caller.connect_lock.lock().await)
                    } => locks,
                };
                caller.transfer_application_fence()?;
                let owner = match &*caller.trust_source.read().await {
                    TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
                    _ => None,
                };
                if revision != generation.source_revision
                    || !Arc::ptr_eq(&caller.session_generation()?, &generation)
                    || caller.principal().await != principal
                    || !owner.is_some_and(|id| id > 0 && principal == format!("user:{id}"))
                {
                    return Err(TinkleError::Configuration(
                        "deletion requires the bound ACTIVE principal".into(),
                    ));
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
            match result {
                Ok(Some(cleanup)) => {
                    cleanup.await?;
                    Ok(DeleteAccountOutcome::Deleted)
                }
                Ok(None) => {
                    caller.logout_cleanup.release_deletion();
                    Ok(DeleteAccountOutcome::NotDeleted)
                }
                Err(error)
                    if !progress.dispatched.load(Ordering::SeqCst)
                        || (matches!(
                            error,
                            TinkleError::Syntra(syntra_core::SyntraError::Rpc { .. })
                        ) && !error.is_unknown_outcome()) =>
                {
                    caller.logout_cleanup.release_deletion();
                    Err(error)
                }
                Err(_) => Ok(DeleteAccountOutcome::Unconfirmed),
            }
        })
        .await
        .map_err(|_| TinkleError::Sync("account deletion owner interrupted".into()))?
    }
}
