//! Foreground only. Each command dispatches at most one bounded history deletion.
use super::{p, Chat};
use crate::{community::valid_operation_key, sending::Scope, ErrorCode, SendError, TinkleError};
use prost::Message;
use std::sync::{atomic::Ordering, Arc};
pub use tinkle_sdk_storage::history_deletion::HistoryDeletionState;
use tinkle_sdk_storage::history_deletion::RetainedDeletion;
use tokio::sync::{oneshot, Semaphore};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct HistoryDeletionSelection {
    /// Inclusive. Zero means the last message at the original acceptance horizon.
    pub max_id: i64,
    /// Only the sender's own messages can be revoked for everyone.
    pub revoke: Option<bool>,
    /// Inclusive Unix seconds on the original message date.
    pub min_date: Option<i32>,
    pub max_date: Option<i32>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryDeletion {
    pub operation_id: String,
    pub selection: HistoryDeletionSelection,
    /// Cumulative, including already absent messages. None until confirmed.
    pub processed_count: Option<u64>,
    pub state: HistoryDeletionState,
}

impl HistoryDeletionSelection {
    fn valid(self) -> bool {
        self.max_id >= 0
            && self.min_date.is_none_or(|d| d >= 0)
            && self.max_date.is_none_or(|d| d >= 0)
            && !matches!((self.min_date, self.max_date), (Some(a), Some(b)) if a > b)
    }

    fn request(self, target: p::Target, operation_id: String) -> p::DeleteHistoryRequest {
        p::DeleteHistoryRequest {
            target: Some(target),
            max_id: self.max_id,
            revoke: self.revoke,
            min_date: self.min_date,
            max_date: self.max_date,
            operation_id,
        }
    }
}

fn decode(row: RetainedDeletion, target: p::Target) -> Result<HistoryDeletion, SendError> {
    let request =
        p::DeleteHistoryRequest::decode(row.body.as_slice()).map_err(|_| SendError::Storage)?;
    let selection = HistoryDeletionSelection {
        max_id: request.max_id,
        revoke: request.revoke,
        min_date: request.min_date,
        max_date: request.max_date,
    };
    if !selection.valid()
        || !valid_operation_key(&row.uuid)
        || selection.request(target, row.uuid.clone()).encode_to_vec() != row.body
    {
        return Err(SendError::Storage);
    }
    Ok(HistoryDeletion {
        operation_id: row.uuid,
        selection,
        processed_count: row.processed,
        state: row.state,
    })
}

enum Step {
    Start(HistoryDeletionSelection),
    Resume(String),
    Own,
}

// No confirmed count can also mean a previous request lost its reply.
#[derive(Clone, Copy)]
enum Attempt {
    First,
    Recovery,
}

impl Chat {
    /// Latest committed operation, including the last terminal receipt. Local only.
    pub async fn local_history_deletion(&self) -> Result<Option<HistoryDeletion>, SendError> {
        self.scope.check(&self.client)?;
        let scope = Scope::capture(&self.client).await?;
        let result = self.retained_deletion(&scope).await?;
        self.scope.check(&self.client)?;
        Ok(result)
    }

    async fn retained_deletion(
        &self,
        scope: &Arc<Scope>,
    ) -> Result<Option<HistoryDeletion>, SendError> {
        let inc = scope.cache_incarnation();
        let key = self.key.clone();
        let target = crate::client::parse_target_key(&key)?;
        scope
            .store(move |db, p, s| db.history_deletion(p, s, inc, &key))
            .await?
            .map(|row| decode(row, target))
            .transpose()
    }

    /// Start a new selection. A pending operation must be resumed by ID instead.
    pub async fn start_history_deletion(
        &self,
        selection: HistoryDeletionSelection,
    ) -> Result<HistoryDeletion, SendError> {
        if !selection.valid() {
            return Err(SendError::InvalidRequest);
        }
        self.history_step(Step::Start(selection)).await
    }

    /// Resume the exact stored selection, never a replacement in the same chat.
    pub async fn resume_history_deletion(
        &self,
        operation_id: String,
    ) -> Result<HistoryDeletion, SendError> {
        if !valid_operation_key(&operation_id) {
            return Err(SendError::InvalidRequest);
        }
        self.history_step(Step::Resume(operation_id)).await
    }

    pub(crate) async fn delete_own_history_step(
        &self,
        owner: i64,
    ) -> Result<Option<u64>, SendError> {
        if owner != self.scope.owner {
            return Err(TinkleError::SignedOut.into());
        }
        let result = self.history_step(Step::Own).await?;
        match result.state {
            HistoryDeletionState::Completed => Ok(None),
            HistoryDeletionState::Pending => {
                result.processed_count.map(Some).ok_or(SendError::Conflict)
            }
            HistoryDeletionState::Rejected => Err(SendError::Conflict),
        }
    }

    async fn prepare_deletion(
        &self,
        step: Step,
        scope: &Arc<Scope>,
    ) -> Result<(HistoryDeletion, Attempt), SendError> {
        use HistoryDeletionState::*;
        let existing = self.retained_deletion(scope).await?;
        let own = HistoryDeletionSelection {
            revoke: Some(false),
            ..Default::default()
        };
        let selection = match (step, existing) {
            (Step::Resume(_), None) => return Err(SendError::NotFound),
            (Step::Resume(id), Some(old)) if old.operation_id == id && old.state == Pending => {
                return Ok((old, Attempt::Recovery))
            }
            (Step::Resume(_), _) => return Err(SendError::Conflict),
            (Step::Own, Some(old)) if old.state == Pending && old.selection == own => {
                return Ok((old, Attempt::Recovery))
            }
            (Step::Own, Some(old)) if old.state != Completed => return Err(SendError::Conflict),
            (Step::Own, _) => own,
            (Step::Start(_), Some(old)) if old.state == Pending => return Err(SendError::Conflict),
            (Step::Start(selection), _) => selection,
        };
        let inc = scope.cache_incarnation();
        let key = self.key.clone();
        let target = crate::client::parse_target_key(&key)?;
        let operation_id = crate::publications::key()?;
        let id = operation_id.clone();
        let body = selection.request(target, id.clone()).encode_to_vec();
        scope
            .store(move |db, p, s| db.begin_history_deletion(p, s, inc, &key, &id, &body))
            .await?;
        Ok((
            HistoryDeletion {
                operation_id,
                selection,
                processed_count: None,
                state: Pending,
            },
            Attempt::First,
        ))
    }

    async fn history_step(&self, step: Step) -> Result<HistoryDeletion, SendError> {
        self.scope.check(&self.client)?;
        let caller = self.client.own_dialog_scope(self.scope.owner).await?;
        let scope = Scope::capture(&caller).await?;
        let _flight = scope.flight(&format!("community/history/{}", self.key))?;
        static FINALIZERS: Semaphore = Semaphore::const_new(8);
        let permit = FINALIZERS.try_acquire().map_err(|_| SendError::Busy)?;
        let producer = caller.account_producer()?;
        let generation = caller
            .bound_transfer_generation()
            .cloned()
            .ok_or(SendError::ScopeChanged)?;
        let mgr = caller.live_mgr().await?;
        let deployment = caller.recipient_deployment().await?;
        let inc = scope.cache_incarnation();
        let target = crate::client::parse_target_key(&self.key)?;
        let (owner, proof) = caller
            .message_update_scope()
            .await?
            .ok_or(SendError::NoStorage)?;
        if owner != self.scope.owner || proof.incarnation() != inc {
            return Err(SendError::ScopeChanged);
        }
        let (mut operation, attempt) = self.prepare_deletion(step, &scope).await?;
        let request = operation
            .selection
            .request(target, operation.operation_id.clone());
        let body = request.encode_to_vec();
        let record = async |op: &HistoryDeletion| {
            let key = self.key.clone();
            let deployment = deployment.clone();
            let row = RetainedDeletion {
                uuid: op.operation_id.clone(),
                body: body.clone(),
                processed: op.processed_count,
                state: op.state,
            };
            scope
                .store(move |db, p, s| {
                    db.record_history_deletion(p, s, inc, &key, &deployment, &row)
                })
                .await
        };
        // Require a durable repair before dispatch, then invalidate racing claims
        // in the same transaction as the receipt (including progress-only replies).
        record(&operation).await?;
        self.scope.check(&self.client)?;
        scope.check()?;
        // Only this future can dispatch. If it disappears before the receipt
        // transaction commits, the supervisor may already have drained the queue.
        let (committed, receipt) = oneshot::channel::<()>();
        let caller =
            caller.with_command_cache(owner, proof.clone(), Some(operation.processed_count));
        let repair = self.message_repair(deployment.clone(), proof);
        let finish = tokio::spawn(async move {
            let _keep = (permit, producer);
            let recorded = tokio::select! { biased;
                result = receipt => result.is_ok(),
                _ = generation.closed.cancelled() => false,
            };
            if !recorded {
                repair.rearm().await?;
            } else {
                mgr.cloud_hints.fetch_add(1, Ordering::SeqCst);
            }
            generation.dialogs.hint(&[]);
            Ok::<_, TinkleError>(())
        });
        let reply = caller.messages().delete_history(request).await;
        // The pending operation is already durable. Socket loss must not mask
        // an ambiguous dispatch or turn it into a rejection.
        if let Err(error) = &reply {
            if error.is_unknown_outcome() {
                return Err(error.clone().into());
            }
        }
        scope.check()?;
        let result = operation.apply(attempt, reply);
        record(&operation).await?;
        committed.send(()).map_err(|_| SendError::ScopeChanged)?;
        finish.await.map_err(|_| SendError::ScopeChanged)??;
        #[cfg(test)]
        super::snapshots::tests::after_selection().await;
        if caller.dialog_incarnation(owner).await? != Some(inc) {
            return Err(SendError::ScopeChanged);
        }
        scope.check()?;
        self.scope.check_identity(&self.client)?;
        result?;
        Ok(operation)
    }
}

impl HistoryDeletion {
    fn apply(
        &mut self,
        attempt: Attempt,
        reply: Result<p::DeleteHistoryResponse, TinkleError>,
    ) -> Result<(), SendError> {
        use HistoryDeletionState::*;
        let reply = reply.map_err(|mut error| {
            let known = !error.is_unknown_outcome();
            if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { code, message, .. }) =
                &mut error
            {
                // A refused continuation says nothing about earlier effects.
                // There is no distinct operation-expiry status on this wire.
                if matches!(attempt, Attempt::First)
                    && known
                    && matches!(
                        *code,
                        ErrorCode::InvalidArgument
                            | ErrorCode::PermissionDenied
                            | ErrorCode::FailedPrecondition
                            | ErrorCode::NotFound
                            | ErrorCode::AlreadyExists
                            | ErrorCode::OutOfRange
                    )
                {
                    self.state = Rejected;
                }
                *message = "history deletion failed".into();
            }
            error
        })?;
        if reply.operation_id != self.operation_id {
            return Err(SendError::Conflict);
        }
        if !reply.success {
            if matches!(attempt, Attempt::Recovery) {
                return Err(SendError::Conflict);
            }
            self.state = Rejected;
            return Ok(());
        }
        let completed = reply.completed.ok_or(SendError::Conflict)?;
        if self
            .processed_count
            .is_some_and(|n| n > reply.processed_count)
        {
            return Err(SendError::Conflict);
        }
        self.processed_count = Some(reply.processed_count);
        self.state = if completed { Completed } else { Pending };
        Ok(())
    }
}
