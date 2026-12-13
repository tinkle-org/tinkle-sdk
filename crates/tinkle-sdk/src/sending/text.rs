//! Ordinary, immediate composer sends. No second request store or mutation replay worker.
use super::*;

const METHOD: &str = "/tinkle.v1.MessagesService/SendMessage";

pub enum TextOutcome {
    Prepared,
    Unconfirmed,
    Transient,
    Rejected,
    Accepted(Box<p::SendMessageResponse>),
    AcceptedWithheld(Option<i64>),
}

pub struct TextResult {
    pub operation_id: String,
    pub outcome: TextOutcome,
}

pub(super) use tinkle_sdk_storage::composer_operation_key as operation_key;

/// A withheld body need not withhold identity. Only a matching sender receipt can disclose it.
pub(super) fn disclosed_id(
    req: &p::SendMessageRequest,
    r: &p::SendMessageResponse,
) -> Result<Option<i64>, SendError> {
    let mut id = None;
    for update in &r.updates {
        if let Some(p::update::Change::MessageAccepted(a)) = &update.change {
            if a.target != req.target
                || a.idempotency_key != req.idempotency_key
                || a.message_id <= 0
                || id.is_some_and(|v| v != a.message_id)
            {
                return Err(SendError::InvalidRequest);
            }
            id = Some(a.message_id);
        }
    }
    Ok(id)
}

fn project(job: OutgoingJob) -> Result<TextResult, SendError> {
    let outcome = match job.state {
        OutgoingState::Prepared => TextOutcome::Prepared,
        OutgoingState::Dispatching | OutgoingState::Unconfirmed => TextOutcome::Unconfirmed,
        OutgoingState::Transient => TextOutcome::Transient,
        OutgoingState::Rejected => TextOutcome::Rejected,
        OutgoingState::Accepted => {
            let reply = p::SendMessageResponse::decode(job.response.as_slice())
                .map_err(|_| SendError::Storage)?;
            if reply.message.is_some() {
                TextOutcome::Accepted(Box::new(reply))
            } else {
                let req = p::SendMessageRequest::decode(job.payload.as_slice())
                    .map_err(|_| SendError::Storage)?;
                TextOutcome::AcceptedWithheld(disclosed_id(&req, &reply)?)
            }
        }
        _ => return Err(SendError::Conflict),
    };
    Ok(TextResult {
        operation_id: job.job_id,
        outcome,
    })
}

impl Sending<'_> {
    /// A new user gesture creates a new identity, even when composing identical text twice.
    pub async fn send_text(
        &self,
        target: p::Target,
        text: String,
    ) -> Result<TextResult, SendError> {
        self.compose_text(target, text, None).await
    }

    pub(crate) async fn compose_text(
        &self,
        target: p::Target,
        text: String,
        clear: Option<(i64, i64)>,
    ) -> Result<TextResult, SendError> {
        if text.trim().is_empty() || text.len() > 262144 {
            return Err(SendError::InvalidRequest);
        }
        let scope = Scope::capture(self.client).await?;
        self.client.transfer_application_fence()?;
        let key = idempotency_key()?;
        let id = format!("text:{}", key as u64);
        self.enqueue_scoped(
            &scope,
            id.clone(),
            OutgoingRequest::Text(p::SendMessageRequest {
                target: Some(target),
                message: text,
                idempotency_key: key,
                clear_draft: clear.map(|_| true),
                clear_draft_dialog_id: clear.map(|p| p.0),
                clear_draft_revision: clear.map(|p| p.1),
                ..Default::default()
            }),
            true,
            None,
        )
        .await?;
        self.attempt_text(scope, id, SendRetry::Never, 0).await
    }

    /// Offline discovery returns handles only. It cannot dial, hydrate, allocate or retry.
    pub async fn pending_text(&self, target: p::Target) -> Result<Vec<String>, SendError> {
        crate::services::validate_target(Some(&target))?;
        let key = tinkle_sdk_schema::sync::target_key_for(
            target.kind.as_ref().ok_or(SendError::InvalidRequest)?,
        );
        Ok(self
            .jobs()
            .await?
            .into_iter()
            .filter(|j| {
                j.method == METHOD
                    && j.target_key == key
                    && operation_key(&j.job_id).is_some()
                    && matches!(
                        j.state,
                        OutgoingState::Prepared
                            | OutgoingState::Dispatching
                            | OutgoingState::Unconfirmed
                            | OutgoingState::Transient
                    )
            })
            .map(|j| j.job_id)
            .collect())
    }

    /// Only an explicit retry takes a retained request from this target. Never reconstruct bytes from a draft.
    pub async fn resume_text(
        &self,
        target: p::Target,
        id: String,
    ) -> Result<TextResult, SendError> {
        let key = operation_key(&id).ok_or(SendError::InvalidRequest)?;
        let scope = Scope::capture(self.client).await?;
        let lookup = id.clone();
        let job = scope
            .store(move |s, p, source| s.outgoing(p, source, &lookup))
            .await?
            .ok_or(SendError::NotFound)?;
        let req = p::SendMessageRequest::decode(job.payload.as_slice())
            .map_err(|_| SendError::Storage)?;
        if job.method != METHOD
            || req.target != Some(target)
            || req.idempotency_key != key
            || req.schedule_date.is_some()
        {
            return Err(SendError::Conflict);
        }
        // Never return an old body as a new disclosure. Resume is for pending work only.
        if !matches!(
            job.state,
            OutgoingState::Prepared
                | OutgoingState::Dispatching
                | OutgoingState::Unconfirmed
                | OutgoingState::Transient
        ) {
            return Err(SendError::Conflict);
        }
        self.attempt_text(scope, id, SendRetry::ExactKeyedRequest, job.revision)
            .await
    }

    async fn attempt_text(
        &self,
        scope: Arc<Scope>,
        id: String,
        retry: SendRetry,
        revision: i64,
    ) -> Result<TextResult, SendError> {
        let job = match self
            .resume_scoped(scope.clone(), id.clone(), retry, None, Some(revision))
            .await
        {
            Ok(job) => job,
            Err(e @ (SendError::Conflict | SendError::ScopeChanged | SendError::NotFound)) => {
                return Err(e);
            }
            // The persisted state is authoritative even if hydration or the reply waiter failed.
            Err(_) => scope
                .store(move |s, p, source| s.outgoing(p, source, &id))
                .await?
                .ok_or(SendError::NotFound)?,
        };
        // Read back the actual source, even on a lost reply. A refresh failure is not a
        // send failure. Explicit retries still dispatch only the original frozen bytes.
        let req = p::SendMessageRequest::decode(job.payload.as_slice())
            .map_err(|_| SendError::Storage)?;
        if req.clear_draft == Some(true) {
            if let (Some(owner), Some(target)) = (
                scope
                    .principal
                    .strip_prefix("user:")
                    .and_then(|s| s.parse().ok()),
                req.target,
            ) {
                let _ = scope
                    .client
                    .for_application_scope(scope.epoch, scope.revision)
                    .load_own_dialog(owner, target)
                    .await;
            }
            scope.check()?;
        }
        project(job)
    }
}
