//! Explicit, owner-checked preparation and first dispatch. Never submit by job ID alone.
use super::*;

#[cfg(test)]
#[path = "visual_tests.rs"]
mod tests;

/// Only these five mutations may enter the prepared visual writer.
pub enum VisualAction {
    EditChatPhoto(p::EditChatPhotoRequest),
    EditChannelPhoto(p::EditPhotoRequest),
    SetProfilePhoto(p::SetProfilePhotoRequest),
    CreateStickerAsset(p::CreateStickerAssetRequest),
    UpdateStickerAsset(p::UpdateStickerAssetRequest),
}

enum Step {
    Enqueue,
    Dispatch {
        revision: i64,
        generation: Result<Arc<crate::liveness::LiveGeneration>, TinkleError>,
    },
}

impl Sending<'_> {
    /// Persist a new intent or return the state of an identical retained one, without dialing.
    pub async fn enqueue_visual_action(
        &self,
        owner: i64,
        job_id: String,
        command: VisualAction,
    ) -> Result<OutgoingJobSummary, SendError> {
        self.visual_action(owner, job_id, command, Step::Enqueue)
            .await
    }

    /// Compare the entire displayed intent, but submit only the stored original. A dropped
    /// waiter after the dispatch transition cannot authorize another submission.
    pub async fn dispatch_visual_action(
        &self,
        owner: i64,
        job_id: String,
        revision: i64,
        command: VisualAction,
    ) -> Result<OutgoingJobSummary, SendError> {
        // Never adopt a socket established while waiting for the durable lookup.
        let step = Step::Dispatch {
            revision,
            generation: self.client.session_generation(),
        };
        self.visual_action(owner, job_id, command, step).await
    }

    async fn visual_action(
        &self,
        owner: i64,
        job_id: String,
        command: VisualAction,
        step: Step,
    ) -> Result<OutgoingJobSummary, SendError> {
        if owner <= 0 || !(1..=256).contains(&job_id.len()) || job_id.starts_with("authored:") {
            return Err(SendError::InvalidRequest);
        }
        let scope = Scope::capture(self.client).await?;
        check_owner(&scope, owner)?;
        use VisualAction::*;
        let job = match command {
            EditChatPhoto(r) => self.visual_job(&scope, job_id, r, step).await?,
            EditChannelPhoto(r) => self.visual_job(&scope, job_id, r, step).await?,
            SetProfilePhoto(r) => self.visual_job(&scope, job_id, r, step).await?,
            CreateStickerAsset(r) => self.visual_job(&scope, job_id, r, step).await?,
            UpdateStickerAsset(r) => self.visual_job(&scope, job_id, r, step).await?,
        };
        check_owner(&scope, owner)?;
        Ok(OutgoingJobSummary {
            job_id: job.job_id,
            method: job.method,
            target_key: job.target_key,
            revision: job.revision,
            state: job.state,
        })
    }

    async fn visual_job<A: Action>(
        &self,
        scope: &Arc<Scope>,
        job_id: String,
        request: A,
        step: Step,
    ) -> Result<OutgoingJob, SendError> {
        if request.encoded_len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
            return Err(SendError::InvalidRequest);
        }
        request.validate()?;
        scope
            .client
            .cache_read_admission(A::METHOD, &scope.principal)?;
        let payload = request.encode_to_vec();
        let target = crate::client::target_key_of(&request.target(actor(scope)?))?;
        let _flight = scope.flight(&job_id)?;
        let check = |job: &OutgoingJob| {
            if job.method != A::METHOD
                || !action_state(job.state)
                || job.target_key != target
                || job.payload != payload
                || job.cache_incarnation != scope.incarnation
            {
                return Err(SendError::Conflict);
            }
            Ok(())
        };
        let Step::Dispatch {
            revision,
            generation,
        } = step
        else {
            tinkle_sdk_schema::wire::validate_request(A::METHOD, &payload)
                .map_err(|_| SendError::InvalidRequest)?;
            let job =
                Self::persist_action_scoped(scope, job_id, &request, payload.clone(), None).await?;
            // A concurrent discard/reinsert between insert and read must not change the result.
            check(&job)?;
            return Ok(job);
        };

        let _permit = SEND_ATTEMPTS.try_acquire().map_err(|_| SendError::Busy)?;
        let job = scope
            .store(move |db, p, s| db.outgoing(p, s, &job_id))
            .await?
            .ok_or(SendError::NotFound)?;
        check(&job)?;
        if job.revision != revision || job.state != OutgoingState::ActionPrepared {
            return Err(SendError::Conflict);
        }

        let generation = generation?;
        if scope
            .generation
            .as_ref()
            .is_some_and(|g| !Arc::ptr_eq(g, &generation))
        {
            return Err(SendError::ScopeChanged);
        }
        let bound = scope.with_generation(generation);
        let token = crate::CancelToken::new();
        let mut cancel = CancelOnDrop(Some(token.clone()));
        // Keep the same row through run_action's revision/payload CAS. Do not reselect by ID
        // via generic resume, which could pick up a replacement from an unrelated family.
        let result = self
            .run_action::<A>(&bound, job, false, false, Some(token))
            .await;
        cancel.0 = None;
        result.map_err(redact_error)
    }
}

pub(super) fn redact_error(mut error: SendError) -> SendError {
    // The peer may echo private source metadata in its diagnostic.
    if let SendError::Rpc(TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. })) =
        &mut error
    {
        *message = "visual action failed".into();
    }
    error
}

pub(super) fn check_owner(scope: &Scope, owner: i64) -> Result<(), SendError> {
    let client = &scope.client;
    client.transfer_application_fence()?;
    let _install = client
        .enrollment_lock
        .try_read()
        .map_err(|_| SendError::Busy)?;
    let source = client
        .trust_source
        .try_read()
        .map_err(|_| SendError::Busy)?;
    let crate::TrustSource::Returning { trust, enrollment } = &*source else {
        return Err(SendError::NoPrincipal);
    };
    if enrollment.active_user_id != Some(owner)
        || scope.principal != format!("user:{owner}")
        || scope.source != trust.outbox_namespace()
        || client.is_locally_suspended()
        || client.retirement.has_pending_loss()
    {
        return Err(SendError::ScopeChanged);
    }
    scope.check()
}
