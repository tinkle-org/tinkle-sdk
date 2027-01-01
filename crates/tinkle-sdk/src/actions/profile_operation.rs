//! A profile operation retains the inspected intent through admission and settlement.
use super::*;
use OutgoingState as S;

#[path = "visual_job.rs"]
mod visual_job;
pub use visual_job::*;

/// Evidence supplied independently by the protected provider at the original write.
/// Never substitute the current connection or a newly allocated cache for missing fields.
pub struct ProfilePhotoOrigin<'a> {
    pub owner: i64,
    pub trust: &'a crate::ServerTrust,
    pub endpoint: (&'a str, u16),
    pub wire_epoch: &'a str,
    pub database: &'a str,
    pub incarnation: u64,
}

/// The protected slot records only nonterminal progress. No observation does not prove
/// that the request was never sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfilePhotoProgress {
    Unconfirmed,
    Pending(u64),
    Processing(u64),
}

/// Local operation state, independent of current gallery visibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfilePhotoState {
    Prepared,
    Unconfirmed,
    Pending,
    Processing,
    Accepted,
    Failed,
    Canceled,
}

/// A snapshot bound to the original owner, cache, request bytes and local job revision.
/// Obtain a new snapshot after a conflict. Only a prepared operation can submit Set.
pub struct ProfilePhotoOperation {
    scope: Arc<Scope>,
    job: OutgoingJob,
    state: ProfilePhotoState,
}

/// Only a fresh, durable preparation produces a protected write. An inspection or
/// an import cannot supply missing provenance, even for the same account.
pub struct ProfilePhotoWrite {
    operation: ProfilePhotoOperation,
    trust: crate::ServerTrust,
    database: String,
    owner: i64,
}

impl ProfilePhotoWrite {
    pub fn origin(&self) -> Result<ProfilePhotoOrigin<'_>, SendError> {
        let scope = &self.operation.scope;
        writer(scope, self.owner)?;
        let config = scope.client.config();
        Ok(ProfilePhotoOrigin {
            owner: self.owner,
            trust: &self.trust,
            endpoint: (&config.host, config.primary_port),
            wire_epoch: env!("TINKLE_SCHEMA_WIRE_ID"),
            database: &self.database,
            incarnation: scope.incarnation,
        })
    }

    pub fn job_id(&self) -> &str {
        &self.operation.job.job_id
    }

    pub fn request(&self) -> &[u8] {
        &self.operation.job.payload
    }

    pub fn into_operation(self) -> ProfilePhotoOperation {
        self.operation
    }
}

// A raw Returning source and a manually selected principal are not an installed account.
fn writer(
    scope: &Scope,
    owner: i64,
) -> Result<Arc<crate::retirement::RetainedEnrollment>, SendError> {
    visual::check_owner(scope, owner)?;
    let client = &scope.client;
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
    let binding = client
        .retirement
        .push_enrollment(trust, owner, enrollment.binding())
        .ok_or(SendError::ScopeChanged)?;
    // This protected format identifies exactly one provisioned endpoint.
    if client.config().fallback_port.is_some()
        || client.session_state.denied()
        || client.session_state.generation().is_some_and(|g| {
            g.account_incarnation
                .get()
                .is_some_and(|&cache| cache != scope.incarnation)
        })
    {
        return Err(SendError::ScopeChanged);
    }
    scope.check()?;
    Ok(binding)
}

async fn writer_database(scope: &Arc<Scope>) -> Result<String, SendError> {
    let database = scope
        .store(|db, _, _| {
            if !db.is_file_backed()? {
                return Ok(None);
            }
            db.authored_cache_identity().map(Some)
        })
        .await?
        .ok_or(SendError::NoStorage)?;
    if database.is_empty() {
        return Err(SendError::Storage);
    }
    Ok(database)
}

pub(in crate::sending) async fn check_writer_origin(
    scope: &Arc<Scope>,
    origin: &ProfilePhotoOrigin<'_>,
) -> Result<(), SendError> {
    let config = scope.client.config();
    if origin.endpoint != (config.host.as_str(), config.primary_port)
        || origin.wire_epoch != env!("TINKLE_SCHEMA_WIRE_ID")
        || origin.incarnation != scope.incarnation
        || origin.trust != &writer(scope, origin.owner)?.trust
        || origin.database != writer_database(scope).await?
    {
        return Err(SendError::ScopeChanged);
    }
    Ok(())
}

fn request(bytes: &[u8]) -> Result<p::SetProfilePhotoRequest, SendError> {
    if bytes.len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
        return Err(SendError::InvalidRequest);
    }
    tinkle_sdk_schema::wire::validate_request(p::SetProfilePhotoRequest::METHOD, bytes)
        .map_err(|_| SendError::InvalidRequest)?;
    profile_receipt::direct_request(bytes)
}

pub(super) fn retained<A: Action>(
    job: &OutgoingJob,
    original: &A,
    evidence: Option<&[u8]>,
) -> Result<(ProfilePhotoState, Option<A::Status>), SendError> {
    use ProfilePhotoState::*;
    if job.state == S::ActionPrepared {
        if job.revision != 0
            || job.last_outcome.is_some()
            || !job.response.is_empty()
            || evidence.is_some()
        {
            return Err(SendError::Conflict);
        }
        return Ok((Prepared, None));
    }
    if !(1..i64::MAX).contains(&job.revision) {
        return Err(SendError::Conflict);
    }
    if matches!(job.state, S::ActionUnconfirmed | S::ActionDispatching) {
        if !job.response.is_empty() || evidence.is_some() {
            return Err(SendError::Conflict);
        }
        return Ok((Unconfirmed, None));
    }
    let status = original.submitted(&job.response)?;
    validate_decision(original, &status, false)?;
    let state = match (job.state, status.state()) {
        (S::ActionPending, 1) => Pending,
        (S::ActionProcessing, 2) => Processing,
        (S::ActionSucceeded, 3) => Accepted,
        (S::ActionFailed, 4) => Failed,
        (S::ActionCanceled, 5) => Canceled,
        _ => return Err(SendError::Conflict),
    };
    // The private copy can differ only by remembering a previously disclosed ID.
    let bytes = evidence.ok_or(SendError::Conflict)?;
    let mut expected = status.clone();
    expected.remember_disclosed(&decode(bytes)?);
    if job.last_outcome.is_some() || expected.encode_to_vec() != bytes || !original.bound(&expected)
    {
        return Err(SendError::Conflict);
    }
    expected.validate()?;
    Ok((state, Some(status)))
}

impl Sending<'_> {
    /// Read one consistent local receipt without exposing any remembered, withheld ID.
    pub async fn retained_profile_photo_update(
        &self,
        job_id: String,
    ) -> Result<Option<p::ProfilePhotoUpdate>, SendError> {
        let scope = Scope::capture(self.client).await?;
        let (job, evidence) = scope
            .store(move |db, p, source| db.profile_photo_snapshot(p, source, &job_id))
            .await?
            .ok_or(SendError::NotFound)?;
        request(&job.payload)?.retained_status(&job, evidence.as_deref())
    }

    async fn profile_scope(&self, owner: i64, id: &str) -> Result<Arc<Scope>, SendError> {
        if owner <= 0 || !uuid(id) {
            return Err(SendError::InvalidRequest);
        }
        let scope = Scope::capture(self.client).await?;
        visual::check_owner(&scope, owner)?;
        scope
            .client
            .cache_read_admission(p::SetProfilePhotoRequest::METHOD, &scope.principal)?;
        Ok(scope)
    }

    /// Freeze a new profile replacement without sending. Neither UUID, request bytes,
    /// progress nor origin can be supplied by the protected writer.
    pub async fn prepare_profile_photo_write(
        &self,
        owner: i64,
        prepared: &crate::photo_replacement::PreparedPhotoReplacement,
        revision: &str,
    ) -> Result<ProfilePhotoWrite, SendError> {
        let id = crate::publications::key().map_err(|_| SendError::Random)?;
        let scope = self.profile_scope(owner, &id).await?;
        let binding = writer(&scope, owner)?;
        let original = prepared.profile_request(revision)?;
        let payload = original.encode_to_vec();
        request(&payload)?;
        let database = writer_database(&scope).await?;
        writer(&scope, owner)?;
        // SQLite owns the exclusive claim even if the native slot has not been written yet.
        let job =
            Self::persist_action_scoped(&scope, id, &original, payload, Some(database.clone()))
                .await?;
        if writer_database(&scope).await? != database {
            return Err(SendError::ScopeChanged);
        }
        if job.state != S::ActionPrepared || job.cache_incarnation != scope.incarnation {
            return Err(SendError::Conflict);
        }
        let operation = ProfilePhotoOperation {
            scope: scope.clone(),
            job,
            state: ProfilePhotoState::Prepared,
        };
        operation.check_claim().await?;
        if !Arc::ptr_eq(&binding, &writer(&scope, owner)?) {
            return Err(SendError::ScopeChanged);
        }
        Ok(ProfilePhotoWrite {
            operation,
            trust: binding.trust.clone(),
            database,
            owner: binding.user_id,
        })
    }

    /// A write-time mirror can precede first dispatch. Only a surviving exact row
    /// can establish Prepared; a missing row must never recreate that authority.
    pub async fn reopen_profile_photo_write(
        &self,
        origin: ProfilePhotoOrigin<'_>,
        id: String,
        bytes: &[u8],
    ) -> Result<ProfilePhotoOperation, SendError> {
        let operation = self
            .local_profile_photo_operation(origin.owner, id, bytes)
            .await?;
        let scope = &operation.scope;
        let config = scope.client.config();
        if origin.endpoint != (config.host.as_str(), config.primary_port)
            || origin.wire_epoch != env!("TINKLE_SCHEMA_WIRE_ID")
            || origin.incarnation != scope.incarnation
            || origin.database != writer_database(scope).await?
            || origin.trust != &writer(scope, origin.owner)?.trust
        {
            return Err(SendError::ScopeChanged);
        }
        operation.check_claim().await?;
        writer(scope, origin.owner)?;
        Ok(operation)
    }

    /// Inspect an exact local operation without retrieving status or submitting a command.
    pub async fn local_profile_photo_operation(
        &self,
        owner: i64,
        id: String,
        bytes: &[u8],
    ) -> Result<ProfilePhotoOperation, SendError> {
        let scope = self.profile_scope(owner, &id).await?;
        let original = request(bytes)?;
        let (job, evidence) = scope
            .store(move |db, p, source| db.profile_photo_snapshot(p, source, &id))
            .await?
            .ok_or(SendError::NotFound)?;
        if job.payload != bytes || job.cache_incarnation != scope.incarnation {
            return Err(SendError::Conflict);
        }
        let (state, _) = retained(&job, &original, evidence.as_deref())?;
        visual::check_owner(&scope, owner)?;
        Ok(ProfilePhotoOperation { scope, job, state })
    }

    /// Adopt a protected profile slot after its writer has drained. Never submit, re-encode
    /// the source, or grant retry authority based on a missing SQLite mirror.
    pub async fn adopt_profile_photo(
        &self,
        origin: ProfilePhotoOrigin<'_>,
        id: String,
        bytes: Vec<u8>,
        progress: ProfilePhotoProgress,
    ) -> Result<ProfilePhotoOperation, SendError> {
        let owner = origin.owner;
        let scope = self.profile_scope(owner, &id).await?;
        let config = scope.client.config();
        if origin.trust.validate().is_err()
            || origin.trust.outbox_namespace() != scope.source
            || origin.endpoint != (config.host.as_str(), config.primary_port)
            || origin.wire_epoch != env!("TINKLE_SCHEMA_WIRE_ID")
            || origin.database.is_empty()
            || origin.incarnation != scope.incarnation
        {
            return Err(SendError::ScopeChanged);
        }
        let original = request(&bytes)?;
        let observed = match progress {
            ProfilePhotoProgress::Unconfirmed => None,
            ProfilePhotoProgress::Pending(revision) => Some((1, revision)),
            ProfilePhotoProgress::Processing(revision) => Some((2, revision)),
        }
        .map(|(state, revision)| p::ProfilePhotoUpdate {
            request_id: original.request_id.clone(),
            state,
            revision,
            ..Default::default()
        });
        let (state, response, evidence) = if let Some(status) = &observed {
            validate_decision(&original, status, false)?;
            let state = if status.state == 1 {
                S::ActionPending
            } else {
                S::ActionProcessing
            };
            (
                state,
                p::SetProfilePhotoRequest::receipt(status.clone()),
                Some(status.encode_to_vec()),
            )
        } else {
            (S::ActionUnconfirmed, vec![], None)
        };
        let database = origin.database.to_owned();
        let _flight = scope.flight(&id)?;
        let receiver = scope.clone();
        let job = scope
            .store(move |db, p, source| {
                let target_key = format!("target:{p}");
                let fence = db.capture_message_scope(p, &target_key)?;
                let job = OutgoingJob {
                    job_id: id,
                    source: source.into(),
                    target_key,
                    method: p::SetProfilePhotoRequest::METHOD.into(),
                    payload: bytes,
                    state,
                    response,
                    last_outcome: None,
                    revision: 1,
                    cache_generation: fence.generation(),
                    cache_incarnation: receiver.incarnation,
                };
                db.adopt_profile_photo(
                    p,
                    &job,
                    &database,
                    evidence.as_deref(),
                    |other| request(other).map_or(true, |r| r.request_id == original.request_id),
                    |live, prior| {
                        retained(live, &original, prior).is_ok_and(|(_, status)| {
                            observed
                                .as_ref()
                                .is_none_or(|old| status.is_some_and(|s| s.follows(old)))
                        })
                    },
                    || visual::check_owner(&receiver, owner).is_ok(),
                )
            })
            .await?;
        ProfilePhotoOperation::confirmed(scope, job).await
    }
}

impl ProfilePhotoOperation {
    async fn check_claim(&self) -> Result<(), SendError> {
        let expected = self.job.clone();
        let original = request(&expected.payload)?;
        let uuid = original.request_id.clone();
        let evidence = self
            .scope
            .store(move |db, p, _| {
                db.check_profile_photo_claim(p, &expected, |other| {
                    profile_receipt::conflicts(other, &uuid)
                })
            })
            .await?;
        retained(&self.job, &original, evidence.as_deref())?;
        Ok(())
    }

    async fn confirmed(scope: Arc<Scope>, job: OutgoingJob) -> Result<Self, SendError> {
        let id = job.job_id.clone();
        let (current, evidence) = scope
            .store(move |db, p, source| db.profile_photo_snapshot(p, source, &id))
            .await?
            .ok_or(SendError::Conflict)?;
        if current != job || job.cache_incarnation != scope.incarnation {
            return Err(SendError::Conflict);
        }
        let (state, _) = retained(&job, &request(&job.payload)?, evidence.as_deref())?;
        visual::check_owner(&scope, actor(&scope)?)?;
        Ok(Self { scope, job, state })
    }

    pub fn state(&self) -> ProfilePhotoState {
        self.state
    }

    /// Local compare-and-set revision, not the displayed gallery revision.
    pub fn revision(&self) -> i64 {
        self.job.revision
    }

    /// Release the exact terminal row after native acknowledgement.
    pub async fn dismiss(self) -> Result<(), SendError> {
        let database = writer_database(&self.scope).await?;
        self.check_claim().await?;
        dismiss_visual(&self.scope, self.job, database, self.state).await
    }

    /// Remove a never-dispatched preparation. This does not send a cancellation.
    pub async fn discard(self) -> Result<(), SendError> {
        if self.state != ProfilePhotoState::Prepared {
            return Err(SendError::Conflict);
        }
        let owner = actor(&self.scope)?;
        let _flight = self.scope.flight(&self.job.job_id)?;
        let receiver = self.scope.clone();
        self.scope
            .store(move |db, p, _| {
                db.discard_prepared_profile_photo(p, &self.job, || {
                    visual::check_owner(&receiver, owner).is_ok()
                })
            })
            .await
    }

    /// Retry only an undispatched preparation; uncertainty permits a check, never a second Set.
    pub async fn retry(self) -> Result<ProfilePhotoState, SendError> {
        if self.state != ProfilePhotoState::Prepared {
            return Err(SendError::Conflict);
        }
        self.run(false, false).await
    }

    /// Read the original request's status, never submit it.
    pub async fn check(self) -> Result<ProfilePhotoState, SendError> {
        self.run(true, false).await
    }

    /// Ask for the original request's actual cancellation outcome.
    pub async fn cancel(self) -> Result<ProfilePhotoState, SendError> {
        if !matches!(
            self.state,
            ProfilePhotoState::Unconfirmed
                | ProfilePhotoState::Pending
                | ProfilePhotoState::Processing
        ) {
            return Err(SendError::Conflict);
        }
        self.run(true, true).await
    }

    async fn run(self, query: bool, cancel: bool) -> Result<ProfilePhotoState, SendError> {
        // The caller's cutoff includes both local comparisons, not just the network turn.
        let budget = self.scope.client.call_budget(30_000)?;
        wait_for_reply(Some(&budget), self.run_checked(query, cancel)).await
    }

    async fn run_checked(self, query: bool, cancel: bool) -> Result<ProfilePhotoState, SendError> {
        let generation = self.scope.client.session_generation()?;
        self.scope.check()?;
        if self
            .scope
            .generation
            .as_ref()
            .is_some_and(|bound| !Arc::ptr_eq(bound, &generation))
        {
            return Err(SendError::ScopeChanged);
        }
        let scope = self.scope.with_generation(generation);
        let _permit = SEND_ATTEMPTS.try_acquire().map_err(|_| SendError::Busy)?;
        let _flight = scope.flight(&self.job.job_id)?;
        let snapshot = Self::confirmed(scope.clone(), self.job).await?;
        scope.check_action()?;
        let token = crate::CancelToken::new();
        let mut guard = CancelOnDrop(Some(token.clone()));
        let sending = scope.client.sending();
        let result = sending
            .run_action::<p::SetProfilePhotoRequest>(
                &scope,
                snapshot.job,
                query,
                cancel,
                Some(token),
            )
            .await;
        guard.0 = None;
        let job = result.map_err(visual::redact_error)?;
        let snapshot = Self::confirmed(scope.clone(), job).await?;
        scope.check_action()?;
        Ok(snapshot.state)
    }
}

async fn dismiss_visual(
    scope: &Arc<Scope>,
    job: OutgoingJob,
    database: String,
    state: ProfilePhotoState,
) -> Result<(), SendError> {
    use ProfilePhotoState::*;
    if !matches!(state, Accepted | Failed | Canceled) {
        return Err(SendError::Conflict);
    }
    let owner = actor(scope)?;
    let _flight = scope.flight(&job.job_id)?;
    let check = scope.clone();
    scope
        .store(move |db, p, _| {
            db.dismiss_visual_job(p, &job, &database, || writer(&check, owner).is_ok())
        })
        .await
}
