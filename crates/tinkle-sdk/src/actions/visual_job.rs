//! Protected originals for group photos, channel photos and sticker asset writes.
use super::*;

#[cfg(test)]
#[path = "visual_job_tests.rs"]
mod tests;

/// Independent native service slots. Both sticker commands use the same slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisualSlot {
    Profile,
    Room(i64),
    Channel(i64),
    Stickers,
}

/// The protected locator is independent of the original bytes. Never infer an update
/// from a creation receipt or substitute a newer asset version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisualJobTarget {
    Room(i64),
    Channel(i64),
    CreateSticker,
    UpdateSticker {
        asset_id: i64,
        expected_version: u64,
    },
}

impl VisualJobTarget {
    fn method(self) -> &'static str {
        match self {
            Self::Room(_) => p::EditChatPhotoRequest::METHOD,
            Self::Channel(_) => p::EditPhotoRequest::METHOD,
            Self::CreateSticker => p::CreateStickerAssetRequest::METHOD,
            Self::UpdateSticker { .. } => p::UpdateStickerAssetRequest::METHOD,
        }
    }

    fn target(self, owner: i64) -> String {
        match self {
            Self::Room(id) | Self::Channel(id) => format!("target:room:{id}"),
            _ => format!("target:user:{owner}"),
        }
    }
}

/// Only local preparation mints this capability. A restored job cannot mint provenance.
pub struct VisualJobWrite {
    intent: VisualJobIntent,
    trust: crate::ServerTrust,
}

impl VisualJobWrite {
    pub fn origin(&self) -> Result<ProfilePhotoOrigin<'_>, SendError> {
        let intent = &self.intent;
        let config = intent.scope.client.config();
        let owner = actor(&intent.scope)?;
        if writer(&intent.scope, owner)?.trust != self.trust {
            return Err(SendError::ScopeChanged);
        }
        Ok(ProfilePhotoOrigin {
            owner,
            trust: &self.trust,
            endpoint: (&config.host, config.primary_port),
            wire_epoch: env!("TINKLE_SCHEMA_WIRE_ID"),
            database: &intent.database,
            incarnation: intent.scope.incarnation,
        })
    }

    pub fn target(&self) -> VisualJobTarget {
        self.intent.target
    }
    pub fn job_id(&self) -> &str {
        &self.intent.job.job_id
    }
    pub fn request(&self) -> &[u8] {
        &self.intent.job.payload
    }
    pub fn into_intent(self) -> VisualJobIntent {
        self.intent
    }
}

pub struct VisualJobIntent {
    scope: Arc<Scope>,
    database: String,
    target: VisualJobTarget,
    job: OutgoingJob,
    state: ProfilePhotoState,
}

/// A local action token is scoped to one exact original and its displayed revision.
pub struct VisualJobSnapshot {
    pub token: String,
    pub state: ProfilePhotoState,
    pub revision: i64,
    pub asset: Option<p::AssetReference>,
}

fn numeric(claim: &Option<PhotoClaim>) -> Option<i64> {
    match claim {
        Some(PhotoClaim::Chat(id)) => Some(*id),
        _ => None,
    }
}

fn original<A: Action>(job: &OutgoingJob, owner: i64) -> Result<A, SendError> {
    if job.method != A::METHOD
        || job.payload.len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT
    {
        return Err(SendError::InvalidRequest);
    }
    tinkle_sdk_schema::wire::validate_request(A::METHOD, &job.payload)
        .map_err(|_| SendError::InvalidRequest)?;
    let request = A::original(&job.payload)?;
    if crate::client::target_key_of(&request.target(owner))? != job.target_key {
        return Err(SendError::Conflict);
    }
    Ok(request)
}

impl Sending<'_> {
    /// Pair a provider's independently attested empty inventory with the original cache.
    /// This is a local inspection; preparation still makes its own exclusive claim.
    pub async fn verify_empty_visual_slot(
        &self,
        origin: ProfilePhotoOrigin<'_>,
        slot: VisualSlot,
    ) -> Result<(), SendError> {
        let scope = Scope::capture(self.client).await?;
        check_writer_origin(&scope, &origin).await?;
        let (method, target) = match slot {
            VisualSlot::Profile => (
                p::SetProfilePhotoRequest::METHOD,
                format!("target:user:{}", origin.owner),
            ),
            VisualSlot::Room(id) if id > 0 => {
                (p::EditChatPhotoRequest::METHOD, format!("target:room:{id}"))
            }
            VisualSlot::Channel(id) if id > 0 => {
                (p::EditPhotoRequest::METHOD, format!("target:room:{id}"))
            }
            VisualSlot::Stickers => (
                p::CreateStickerAssetRequest::METHOD,
                format!("target:user:{}", origin.owner),
            ),
            _ => return Err(SendError::InvalidRequest),
        };
        scope
            .client
            .cache_read_admission(method, &scope.principal)?;
        let incarnation = scope.incarnation;
        let database = origin.database.to_owned();
        scope
            .store(move |db, p, s| {
                db.check_visual_inventory(p, s, &target, method, incarnation, &database)
            })
            .await?;
        writer(&scope, origin.owner)?;
        Ok(())
    }

    pub async fn prepare_room_photo(
        &self,
        owner: i64,
        room_id: i64,
        channel: bool,
        preparation: String,
    ) -> Result<VisualJobWrite, SendError> {
        let scope = Scope::capture(self.client).await?;
        writer(&scope, owner)?;
        let mut sources = Self::prepared_sources(&scope, vec![preparation]).await?;
        let Some(p::media_source::Media::Photo(mut source)) = sources.pop().and_then(|s| s.media)
        else {
            return Err(SendError::InvalidRequest);
        };
        // Message-sized derivatives aren't valid chat photo variants. The server
        // can publish a smaller output independently of accepting the main.
        let image = source.metadata.as_ref().ok_or(SendError::InvalidRequest)?;
        source.thumbnail = source
            .thumbnail
            .filter(|t| profile_receipt::thumbnail_fits(image, t.width, t.height));
        let photo = Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::Photo(source)),
        });
        let action = if channel {
            VisualAction::EditChannelPhoto(p::EditPhotoRequest {
                channel_id: room_id,
                photo,
                ..Default::default()
            })
        } else {
            VisualAction::EditChatPhoto(p::EditChatPhotoRequest {
                chat_id: room_id,
                photo,
                ..Default::default()
            })
        };
        scope.check()?;
        scope
            .caller()
            .sending()
            .prepare_visual_job(owner, action)
            .await
    }

    /// New commands omit their key. Never overwrite an existing key to create another attempt.
    pub async fn prepare_visual_job(
        &self,
        owner: i64,
        command: VisualAction,
    ) -> Result<VisualJobWrite, SendError> {
        let key = || crate::publications::key().map_err(|_| SendError::Random);
        let id = key()?;
        let (target, bytes) = match command {
            VisualAction::EditChatPhoto(mut r) if r.operation_id == 0 => {
                r.operation_id = crate::photo_replacement::room_key()?;
                (VisualJobTarget::Room(r.chat_id), r.encode_to_vec())
            }
            VisualAction::EditChannelPhoto(mut r) if r.request_id.is_empty() => {
                r.request_id = key()?;
                (VisualJobTarget::Channel(r.channel_id), r.encode_to_vec())
            }
            VisualAction::CreateStickerAsset(mut r) if r.request_id.is_empty() => {
                r.request_id = id.clone();
                (VisualJobTarget::CreateSticker, r.encode_to_vec())
            }
            VisualAction::UpdateStickerAsset(mut r) if r.request_id.is_empty() => {
                r.request_id = id.clone();
                (
                    VisualJobTarget::UpdateSticker {
                        asset_id: r.asset_id,
                        expected_version: r.expected_version,
                    },
                    r.encode_to_vec(),
                )
            }
            _ => return Err(SendError::InvalidRequest),
        };
        let scope = Scope::capture(self.client).await?;
        let binding = writer(&scope, owner)?;
        let database = writer_database(&scope).await?;
        let intent =
            VisualJobIntent::load(scope, owner, database, target, id, bytes, Load::Prepare).await?;
        if !Arc::ptr_eq(&binding, &writer(&intent.scope, owner)?) {
            return Err(SendError::ScopeChanged);
        }
        Ok(VisualJobWrite {
            intent,
            trust: binding.trust.clone(),
        })
    }

    /// None requires the exact surviving protected row. Some imports a drained writer's
    /// original, which can authorize status or cancellation but never first submission.
    pub async fn restore_visual_job(
        &self,
        origin: ProfilePhotoOrigin<'_>,
        target: VisualJobTarget,
        id: String,
        bytes: Vec<u8>,
        import: Option<ProfilePhotoProgress>,
    ) -> Result<VisualJobIntent, SendError> {
        let scope = Scope::capture(self.client).await?;
        check_writer_origin(&scope, &origin).await?;
        VisualJobIntent::load(
            scope,
            origin.owner,
            origin.database.into(),
            target,
            id,
            bytes,
            import.map_or(Load::Reopen, Load::Adopt),
        )
        .await
    }
}

enum Load {
    Prepare,
    Reopen,
    Adopt(ProfilePhotoProgress),
}

impl VisualJobIntent {
    pub fn snapshot(&self) -> Result<VisualJobSnapshot, SendError> {
        let owner = actor(&self.scope)?;
        writer(&self.scope, owner)?;
        let asset = if self.state == ProfilePhotoState::Accepted {
            match self.target {
                VisualJobTarget::CreateSticker => {
                    original::<p::CreateStickerAssetRequest>(&self.job, owner)?
                        .submitted(&self.job.response)?
                        .accepted
                }
                VisualJobTarget::UpdateSticker { .. } => {
                    original::<p::UpdateStickerAssetRequest>(&self.job, owner)?
                        .submitted(&self.job.response)?
                        .accepted
                }
                _ => None,
            }
        } else {
            None
        };
        let mut digest = sha2::Sha256::new();
        digest.update(self.database.as_bytes());
        digest.update(self.job.job_id.as_bytes());
        digest.update(self.job.revision.to_be_bytes());
        digest.update(&self.job.payload);
        Ok(VisualJobSnapshot {
            token: format!("visual:{:x}", digest.finalize()),
            revision: self.job.revision,
            state: self.state,
            asset,
        })
    }

    async fn load(
        scope: Arc<Scope>,
        owner: i64,
        database: String,
        target: VisualJobTarget,
        id: String,
        bytes: Vec<u8>,
        mode: Load,
    ) -> Result<Self, SendError> {
        if owner <= 0 || !uuid(&id) {
            return Err(SendError::InvalidRequest);
        }
        scope
            .client
            .cache_read_admission(target.method(), &scope.principal)?;
        let _flight = scope.flight(&id)?;
        let target_key = target.target(owner);
        let stream = target_key.clone();
        let fence = scope
            .store(move |db, p, _| db.capture_message_scope(p, &stream))
            .await?;
        let job = OutgoingJob {
            job_id: id,
            source: scope.source.clone(),
            target_key,
            method: target.method().into(),
            payload: bytes,
            state: S::ActionPrepared,
            response: vec![],
            last_outcome: None,
            revision: 0,
            cache_generation: fence.generation(),
            cache_incarnation: scope.incarnation,
        };
        let mut intent = Self {
            scope,
            database,
            target,
            job,
            state: ProfilePhotoState::Prepared,
        };
        let (state, revision) = match mode {
            Load::Adopt(ProfilePhotoProgress::Pending(rev)) => (1, rev),
            Load::Adopt(ProfilePhotoProgress::Processing(rev)) => (2, rev),
            _ => (0, 0),
        };
        match target {
            VisualJobTarget::Room(chat_id) => {
                let r = original::<p::EditChatPhotoRequest>(&intent.job, owner)?;
                let status = p::ChatPhotoUpdate {
                    chat_id,
                    operation_id: r.operation_id,
                    state,
                    revision,
                    ..Default::default()
                };
                intent.install(r, status, mode).await?;
            }
            VisualJobTarget::Channel(channel_id) => {
                let r = original::<p::EditPhotoRequest>(&intent.job, owner)?;
                let status = p::ChannelPhotoUpdate {
                    channel_id,
                    request_id: r.request_id.clone(),
                    state,
                    revision,
                    ..Default::default()
                };
                intent.install(r, status, mode).await?;
            }
            VisualJobTarget::CreateSticker => {
                let r = original::<p::CreateStickerAssetRequest>(&intent.job, owner)?;
                if matches!(mode, Load::Adopt(_)) && r.request_id != intent.job.job_id {
                    return Err(SendError::Conflict);
                }
                let status = p::AssetChange {
                    request_id: r.request_id.clone(),
                    state,
                    revision,
                    ..Default::default()
                };
                intent.install(r, status, mode).await?;
            }
            VisualJobTarget::UpdateSticker {
                asset_id,
                expected_version,
            } => {
                let r = original::<p::UpdateStickerAssetRequest>(&intent.job, owner)?;
                if r.asset_id != asset_id
                    || r.expected_version != expected_version
                    || (matches!(mode, Load::Adopt(_)) && r.request_id != intent.job.job_id)
                {
                    return Err(SendError::Conflict);
                }
                let status = p::AssetChange {
                    asset_id: Some(asset_id),
                    request_id: r.request_id.clone(),
                    state,
                    revision,
                    ..Default::default()
                };
                intent.install(r, status, mode).await?;
            }
        }
        Ok(intent)
    }

    async fn install<A: Action + Send + Sync + 'static>(
        &mut self,
        request: A,
        status: A::Status,
        mode: Load,
    ) -> Result<(), SendError>
    where
        A::Status: Send + 'static,
    {
        let owner = actor(&self.scope)?;
        let scope = self.scope.clone();
        let current = move || writer(&scope, owner).is_ok();
        let database = self.database.clone();
        let claim = request.photo_claim();
        let mut job = self.job.clone();
        match mode {
            Load::Prepare => {
                self.scope
                    .store(move |db, p, _| {
                        db.prepare_visual_job(
                            p,
                            &job,
                            &database,
                            numeric(&claim),
                            |other| claim.as_ref().is_none_or(|c| c.conflicts(other)),
                            current,
                        )
                    })
                    .await?;
            }
            Load::Reopen => {
                let id = job.job_id.clone();
                let live = self
                    .scope
                    .store(move |db, p, s| db.outgoing(p, s, &id))
                    .await?
                    .ok_or(SendError::NotFound)?;
                if live.method != job.method
                    || live.target_key != job.target_key
                    || live.payload != job.payload
                    || live.cache_incarnation != job.cache_incarnation
                {
                    return Err(SendError::Conflict);
                }
                self.job = live;
            }
            Load::Adopt(_) => {
                job.revision = 1;
                let observed = (status.state() != 0).then_some(status);
                job.state = if let Some(s) = &observed {
                    validate_decision(&request, s, false)?;
                    job.response = A::receipt(s.clone());
                    if s.state() == 1 {
                        S::ActionPending
                    } else {
                        S::ActionProcessing
                    }
                } else {
                    S::ActionUnconfirmed
                };
                let prior = request.clone();
                self.job = self
                    .scope
                    .store(move |db, p, _| {
                        db.adopt_visual_job(
                            p,
                            &job,
                            &database,
                            numeric(&claim),
                            observed.as_ref().map(|s| s.encode_to_vec()).as_deref(),
                            |other| claim.as_ref().is_none_or(|c| c.conflicts(other)),
                            |live, evidence| {
                                retained(live, &prior, evidence).is_ok_and(|(_, status)| {
                                    observed.as_ref().is_none_or(|old| {
                                        status.is_some_and(|new| new.follows(old))
                                    })
                                })
                            },
                            current,
                        )
                    })
                    .await?;
            }
        }
        self.state = self.confirm(&request).await?;
        Ok(())
    }

    async fn confirm<A: Action>(&self, request: &A) -> Result<ProfilePhotoState, SendError> {
        let job = self.job.clone();
        let database = self.database.clone();
        let claim = request.photo_claim();
        let evidence = self
            .scope
            .store(move |db, p, _| {
                db.visual_job_evidence(p, &job, &database, numeric(&claim), |other| {
                    claim.as_ref().is_none_or(|c| c.conflicts(other))
                })
            })
            .await?;
        writer(&self.scope, actor(&self.scope)?)?;
        if self.job.response.is_empty() && evidence.is_none() {
            if self.job.state == S::ActionCanceled
                && self.job.revision == 1
                && self.job.last_outcome.is_none()
            {
                return Ok(ProfilePhotoState::Canceled);
            }
            if self.job.state == S::Rejected
                && self.job.revision > 0
                && self.job.last_outcome.as_ref().is_some_and(|failure| {
                    !failure.unknown_outcome
                        && failure.code == crate::ErrorCode::AlreadyExists as i32
                })
            {
                // A rejected binding is terminal for this input. It grants no selector.
                return Ok(ProfilePhotoState::Failed);
            }
        }
        Ok(retained(&self.job, request, evidence.as_deref())?.0)
    }

    pub fn state(&self) -> ProfilePhotoState {
        self.state
    }
    pub fn revision(&self) -> i64 {
        self.job.revision
    }

    /// No remote action. A racing status change requires another inspection.
    pub async fn dismiss(self) -> Result<(), SendError> {
        dismiss_visual(&self.scope, self.job, self.database, self.state).await
    }

    pub async fn discard(self) -> Result<(), SendError> {
        if self.state != ProfilePhotoState::Prepared {
            return Err(SendError::Conflict);
        }
        let _flight = self.scope.flight(&self.job.job_id)?;
        let owner = actor(&self.scope)?;
        let scope = self.scope.clone();
        self.scope
            .store(move |db, p, _| {
                db.discard_prepared_visual(p, &self.job, Some(&self.database), || {
                    writer(&scope, owner).is_ok()
                })
            })
            .await
    }

    pub async fn attempt(self) -> Result<ProfilePhotoState, SendError> {
        self.run(false, false).await
    }
    pub async fn check(self) -> Result<ProfilePhotoState, SendError> {
        self.run(true, false).await
    }
    pub async fn cancel(self) -> Result<ProfilePhotoState, SendError> {
        if self.state == ProfilePhotoState::Prepared {
            let _flight = self.scope.flight(&self.job.job_id)?;
            let owner = actor(&self.scope)?;
            let scope = self.scope.clone();
            self.scope
                .store(move |db, p, _| {
                    db.cancel_prepared_visual(p, &self.job, &self.database, || {
                        writer(&scope, owner).is_ok()
                    })
                })
                .await?;
            return Ok(ProfilePhotoState::Canceled);
        }
        self.run(true, true).await
    }

    async fn run(self, query: bool, cancel: bool) -> Result<ProfilePhotoState, SendError> {
        use ProfilePhotoState::*;
        if query == (self.state == Prepared)
            || self.job.state == S::Rejected
            || (self.job.state == S::ActionCanceled && self.job.response.is_empty())
            || (cancel && !matches!(self.state, Unconfirmed | Pending | Processing))
        {
            return Err(SendError::Conflict);
        }
        let budget = self.scope.client.call_budget(30_000)?;
        // The native executor polls on a small stack. Do not embed four typed
        // dispatch futures in the timeout and foreign continuation frames.
        let work: std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>> = match self.target
        {
            VisualJobTarget::Room(_) => {
                Box::pin(self.execute::<p::EditChatPhotoRequest>(query, cancel))
            }
            VisualJobTarget::Channel(_) => {
                Box::pin(self.execute::<p::EditPhotoRequest>(query, cancel))
            }
            VisualJobTarget::CreateSticker => {
                Box::pin(self.execute::<p::CreateStickerAssetRequest>(query, cancel))
            }
            VisualJobTarget::UpdateSticker { .. } => {
                Box::pin(self.execute::<p::UpdateStickerAssetRequest>(query, cancel))
            }
        };
        wait_for_reply(Some(&budget), work).await
    }

    async fn execute<A: Action>(
        mut self,
        query: bool,
        cancel: bool,
    ) -> Result<ProfilePhotoState, SendError> {
        let generation = self.scope.client.session_generation()?;
        self.scope.check()?;
        if self
            .scope
            .generation
            .as_ref()
            .is_some_and(|g| !Arc::ptr_eq(g, &generation))
        {
            return Err(SendError::ScopeChanged);
        }
        self.scope = self.scope.with_generation(generation);
        let _permit = SEND_ATTEMPTS.try_acquire().map_err(|_| SendError::Busy)?;
        let _flight = self.scope.flight(&self.job.job_id)?;
        let request = original::<A>(&self.job, actor(&self.scope)?)?;
        self.confirm(&request).await?;
        self.scope.check_action()?;
        let token = crate::CancelToken::new();
        let mut guard = CancelOnDrop(Some(token.clone()));
        let result = Box::pin(self.scope.client.sending().run_action::<A>(
            &self.scope,
            self.job,
            query,
            cancel,
            Some(token),
        ))
        .await;
        guard.0 = None;
        self.job = result.map_err(visual::redact_error)?;
        self.confirm(&request).await
    }
}
