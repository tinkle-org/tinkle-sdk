//! Two foreground attachment send lanes per target. Status projection and legacy adoption do not dial.
use super::*;
use crate::liveness::LiveGeneration;
use actions::Status;
use std::collections::HashSet;
use tinkle_sdk_storage::attachment_outbox::{Import, SELECTOR_ONLY};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Media,
    Sticker,
}

pub enum Command {
    Inspect,
    Query,
    Retry,
    Cancel,
}

/// Local operation identity and options, never the signed send keys or a message body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentSnapshot {
    pub operation_id: String,
    pub revision: i64,
    pub state: OutgoingState,
    pub can_retry: bool,
}

impl From<OutgoingJob> for AttachmentSnapshot {
    fn from(job: OutgoingJob) -> Self {
        Self {
            operation_id: job.job_id,
            revision: job.revision,
            state: job.state,
            can_retry: job.state == OutgoingState::ActionPrepared && job.method != SELECTOR_ONLY,
        }
    }
}

/// Identity imported from the exact protected-store account, not a send request.
pub struct LegacySelector {
    pub id: String,
    pub keys: Vec<i64>,
    pub asset: Option<i64>,
}

const MEDIA: &str = "/tinkle.v1.MessagesService/SendMedia";
const ALBUM: &str = "/tinkle.v1.MessagesService/SendAlbum";

impl LegacySelector {
    fn valid(&self, lane: Lane) -> bool {
        self.id.len() == 36
            && tinkle_sdk_schema::sync::session_id(&self.id.to_ascii_lowercase())
            && (1..=10).contains(&self.keys.len())
            && !self.keys.contains(&0)
            && self.keys.iter().collect::<HashSet<_>>().len() == self.keys.len()
            && match lane {
                Lane::Media => self.asset.is_none(),
                Lane::Sticker => self.keys.len() == 1 && self.asset.is_some_and(|n| n > 0),
            }
    }
    fn matches(&self, target: p::Target, method: &str, bytes: &[u8]) -> bool {
        if tinkle_sdk_schema::wire::validate_request(method, bytes).is_err() {
            return false;
        }
        let source = |s: Option<p::MediaSource>| match s.and_then(|v| v.media) {
            Some(p::media_source::Media::Photo(_) | p::media_source::Media::Video(_)) => {
                self.asset.is_none()
            }
            Some(p::media_source::Media::Sticker(s)) => {
                self.asset.is_some()
                    && self.asset == s.asset_id
                    && s.asset_version.is_some_and(|v| v > 0)
            }
            _ => false,
        };
        match method {
            MEDIA => p::SendMediaRequest::decode(bytes).is_ok_and(|r| {
                r.target == Some(target)
                    && r.schedule_date.is_none()
                    && self.keys == [r.idempotency_key]
                    && source(r.media)
            }),
            ALBUM => p::SendAlbumRequest::decode(bytes).is_ok_and(|r| {
                r.target == Some(target)
                    && r.schedule_date.is_none()
                    && self.keys.len() > 1
                    && r.items
                        .iter()
                        .map(|i| i.idempotency_key)
                        .eq(self.keys.iter().copied())
                    && r.items.into_iter().all(|i| source(i.media))
            }),
            _ => false,
        }
    }
}

struct Context {
    scope: Arc<Scope>,
    lane: String,
    target: p::Target,
    target_key: String,
}

/// The background status reader may query retained sends of the current enrollment, never dispatch them.
pub(super) async fn enrollment_prefix(scope: &Scope) -> Option<String> {
    let trust_source = scope.client.trust_source.read().await;
    let crate::TrustSource::Returning { trust, enrollment } = &*trust_source else {
        return None;
    };
    let owner = enrollment.active_user_id.filter(|v| *v > 0)?;
    if scope.principal != format!("user:{owner}") || scope.source != trust.outbox_namespace() {
        return None;
    }
    let (handle, epoch) = enrollment.binding();
    let mut hash = Sha256::new();
    hash.update(handle);
    hash.update(epoch.to_be_bytes());
    Some(format!("{:x}:", hash.finalize()))
}
impl Context {
    async fn adopt(
        &self,
        selector: LegacySelector,
        receipt_only: bool,
        inventory: Option<Lane>,
    ) -> Result<(), SendError> {
        let incarnation = self.scope.incarnation;
        let target = self.target;
        let key = self.target_key.clone();
        let lane = self.lane.clone();
        self.scope
            .store(move |db, p, s| {
                let import = Import {
                    id: &selector.id,
                    target: &key,
                    lane: &lane,
                    keys: &selector.keys,
                    asset: selector.asset,
                    incarnation,
                };
                let validate = |m: &str, b: &[u8]| selector.matches(target, m, b);
                if let Some(lane) = inventory {
                    db.admit_attachment_import(p, s, import, receipt_only, validate, |m, b| {
                        inventory_conflicts(lane, m, b)
                    })
                } else {
                    db.commit_attachment(p, s, import, receipt_only, validate)
                }
            })
            .await
    }
    // An offline album may be prepared locally, but never dispatched on a
    // connection installed during a store wait. Pin online attempts before capture.
    async fn capture_album(
        client: &Client,
        owner: i64,
        target: p::Target,
    ) -> Result<Self, SendError> {
        let Some(generation) = album_generation(client)? else {
            return Self::capture(client, owner, target, Lane::Media).await;
        };
        let caller = client.for_session_generation(generation);
        let c = Self::capture(&caller, owner, target, Lane::Media).await?;
        check_album_authority(client, c.scope.generation.as_ref())?;
        Ok(c)
    }

    async fn capture(
        client: &Client,
        owner: i64,
        target: p::Target,
        lane: Lane,
    ) -> Result<Self, SendError> {
        crate::services::validate_target(Some(&target))?;
        let mut scope = Scope::capture(client).await?;
        if scope.principal != format!("user:{owner}") {
            return Err(SendError::NoPrincipal);
        }
        let prefix = enrollment_prefix(&scope)
            .await
            .ok_or(SendError::NoPrincipal)?;
        scope.check()?;
        client.transfer_application_fence()?;
        let lane = format!(
            "{prefix}{}",
            match lane {
                Lane::Media => "media",
                Lane::Sticker => "sticker",
            }
        );
        let target_key = tinkle_sdk_schema::sync::target_key_for(
            target.kind.as_ref().ok_or(SendError::InvalidRequest)?,
        );
        Arc::get_mut(&mut scope)
            .ok_or(SendError::Conflict)?
            .attachment_lane = Some(lane.clone());
        Ok(Self {
            scope,
            lane,
            target,
            target_key,
        })
    }

    async fn current(&self) -> Result<Option<(OutgoingJob, Vec<i64>)>, SendError> {
        let lane = self.lane.clone();
        let target = self.target_key.clone();
        self.scope
            .store(move |db, p, s| {
                let Some((id, keys)) = db.attachment_pointer(p, s, &target, &lane)? else {
                    return Ok(None);
                };
                let job = db
                    .outgoing(p, s, &id)?
                    .ok_or(tinkle_sdk_storage::StorageError::IntentConflict)?;
                Ok(Some((job, keys)))
            })
            .await
    }
}

fn album_generation(client: &Client) -> Result<Option<Arc<LiveGeneration>>, SendError> {
    let generation = client.bound_send_generation().or_else(|| {
        client
            .session_state
            .generation()
            .filter(|g| g.open.load(Ordering::SeqCst))
    });
    check_album_authority(client, generation.as_ref())?;
    Ok(generation)
}

fn inventory_conflicts(lane: Lane, method: &str, bytes: &[u8]) -> bool {
    match method {
        ALBUM => lane == Lane::Media,
        SELECTOR_ONLY => true,
        MEDIA => p::SendMediaRequest::decode(bytes).map_or(true, |r| {
            match r.media.and_then(|v| v.media) {
                Some(p::media_source::Media::Photo(_) | p::media_source::Media::Video(_)) => {
                    lane == Lane::Media
                }
                Some(p::media_source::Media::Sticker(_)) => lane == Lane::Sticker,
                None => true,
                _ => false,
            }
        }),
        _ => false,
    }
}

pub(super) fn check_album_authority(
    client: &Client,
    generation: Option<&Arc<LiveGeneration>>,
) -> Result<(), SendError> {
    if generation.is_some_and(|g| {
        !client.session_state.active_on(g)
            || client.is_locally_suspended()
            || client.retirement.has_pending_loss()
    }) {
        return Err(SendError::ScopeChanged);
    }
    Ok(())
}

impl Sending<'_> {
    /// Native PNG import for a sticker. A retry uses the original upload key and exact bytes.
    pub async fn upload_sticker_image(
        &self,
        owner: i64,
        key: String,
        bytes: Vec<u8>,
        cancel: crate::CancelToken,
    ) -> Result<(i64, u32, u32), SendError> {
        if !tinkle_sdk_schema::sync::session_id(&key) {
            return Err(SendError::InvalidRequest);
        }
        let scope = Scope::capture(self.client).await?;
        if scope.principal != format!("user:{owner}") || enrollment_prefix(&scope).await.is_none() {
            return Err(SendError::ScopeChanged);
        }
        let caller = scope
            .caller()
            .for_session_generation(self.client.session_generation()?);
        caller.check_owner_read(Some(owner))?;
        let permit = SEND_WORKERS.try_acquire().map_err(|_| SendError::Busy)?;
        let ((width, height), bytes) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            crate::media::sticker_dimensions(&bytes).map(|size| (size, bytes))
        })
        .await
        .map_err(|_| SendError::Storage)??;
        let mut params = crate::UploadParams::new(key, bytes.len());
        params.processing_intent = Some(p::MediaProcessingIntent::Image);
        params.mime_type = Some("image/png".into());
        params.sha256 = Some(crate::sha256(&bytes).to_vec());
        let file = tokio::select! {biased;
            _=cancel.cancelled()=>return Err(SendError::Media(crate::media::MediaError::Cancelled)),
            result=Box::pin(caller.upload_bytes(params,bytes))=>result?,
        };
        caller.check_owner_read(Some(owner))?;
        if file
            .mime_type
            .as_deref()
            .is_some_and(|mime| mime != "image/png")
        {
            return Err(SendError::InvalidRequest);
        }
        Ok((file.file_id, width, height))
    }

    /// A trusted inventory capture predates handoff. Absence is meaningful only for
    /// an independently attested unused service and a matching SQLite inventory.
    pub async fn admit_attachment_writer(
        &self,
        origin: crate::photo_replacement::ProfilePhotoOrigin<'_>,
        target: p::Target,
        lane: Lane,
        record: Option<&[u8]>,
        receipt_only: bool,
    ) -> Result<(), SendError> {
        let c = Context::capture(self.client, origin.owner, target, lane).await?;
        actions::profile_operation::check_writer_origin(&c.scope, &origin).await?;
        if let Some(bytes) = record {
            #[derive(prost::Message)]
            struct Selector {
                #[prost(string, tag = "1")]
                id: String,
                #[prost(int64, repeated, packed = "false", tag = "2")]
                keys: Vec<i64>,
                #[prost(int64, optional, tag = "3")]
                asset: Option<i64>,
            }
            if bytes.len() > 256 {
                return Err(SendError::InvalidRequest);
            }
            let held = Selector::decode(bytes).map_err(|_| SendError::InvalidRequest)?;
            if held.encode_to_vec() != bytes {
                return Err(SendError::Conflict);
            }
            let selector = LegacySelector {
                id: held.id,
                keys: held.keys,
                asset: held.asset,
            };
            if !selector.valid(lane) {
                return Err(SendError::InvalidRequest);
            }
            return c.adopt(selector, receipt_only, Some(lane)).await;
        } else if receipt_only {
            return Err(SendError::Conflict);
        }
        let incarnation = c.scope.incarnation;
        c.scope
            .store(move |db, p, s| {
                db.check_attachment_inventory(p, s, &c.target_key, incarnation, |m, b| {
                    inventory_conflicts(lane, m, b)
                })
            })
            .await
    }

    pub async fn local_attachment(
        &self,
        owner: i64,
        target: p::Target,
        lane: Lane,
    ) -> Result<Option<AttachmentSnapshot>, SendError> {
        let context = Context::capture(self.client, owner, target, lane).await?;
        let current = context.current().await?;
        context.scope.check()?;
        Ok(current.map(|(job, _)| job.into()))
    }

    pub async fn send_prepared_attachments(
        &self,
        owner: i64,
        target: p::Target,
        keys: Vec<String>,
    ) -> Result<AttachmentSnapshot, SendError> {
        let context = Context::capture_album(self.client, owner, target).await?;
        let sources = Self::prepared_sources(&context.scope, keys).await?;
        if !sources.iter().all(|source| {
            matches!(
                source.media,
                Some(p::media_source::Media::Photo(_) | p::media_source::Media::Video(_))
            )
        }) {
            return Err(SendError::InvalidRequest);
        }
        self.submit_chat_sources(context, sources, true).await
    }

    /// A successful return acknowledges durable ownership, even if an earlier import already settled.
    pub async fn adopt_chat_selector(
        &self,
        owner: i64,
        target: p::Target,
        lane: Lane,
        selector: LegacySelector,
    ) -> Result<(), SendError> {
        if !selector.valid(lane) {
            return Err(SendError::InvalidRequest);
        }
        let c = Context::capture(self.client, owner, target, lane).await?;
        c.adopt(selector, false, None).await
    }

    /// Submit prepared native photo/video sources, preserving album order.
    pub async fn send_chat_media(
        &self,
        owner: i64,
        target: p::Target,
        sources: Vec<p::MediaSource>,
    ) -> Result<OutgoingState, SendError> {
        if !(1..=10).contains(&sources.len())
            || !sources.iter().all(|s| {
                matches!(
                    s.media,
                    Some(p::media_source::Media::Photo(_) | p::media_source::Media::Video(_))
                )
            })
        {
            return Err(SendError::InvalidRequest);
        }
        let c = if sources.len() > 1 {
            Context::capture_album(self.client, owner, target).await?
        } else {
            Context::capture(self.client, owner, target, Lane::Media).await?
        };
        Ok(self.submit_chat_sources(c, sources, false).await?.state)
    }

    /// Resolve only the selected catalog version before freezing its request.
    pub async fn send_chat_sticker(
        &self,
        owner: i64,
        target: p::Target,
        asset: i64,
        version: u64,
    ) -> Result<OutgoingState, SendError> {
        Ok(self
            .submit_sticker(owner, target, asset, version, false)
            .await?
            .state)
    }

    pub(crate) async fn submit_sticker(
        &self,
        owner: i64,
        target: p::Target,
        asset: i64,
        version: u64,
        require_new: bool,
    ) -> Result<AttachmentSnapshot, SendError> {
        if asset <= 0 || version == 0 {
            return Err(SendError::InvalidRequest);
        }
        let c = Context::capture(self.client, owner, target, Lane::Sticker).await?;
        if let Some((job, _)) = c.current().await? {
            if !terminal(job.state) {
                return if require_new {
                    Err(SendError::Conflict)
                } else {
                    Ok(job.into())
                };
            }
        }
        let caller = c
            .scope
            .caller()
            .for_session_generation(self.client.session_generation()?);
        let lookup = SEND_ATTEMPTS.try_acquire().map_err(|_| SendError::Busy)?;
        let mut assets = caller
            .stickers()
            .get_sticker_assets(p::GetStickerAssetsRequest {
                kind: 1,
                references: vec![p::AssetReference {
                    asset_id: asset,
                    asset_version: version,
                }],
                ..Default::default()
            })
            .await?
            .assets;
        drop(lookup);
        let v = assets
            .pop()
            .filter(|v| {
                assets.is_empty()
                    && v.id == asset
                    && v.asset_version == version
                    && v.kind == 1
                    && v.metadata.is_some()
            })
            .ok_or(SendError::InvalidRequest)?;
        let source = p::MediaSource {
            media: Some(p::media_source::Media::Sticker(p::StickerSource {
                file_id: v.file_id,
                metadata: v.metadata,
                asset_id: Some(asset),
                asset_version: Some(version),
                ..Default::default()
            })),
        };
        let snapshot = self
            .submit_chat_sources(c, vec![source], require_new)
            .await?;
        if snapshot.state == OutgoingState::ActionSucceeded {
            let _ = caller
                .stickers()
                .save_recent_sticker(p::SaveRecentStickerRequest {
                    sticker_id: asset,
                    ..Default::default()
                })
                .await;
        }
        Ok(snapshot)
    }

    async fn submit_chat_sources(
        &self,
        c: Context,
        mut sources: Vec<p::MediaSource>,
        require_new: bool,
    ) -> Result<AttachmentSnapshot, SendError> {
        let current = c.current().await?;
        if sources.len() > 1 {
            check_album_authority(self.client, c.scope.generation.as_ref())?;
        }
        if let Some((job, _)) = current {
            if !terminal(job.state) {
                return if require_new {
                    Err(SendError::Conflict)
                } else {
                    Ok(job.into())
                };
            }
        }
        let target = Some(c.target);
        let req = if sources.len() == 1 {
            OutgoingRequest::Media(p::SendMediaRequest {
                target,
                media: sources.pop(),
                ..Default::default()
            })
        } else {
            OutgoingRequest::Album(p::SendAlbumRequest {
                target,
                items: sources
                    .into_iter()
                    .map(|s| p::AlbumItem {
                        media: Some(s),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
        };
        let id = format!("attachment:{}", idempotency_key()? as u64);
        let job = self
            .enqueue_scoped(&c.scope, id, req, false, Some(c.lane))
            .await?;
        let id = job.job_id.clone();
        attempt(self, &c.scope, job).await?;
        Ok(c.scope.read_job(id).await?.into())
    }

    /// Inspect is strictly local. Retry dispatches prepared work only; uncertain work requires query/cancel.
    pub async fn chat_attachment(
        &self,
        owner: i64,
        target: p::Target,
        lane: Lane,
        command: Command,
    ) -> Result<Option<OutgoingState>, SendError> {
        self.attachment_at(owner, target, lane, command, None).await
    }

    /// Apply only the action displayed for this exact operation. An old panel
    /// cannot cancel a new member of the same attachment lane.
    pub async fn attachment_at(
        &self,
        owner: i64,
        target: p::Target,
        lane: Lane,
        command: Command,
        displayed: Option<(&str, i64)>,
    ) -> Result<Option<OutgoingState>, SendError> {
        // The durable lane can also hold a single send. Only a prepared album
        // consumes this proof, captured before looking up the job.
        let original = if lane == Lane::Media && matches!(command, Command::Retry) {
            album_generation(self.client)
        } else {
            Ok(None)
        };
        let socket = self
            .client
            .bound_send_generation()
            .or_else(|| self.client.session_state.generation());
        let mut c = Context::capture(self.client, owner, target, lane).await?;
        let Some((job, keys)) = c.current().await? else {
            return if displayed.is_some() {
                Err(SendError::Conflict)
            } else {
                Ok(None)
            };
        };
        if displayed.is_some_and(|(id, revision)| id != job.job_id || revision != job.revision) {
            return Err(SendError::Conflict);
        }
        if matches!(command, Command::Inspect) || terminal(job.state) {
            return Ok(Some(job.state));
        }
        let state = match command {
            Command::Retry
                if job.state == OutgoingState::ActionPrepared && job.method != SELECTOR_ONLY =>
            {
                if job.method == ALBUM {
                    match original? {
                        Some(g) => attempt(self, &c.scope.with_generation(g), job).await?,
                        None => job.state,
                    }
                } else {
                    attempt(self, &c.scope, job).await?
                }
            }
            Command::Retry | Command::Inspect => return Err(SendError::Conflict),
            Command::Query if job.state == OutgoingState::ActionPrepared => job.state,
            Command::Cancel if job.state == OutgoingState::ActionPrepared => {
                c.scope
                    .store(move |db, p, _| db.cancel_prepared_attachment(p, &job, &c.lane))
                    .await?;
                OutgoingState::ActionCanceled
            }
            Command::Query | Command::Cancel => {
                c.scope = c
                    .scope
                    .with_generation(socket.ok_or(SendError::ScopeChanged)?);
                c.scope.check_action()?;
                let _permit = SEND_ATTEMPTS.try_acquire().map_err(|_| SendError::Busy)?;
                let cancel = matches!(command, Command::Cancel);
                if job.method == SELECTOR_ONLY {
                    query_selector(&c, job, &keys, cancel).await?
                } else {
                    self.recover_in_scope(&c.scope, job.job_id, cancel, None, Some(&[MEDIA, ALBUM]))
                        .await?
                        .state
                }
            }
        };
        Ok(Some(state))
    }
}

fn terminal(s: OutgoingState) -> bool {
    matches!(
        s,
        OutgoingState::ActionSucceeded
            | OutgoingState::ActionFailed
            | OutgoingState::ActionCanceled
    )
}

async fn attempt(
    sending: &Sending<'_>,
    scope: &Arc<Scope>,
    job: OutgoingJob,
) -> Result<OutgoingState, SendError> {
    let album = job.method == ALBUM;
    if album {
        if scope.generation.is_none() {
            return Ok(job.state);
        }
        check_album_authority(sending.client, scope.generation.as_ref())?;
    }
    let id = job.job_id;
    match sending
        .resume_scoped(
            scope.clone(),
            id.clone(),
            SendRetry::Never,
            None,
            Some(job.revision),
        )
        .await
    {
        Ok(job) => {
            if album {
                check_album_authority(sending.client, scope.generation.as_ref())?;
            }
            Ok(job.state)
        }
        Err(SendError::Rpc(_)) => scope
            .store(move |db, p, s| db.outgoing(p, s, &id))
            .await?
            .map(|j| j.state)
            .ok_or(SendError::NotFound),
        Err(e) => Err(e),
    }
}

/// With only a selector, no branch can invoke SendMedia/SendAlbum. Validate the full ordered
/// receipt, not just the first key used to address the server's operation.
async fn query_selector(
    c: &Context,
    mut job: OutgoingJob,
    keys: &[i64],
    cancel: bool,
) -> Result<OutgoingState, SendError> {
    let target = Some(c.target);
    let _flight = c.scope.flight(&job.job_id)?;
    let idempotency_key = *keys.first().ok_or(SendError::Storage)?;
    let scope = c.scope.clone();
    let caller = scope.caller();
    let budget = caller.call_budget(30_000)?;
    let (status, delivery) = if cancel {
        actions::ActionReply::capture_command(
            &scope,
            tinkle_sdk_schema::methods::messagesservice::CANCEL_SEND,
            &budget,
            &crate::CancelToken::new(),
        )
        .await?
        .cancel_send(
            p::CancelSendRequest {
                target,
                idempotency_key,
            },
            keys,
        )
        .await?
    } else {
        let status = caller
            .messages()
            .get_send_status(
                p::GetSendStatusRequest {
                    target,
                    idempotency_key,
                },
                None,
            )
            .await?
            .send_status
            .ok_or(SendError::InvalidRequest)?;
        (status, None)
    };
    let commit = scope.commit_action(&mut job, |job, known| {
        scope.check_action()?;
        status.validate()?;
        if !actions::send_bound(&status, target, keys) || cancel && status.state == 1 {
            return Err(SendError::InvalidRequest);
        }
        let old = (!job.response.is_empty())
            .then(|| p::SendStatus::decode(job.response.as_slice()))
            .transpose()
            .map_err(|_| SendError::Storage)?;
        actions::reduce_status(&status, old, known, false, |s| s.encode_to_vec())
    });
    let committed = actions::wait_for_reply(cancel.then_some(&budget), commit).await;
    actions::Delivery::resolve(delivery, committed).await?;
    scope.check_action()?;
    Ok(job.state)
}
