//! An explicit media read binds the application reference before opening a file.
//! Only the trusted renderer consumes the resulting single-use source.
use super::{disk, transfer_error, DiskArtifact, TransferScope};
use crate::{
    cache_read::closed, client::PublicationFile, publications::Kind,
    service_catalog::mutation_response::exact_fields, CancelToken, ChatId, Client, TinkleError,
};
use prost::Message;
use rand::RngCore;
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tinkle_sdk_schema::{
    methods::{accountservice, stickersservice},
    proto::{self as p, file_access_context::Reference},
};
use tokio::time::Instant;

/// The same file in different resources never shares an authorization decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaReference {
    Message { chat: ChatId, message_id: i64 },
    ProfilePhoto { user_id: i64, photo_id: i64 },
    RoomPhoto { room_id: i64, photo_id: i64 },
    Sticker { asset_id: i64, version: u64 },
    Daily { daily_id: i64, file_id: i64 },
    Post { post_id: i64, file_id: i64 },
}

#[derive(PartialEq)]
struct Source {
    reference: Reference,
    file_id: i64,
    revision: Option<u64>,
    body_revision: Option<i64>,
    video: bool,
}

fn unavailable() -> TinkleError {
    transfer_error("media is unavailable")
}

impl Source {
    fn image(
        reference: Reference,
        file_id: i64,
        revision: Option<u64>,
        thumbnail: Option<&p::Thumbnail>,
    ) -> Result<Self, TinkleError> {
        // Frozen entries omit the independent output revision; never invent one.
        if file_id <= 0 || revision == Some(0) {
            return Err(unavailable());
        }
        tinkle_sdk_schema::representations::validate_thumbnail(file_id, thumbnail)
            .map_err(|_| unavailable())?;
        Ok(Self {
            reference,
            file_id,
            revision,
            body_revision: None,
            video: false,
        })
    }
    async fn message(
        caller: &Client,
        owner: i64,
        chat: ChatId,
        message_id: i64,
    ) -> Result<Self, TinkleError> {
        use p::{media::Media, media_attribute::Kind};
        let Some(message) = caller.media_message(owner, chat, message_id).await? else {
            return Err(unavailable());
        };
        if message.call_summary.is_some() {
            return Err(unavailable());
        }
        tinkle_sdk_schema::representations::validate_message_representations(&message)
            .map_err(|_| unavailable())?;
        let (file_id, revision, video) = match message.media.and_then(|m| m.media) {
            Some(Media::Photo(photo)) => (photo.file_id, photo.representation_revision, false),
            Some(Media::Document(document)) => {
                let [attribute] = document.attributes.as_slice() else {
                    return Err(unavailable());
                };
                let video = match attribute.kind {
                    Some(Kind::Video(_)) => true,
                    Some(Kind::Sticker(_) | Kind::Image(_)) => false,
                    _ => return Err(unavailable()),
                };
                (document.file_id, document.representation_revision, video)
            }
            _ => return Err(unavailable()),
        };
        if file_id <= 0 {
            return Err(unavailable());
        }
        Ok(Self {
            reference: Reference::Message(p::MessageFileReference {
                target: message.target,
                message_id,
            }),
            file_id,
            revision,
            body_revision: message.body_revision,
            video,
        })
    }
}

async fn image(
    caller: &Client,
    owner: i64,
    reference: MediaReference,
) -> Result<Source, TinkleError> {
    match reference {
        MediaReference::ProfilePhoto { user_id, photo_id } if user_id > 0 && photo_id > 0 => {
            let own = user_id == owner;
            let bytes = caller
                .call_raw(
                    accountservice::GET_PROFILE_PHOTOS,
                    p::GetProfilePhotosRequest {
                        user_id: (!own).then_some(user_id),
                    }
                    .encode_to_vec(),
                    5000,
                )
                .await?;
            exact_fields(".tinkle.v1.GetProfilePhotosResponse", &bytes)?;
            let response =
                p::GetProfilePhotosResponse::decode(&*bytes).map_err(|_| unavailable())?;
            let selected = response.selected_photo_id.ok_or_else(unavailable)?;
            let mut seen = std::collections::HashSet::new();
            if response.photos.len() > 10
                || selected < 0
                || (own && response.gallery_revision.is_none_or(|r| r == 0))
                || (!own
                    && (response.gallery_revision.is_some()
                        || response.photos.len() != 1
                        || selected != photo_id))
                || response.photos.iter().any(|p| {
                    p.user_id != user_id
                        || p.photo_id <= 0
                        || p.file_id <= 0
                        || !seen.insert(p.photo_id)
                })
                || (selected != 0 && !seen.contains(&selected))
            {
                return Err(unavailable());
            }
            let photo = response
                .photos
                .iter()
                .find(|p| p.photo_id == photo_id)
                .ok_or_else(unavailable)?;
            Source::image(
                Reference::ProfilePhoto(p::ProfilePhotoReference { user_id, photo_id }),
                photo.file_id,
                photo.representation_revision,
                photo.thumbnail.as_ref(),
            )
        }
        MediaReference::RoomPhoto { room_id, photo_id } if room_id > 0 && photo_id > 0 => {
            let room = crate::representation_refresh::current_photo_room(caller, room_id)
                .await
                .map_err(|_| unavailable())?;
            let photo = room
                .photo
                .filter(|photo| photo.photo_id == photo_id)
                .ok_or_else(unavailable)?;
            Source::image(
                Reference::ChatPhoto(p::ChatPhotoReference {
                    chat_id: room_id,
                    photo_id,
                }),
                photo.file_id,
                photo.representation_revision,
                photo.thumbnail.as_ref(),
            )
        }
        MediaReference::Sticker { asset_id, version } if asset_id > 0 && version > 0 => {
            let bytes = caller
                .call_raw(
                    stickersservice::GET_STICKER_ASSETS,
                    p::GetStickerAssetsRequest {
                        references: vec![p::AssetReference {
                            asset_id,
                            asset_version: version,
                        }],
                        ..Default::default()
                    }
                    .encode_to_vec(),
                    5000,
                )
                .await?;
            exact_fields(".tinkle.v1.GetStickerAssetsResponse", &bytes)?;
            let response =
                p::GetStickerAssetsResponse::decode(&*bytes).map_err(|_| unavailable())?;
            let [asset] = response.assets.as_slice() else {
                return Err(unavailable());
            };
            if asset.id != asset_id
                || asset.asset_version != version
                || asset.owner_id <= 0
                || !matches!(
                    (asset.kind, asset.fallback_text.len()),
                    (1, 0) | (2, 1..=64)
                )
            {
                return Err(unavailable());
            }
            Source::image(
                Reference::StickerAsset(p::StickerAssetReference {
                    asset_id,
                    asset_version: version,
                }),
                asset.file_id,
                asset.representation_revision,
                asset.thumbnail.as_ref(),
            )
        }
        _ => Err(unavailable()),
    }
}

struct Access {
    owner: i64,
    scope: Arc<TransferScope>,
    reference: MediaReference,
    source: Source,
    publication: Option<PublicationFile>,
    revisions: ([u64; 2], u64, u64),
}

impl Access {
    async fn revisions(scope: &TransferScope) -> Result<([u64; 2], u64, u64), TinkleError> {
        let g = &scope.generation;
        Ok((
            g.account_updates.revision(),
            g.sticker_catalog.load(Ordering::SeqCst),
            scope.client.live_mgr().await?.action_hint_revision(),
        ))
    }

    async fn capture(
        client: &Client,
        owner: i64,
        reference: MediaReference,
    ) -> Result<Self, TinkleError> {
        let scope = TransferScope::capture(client).await?;
        let caller = scope.caller();
        caller.check_owner_read(Some(owner))?;
        if caller.sqlite_storage().is_none() {
            return Err(unavailable());
        }
        let revisions = Self::revisions(&scope).await?;
        let mut publication = None;
        let source = match reference {
            MediaReference::Message { chat, message_id } if message_id > 0 => {
                Source::message(&caller, owner, chat, message_id).await?
            }
            MediaReference::Daily {
                daily_id: item,
                file_id,
            }
            | MediaReference::Post {
                post_id: item,
                file_id,
            } => {
                let (kind, r) = if matches!(reference, MediaReference::Daily { .. }) {
                    (Kind::Daily, Reference::DailyId(item))
                } else {
                    (Kind::Post, Reference::PostId(item))
                };
                let proof = caller.publication_file(owner, kind, item, file_id).await?;
                let source = Source {
                    reference: r,
                    file_id,
                    revision: Some(proof.revision),
                    body_revision: None,
                    video: proof.video,
                };
                publication = Some(proof);
                source
            }
            _ => image(&caller, owner, reference).await?,
        };
        let mut access = Self {
            scope,
            owner,
            reference,
            source,
            publication,
            revisions,
        };
        access.check().await?;
        Ok(access)
    }

    async fn check(&mut self) -> Result<(), TinkleError> {
        let caller = self.scope.caller();
        caller.check_owner_read(Some(self.owner))?;
        if let MediaReference::Message { chat, message_id } = self.reference {
            if Source::message(&caller, self.owner, chat, message_id).await? != self.source {
                return Err(unavailable());
            }
        }
        let db = caller.sqlite_storage().ok_or_else(closed)?;
        let principal = self.scope.principal.clone();
        if crate::cache_read::read_db(move || db.cache_principal_incarnation(&principal)).await?
            != self.scope.incarnation
        {
            return Err(closed());
        }
        // A withdrawal can arrive while the cache read is queued.
        if let Some(publication) = self.publication.as_mut() {
            publication.check().await?;
        } else if !matches!(self.reference, MediaReference::Message { .. })
            && self.revisions != Self::revisions(&self.scope).await?
        {
            return Err(unavailable());
        }
        caller.check_owner_read(Some(self.owner))?;
        self.scope.check()
    }

    async fn fetch(
        &mut self,
        preview: bool,
        cancel: &CancelToken,
    ) -> Result<Arc<DiskArtifact>, TinkleError> {
        let caller = self.scope.caller();
        let mut downloads = caller.download_manager();
        downloads.preview = preview;
        downloads.representation = self.source.revision;
        if preview {
            downloads.set_cache_dir(None);
        } else {
            if self.publication.is_some() {
                return Err(unavailable());
            }
            let db = caller.sqlite_storage().ok_or_else(closed)?;
            let p = self.scope.principal.clone();
            let root = crate::cache_read::read_db(move || db.preparation_directory(&p)).await?;
            downloads.set_cache_dir(Some(root.join("downloads").join(&self.scope.namespace)));
        }
        let context = Some(p::FileAccessContext {
            reference: Some(self.source.reference),
        });
        let file = downloads
            .download_artifact(
                self.source.file_id,
                context,
                cancel,
                false,
                self.scope.clone(),
            )
            .await?;
        self.scope
            .authorize_delivery(self.source.file_id, context, &file, cancel)
            .await?;
        self.check().await?;
        Ok(file)
    }
}

/// Keep this object in the native runtime that requested it. A URI is usable once on that object.
pub struct MediaLease {
    uri: String,
    video: bool,
    size: u64,
    expires: Instant,
    publication_deadline: Option<Instant>,
    sticker_access: Option<tokio::sync::watch::Receiver<()>>,
    file: Mutex<Option<Arc<DiskArtifact>>>,
    access: tokio::sync::Mutex<Access>,
    claimed: AtomicBool,
    waiting: AtomicBool,
    retired: CancelToken,
}

impl MediaLease {
    pub fn uri(&self) -> &str {
        &self.uri
    }
    pub fn video(&self) -> bool {
        self.video
    }
    /// Verified size of the private copy created for this lease.
    pub fn size(&self) -> u64 {
        self.size
    }
    pub fn is_current(&self) -> bool {
        !self.retired.is_cancelled()
            && self
                .sticker_access
                .as_ref()
                .is_none_or(|w| !w.has_changed().unwrap_or(true))
            && self.publication_deadline.is_none_or(|t| Instant::now() < t)
            && (self.waiting.load(Ordering::Acquire) || Instant::now() < self.expires)
    }
    pub fn stop(&self) {
        self.retired.cancel();
        self.file.lock().unwrap_or_else(|e| e.into_inner()).take();
        // A claim or waiter holding this lock has its own revocation guard.
        if let Ok(mut access) = self.access.try_lock() {
            access.publication.take();
        }
    }

    /// Only a protected renderer may receive this path. Never forward it to application code.
    pub async fn claim(&self, uri: &str) -> Result<PathBuf, TinkleError> {
        if self.uri != uri
            || !self.is_current()
            || Instant::now() >= self.expires
            || self.claimed.swap(true, Ordering::AcqRel)
        {
            return Err(unavailable());
        }
        let mut guard = RevokeOnDrop(Some(self));
        let mut access = self.access.lock().await;
        let file = self
            .file
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(unavailable)?;
        let path = disk(move || {
            let mut reader = std::fs::File::open(&file.path).map_err(|_| unavailable())?;
            let (size, digest) = super::hash_reader(&mut reader, None)?;
            if size != file.size || digest != file.digest {
                return Err(unavailable());
            }
            Ok(file.path.clone())
        })
        .await?;
        access.check().await?;
        if !self.is_current() || Instant::now() >= self.expires {
            return Err(unavailable());
        }
        guard.0 = None;
        Ok(path)
    }

    /// One waiter spans the renderer's lifetime. Dropping it ends the grant.
    pub async fn wait_for_invalidation(&self) -> Result<(), TinkleError> {
        if !self.claimed.load(Ordering::Acquire)
            || Instant::now() >= self.expires
            || self.waiting.swap(true, Ordering::AcqRel)
        {
            return Err(unavailable());
        }
        let _guard = RevokeOnDrop(Some(self));
        let mut access = self.access.lock().await;
        let caller = access.scope.caller();
        let gone = caller.owner_gone();
        let db = caller.sqlite_storage().ok_or_else(closed)?;
        let mut wake = db.chat_wakes();
        let mut closed = caller.read_scope_closed.subscribe();
        let generation = access.scope.generation.clone();
        let revoked = access.scope.authority.revoked();
        let replaced = caller.retirement.source_changed();
        // Non-message images also depend on read demand that can change
        // before a database commit. Arm every signal before checking its floor.
        let image = matches!(
            access.reference,
            MediaReference::ProfilePhoto { .. }
                | MediaReference::RoomPhoto { .. }
                | MediaReference::Sticker { .. }
        );
        let [mut directory, mut settings] = generation.account_updates.read_wakes();
        let mut catalog = generation.sticker_viewers.subscribe();
        let mut actions = tokio::select! {
            _ = self.retired.cancelled() => return Ok(()),
            _ = generation.closed.cancelled() => return Ok(()),
            result = caller.live_mgr() => match result {
                Ok(manager) => manager.action_wakes(),
                Err(_) => return Ok(()),
            }
        };
        loop {
            wake.borrow_and_update();
            tokio::select! {biased;
                _=self.retired.cancelled()=>return Ok(()),
                result=access.check()=>if result.is_err() { return Ok(()); },
            }
            tokio::select! {
                _=self.retired.cancelled()=>return Ok(()),
                _=gone.cancelled()=>return Ok(()),
                _=revoked.cancelled()=>return Ok(()),
                _=replaced.cancelled()=>return Ok(()),
                _=generation.closed.cancelled()=>return Ok(()),
                _=closed.changed()=>return Ok(()),
                _=async {match access.publication.as_mut(){
                    Some(file)=>file.invalidated().await,
                    None=>std::future::pending().await,
                }}=>return Ok(()),
                _=wake.changed()=>{},
                _=directory.changed(), if image=>{},
                _=settings.changed(), if image=>{},
                _=catalog.changed(), if image=>{},
                _=actions.changed(), if image=>{},
            }
        }
    }
}

struct RevokeOnDrop<'a>(Option<&'a MediaLease>);
impl Drop for RevokeOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(lease) = self.0 {
            lease.stop();
        }
    }
}

// Runtime shutdown must also revoke an active renderer whose waiter is parked.
struct RuntimeLease(std::sync::Weak<MediaLease>);

impl Drop for RuntimeLease {
    fn drop(&mut self) {
        if let Some(lease) = self.0.upgrade() {
            lease.stop();
        }
    }
}

impl Client {
    /// Download a verified copy into protected storage and return its size in bytes.
    /// A local copy cannot authorize another read.
    pub async fn download_media(
        &self,
        owner: i64,
        reference: MediaReference,
        cancel: CancelToken,
    ) -> Result<u64, TinkleError> {
        if matches!(
            reference,
            MediaReference::Daily { .. } | MediaReference::Post { .. }
        ) {
            return Err(unavailable());
        }
        tokio::select! {biased;
            _=cancel.cancelled()=>Err(unavailable()),
            result=async {
                let mut access=Access::capture(self,owner,reference).await?;
                Ok(access.fetch(false,&cancel).await?.size)
            }=>result,
        }
    }

    /// Resolve one explicit viewer intent, never a screen mount, observation or cache miss.
    pub async fn open_media(
        &self,
        owner: i64,
        reference: MediaReference,
        cancel: CancelToken,
    ) -> Result<Arc<MediaLease>, TinkleError> {
        // Arm before even capturing the transfer scope. The item's exact proof
        // checks delivery; this signal also interrupts held ranges and protects
        // the interval before the renderer registers its waiter.
        let generation = self.session_generation()?;
        let closed = generation.closed.clone();
        let sticker_access = matches!(reference, MediaReference::Sticker { .. })
            .then(|| generation.sticker_viewers.subscribe());
        let changes = sticker_access.clone();
        let watch = match reference {
            MediaReference::Daily { daily_id, .. } => {
                Some(self.watch_publication_invalidation(owner, Kind::Daily, daily_id)?)
            }
            MediaReference::Post { post_id, .. } => {
                Some(self.watch_publication_invalidation(owner, Kind::Post, post_id)?)
            }
            _ => None,
        };
        let auth = watch.is_none().then(|| self.subscribe_authorization());
        let mut invalidated = Box::pin(async move {
            if let Some(signal) = watch {
                signal.await;
            } else if let Some(auth) = auth {
                let retired = async {
                    while let Some(state) = auth.next().await {
                        if state.authorization != crate::SessionAuthorization::Active {
                            break;
                        }
                    }
                };
                if let Some(mut changes) = changes {
                    tokio::select! {
                        _ = retired => {},
                        _ = changes.changed() => {},
                    }
                } else {
                    retired.await;
                }
            }
        });
        let (access, file) = tokio::select! {biased;
            _=cancel.cancelled()=>return Err(unavailable()),
            _=closed.cancelled()=>return Err(unavailable()),
            _=&mut invalidated=>return Err(unavailable()),
            result=async {
                let mut access=Access::capture(self,owner,reference).await?;
                let deadline = access.publication.as_ref().and_then(|file| file.deadline);
                let fetch = access.fetch(true, &cancel);
                let file = match deadline {
                    Some(t) => tokio::time::timeout_at(t, fetch).await.map_err(|_| unavailable())??,
                    None => fetch.await?,
                };
                Ok::<_,TinkleError>((access,file))
            }=>result?,
        };
        let mut nonce = [0u8; 16];
        rand::rngs::OsRng
            .try_fill_bytes(&mut nonce)
            .map_err(|_| unavailable())?;
        let publication_deadline = access.publication.as_ref().and_then(|file| file.deadline);
        let uri_deadline = Instant::now() + Duration::from_secs(30);
        let expires = publication_deadline.map_or(uri_deadline, |t| t.min(uri_deadline));
        let lease = Arc::new(MediaLease {
            uri: format!("tinkle-media://{}", super::hex_encode(&nonce)),
            video: access.source.video,
            size: file.size,
            expires,
            publication_deadline,
            sticker_access,
            file: Mutex::new(Some(file)),
            access: tokio::sync::Mutex::new(access),
            retired: CancelToken::new(),
            claimed: AtomicBool::new(false),
            waiting: AtomicBool::new(false),
        });
        let guard = RuntimeLease(Arc::downgrade(&lease));
        let retired = lease.retired.clone();
        tokio::spawn(async move {
            // Claim expiry does not end playback. Keep the original invalidation
            // signal and publication deadline live even while SQLite is busy.
            let expiry = async {
                tokio::time::sleep_until(expires).await;
                if guard.0.upgrade().is_some_and(|lease| lease.is_current()) {
                    match publication_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                }
            };
            tokio::select! {
                _=retired.cancelled()=>{},
                _=closed.cancelled()=>{},
                _=&mut invalidated=>{},
                _=expiry=>{},
            }
            drop(guard);
        });
        Ok(lease)
    }
}

impl Drop for MediaLease {
    fn drop(&mut self) {
        self.retired.cancel();
    }
}
