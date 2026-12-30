//! Actor-private hints select retained operations, never current photos or assets.
use super::*;
use crate::sending::{actions, actions::Status, Flight, Scope};
use crate::service_catalog::mutation_response::{check_status, exact_fields};
use std::collections::HashMap;
use tinkle_sdk_schema::{
    methods::{
        accountservice as a, channelsservice as c, messagesservice as m, stickersservice as s,
    },
    sync::session_id,
};
use tinkle_sdk_storage::{updates::VisualJobs, OutgoingJob, OutgoingState as S};

pub(super) fn valid_wire(raw: &[u8]) -> bool {
    raw.len() <= 128
        && exact_fields(".tinkle.v1.Update", raw).is_ok()
        && p::Update::decode(raw).is_ok()
}

// An actor key binds one locator. Asset creation and update share a key space.
#[derive(Eq, Hash, PartialEq)]
enum Key {
    Chat(i64),
    Channel(String),
    Profile(String),
    Asset(String),
}

#[derive(Default)]
pub(super) struct Requests(HashMap<Key, (Option<i64>, u64)>);

pub(super) struct Guard {
    scope: Arc<Scope>,
    flights: Vec<Flight>,
    manager: Arc<SyncManager>,
    revision: u64,
}

impl Guard {
    pub(super) fn current(&self) -> bool {
        self.scope.check().is_ok() && self.manager.action_hint_revision() == self.revision
    }
}

impl Requests {
    pub(super) fn chat(&mut self, x: p::ChatPhotoUpdateChanged) -> Result<(), TinkleError> {
        self.add(Key::Chat(x.operation_id), Some(x.chat_id), x.revision)
    }

    pub(super) fn channel(&mut self, x: p::ChannelPhotoUpdateChanged) -> Result<(), TinkleError> {
        self.add(Key::Channel(x.request_id), Some(x.channel_id), x.revision)
    }

    pub(super) fn profile(&mut self, x: p::ProfilePhotoUpdateChanged) -> Result<(), TinkleError> {
        self.add(Key::Profile(x.request_id), None, x.revision)
    }

    pub(super) fn asset(&mut self, x: p::AssetChangeChanged) -> Result<(), TinkleError> {
        self.add(Key::Asset(x.request_id), x.asset_id, x.revision)
    }

    fn add(&mut self, key: Key, id: Option<i64>, revision: u64) -> Result<(), TinkleError> {
        let valid = match &key {
            Key::Chat(op) => *op > 0,
            Key::Channel(uuid) | Key::Profile(uuid) | Key::Asset(uuid) => session_id(uuid),
        };
        if !valid || id.is_some_and(|n| n <= 0) || revision == 0 {
            return Err(invalid());
        }
        if let Some((original, minimum)) = self.0.get_mut(&key) {
            if *original != id {
                return Err(invalid());
            }
            *minimum = (*minimum).max(revision);
        } else if self.0.len() < LIMIT as usize {
            self.0.insert(key, (id, revision));
        } else {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) async fn reconcile(
        self,
        client: &Client,
        pass: &Pass,
        pos: Position,
        applied: &mut Applied,
    ) -> Result<(Position, Option<Guard>), TinkleError> {
        if self.0.is_empty() {
            return Ok((pos, None));
        }
        let owner = client.check_owner_read(None)?;
        let scope = loop {
            match Scope::capture(client).await {
                // The caller's page timeout bounds this wait. No status RPC has been sent.
                Err(crate::SendError::Busy) => {
                    sleep(Duration::from_millis(5)).await;
                    client.check_owner_read(Some(owner))?;
                }
                result => break result.map_err(|_| invalid())?,
            }
        };
        let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
        if pass.principal != format!("user:{owner}")
            || scope.cache_incarnation() != pass.incarnation
            || generation
                .account_incarnation
                .get()
                .is_some_and(|&cache| cache != pass.incarnation)
        {
            return Err(invalid());
        }
        let deployment = client.recipient_deployment().await?;
        let original = pass.clone();
        let namespace = client.cloud_namespace.clone();
        // Selection runs under the recipient socket and cursor fences, without
        // taking a second permit from the process-wide sending pool.
        let source = client.enrollment_trust().await.outbox_namespace();
        let caller = client.background_clone();
        let selected_scope = scope.clone();
        let (mut pos, mut writes, reads, deployment) = client
            .cloud_db(move |db| {
                if source != namespace {
                    return Err(StorageError::CacheScopeChanged);
                }
                selected_scope
                    .check()
                    .map_err(|_| StorageError::CacheScopeChanged)?;
                caller
                    .check_owner_read(Some(owner))
                    .map_err(|_| StorageError::CacheScopeChanged)?;
                let writes = pos.visual_jobs(db, &original, &deployment, &source, profile_uuid)?;
                let reads = self.select(db, &original, &source)?;
                pos.check_sender_scope(db, &original, &deployment)?;
                Ok((pos, writes, reads, deployment))
            })
            .await?;
        let manager = client.live_mgr().await?;
        let mut guard = Guard {
            scope,
            flights: Vec::new(),
            revision: manager.action_hint_revision(),
            manager,
        };
        let mut remaining = 2 * 1024 * 1024;
        for (index, mut read) in reads.into_iter().enumerate() {
            // Another lookup can hold the page while a later job is discarded.
            // Recheck the selected row, never reselect by a possibly reused local ID.
            if index != 0 && !matches!(read.selector, Selector::Profile { .. }) {
                let original = pass.clone();
                let deployment = deployment.clone();
                (pos, read) = client
                    .cloud_db(move |db| {
                        pos.check_sender_scope(db, &original, &deployment)?;
                        if read.selector.evidence(db, &original.principal, &read.job)? != read.known
                        {
                            return Err(StorageError::IntentConflict);
                        }
                        Ok((pos, read))
                    })
                    .await?;
            }
            client.check_owner_read(Some(owner))?;
            if !guard.current() {
                return Err(invalid());
            }
            guard.flights.push(
                guard
                    .scope
                    .flight(&read.job.job_id)
                    .map_err(|_| invalid())?,
            );
            let wire = read.selector.read(client).await?;
            if !guard.current() || wire.len() > remaining {
                return Err(invalid());
            }
            remaining -= wire.len();
            read.apply(&mut writes, snapshot(&wire)?, owner)?;
        }
        client.check_owner_read(Some(owner))?;
        applied.visual = Some(writes);
        Ok((pos, Some(guard)))
    }

    fn select(self, db: &Storage, pass: &Pass, source: &str) -> Result<Vec<Lookup>, StorageError> {
        use StorageError::IntentConflict;
        let mut selected = Vec::new();
        let mut seen = HashSet::new();
        let user = &pass.principal;
        for row in db.list_outgoing(user, source)? {
            if row.state == S::ActionPrepared
                || !self.0.keys().any(|key| {
                    matches!(
                        (key, row.method.as_str()),
                        (Key::Chat(_), m::EDIT_CHAT_PHOTO)
                            | (Key::Channel(_), c::EDIT_PHOTO)
                            | (Key::Profile(_), a::SET_PROFILE_PHOTO)
                            | (
                                Key::Asset(_),
                                s::CREATE_STICKER_ASSET | s::UPDATE_STICKER_ASSET
                            )
                    )
                })
            {
                continue;
            }
            let job = db
                .outgoing(user, source, &row.job_id)?
                .ok_or(IntentConflict)?;
            if matches!(
                job.method.as_str(),
                s::CREATE_STICKER_ASSET | s::UPDATE_STICKER_ASSET
            ) {
                let keys = tinkle_sdk_schema::wire::retained_asset_keys(&job.method, &job.payload)
                    .map_err(|_| IntentConflict)?;
                if !keys
                    .iter()
                    .any(|id| self.0.contains_key(&Key::Asset((*id).into())))
                {
                    continue;
                }
            }
            if job.cache_incarnation != pass.incarnation
                || job.revision <= 0
                || job.revision != row.revision
                || job.method != row.method
                || job.state != row.state
                || job.target_key != row.target_key
                || job.payload.len() > 262144
                || job.response.len() > 16384
            {
                return Err(IntentConflict);
            }
            let selector = Selector::original(&job, user).map_err(|_| IntentConflict)?;
            let (key, locator) = selector.identity();
            let Some(&(id, minimum)) = self.0.get(&key) else {
                continue;
            };
            if id != locator || !seen.insert(key) {
                return Err(IntentConflict);
            }
            let known = selector.evidence(db, user, &job)?;
            if known.as_ref().is_some_and(|v| v.len() > 16384)
                || job.response.is_empty()
                    != matches!(job.state, S::ActionDispatching | S::ActionUnconfirmed)
            {
                return Err(IntentConflict);
            }
            selected.push(Lookup {
                job,
                selector,
                minimum,
                known,
            });
        }
        // A reservation survives even a never-dispatched discard. It cannot prove
        // the original room or authorize a lookup or checkpoint without the job.
        if selected.len() != self.0.len() {
            return Err(IntentConflict);
        }
        Ok(selected)
    }
}

enum Selector {
    Chat(p::GetChatPhotoUpdateRequest),
    Channel(p::GetPhotoUpdateRequest),
    Profile {
        query: p::GetProfilePhotoUpdateRequest,
        expected: u64,
        main: i64,
        metadata: p::ImageMetadata,
    },
    Asset(p::GetAssetChangeRequest, u64),
}

impl Selector {
    fn evidence(
        &self,
        db: &Storage,
        user: &str,
        job: &OutgoingJob,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        use StorageError::IntentConflict;
        db.check_attachment_lane(user, job, None, None)?;
        match self {
            Self::Chat(q) => {
                let _dispatch = (job.state == S::ActionDispatching)
                    .then(|| db.chat_photo_dispatch_guard(user, q.operation_id))
                    .transpose()?;
                let known = db.check_photo_claim(user, job, |other| {
                    actions::chat_photo::operation_id(other).map_or(true, |id| id == q.operation_id)
                })?;
                actions::chat_photo::retained_request(job, known.as_deref())
                    .map_err(|_| IntentConflict)?;
                Ok(known)
            }
            Self::Channel(q) => {
                let _dispatch = (job.state == S::ActionDispatching)
                    .then(|| db.channel_photo_dispatch_guard(user, &q.request_id))
                    .transpose()?;
                let known = db.check_photo_claim(user, job, |other| {
                    channel_uuid(other).map_or(true, |uuid| uuid == q.request_id)
                })?;
                actions::retained_channel_request(job, known.as_deref())
                    .map_err(|_| IntentConflict)?;
                Ok(known)
            }
            Self::Asset(q, _) => {
                let _dispatch = (job.state == S::ActionDispatching)
                    .then(|| db.asset_dispatch_guard(user, &q.request_id))
                    .transpose()?;
                if job
                    .last_outcome
                    .as_ref()
                    .is_some_and(|outcome| outcome.code == crate::ErrorCode::AlreadyExists as i32)
                {
                    return Err(IntentConflict);
                }
                db.asset_change_evidence(user, job)
            }
            Self::Profile { .. } => db.outgoing_action_evidence(user, &job.source, &job.job_id),
        }
    }

    fn identity(&self) -> (Key, Option<i64>) {
        match self {
            Self::Chat(q) => (Key::Chat(q.operation_id), Some(q.chat_id)),
            Self::Channel(q) => (Key::Channel(q.request_id.clone()), Some(q.channel_id)),
            Self::Profile { query, .. } => (Key::Profile(query.request_id.clone()), None),
            Self::Asset(q, _) => (Key::Asset(q.request_id.clone()), q.asset_id),
        }
    }

    fn original(job: &OutgoingJob, user: &str) -> Result<Self, TinkleError> {
        let bytes = job.payload.as_slice();
        let method = tinkle_sdk_schema::methods::RPC_INVENTORY
            .iter()
            .find(|rpc| rpc.path == job.method)
            .ok_or_else(invalid)?;
        exact_fields(method.input_type, bytes)?;
        actions::validate_direct(&job.method, bytes).map_err(|_| invalid())?;
        let selector = match job.method.as_str() {
            m::EDIT_CHAT_PHOTO => {
                let r = p::EditChatPhotoRequest::decode(bytes).map_err(|_| invalid())?;
                Self::Chat(p::GetChatPhotoUpdateRequest {
                    chat_id: r.chat_id,
                    operation_id: r.operation_id,
                })
            }
            c::EDIT_PHOTO => {
                let r = actions::channel_request(bytes).map_err(|_| invalid())?;
                Self::Channel(p::GetPhotoUpdateRequest {
                    channel_id: r.channel_id,
                    request_id: r.request_id,
                })
            }
            a::SET_PROFILE_PHOTO => {
                let r = p::SetProfilePhotoRequest::decode(bytes).map_err(|_| invalid())?;
                // The original source metadata was checked by validate_direct above.
                let source = r.source.ok_or_else(invalid)?;
                Self::Profile {
                    query: p::GetProfilePhotoUpdateRequest {
                        request_id: r.request_id,
                    },
                    expected: r.expected_revision,
                    main: source.file_id,
                    metadata: source.metadata.ok_or_else(invalid)?,
                }
            }
            s::CREATE_STICKER_ASSET => {
                let r = p::CreateStickerAssetRequest::decode(bytes).map_err(|_| invalid())?;
                Self::Asset(
                    p::GetAssetChangeRequest {
                        request_id: r.request_id,
                        asset_id: None,
                    },
                    0,
                )
            }
            s::UPDATE_STICKER_ASSET => {
                let r = p::UpdateStickerAssetRequest::decode(bytes).map_err(|_| invalid())?;
                Self::Asset(
                    p::GetAssetChangeRequest {
                        request_id: r.request_id,
                        asset_id: Some(r.asset_id),
                    },
                    r.expected_version,
                )
            }
            _ => return Err(invalid()),
        };
        let target = match &selector {
            Self::Chat(q) => format!("target:room:{}", q.chat_id),
            Self::Channel(q) => format!("target:room:{}", q.channel_id),
            _ => format!("target:{user}"),
        };
        if job.target_key != target {
            return Err(invalid());
        }
        Ok(selector)
    }

    async fn read(&self, client: &Client) -> Result<Vec<u8>, TinkleError> {
        let (method, wire) = match self {
            Self::Chat(q) => (
                m::GET_CHAT_PHOTO_UPDATE,
                client.update_rpc(m::GET_CHAT_PHOTO_UPDATE, q).await?,
            ),
            Self::Channel(q) => (
                c::GET_PHOTO_UPDATE,
                client.update_rpc(c::GET_PHOTO_UPDATE, q).await?,
            ),
            Self::Profile { query, .. } => (
                a::GET_PROFILE_PHOTO_UPDATE,
                client
                    .update_rpc(a::GET_PROFILE_PHOTO_UPDATE, query)
                    .await?,
            ),
            Self::Asset(q, _) => (
                s::GET_ASSET_CHANGE,
                client.update_rpc(s::GET_ASSET_CHANGE, q).await?,
            ),
        };
        check_status(method, &wire)?;
        Ok(wire)
    }
}

fn channel_uuid(bytes: &[u8]) -> Result<String, StorageError> {
    use StorageError::IntentConflict;
    exact_fields(".tinkle.v1.EditPhotoRequest", bytes).map_err(|_| IntentConflict)?;
    let request = p::EditPhotoRequest::decode(bytes).map_err(|_| IntentConflict)?;
    (request.channel_id > 0 && session_id(&request.request_id))
        .then_some(request.request_id)
        .ok_or(IntentConflict)
}

fn profile_uuid(bytes: &[u8]) -> Result<String, StorageError> {
    use StorageError::IntentConflict;
    exact_fields(".tinkle.v1.SetProfilePhotoRequest", bytes).map_err(|_| IntentConflict)?;
    let request = p::SetProfilePhotoRequest::decode(bytes).map_err(|_| IntentConflict)?;
    session_id(&request.request_id)
        .then_some(request.request_id)
        .ok_or(IntentConflict)
}

fn profile_thumbnail_fits(main: &p::ImageMetadata, thumbnail: &p::Thumbnail) -> bool {
    let (w, h) = (u64::from(thumbnail.width), u64::from(thumbnail.height));
    let (mw, mh) = (u64::from(main.width), u64::from(main.height));
    if !(1..=160).contains(&w) || !(1..=160).contains(&h) || w > mw || h > mh || w * h >= mw * mh {
        return false;
    }
    // Match the profile owner: scale by the main's long axis and round the short
    // axis to the nearest whole pixel, retaining one pixel for very thin images.
    if mw >= mh {
        h == ((w * mh + mw / 2) / mw).max(1)
    } else {
        w == ((h * mw + mh / 2) / mh).max(1)
    }
}

#[test]
fn profile_thumbnail_dimensions_follow_rounded_fit() {
    for (mw, mh, width, height, fits) in [
        (1, 1, 1, 1, false),
        (400, 200, 160, 80, true),
        (400, 200, 162, 81, false),
        (5, 3, 3, 2, true),
        (3, 5, 2, 3, true),
        (5, 3, 3, 1, false),
        (4096, 1, 160, 1, true),
        (1, 4096, 1, 160, true),
    ] {
        let main = p::ImageMetadata {
            width: mw,
            height: mh,
            ..Default::default()
        };
        let thumbnail = p::Thumbnail {
            file_id: 2,
            width,
            height,
        };
        assert_eq!(
            profile_thumbnail_fits(&main, &thumbnail),
            fits,
            "{mw}x{mh} main, {width}x{height} thumbnail"
        );
    }
}

// The optional body never enters the receipt or a gallery projection.
fn snapshot(mut wire: &[u8]) -> Result<(&[u8], Option<&[u8]>), TinkleError> {
    let mut status = None;
    let mut body = None;
    while !wire.is_empty() {
        match field(&mut wire)? {
            (1, bytes) if status.is_none() && bytes.len() <= 16384 => status = Some(bytes),
            (2, bytes) if body.is_none() => body = Some(bytes),
            _ => return Err(invalid()),
        }
    }
    Ok((status.ok_or_else(invalid)?, body))
}

struct Lookup {
    job: OutgoingJob,
    selector: Selector,
    minimum: u64,
    known: Option<Vec<u8>>,
}

impl Lookup {
    fn apply(
        self,
        writes: &mut VisualJobs,
        (bytes, body): (&[u8], Option<&[u8]>),
        owner: i64,
    ) -> Result<(), TinkleError> {
        let job = &self.job;
        macro_rules! old {
            ($response:ident, $field:ident) => {
                p::$response::decode(job.response.as_slice())
                    .map_err(|_| invalid())?
                    .$field
            };
        }
        match &self.selector {
            Selector::Chat(_) => {
                let original =
                    p::EditChatPhotoRequest::decode(&*job.payload).map_err(|_| invalid())?;
                if let Some(raw) = body {
                    let photo = p::ChatPhoto::decode(raw).map_err(|_| invalid())?;
                    let status = p::ChatPhotoUpdate::decode(bytes).map_err(|_| invalid())?;
                    actions::chat_photo::check_photo(Some(&original), &status, &photo)
                        .map_err(|_| invalid())?;
                }
                self.reduce(
                    writes,
                    bytes,
                    old!(EditChatPhotoResponse, photo_update),
                    |v| actions::chat_photo::bound(&original, v),
                    |v| {
                        p::EditChatPhotoResponse {
                            success: v.state == 3,
                            photo_update: Some(v),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    },
                )
            }
            Selector::Channel(q) => {
                let original = p::EditPhotoRequest::decode(&*job.payload).map_err(|_| invalid())?;
                let main = match original.photo.as_ref().and_then(|v| v.input.as_ref()) {
                    Some(p::chat_photo_source::Input::FileId(id)) => *id,
                    Some(p::chat_photo_source::Input::Photo(source)) => source.file_id,
                    _ => return Err(invalid()),
                };
                if let Some(raw) = body {
                    exact_fields(".tinkle.v1.ChatPhoto", raw)?;
                    let photo = p::ChatPhoto::decode(raw).map_err(|_| invalid())?;
                    let status = p::ChannelPhotoUpdate::decode(bytes).map_err(|_| invalid())?;
                    actions::chat_photo::check_channel_photo(Some(&original), &status, &photo)
                        .map_err(|_| invalid())?;
                }
                self.reduce(
                    writes,
                    bytes,
                    old!(EditPhotoResponse, photo_update),
                    |v: &p::ChannelPhotoUpdate| {
                        v.channel_id == q.channel_id
                            && v.request_id == q.request_id
                            && v.photo_id != Some(main)
                    },
                    |v| {
                        p::EditPhotoResponse {
                            success: v.state == 3,
                            photo_update: Some(v),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    },
                )
            }
            Selector::Profile {
                query,
                expected,
                main,
                metadata,
            } => {
                let status = p::ProfilePhotoUpdate::decode(bytes).map_err(|_| invalid())?;
                if let Some(body) = body {
                    exact_fields(".tinkle.v1.ProfilePhoto", body)?;
                    let photo = p::ProfilePhoto::decode(body).map_err(|_| invalid())?;
                    if status.state != 3
                        || status.reference_withheld != Some(false)
                        || !actions::profile_receipt::valid_photo_identity(&photo)
                        || status.photo_id != Some(photo.photo_id)
                        || photo.user_id != owner
                        || photo.file_id != *main
                        // Returned main metadata is immutable and must match the validated source.
                        || photo.metadata.as_ref() != Some(metadata)
                        || photo.representation_revision == Some(0)
                    {
                        return Err(invalid());
                    }
                    tinkle_sdk_schema::representations::validate_thumbnail(
                        photo.file_id,
                        photo.thumbnail.as_ref(),
                    )
                    .map_err(|_| invalid())?;
                    if photo
                        .thumbnail
                        .as_ref()
                        .is_some_and(|t| !profile_thumbnail_fits(metadata, t))
                        || photo.inline_preview.is_some_and(|v| {
                            crate::media::validate_tiny_preview(&v.jpeg).ok()
                                != Some((v.width, v.height))
                        })
                    {
                        return Err(invalid());
                    }
                }
                self.reduce(
                    writes,
                    bytes,
                    old!(SetProfilePhotoResponse, photo_update),
                    |v: &p::ProfilePhotoUpdate| {
                        v.request_id == query.request_id
                            && v.photo_id != Some(*main)
                            // Selecting an already-selected entry does not advance the gallery.
                            && (v.state != 3 || v.gallery_revision >= *expected)
                    },
                    |v| {
                        p::SetProfilePhotoResponse {
                            gallery_revision: v.gallery_revision,
                            photo_update: Some(v),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    },
                )
            }
            Selector::Asset(q, expected) => {
                let metadata_only = q.asset_id.is_some()
                    && p::UpdateStickerAssetRequest::decode(&*job.payload)
                        .map_err(|_| invalid())?
                        .source
                        .is_none();
                if let Some(raw) = body {
                    exact_fields(".tinkle.v1.StickerView", raw)?;
                    let view = p::StickerView::decode(raw).map_err(|_| invalid())?;
                    let status = p::AssetChange::decode(bytes).map_err(|_| invalid())?;
                    actions::check_asset_view(&job.method, &job.payload, owner, &status, &view)
                        .map_err(|_| invalid())?;
                }
                self.reduce(
                    writes,
                    bytes,
                    if q.asset_id.is_some() {
                        old!(UpdateStickerAssetResponse, asset_change)
                    } else {
                        old!(CreateStickerAssetResponse, asset_change)
                    },
                    |v: &p::AssetChange| {
                        v.request_id == q.request_id
                            && v.asset_id == q.asset_id
                            && v.accepted.as_ref().is_none_or(|r| {
                                r.asset_version > *expected
                                    || metadata_only && r.asset_version == *expected
                            })
                    },
                    |v| {
                        if q.asset_id.is_some() {
                            p::UpdateStickerAssetResponse {
                                asset_change: Some(v),
                                ..Default::default()
                            }
                            .encode_to_vec()
                        } else {
                            p::CreateStickerAssetResponse {
                                asset_change: Some(v),
                                ..Default::default()
                            }
                            .encode_to_vec()
                        }
                    },
                )
            }
        }
    }

    fn reduce<T: Status>(
        &self,
        writes: &mut VisualJobs,
        bytes: &[u8],
        old: Option<T>,
        bound: impl Fn(&T) -> bool,
        receipt: impl Fn(T) -> Vec<u8>,
    ) -> Result<(), TinkleError> {
        let status = T::decode(bytes).map_err(|_| invalid())?;
        status.validate().map_err(|_| invalid())?;
        if status.revision() < self.minimum || !bound(&status) {
            return Err(invalid());
        }
        let mut evidence = status.clone();
        if let Some(known) = self.known.as_deref() {
            let prior = T::decode(known).map_err(|_| invalid())?;
            prior.validate().map_err(|_| invalid())?;
            if prior.encode_to_vec() != known || !bound(&prior) || !status.follows(&prior) {
                return Err(invalid());
            }
            evidence.remember_disclosed(&prior);
        }
        if let Some(prior) = old {
            prior.validate().map_err(|_| invalid())?;
            if state(prior.state())? != self.job.state
                || !bound(&prior)
                || !evidence.follows(&prior)
                || receipt(prior.clone()) != self.job.response
            {
                return Err(invalid());
            }
            evidence.remember_disclosed(&prior);
        } else if !self.job.response.is_empty() || self.known.is_some() {
            return Err(invalid());
        }
        evidence.validate().map_err(|_| invalid())?;
        let next = state(status.state())?;
        let response = receipt(status);
        let evidence = evidence.encode_to_vec();
        if self.job.method == a::SET_PROFILE_PHOTO {
            writes
                .stage_profile(
                    self.job.clone(),
                    next,
                    response,
                    self.known.clone(),
                    evidence,
                )
                .map_err(|_| invalid())?;
        } else if self.job.method == m::EDIT_CHAT_PHOTO {
            writes
                .stage_chat_photo(
                    self.job.clone(),
                    next,
                    response,
                    self.known.clone(),
                    evidence,
                    |bytes| {
                        actions::chat_photo::operation_id(bytes)
                            .map_err(|_| StorageError::IntentConflict)
                    },
                )
                .map_err(|_| invalid())?;
        } else if self.job.method == c::EDIT_PHOTO {
            writes
                .stage_channel_photo(
                    self.job.clone(),
                    next,
                    response,
                    self.known.clone(),
                    evidence,
                    channel_uuid,
                )
                .map_err(|_| invalid())?;
        } else {
            writes
                .stage_asset(
                    self.job.clone(),
                    next,
                    response,
                    self.known.clone(),
                    evidence,
                )
                .map_err(|_| invalid())?;
        }
        Ok(())
    }
}

fn state(value: i32) -> Result<S, TinkleError> {
    match value {
        1 => Ok(S::ActionPending),
        2 => Ok(S::ActionProcessing),
        3 => Ok(S::ActionSucceeded),
        4 => Ok(S::ActionFailed),
        5 => Ok(S::ActionCanceled),
        _ => Err(invalid()),
    }
}
