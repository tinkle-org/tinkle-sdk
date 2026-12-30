//! Durable owning-domain actions. Exact bytes precede dispatch; recovery only queries original keys.
use super::*;
use std::collections::{HashSet, VecDeque};
use std::future::Future;

#[path = "actions/reply.rs"]
mod reply;
pub(crate) use reply::ActionReply;
pub(super) use reply::{wait_for_reply, Delivery};
#[path = "actions/chat_photo.rs"]
pub(crate) mod chat_photo;
#[path = "actions/profile_operation.rs"]
pub(crate) mod profile_operation;
#[path = "actions/profile_receipt.rs"]
pub(crate) mod profile_receipt;
#[path = "actions/send_evidence.rs"]
pub(crate) mod send_evidence;
#[path = "actions/visual.rs"]
mod visual;
pub use visual::VisualAction;

enum PhotoClaim {
    Profile(String),
    Chat(i64),
    Channel(String),
}

impl PhotoClaim {
    fn conflicts(&self, other: &[u8]) -> bool {
        match self {
            Self::Profile(uuid) => profile_receipt::conflicts(other, uuid),
            Self::Chat(id) => chat_photo::operation_id(other).map_or(true, |key| key == *id),
            Self::Channel(id) => tinkle_sdk_schema::wire::channel_photo_keys(other)
                .map_or(true, |ids| ids.contains(&id.as_str())),
        }
    }
}

/// Private static dispatch keeps each owner's request, status and recovery types together.
trait Action: prost::Message + Default + Clone {
    type Status: Status;
    const METHOD: &'static str;
    const GET: &'static str;
    const CANCEL: &'static str;
    const SEND: bool = false;
    /// Validate original bytes before decoding can merge singular fields.
    fn original(bytes: &[u8]) -> Result<Self, SendError> {
        tinkle_sdk_schema::wire::validate_request(Self::METHOD, bytes)
            .map_err(|_| SendError::InvalidRequest)?;
        let request: Self = decode(bytes)?;
        request.validate()?;
        Ok(request)
    }
    fn photo_claim(&self) -> Option<PhotoClaim> {
        None
    }
    fn target(&self, actor: i64) -> p::Target;
    fn validate(&self) -> Result<(), SendError>;
    fn query(&self, cancel: bool) -> Vec<u8>;
    fn submitted(&self, bytes: &[u8]) -> Result<Self::Status, SendError>;
    fn retained_status(
        &self,
        job: &OutgoingJob,
        _known: Option<&[u8]>,
    ) -> Result<Option<Self::Status>, SendError> {
        (!job.response.is_empty())
            .then(|| self.submitted(&job.response))
            .transpose()
    }
    /// Check fresh submission disclosure without treating a stored receipt as a live reply.
    fn submitted_live(&self, bytes: &[u8], _scope: &Scope) -> Result<Self::Status, SendError> {
        self.submitted(bytes)
    }
    fn submission_body_bound(&self, _bytes: &[u8], _status: &Self::Status) -> bool {
        false
    }
    fn queried(&self, bytes: &[u8], cancel: bool) -> Result<Self::Status, SendError>;
    /// Check a network status read, including any domain-specific optional disclosure.
    fn looked_up(&self, bytes: &[u8], _scope: &Scope) -> Result<Self::Status, SendError> {
        crate::service_catalog::mutation_response::check_status(Self::GET, bytes)
            .map_err(|_| SendError::InvalidRequest)?;
        self.queried(bytes, false)
    }
    fn receipt(status: Self::Status) -> Vec<u8>;
    fn bound(&self, status: &Self::Status) -> bool;
    async fn notify_status(&self, _scope: &Scope, _status: &Self::Status) {}
    async fn reconcile(
        &self,
        _scope: &Arc<Scope>,
        _job: &OutgoingJob,
        _status: &Self::Status,
        _token: crate::CancelToken,
    ) -> Result<(), SendError> {
        Ok(())
    }
}

/// Common lifecycle checks do not introduce a public cross-domain operation or selector.
pub(crate) trait Status: prost::Message + Default + Clone + PartialEq {
    fn state(&self) -> i32;
    fn revision(&self) -> u64;
    fn failure(&self) -> i32;
    fn retain_until(&self) -> Option<&prost_types::Timestamp>;
    fn validate_identity(&self) -> bool;
    fn consistent_identity(&self, old: &Self) -> bool;
    fn remember_disclosed(&mut self, old: &Self);
    fn validate(&self) -> Result<(), SendError> {
        let state = self.state();
        let terminal = (3..=5).contains(&state);
        if !(1..=5).contains(&state)
            || self.revision() == 0
            || (if state == 4 {
                !(1..=5).contains(&self.failure())
            } else {
                self.failure() != 0
            })
            || terminal != self.retain_until().is_some()
            || self.retain_until().is_some_and(|t| {
                !(1..=253_402_300_799).contains(&t.seconds)
                    || !(0..1_000_000_000).contains(&t.nanos)
            })
            || !self.validate_identity()
        {
            return Err(SendError::InvalidRequest);
        }
        Ok(())
    }
    fn follows(&self, old: &Self) -> bool {
        if !self.consistent_identity(old) || self.revision() < old.revision() {
            return false;
        }
        if old.state() >= 3 {
            return self.state() == old.state()
                && self.revision() == old.revision()
                && self.failure() == old.failure()
                && self.retain_until() == old.retain_until();
        }
        if self.revision() == old.revision() {
            return self == old;
        }
        self.state() != old.state() && (old.state() == 1 || self.state() >= 3)
    }
}

/// Explicit disclosure decisions are mandatory only for successful identities.
fn disclosed(state: i32, withheld: Option<bool>, id: Option<i64>) -> bool {
    if state != 3 {
        return withheld.is_none() && id.is_none();
    }
    match withheld {
        Some(true) => id.is_none(),
        Some(false) => id.is_some_and(|id| id > 0),
        None => false,
    }
}

macro_rules! status_fields {
    () => {
        fn state(&self) -> i32 {
            self.state
        }
        fn revision(&self) -> u64 {
            self.revision
        }
        fn failure(&self) -> i32 {
            self.failure
        }
        fn retain_until(&self) -> Option<&prost_types::Timestamp> {
            self.retain_until.as_ref()
        }
    };
}

impl Status for p::SendStatus {
    status_fields!();
    fn validate_identity(&self) -> bool {
        if crate::services::validate_target(self.target.as_ref()).is_err()
            || self.idempotency_key == 0
        {
            return false;
        }
        if self.state != 3 {
            return self.accepted.is_empty();
        }
        if !(1..=10).contains(&self.accepted.len())
            || self.accepted[0].idempotency_key != self.idempotency_key
        {
            return false;
        }
        let album = self.accepted.len() > 1;
        let mut keys = HashSet::new();
        let mut messages = HashSet::new();
        let mut album_id = None;
        self.accepted.iter().all(|r| {
            if r.idempotency_key == 0
                || !keys.insert(r.idempotency_key)
                || !disclosed(3, r.reference_withheld, r.message_id)
            {
                return false;
            }
            if r.reference_withheld == Some(true) {
                return r.album_id.is_none();
            }
            if !messages.insert(r.message_id) {
                return false;
            }
            if !album {
                return r.album_id.is_none();
            }
            let Some(id) = r.album_id.filter(|n| *n > 0) else {
                return false;
            };
            if album_id.is_some_and(|old| old != id) {
                return false;
            }
            album_id = Some(id);
            true
        })
    }
    fn consistent_identity(&self, old: &Self) -> bool {
        self.target == old.target
            && self.idempotency_key == old.idempotency_key
            && (old.state != 3
                || (self.accepted.len() == old.accepted.len()
                    && self.accepted.iter().zip(&old.accepted).all(|(a, b)| {
                        a.idempotency_key == b.idempotency_key
                            && (a.reference_withheld != Some(false)
                                || b.reference_withheld != Some(false)
                                || (a.message_id == b.message_id && a.album_id == b.album_id))
                    })))
    }
    fn remember_disclosed(&mut self, old: &Self) {
        if self.state == 3 && old.state == 3 {
            for (new, known) in self.accepted.iter_mut().zip(&old.accepted) {
                if new.reference_withheld == Some(true) && known.reference_withheld == Some(false) {
                    *new = *known;
                }
            }
        }
    }
}

macro_rules! photo_status {
    ($ty:ty, $($key:ident),+) => {
        impl Status for $ty {
            status_fields!();
            fn validate_identity(&self) -> bool { disclosed(self.state, self.reference_withheld, self.photo_id) }
            fn consistent_identity(&self, old: &Self) -> bool {
                $(self.$key == old.$key &&)+
                (self.reference_withheld != Some(false) || old.reference_withheld != Some(false) || self.photo_id == old.photo_id)
            }
            fn remember_disclosed(&mut self,old:&Self) {
                if self.state==3&&old.state==3&&self.reference_withheld==Some(true)&&old.reference_withheld==Some(false) {self.reference_withheld=Some(false);self.photo_id=old.photo_id;}
            }
        }
    };
}
photo_status!(p::ChatPhotoUpdate, chat_id, operation_id);
photo_status!(p::ChannelPhotoUpdate, channel_id, request_id);
impl Status for p::ProfilePhotoUpdate {
    status_fields!();
    fn validate_identity(&self) -> bool {
        disclosed(self.state, self.reference_withheld, self.photo_id)
            && (if self.state == 3 {
                self.gallery_revision > 0
            } else {
                self.gallery_revision == 0
            })
    }
    fn consistent_identity(&self, old: &Self) -> bool {
        self.request_id == old.request_id
            && (old.state != 3 || self.gallery_revision == old.gallery_revision)
            && (self.reference_withheld != Some(false)
                || old.reference_withheld != Some(false)
                || self.photo_id == old.photo_id)
    }
    fn remember_disclosed(&mut self, old: &Self) {
        if self.state == 3
            && old.state == 3
            && self.reference_withheld == Some(true)
            && old.reference_withheld == Some(false)
        {
            self.reference_withheld = Some(false);
            self.photo_id = old.photo_id;
        }
    }
}
impl Status for p::AssetChange {
    status_fields!();
    fn validate_identity(&self) -> bool {
        if self.asset_id.is_some_and(|id| id <= 0) {
            return false;
        }
        if self.state != 3 {
            return self.reference_withheld.is_none() && self.accepted.is_none();
        }
        match self.reference_withheld {
            Some(true) => self.accepted.is_none(),
            Some(false) => self.accepted.as_ref().is_some_and(|r| {
                r.asset_id > 0
                    && r.asset_version > 0
                    && self.asset_id.is_none_or(|id| id == r.asset_id)
            }),
            None => false,
        }
    }
    fn consistent_identity(&self, old: &Self) -> bool {
        self.request_id == old.request_id
            && self.asset_id == old.asset_id
            && (self.reference_withheld != Some(false)
                || old.reference_withheld != Some(false)
                || self.accepted == old.accepted)
    }
    fn remember_disclosed(&mut self, old: &Self) {
        if self.state == 3
            && old.state == 3
            && self.reference_withheld == Some(true)
            && old.reference_withheld == Some(false)
        {
            self.reference_withheld = Some(false);
            self.accepted = old.accepted;
        }
    }
}

/// Decode only bounded application payloads; unknown input fields are checked before storage.
fn decode<M: prost::Message + Default>(bytes: &[u8]) -> Result<M, SendError> {
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(SendError::InvalidRequest);
    }
    M::decode(bytes).map_err(|_| SendError::InvalidRequest)
}

/// The same original target and ordered keys select single sends and atomic albums.
pub(super) fn send_bound(status: &p::SendStatus, target: Option<p::Target>, keys: &[i64]) -> bool {
    status.target == target
        && keys.first() == Some(&status.idempotency_key)
        && (status.state != 3
            || status
                .accepted
                .iter()
                .map(|r| r.idempotency_key)
                .eq(keys.iter().copied()))
}

/// Optional original bodies cannot authorize related users unless they match the receipt.
fn send_bodies_bound(status: &p::SendStatus, messages: &[p::Message]) -> bool {
    messages.is_empty()
        || (status.state == 3
            && messages.len() == status.accepted.len()
            && messages
                .iter()
                .zip(&status.accepted)
                .all(|(body, receipt)| {
                    receipt.reference_withheld == Some(false)
                        && receipt.message_id == Some(body.message_id)
                        && receipt.album_id == body.album_id
                        && status.target == body.target
                        && body.accept_seq.is_some_and(|seq| seq > 0)
                        && body.scheduled_state != p::MessageScheduledState::Pending as i32
                }))
}

macro_rules! send_action {
    ($request:ty, $response:ty, $method:literal, $body:ident, $keys:expr, $validate:expr) => {
        impl Action for $request {
            type Status = p::SendStatus;
            const METHOD: &'static str = concat!("/tinkle.v1.MessagesService/", $method);
            const GET: &'static str = "/tinkle.v1.MessagesService/GetSendStatus";
            const CANCEL: &'static str = "/tinkle.v1.MessagesService/CancelSend";
            const SEND: bool = true;
            fn target(&self, _: i64) -> p::Target {
                self.target.unwrap_or_default()
            }
            fn validate(&self) -> Result<(), SendError> {
                ($validate)(self)
            }
            fn query(&self, cancel: bool) -> Vec<u8> {
                let keys: Vec<i64> = ($keys)(self);
                if cancel {
                    p::CancelSendRequest {
                        target: self.target,
                        idempotency_key: keys[0],
                    }
                    .encode_to_vec()
                } else {
                    p::GetSendStatusRequest {
                        target: self.target,
                        idempotency_key: keys[0],
                    }
                    .encode_to_vec()
                }
            }
            fn submitted(&self, bytes: &[u8]) -> Result<Self::Status, SendError> {
                decode::<$response>(bytes)?
                    .send_status
                    .ok_or(SendError::InvalidRequest)
            }
            fn submission_body_bound(&self, bytes: &[u8], status: &Self::Status) -> bool {
                decode::<$response>(bytes)
                    .is_ok_and(|reply| send_bodies_bound(status, reply.$body.as_slice()))
            }
            fn queried(&self, bytes: &[u8], cancel: bool) -> Result<Self::Status, SendError> {
                if cancel {
                    decode::<p::CancelSendResponse>(bytes)?.send_status
                } else {
                    decode::<p::GetSendStatusResponse>(bytes)?.send_status
                }
                .ok_or(SendError::InvalidRequest)
            }
            fn receipt(status: Self::Status) -> Vec<u8> {
                let mut response = <$response>::default();
                response.send_status = Some(status);
                response.encode_to_vec()
            }
            fn bound(&self, status: &Self::Status) -> bool {
                send_bound(status, self.target, &($keys)(self))
            }
            async fn notify_status(&self, scope: &Scope, status: &Self::Status) {
                notify_send_status(scope, status).await;
            }
            async fn reconcile(
                &self,
                scope: &Arc<Scope>,
                job: &OutgoingJob,
                status: &Self::Status,
                token: crate::CancelToken,
            ) -> Result<(), SendError> {
                reconcile_send(scope, job, status, token).await
            }
        }
    };
}
send_action!(
    p::SendMediaRequest,
    p::SendMediaResponse,
    "SendMedia",
    message,
    |r: &p::SendMediaRequest| vec![r.idempotency_key],
    |r: &p::SendMediaRequest| {
        crate::services::validate_send_media(r)?;
        validate_source(r.media.as_ref())
    }
);
send_action!(
    p::SendAlbumRequest,
    p::SendAlbumResponse,
    "SendAlbum",
    messages,
    |r: &p::SendAlbumRequest| r
        .items
        .iter()
        .map(|i| i.idempotency_key)
        .collect::<Vec<_>>(),
    |r: &p::SendAlbumRequest| {
        OutgoingRequest::Album(r.clone()).encode()?;
        for i in &r.items {
            validate_source(i.media.as_ref())?;
        }
        Ok(())
    }
);

/// Purpose-specific sources retain complete tiny JPEGs and separately uploaded thumbnail IDs.
fn validate_source(source: Option<&p::MediaSource>) -> Result<(), SendError> {
    let (main, preview, thumbnail) = match source.and_then(|s| s.media.as_ref()) {
        Some(p::media_source::Media::Photo(v)) => {
            (v.file_id, v.inline_preview.as_ref(), v.thumbnail.as_ref())
        }
        Some(p::media_source::Media::Video(v)) => {
            (v.file_id, v.inline_preview.as_ref(), v.thumbnail.as_ref())
        }
        Some(p::media_source::Media::Document(v)) => {
            (v.file_id, v.inline_preview.as_ref(), v.thumbnail.as_ref())
        }
        Some(p::media_source::Media::Audio(v)) => {
            (v.file_id, v.inline_preview.as_ref(), v.thumbnail.as_ref())
        }
        Some(p::media_source::Media::Sticker(v)) => {
            return validate_visual(
                v.file_id,
                v.inline_preview.as_ref(),
                v.thumbnail.as_ref(),
                128,
            );
        }
        Some(p::media_source::Media::Voice(v)) if v.file_id > 0 => return Ok(()),
        _ => return Err(SendError::InvalidRequest),
    };
    validate_visual(main, preview, thumbnail, 320)
}

/// Validate declared completed inputs without inferring a grant or measured main facts.
fn validate_visual(
    main: i64,
    preview: Option<&p::InlinePreview>,
    thumbnail: Option<&p::ThumbnailSource>,
    edge: u32,
) -> Result<(), SendError> {
    if main <= 0
        || thumbnail.is_some_and(|v| {
            v.file_id <= 0
                || v.file_id == main
                || v.width == 0
                || v.width > edge
                || v.height == 0
                || v.height > edge
        })
    {
        return Err(SendError::InvalidRequest);
    }
    if let Some(v) = preview {
        if crate::media::validate_tiny_preview(&v.jpeg)? != (v.width, v.height) {
            return Err(SendError::InvalidRequest);
        }
    }
    Ok(())
}

/// New photos may use a completed main shorthand; removal has no asynchronous action.
fn validate_chat_source(source: Option<&p::ChatPhotoSource>) -> Result<(), SendError> {
    match source.and_then(|s| s.input.as_ref()) {
        Some(p::chat_photo_source::Input::FileId(id)) if *id > 0 => Ok(()),
        Some(p::chat_photo_source::Input::Photo(v)) => validate_visual(
            v.file_id,
            v.inline_preview.as_ref(),
            v.thumbnail.as_ref(),
            160,
        ),
        _ => Err(SendError::InvalidRequest),
    }
}

macro_rules! owner_action {
    ($request:ty, $response:ty, $status:ty, $field:ident, $service:literal, $method:literal,
     $get:ident, $get_response:ty, $cancel:ident, $cancel_response:ty,
     $selector:expr, $target:expr, $validate:expr, $bound:expr $(, { $($extra:item)* })?) => {
        impl Action for $request {
            type Status = $status;
            const METHOD: &'static str = concat!("/tinkle.v1.", $service, "/", $method);
            const GET: &'static str = concat!("/tinkle.v1.", $service, "/", stringify!($get));
            const CANCEL: &'static str = concat!("/tinkle.v1.", $service, "/", stringify!($cancel));
            $($($extra)*)?
            fn target(&self, actor: i64) -> p::Target {
                ($target)(self, actor)
            }
            fn validate(&self) -> Result<(), SendError> {
                ($validate)(self)
            }
            fn query(&self, cancel: bool) -> Vec<u8> {
                ($selector)(self, cancel)
            }
            fn submitted(&self, bytes: &[u8]) -> Result<Self::Status, SendError> {
                let response = decode::<$response>(bytes)?;
                response
                    .check_commit(response.$field.as_ref().ok_or(SendError::InvalidRequest)?)?;
                response.$field.ok_or(SendError::InvalidRequest)
            }
            fn queried(&self, bytes: &[u8], cancel: bool) -> Result<Self::Status, SendError> {
                if cancel {
                    decode::<$cancel_response>(bytes)?.$field
                } else {
                    decode::<$get_response>(bytes)?.$field
                }
                .ok_or(SendError::InvalidRequest)
            }
            fn receipt(status: Self::Status) -> Vec<u8> {
                <$response as OwnerReceipt<$status>>::retain(status).encode_to_vec()
            }
            fn bound(&self, status: &Self::Status) -> bool {
                ($bound)(self, status)
            }
        }
    };
}

/// Owning-method receipt envelopes preserve truthful commit flags without retaining stale bodies.
trait OwnerReceipt<S>: prost::Message {
    fn retain(status: S) -> Self;
    fn check_commit(&self, _: &S) -> Result<(), SendError> {
        Ok(())
    }
}
impl OwnerReceipt<p::ChatPhotoUpdate> for p::EditChatPhotoResponse {
    fn check_commit(&self, status: &p::ChatPhotoUpdate) -> Result<(), SendError> {
        (self.success == (status.state == 3))
            .then_some(())
            .ok_or(SendError::InvalidRequest)
    }
    fn retain(status: p::ChatPhotoUpdate) -> Self {
        Self {
            success: status.state == 3,
            photo_update: Some(status),
            updates: vec![],
        }
    }
}
impl OwnerReceipt<p::ChannelPhotoUpdate> for p::EditPhotoResponse {
    fn check_commit(&self, status: &p::ChannelPhotoUpdate) -> Result<(), SendError> {
        (self.success == (status.state == 3))
            .then_some(())
            .ok_or(SendError::InvalidRequest)
    }
    fn retain(status: p::ChannelPhotoUpdate) -> Self {
        Self {
            success: status.state == 3,
            photo_update: Some(status),
            updates: vec![],
        }
    }
}
impl OwnerReceipt<p::ProfilePhotoUpdate> for p::SetProfilePhotoResponse {
    fn check_commit(&self, status: &p::ProfilePhotoUpdate) -> Result<(), SendError> {
        (self.gallery_revision == status.gallery_revision)
            .then_some(())
            .ok_or(SendError::InvalidRequest)
    }
    fn retain(status: p::ProfilePhotoUpdate) -> Self {
        Self {
            gallery_revision: status.gallery_revision,
            photo: None,
            photo_update: Some(status),
            updates: vec![],
        }
    }
}
impl OwnerReceipt<p::AssetChange> for p::CreateStickerAssetResponse {
    fn retain(status: p::AssetChange) -> Self {
        Self {
            asset: None,
            asset_change: Some(status),
            updates: vec![],
        }
    }
}
impl OwnerReceipt<p::AssetChange> for p::UpdateStickerAssetResponse {
    fn retain(status: p::AssetChange) -> Self {
        Self {
            asset: None,
            asset_change: Some(status),
            updates: vec![],
        }
    }
}
pub(crate) fn channel_request(bytes: &[u8]) -> Result<p::EditPhotoRequest, SendError> {
    tinkle_sdk_schema::sync::validate_action_selector(p::EditPhotoRequest::METHOD, bytes)
        .map_err(|_| SendError::InvalidRequest)?;
    let request: p::EditPhotoRequest = decode(bytes)?;
    request.validate()?;
    Ok(request)
}

pub(crate) fn retained_channel_request(
    job: &OutgoingJob,
    known: Option<&[u8]>,
) -> Result<p::EditPhotoRequest, SendError> {
    let request = channel_request(&job.payload)?;
    if job.method != p::EditPhotoRequest::METHOD
        || job.target_key != format!("target:room:{}", request.channel_id)
    {
        return Err(SendError::Conflict);
    }
    request.retained_status(job, known)?;
    Ok(request)
}

owner_action!(
    p::EditPhotoRequest,
    p::EditPhotoResponse,
    p::ChannelPhotoUpdate,
    photo_update,
    "ChannelsService",
    "EditPhoto",
    GetPhotoUpdate,
    p::GetPhotoUpdateResponse,
    CancelPhotoUpdate,
    p::CancelPhotoUpdateResponse,
    |r: &p::EditPhotoRequest, cancel| if cancel {
        p::CancelPhotoUpdateRequest {
            channel_id: r.channel_id,
            request_id: r.request_id.clone(),
        }
        .encode_to_vec()
    } else {
        p::GetPhotoUpdateRequest {
            channel_id: r.channel_id,
            request_id: r.request_id.clone(),
        }
        .encode_to_vec()
    },
    |r: &p::EditPhotoRequest, _| room(r.channel_id),
    |r: &p::EditPhotoRequest| {
        if r.channel_id <= 0 || !uuid(&r.request_id) {
            return Err(SendError::InvalidRequest);
        }
        validate_chat_source(r.photo.as_ref())
    },
    |r: &p::EditPhotoRequest, s: &p::ChannelPhotoUpdate| r.channel_id == s.channel_id
        && r.request_id == s.request_id
        && s.photo_id
            .is_none_or(|id| match r.photo.as_ref().and_then(|v| v.input.as_ref()) {
                Some(p::chat_photo_source::Input::FileId(main)) => *main != id,
                Some(p::chat_photo_source::Input::Photo(main)) => main.file_id != id,
                _ => false,
            }),
    {
        fn original(bytes: &[u8]) -> Result<Self, SendError> {
            channel_request(bytes)
        }

        fn photo_claim(&self) -> Option<PhotoClaim> {
            Some(PhotoClaim::Channel(self.request_id.clone()))
        }

        fn looked_up(&self, bytes: &[u8], _scope: &Scope) -> Result<Self::Status, SendError> {
            crate::service_catalog::mutation_response::exact_fields(
                ".tinkle.v1.GetPhotoUpdateResponse",
                bytes,
            )
            .map_err(|_| SendError::InvalidRequest)?;
            let response: p::GetPhotoUpdateResponse = decode(bytes)?;
            let status = response.photo_update.ok_or(SendError::InvalidRequest)?;
            if let Some(photo) = response.photo {
                chat_photo::check_channel_photo(Some(self), &status, &photo)?;
            }
            Ok(status)
        }

        fn retained_status(
            &self,
            job: &OutgoingJob,
            known: Option<&[u8]>,
        ) -> Result<Option<Self::Status>, SendError> {
            if job
                .last_outcome
                .as_ref()
                .is_some_and(|v| v.code == crate::ErrorCode::AlreadyExists as i32)
            {
                return Err(SendError::Conflict);
            }
            let (_, status) = profile_operation::retained(job, self, known)?;
            if status
                .as_ref()
                .is_some_and(|v| Self::receipt(v.clone()) != job.response)
            {
                return Err(SendError::Conflict);
            }
            Ok(status)
        }
    }
);
macro_rules! asset_action {
    ($request:ty, $response:ty, $method:literal, $asset:expr, $validate:expr, $accepted:expr) => {
        owner_action!(
            $request,
            $response,
            p::AssetChange,
            asset_change,
            "StickersService",
            $method,
            GetAssetChange,
            p::GetAssetChangeResponse,
            CancelAssetChange,
            p::CancelAssetChangeResponse,
            |r: &$request, cancel| if cancel {
                p::CancelAssetChangeRequest {
                    request_id: r.request_id.clone(),
                    asset_id: ($asset)(r),
                }
                .encode_to_vec()
            } else {
                p::GetAssetChangeRequest {
                    request_id: r.request_id.clone(),
                    asset_id: ($asset)(r),
                }
                .encode_to_vec()
            },
            |_: &$request, actor| user(actor),
            $validate,
            |r: &$request, s: &p::AssetChange| r.request_id == s.request_id
                && ($asset)(r) == s.asset_id
                && ($accepted)(r, s),
            {
                fn original(bytes: &[u8]) -> Result<Self, SendError> {
                    tinkle_sdk_schema::sync::validate_action_selector(Self::METHOD, bytes)
                        .map_err(|_| SendError::InvalidRequest)?;
                    let request: Self = decode(bytes)?;
                    request.validate()?;
                    Ok(request)
                }
                fn submitted_live(
                    &self,
                    bytes: &[u8],
                    scope: &Scope,
                ) -> Result<Self::Status, SendError> {
                    let response: $response = decode(bytes)?;
                    let status = response.asset_change.ok_or(SendError::InvalidRequest)?;
                    if let Some(view) = response.asset {
                        check_asset_view(
                            Self::METHOD,
                            &self.encode_to_vec(),
                            actor(scope)?,
                            &status,
                            &view,
                        )?;
                    }
                    Ok(status)
                }
                fn looked_up(
                    &self,
                    bytes: &[u8],
                    scope: &Scope,
                ) -> Result<Self::Status, SendError> {
                    crate::service_catalog::mutation_response::exact_fields(
                        ".tinkle.v1.GetAssetChangeResponse",
                        bytes,
                    )
                    .map_err(|_| SendError::InvalidRequest)?;
                    let response: p::GetAssetChangeResponse = decode(bytes)?;
                    let status = response.asset_change.ok_or(SendError::InvalidRequest)?;
                    if let Some(view) = response.asset {
                        check_asset_view(
                            Self::METHOD,
                            &self.encode_to_vec(),
                            actor(scope)?,
                            &status,
                            &view,
                        )?;
                    }
                    Ok(status)
                }
            }
        );
    };
}
asset_action!(
    p::CreateStickerAssetRequest,
    p::CreateStickerAssetResponse,
    "CreateStickerAsset",
    |_: &p::CreateStickerAssetRequest| None,
    |r: &p::CreateStickerAssetRequest| {
        if !uuid(&r.request_id)
            || !matches!(r.kind, 1 | 2)
            || (if r.kind == 2 {
                r.fallback_text.is_empty() || r.fallback_text.len() > 64
            } else {
                !r.fallback_text.is_empty()
            })
        {
            return Err(SendError::InvalidRequest);
        }
        validate_asset(r.source.as_ref(), r.kind)
    },
    |_: &p::CreateStickerAssetRequest, _: &p::AssetChange| true
);
asset_action!(
    p::UpdateStickerAssetRequest,
    p::UpdateStickerAssetResponse,
    "UpdateStickerAsset",
    |r: &p::UpdateStickerAssetRequest| Some(r.asset_id),
    |r: &p::UpdateStickerAssetRequest| {
        if !uuid(&r.request_id)
            || r.asset_id <= 0
            || r.expected_version == 0
            || (r.source.is_none() && r.fallback_text.is_none())
            || r.fallback_text.as_ref().is_some_and(|v| v.len() > 64)
        {
            return Err(SendError::InvalidRequest);
        }
        if r.source.is_some() {
            validate_asset(r.source.as_ref(), 0)?;
        }
        Ok(())
    },
    |r: &p::UpdateStickerAssetRequest, s: &p::AssetChange| s
        .accepted
        .as_ref()
        .is_none_or(|a| a.asset_version > r.expected_version
            || r.source.is_none() && a.asset_version == r.expected_version)
);

/// An asset body is optional current disclosure, not the original selector.
pub(crate) fn check_asset_view(
    method: &str,
    original: &[u8],
    owner: i64,
    status: &p::AssetChange,
    view: &p::StickerView,
) -> Result<(), SendError> {
    let accepted = status.accepted.ok_or(SendError::InvalidRequest)?;
    let (kind, source, fallback) = match method {
        p::CreateStickerAssetRequest::METHOD => {
            let r: p::CreateStickerAssetRequest = decode(original)?;
            (Some(r.kind), r.source, Some(r.fallback_text))
        }
        p::UpdateStickerAssetRequest::METHOD => {
            let r: p::UpdateStickerAssetRequest = decode(original)?;
            (None, r.source, r.fallback_text)
        }
        _ => return Err(SendError::InvalidRequest),
    };
    if status.state != 3
        || status.reference_withheld != Some(false)
        || view.owner_id != owner
        || view.file_id <= 0
        || view.id != accepted.asset_id
        || view.asset_version != accepted.asset_version
        || !matches!((view.kind, view.fallback_text.len()), (1, 0) | (2, 1..=64))
        || kind.is_some_and(|k| k != view.kind)
        || fallback.is_some_and(|f| f != view.fallback_text)
        || view.representation_revision == Some(0)
        || source.is_some_and(|s| {
            s.file_id != view.file_id || view.metadata.is_some() && view.metadata != s.metadata
        })
        || !crate::sending::direct::stickers::valid_media(view)
    {
        return Err(SendError::InvalidRequest);
    }
    Ok(())
}

fn validate_asset(source: Option<&p::StickerAssetSource>, kind: i32) -> Result<(), SendError> {
    crate::services::asset(source, kind)?;
    let s = source.ok_or(SendError::InvalidRequest)?;
    validate_visual(
        s.file_id,
        s.inline_preview.as_ref(),
        s.thumbnail.as_ref(),
        128,
    )
}

/// Existing typed mutations validate the same source/key rules; removal stays synchronous.
pub(crate) fn validate_direct(method: &str, bytes: &[u8]) -> Result<(), SendError> {
    match method {
        p::SetProfilePhotoRequest::METHOD => decode::<p::SetProfilePhotoRequest>(bytes)?.validate(),
        p::CreateStickerAssetRequest::METHOD => {
            decode::<p::CreateStickerAssetRequest>(bytes)?.validate()
        }
        p::UpdateStickerAssetRequest::METHOD => {
            let r = decode::<p::UpdateStickerAssetRequest>(bytes)?;
            if r.source.is_some() || !r.request_id.is_empty() {
                r.validate()
            } else {
                Ok(())
            }
        }
        p::EditChatPhotoRequest::METHOD => chat_photo::direct_request(bytes).map(|_| ()),
        _ => Ok(()),
    }
}
fn uuid(id: &str) -> bool {
    tinkle_sdk_schema::sync::session_id(id)
}
fn room(id: i64) -> p::Target {
    p::Target {
        kind: Some(p::target::Kind::ChatId(id)),
    }
}
fn user(id: i64) -> p::Target {
    p::Target {
        kind: Some(p::target::Kind::UserId(id)),
    }
}
fn actor(scope: &Scope) -> Result<i64, SendError> {
    scope
        .principal
        .strip_prefix("user:")
        .and_then(|s| s.parse().ok())
        .filter(|id| *id > 0)
        .ok_or(SendError::NoPrincipal)
}

/// Only ordinary immediate file-backed sends enter asynchronous recovery; other sends keep their contract.
pub(super) fn is_send(method: &str, payload: &[u8]) -> Result<bool, SendError> {
    match method {
        "/tinkle.v1.MessagesService/SendMedia" => {
            let r: p::SendMediaRequest = decode(payload)?;
            Ok(r.schedule_date.is_none()
                && matches!(
                    r.media.and_then(|m| m.media),
                    Some(
                        p::media_source::Media::Photo(_)
                            | p::media_source::Media::Video(_)
                            | p::media_source::Media::Document(_)
                            | p::media_source::Media::Audio(_)
                            | p::media_source::Media::Voice(_)
                            | p::media_source::Media::Sticker(_)
                    )
                ))
        }
        "/tinkle.v1.MessagesService/SendAlbum" => Ok(decode::<p::SendAlbumRequest>(payload)?
            .schedule_date
            .is_none()),
        _ => Ok(false),
    }
}

/// Validate all new file inputs before durable admission, without allocating or changing keys.
pub(super) fn validate_send_sources(method: &str, payload: &[u8]) -> Result<(), SendError> {
    if !is_send(method, payload)? {
        return Ok(());
    }
    match method {
        p::SendMediaRequest::METHOD => {
            validate_source(decode::<p::SendMediaRequest>(payload)?.media.as_ref())
        }
        p::SendAlbumRequest::METHOD => {
            for item in decode::<p::SendAlbumRequest>(payload)?.items {
                validate_source(item.media.as_ref())?;
            }
            Ok(())
        }
        _ => Err(SendError::InvalidRequest),
    }
}

/// All asynchronous states use non-overlapping persisted discriminants; old rows are never adopted.
fn action_state(state: OutgoingState) -> bool {
    (state as i64) >= 14
}

impl Sending<'_> {
    /// Keyed direct calls use the same retained bytes, dispatch CAS and
    /// uncertainty handling as a prepared job. Never submit an existing claim.
    pub(crate) async fn direct_asset_attempt(
        &self,
        method: &str,
        bytes: Vec<u8>,
        token: crate::CancelToken,
    ) -> Result<Vec<u8>, SendError> {
        let id = tinkle_sdk_schema::wire::asset_change_key(method, &bytes)
            .map_err(|_| SendError::InvalidRequest)?;
        let scope = Scope::capture(self.client).await?;
        let _permit = SEND_ATTEMPTS.try_acquire().map_err(|_| SendError::Busy)?;
        let key = format!("asset-change:{id}");
        let _flight = scope.flight(&key)?;
        macro_rules! attempt {
            ($ty:ty) => {{
                let request = <$ty>::original(&bytes)?;
                let job = Self::persist_action_scoped(&scope, key, &request, bytes, None).await?;
                if job.state != OutgoingState::ActionPrepared {
                    return Err(SendError::Conflict);
                }
                self.run_action::<$ty>(&scope, job, false, false, Some(token))
                    .await?
            }};
        }
        let result = match method {
            p::CreateStickerAssetRequest::METHOD => attempt!(p::CreateStickerAssetRequest),
            p::UpdateStickerAssetRequest::METHOD => attempt!(p::UpdateStickerAssetRequest),
            _ => return Err(SendError::InvalidRequest),
        };
        if result.response.is_empty() {
            return Err(SendError::Conflict);
        }
        Ok(result.response)
    }

    /// Match the original direct job before any recovery RPC. A caller cannot
    /// turn a create's accepted identity into an update/cancellation selector.
    pub(crate) async fn direct_asset_status(
        &self,
        uuid: &str,
        asset: Option<i64>,
        cancel: bool,
        token: crate::CancelToken,
    ) -> Result<Option<p::AssetChange>, SendError> {
        let key = format!("asset-change:{uuid}");
        let job = match self.get(key.clone()).await {
            Err(SendError::NotFound) => return Ok(None),
            other => other?,
        };
        if tinkle_sdk_schema::wire::asset_change_key(&job.method, &job.payload)
            .map_err(|_| SendError::Conflict)?
            != uuid
        {
            return Err(SendError::Conflict);
        }
        let original = match job.method.as_str() {
            p::CreateStickerAssetRequest::METHOD => None,
            p::UpdateStickerAssetRequest::METHOD => {
                Some(p::UpdateStickerAssetRequest::original(&job.payload)?.asset_id)
            }
            _ => return Err(SendError::Conflict),
        };
        if original != asset {
            return Err(SendError::Conflict);
        }
        let settled = if cancel {
            self.cancel_asset_change(key, Some(token)).await?
        } else {
            self.get_asset_change(key, Some(token)).await?
        };
        if settled.payload != job.payload
            || settled.method != job.method
            || settled.cache_incarnation != job.cache_incarnation
        {
            return Err(SendError::Conflict);
        }
        let status = if original.is_some() {
            decode::<p::UpdateStickerAssetResponse>(&settled.response)?.asset_change
        } else {
            decode::<p::CreateStickerAssetResponse>(&settled.response)?.asset_change
        };
        status.map(Some).ok_or(SendError::Conflict)
    }

    /// Persist an owner's original request, including its UUID/CAS, without transmitting.
    async fn enqueue_action<A: Action>(
        &self,
        job_id: String,
        request: A,
    ) -> Result<OutgoingJob, SendError> {
        request.validate()?;
        let payload = request.encode_to_vec();
        self.persist_action(job_id, request, payload).await
    }

    /// Preserve exact raw field ordering and explicit scalar presence as the durable request.
    async fn persist_action<A: Action>(
        &self,
        job_id: String,
        request: A,
        payload: Vec<u8>,
    ) -> Result<OutgoingJob, SendError> {
        tinkle_sdk_schema::wire::validate_request(A::METHOD, &payload)
            .map_err(|_| SendError::InvalidRequest)?;
        let scope = Scope::capture(self.client).await?;
        Self::persist_action_scoped(&scope, job_id, &request, payload, None).await
    }

    async fn persist_action_scoped<A: Action>(
        scope: &Arc<Scope>,
        job_id: String,
        request: &A,
        payload: Vec<u8>,
        protected_database: Option<String>,
    ) -> Result<OutgoingJob, SendError> {
        let target = request.target(actor(scope)?);
        crate::services::validate_target(Some(&target))?;
        let target_key = tinkle_sdk_schema::sync::target_key_for(
            target.kind.as_ref().ok_or(SendError::InvalidRequest)?,
        );
        let stream = target_key.clone();
        let fence = scope
            .store(move |s, p, _| s.capture_message_scope(p, &stream))
            .await?;
        let job = OutgoingJob {
            job_id: job_id.clone(),
            source: scope.source.clone(),
            target_key,
            method: A::METHOD.into(),
            payload,
            state: OutgoingState::ActionPrepared,
            response: vec![],
            last_outcome: None,
            revision: 0,
            cache_generation: fence.generation(),
            cache_incarnation: fence.incarnation(),
        };
        if let Some(claim) = request.photo_claim() {
            return scope
                .store(move |db, p, _| {
                    let conflicts = |other: &[u8]| claim.conflicts(other);
                    if let Some(database) = protected_database {
                        db.prepare_protected_profile_photo(p, &job, &database, conflicts)
                    } else if let PhotoClaim::Chat(id) = claim {
                        db.prepare_chat_photo(p, &job, id, conflicts)
                    } else if matches!(claim, PhotoClaim::Channel(_)) {
                        db.prepare_channel_photo(p, &job, conflicts)
                    } else {
                        db.prepare_profile_photo(p, &job, conflicts)
                    }
                })
                .await;
        }
        let copy = job.clone();
        scope
            .store(move |s, p, _| s.insert_outgoing(p, &copy))
            .await?;
        let saved = scope
            .store(move |s, p, source| s.outgoing(p, source, &job_id))
            .await?
            .ok_or(SendError::NotFound)?;
        if saved.payload != job.payload
            || saved.method != job.method
            || saved.target_key != job.target_key
            || saved.cache_incarnation != job.cache_incarnation
        {
            return Err(SendError::Conflict);
        }
        Ok(saved)
    }

    /// Caller-owned exact bytes and domain keys are persisted before their first dispatch.
    pub async fn enqueue_chat_photo(
        &self,
        job_id: String,
        request: p::EditChatPhotoRequest,
    ) -> Result<OutgoingJob, SendError> {
        self.enqueue_action(job_id, request).await
    }
    /// The channel request UUID must already be chosen and remains immutable through retries.
    pub async fn enqueue_channel_photo(
        &self,
        job_id: String,
        request: p::EditPhotoRequest,
    ) -> Result<OutgoingJob, SendError> {
        self.enqueue_action(job_id, request).await
    }
    /// Retain the original gallery revision, never a refreshed CAS on an uncertain retry.
    pub async fn enqueue_profile_photo(
        &self,
        job_id: String,
        request: p::SetProfilePhotoRequest,
    ) -> Result<OutgoingJob, SendError> {
        self.enqueue_action(job_id, request).await
    }
    /// Retain the exact create source and actor-scoped request UUID.
    pub async fn enqueue_create_asset(
        &self,
        job_id: String,
        request: p::CreateStickerAssetRequest,
    ) -> Result<OutgoingJob, SendError> {
        self.enqueue_action(job_id, request).await
    }
    /// Retain the original asset selector, version and request UUID.
    pub async fn enqueue_update_asset(
        &self,
        job_id: String,
        request: p::UpdateStickerAssetRequest,
    ) -> Result<OutgoingJob, SendError> {
        self.enqueue_action(job_id, request).await
    }

    /// Raw bytes keep legal field ordering/presence; recursively unknown fields are rejected.
    pub async fn enqueue_action_raw(
        &self,
        job_id: String,
        method: String,
        payload: Vec<u8>,
    ) -> Result<OutgoingJob, SendError> {
        macro_rules! owner {
            ($ty:ty) => {{
                let request = <$ty>::original(&payload)?;
                self.persist_action(job_id, request, payload).await
            }};
        }
        match method.as_str() {
            p::EditChatPhotoRequest::METHOD => owner!(p::EditChatPhotoRequest),
            p::EditPhotoRequest::METHOD => owner!(p::EditPhotoRequest),
            p::SetProfilePhotoRequest::METHOD => owner!(p::SetProfilePhotoRequest),
            p::CreateStickerAssetRequest::METHOD => owner!(p::CreateStickerAssetRequest),
            p::UpdateStickerAssetRequest::METHOD => owner!(p::UpdateStickerAssetRequest),
            _ => Err(SendError::InvalidRequest),
        }
    }

    /// Static owning-method dispatch, never a wire-level operation union.
    pub(super) async fn resume_action(
        &self,
        scope: &Arc<Scope>,
        job: OutgoingJob,
        cancel: Option<crate::CancelToken>,
    ) -> Result<OutgoingJob, SendError> {
        macro_rules! run {
            ($ty:ty) => {
                self.run_action::<$ty>(scope, job, false, false, cancel)
                    .await
            };
        }
        match job.method.as_str() {
            p::SendMediaRequest::METHOD => run!(p::SendMediaRequest),
            p::SendAlbumRequest::METHOD => run!(p::SendAlbumRequest),
            p::EditChatPhotoRequest::METHOD => run!(p::EditChatPhotoRequest),
            p::EditPhotoRequest::METHOD => run!(p::EditPhotoRequest),
            p::SetProfilePhotoRequest::METHOD => run!(p::SetProfilePhotoRequest),
            p::CreateStickerAssetRequest::METHOD => run!(p::CreateStickerAssetRequest),
            p::UpdateStickerAssetRequest::METHOD => run!(p::UpdateStickerAssetRequest),
            _ => Err(SendError::InvalidRequest),
        }
    }

    /// A dropped or canceled waiter leaves durable dispatch evidence; it never restores preparation.
    async fn run_action<A: Action>(
        &self,
        scope: &Arc<Scope>,
        mut job: OutgoingJob,
        query: bool,
        cancel_action: bool,
        cancel: Option<crate::CancelToken>,
    ) -> Result<OutgoingJob, SendError> {
        if !action_state(job.state) || job.method != A::METHOD {
            return Err(SendError::Conflict);
        }
        if A::SEND {
            let snapshot = job.clone();
            let lane = scope.attachment_lane.clone();
            let read_prefix = if query && !cancel_action && lane.is_none() {
                attachments::enrollment_prefix(scope).await
            } else {
                None
            };
            scope
                .store(move |db, p, _| {
                    db.check_attachment_lane(p, &snapshot, lane.as_deref(), read_prefix.as_deref())
                })
                .await?;
        }
        let request = A::original(&job.payload)?;
        let target = request.target(actor(scope)?);
        if target
            .kind
            .as_ref()
            .map(tinkle_sdk_schema::sync::target_key_for)
            .as_deref()
            != Some(job.target_key.as_str())
        {
            return Err(SendError::Conflict);
        }
        let token = cancel.unwrap_or_default();
        if !query
            && matches!(
                job.state,
                OutgoingState::ActionFailed | OutgoingState::ActionCanceled
            )
        {
            return Ok(job);
        }
        if token.is_cancelled() {
            return Ok(job);
        }
        let query = query || job.state != OutgoingState::ActionPrepared;
        if query && job.state == OutgoingState::ActionPrepared {
            return Err(SendError::Conflict);
        }
        // A cancel and its optional status reread must never adopt a successor socket.
        let generation = self
            .client
            .session_state
            .generation()
            .filter(|g| g.open.load(Ordering::SeqCst))
            .filter(|g| scope.generation.as_ref().is_none_or(|b| Arc::ptr_eq(b, g)))
            .ok_or_else(|| {
                SendError::Rpc(TinkleError::NotConnected("connect before sending".into()))
            })?;
        let receiving_scope = scope.with_generation(generation.clone());
        let caller = receiving_scope.caller();
        let budget = caller.call_budget(30_000)?;
        let asset = matches!(
            A::METHOD,
            p::CreateStickerAssetRequest::METHOD | p::UpdateStickerAssetRequest::METHOD
        );
        if asset && !generation.returning {
            return Err(SendError::ScopeChanged);
        }
        let reply_budget = (A::METHOD == p::SetProfilePhotoRequest::METHOD
            || A::METHOD == p::EditChatPhotoRequest::METHOD
            || A::METHOD == p::EditPhotoRequest::METHOD
            || asset
            || (A::SEND && cancel_action))
            .then_some(&budget);
        let _dispatch_guard = if asset {
            let expected = job.clone();
            if expected
                .last_outcome
                .as_ref()
                .is_some_and(|e| e.code == crate::ErrorCode::AlreadyExists as i32)
            {
                return Err(SendError::Conflict);
            }
            let uuid = tinkle_sdk_schema::wire::asset_change_key(A::METHOD, &job.payload)
                .map_err(|_| SendError::InvalidRequest)?;
            wait_for_reply(
                reply_budget,
                receiving_scope.store(move |db, p, source| {
                    if source != expected.source {
                        return Err(tinkle_sdk_storage::StorageError::IntentConflict);
                    }
                    let guard = matches!(
                        expected.state,
                        OutgoingState::ActionPrepared | OutgoingState::ActionDispatching
                    )
                    .then(|| db.asset_dispatch_guard(p, &uuid))
                    .transpose()?;
                    db.asset_change_evidence(p, &expected)?;
                    Ok(guard)
                }),
            )
            .await?
        } else if let Some(claim) = request.photo_claim() {
            let expected = job.clone();
            let check = receiving_scope.store(move |db, p, source| {
                if source != expected.source {
                    return Err(tinkle_sdk_storage::StorageError::IntentConflict);
                }
                let guard = match claim {
                    PhotoClaim::Chat(id)
                        if matches!(
                            expected.state,
                            OutgoingState::ActionPrepared | OutgoingState::ActionDispatching
                        ) =>
                    {
                        Some(db.chat_photo_dispatch_guard(p, id)?)
                    }
                    PhotoClaim::Channel(ref id)
                        if matches!(
                            expected.state,
                            OutgoingState::ActionPrepared | OutgoingState::ActionDispatching
                        ) =>
                    {
                        Some(db.channel_photo_dispatch_guard(p, id)?)
                    }
                    _ => None,
                };
                let evidence =
                    db.check_photo_claim(p, &expected, |other| claim.conflicts(other))?;
                Ok((evidence, guard))
            });
            let (evidence, guard) = wait_for_reply(reply_budget, check).await?;
            request.retained_status(&job, evidence.as_deref())?;
            if token.is_cancelled() {
                return Ok(job);
            }
            guard
        } else {
            None
        };
        if !query {
            let check_submission = || -> Result<(), SendError> {
                if !A::SEND {
                    receiving_scope.check_action()?;
                } else if generation.returning && A::METHOD == p::SendAlbumRequest::METHOD {
                    receiving_scope.check()?;
                    attachments::check_album_authority(self.client, Some(&generation))?;
                }
                Ok(())
            };
            check_submission()?;
            let (ingress, reply) = if A::SEND {
                (
                    Box::pin(capture_send_ingress(&caller, &budget, &token)).await?,
                    None,
                )
            } else {
                (
                    None,
                    Some(
                        ActionReply::capture_command(&receiving_scope, A::METHOD, &budget, &token)
                            .await?,
                    ),
                )
            };
            Client::remaining_timeout_ms(&budget)?;
            scope
                .transition(&mut job, OutgoingState::ActionDispatching, vec![], None)
                .await?;
            // Recheck after the SQLite CAS and any InitConnect wait. A denial withdraws
            // Active itself; only the original scope, not Active, fences its settlement.
            let _gallery = generation
                .profile
                .get()
                .filter(|_| A::METHOD == p::SetProfilePhotoRequest::METHOD)
                .map(|p| p.begin_gallery_command());
            let mut gallery = reply::GalleryRepair::arm::<A>(&receiving_scope, true);
            let timeout = Client::remaining_timeout_ms(&budget);
            let result = match timeout {
                Ok(timeout) => {
                    // Retained dispatch owns the reply until the outbox decision.
                    let mut call = std::pin::pin!(caller.call_initialized(
                        A::METHOD,
                        job.payload.clone(),
                        timeout,
                        &token,
                    ));
                    std::future::poll_fn(|cx| {
                        check_submission()?;
                        call.as_mut().poll(cx).map(Ok::<_, SendError>)
                    })
                    .await?
                }
                Err(error) => Err(error),
            };
            let bytes = match carriers::received(A::METHOD, result, ingress.as_ref()) {
                Ok(bytes) => bytes,
                Err(error) => {
                    let (_, mut outcome) = failure_outcome(&error);
                    // A visual action key collision belongs to another request. Even a
                    // successful bodyless lookup would not identify this submission.
                    if (asset
                        || matches!(
                            A::METHOD,
                            p::EditChatPhotoRequest::METHOD | p::EditPhotoRequest::METHOD
                        ))
                        && matches!(
                            error,
                            TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                                code: crate::ErrorCode::AlreadyExists,
                                ..
                            })
                        )
                    {
                        outcome.unknown_outcome = false;
                        let worker = reply.ok_or(SendError::Conflict)?.reject_chat_photo(
                            job,
                            outcome,
                            _dispatch_guard.ok_or(SendError::Conflict)?,
                        );
                        wait_for_reply(reply_budget, async {
                            worker.await.map_err(|_| SendError::Storage)?
                        })
                        .await?;
                        return Err(error.into());
                    }
                    // Even ResourceExhausted can be a post-admission response-size failure.
                    outcome.unknown_outcome = true;
                    scope
                        .transition(
                            &mut job,
                            OutgoingState::ActionUnconfirmed,
                            vec![],
                            Some(outcome),
                        )
                        .await?;
                    return Err(error.into());
                }
            };
            let status = if let Some(reply) = reply {
                reply
                    .finish(A::METHOD, &bytes, |receipt| {
                        let status = request.submitted_live(receipt, &receiving_scope)?;
                        validate_decision(&request, &status, false)?;
                        Ok(status)
                    })
                    .await
            } else {
                let status = request.submitted(&bytes);
                Box::pin(finish_send_reply(
                    &caller,
                    (A::METHOD, &job.payload),
                    &bytes,
                    ingress,
                    status.as_ref().is_ok_and(|status| {
                        status.validate().is_ok()
                            && request.bound(status)
                            && request.submission_body_bound(&bytes, status)
                    }),
                    &budget,
                    &token,
                ))
                .await;
                status.map(|s| (s, None))
            };
            gallery.settle(&status);
            if !A::SEND && matches!(status, Err(SendError::InvalidRequest)) {
                wait_for_reply(
                    reply_budget,
                    receiving_scope.transition(
                        &mut job,
                        OutgoingState::ActionUnconfirmed,
                        vec![],
                        Some(tinkle_sdk_storage::OutgoingOutcome {
                            code: syntra_core::ErrorCode::DataLoss as i32,
                            raw_code: None,
                            unknown_outcome: true,
                        }),
                    ),
                )
                .await?;
            }
            return self
                .accept_action(
                    &receiving_scope,
                    job,
                    &request,
                    status?,
                    A::METHOD,
                    (token, reply_budget),
                )
                .await;
        }
        let mut deciding_cancel = cancel_action;
        // One extra read consumes the original budget. Continued hint churn stays covered by the
        // existing bounded periodic recovery; a notification can never select an outcome.
        for attempt in 0..2 {
            let reply = if deciding_cancel {
                Some(
                    ActionReply::capture_command(&receiving_scope, A::CANCEL, &budget, &token)
                        .await?,
                )
            } else {
                None
            };
            let manager = caller.live_mgr().await?;
            let revision = manager.action_hint_revision();
            let ingress = if A::SEND && !deciding_cancel {
                Box::pin(capture_send_ingress(&caller, &budget, &token)).await?
            } else {
                None
            };
            if !A::SEND || cancel_action {
                receiving_scope.check_action()?;
            }
            let mut gallery = reply::GalleryRepair::arm::<A>(&receiving_scope, deciding_cancel);
            let (method, selector) = (
                if deciding_cancel { A::CANCEL } else { A::GET },
                request.query(deciding_cancel),
            );
            let result = caller
                .call_initialized(
                    method,
                    selector.clone(),
                    Client::remaining_timeout_ms(&budget)?,
                    &token,
                )
                .await;
            let bytes = carriers::received(method, result, ingress.as_ref())?;
            let status = if let Some(reply) = reply {
                reply
                    .finish(method, &bytes, |receipt| {
                        let status = request.queried(receipt, true)?;
                        Ok(status)
                    })
                    .await
            } else {
                request
                    .looked_up(&bytes, &receiving_scope)
                    .map(|s| (s, None))
            };
            if A::SEND && !deciding_cancel {
                Box::pin(finish_send_reply(
                    &caller,
                    (method, &selector),
                    &bytes,
                    ingress,
                    // GetSendStatus is ID-only in carriers, even for a valid receipt.
                    status.as_ref().is_ok_and(|(status, _)| {
                        status.validate().is_ok() && request.bound(status)
                    }),
                    &budget,
                    &token,
                ))
                .await;
            }
            gallery.settle(&status);
            job = self
                .accept_action(
                    &receiving_scope,
                    job,
                    &request,
                    status?,
                    method,
                    (token.clone(), reply_budget),
                )
                .await?;
            let current = caller.live_mgr().await?;
            if !A::SEND || cancel_action {
                receiving_scope.check_action()?;
            }
            if attempt == 1
                || (Arc::ptr_eq(&manager, &current) && revision == manager.action_hint_revision())
            {
                break;
            }
            deciding_cancel = false;
        }
        Ok(job)
    }

    /// Commit identity independently of disclosure; optional submission/query bodies are never cached.
    async fn accept_action<A: Action>(
        &self,
        scope: &Arc<Scope>,
        mut job: OutgoingJob,
        request: &A,
        (status, delivery): (A::Status, Option<Delivery>),
        method: &str,
        (token, reply_budget): (
            crate::CancelToken,
            Option<&syntra_runtime::elapsed::ElapsedDeadline>,
        ),
    ) -> Result<OutgoingJob, SendError> {
        let cancel = method == A::CANCEL;
        let profile_lookup = method == p::SetProfilePhotoRequest::GET;
        let committed = wait_for_reply(
            reply_budget,
            scope.commit_action_inner(&mut job, profile_lookup, |job, known| {
                if !A::SEND || cancel {
                    scope.check_action()?;
                }
                reduce_action(job, request, &status, known, cancel)
            }),
        )
        .await;
        let profile_conflict = A::METHOD == p::SetProfilePhotoRequest::METHOD
            && matches!(&committed, Err(SendError::Conflict));
        let delivered = Delivery::resolve(delivery, committed).await;
        // A failed sibling delivery must not obscure a stale retained decision.
        if profile_conflict {
            return Err(SendError::Conflict);
        }
        let changed = delivered?;
        if !A::SEND || cancel {
            scope.check_action()?;
        }
        if changed {
            request.notify_status(scope, &status).await;
        }
        // Retry interrupted hydration only with the same explicit disclosure.
        if job.state == OutgoingState::ActionSucceeded
            && (changed || request.submitted(&job.response)? == status)
        {
            request.reconcile(scope, &job, &status, token).await?;
        }
        Ok(job)
    }

    /// One bounded fair sweep queries retained work; no submit calls occur in the supervisor.
    pub(crate) async fn recover_next_action(&self, queue: &mut VecDeque<String>) {
        let Ok(generation) = self.client.session_generation() else {
            return;
        };
        let caller = self.client.for_session_generation(generation);
        let sending = caller.sending();
        let Ok(scope) = Scope::capture(&caller).await else {
            return;
        };
        let Ok(due) = scope
            .store(|s, p, source| {
                let hydration: HashSet<_> = s.send_hydration_due(p, source)?.into_iter().collect();
                Ok(s.list_outgoing(p, source)?
                    .into_iter()
                    .filter(|j| match j.state {
                        OutgoingState::ActionDispatching
                        | OutgoingState::ActionUnconfirmed
                        | OutgoingState::ActionPending
                        | OutgoingState::ActionProcessing => {
                            j.method != tinkle_sdk_storage::attachment_outbox::SELECTOR_ONLY
                        }
                        OutgoingState::ActionSucceeded => match j.method.as_str() {
                            p::SendMediaRequest::METHOD | p::SendAlbumRequest::METHOD => {
                                hydration.contains(&j.job_id)
                            }
                            _ => false,
                        },
                        _ => false,
                    })
                    .map(|j| j.job_id)
                    .collect())
            })
            .await
        else {
            return;
        };
        let id = next_recovery_action(queue, due);
        if let Some(id) = id {
            let Ok(_admission) = SEND_ATTEMPTS.try_acquire() else {
                return;
            };
            let token = crate::CancelToken::new();
            let _guard = CancelOnDrop(Some(token.clone()));
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                // Reuse the scope that selected the job; never rebind it to a new cache
                // incarnation or start a mutation if the ID now names prepared work.
                sending.recover_in_scope(&scope, id, false, Some(token), None),
            )
            .await;
        }
    }
}

/// Reduce command and exact lookup snapshots without I/O; retained identity is never disclosure.
type ReducedAction = (OutgoingState, Vec<u8>, Vec<u8>);

impl Scope {
    pub(super) async fn commit_action(
        self: &Arc<Self>,
        job: &mut OutgoingJob,
        reduce: impl FnOnce(&OutgoingJob, Option<&[u8]>) -> Result<Option<ReducedAction>, SendError>,
    ) -> Result<bool, SendError> {
        self.commit_action_inner(job, false, reduce).await
    }

    /// Validate against both the displayed receipt and remembered disclosures.
    /// Even an unchanged decision must still refer to the original job revision.
    async fn commit_action_inner(
        self: &Arc<Self>,
        job: &mut OutgoingJob,
        profile_lookup: bool,
        reduce: impl FnOnce(&OutgoingJob, Option<&[u8]>) -> Result<Option<ReducedAction>, SendError>,
    ) -> Result<bool, SendError> {
        let expected = job.clone();
        let known = self
            .store(move |db, p, source| {
                let evidence = db.outgoing_action_evidence(p, source, &expected.job_id)?;
                if db.outgoing(p, source, &expected.job_id)?.as_ref() != Some(&expected) {
                    return Err(tinkle_sdk_storage::StorageError::IntentConflict);
                }
                Ok(evidence)
            })
            .await?;
        let next = match (job.method.as_str(), known.as_deref()) {
            (
                p::SendAlbumRequest::METHOD | tinkle_sdk_storage::attachment_outbox::SELECTOR_ONLY,
                Some(bytes),
            ) => send_evidence::reduce(bytes, |status| reduce(job, Some(status)))?,
            (_, prior) => reduce(job, prior)?,
        };
        if matches!(
            job.method.as_str(),
            p::SetProfilePhotoRequest::METHOD
                | p::EditChatPhotoRequest::METHOD
                | p::EditPhotoRequest::METHOD
                | p::CreateStickerAssetRequest::METHOD
                | p::UpdateStickerAssetRequest::METHOD
        ) {
            return self
                .commit_photo_action(job, known, next, profile_lookup)
                .await;
        }
        let Some((state, response, evidence)) = next else {
            return Ok(false);
        };
        self.transition_inner(job, state, response, None, Some(evidence))
            .await?;
        Ok(true)
    }

    /// Keep the comparison and any write under the existing scoped storage admission.
    async fn commit_photo_action(
        self: &Arc<Self>,
        job: &mut OutgoingJob,
        prior: Option<Vec<u8>>,
        next: Option<ReducedAction>,
        lookup: bool,
    ) -> Result<bool, SendError> {
        let claim = match job.method.as_str() {
            p::EditChatPhotoRequest::METHOD => {
                Some(PhotoClaim::Chat(chat_photo::operation_id(&job.payload)?))
            }
            p::EditPhotoRequest::METHOD => Some(PhotoClaim::Channel(
                channel_request(&job.payload)?.request_id,
            )),
            p::SetProfilePhotoRequest::METHOD => Some(PhotoClaim::Profile(
                profile_receipt::exact_request(&job.payload)?.request_id,
            )),
            // The storage transaction checks both sticker method namespaces.
            p::CreateStickerAssetRequest::METHOD | p::UpdateStickerAssetRequest::METHOD => None,
            _ => return Err(SendError::Conflict),
        };
        let expected = job.clone();
        let receiver = self.clone();
        let next = self
            .store(move |db, principal, source| {
                if expected.source != source {
                    return Err(tinkle_sdk_storage::StorageError::IntentConflict);
                }
                let decision = next.as_ref().map(|(state, response, evidence)| {
                    (*state, response.as_slice(), evidence.as_slice())
                });
                db.settle_photo_action(
                    principal,
                    &expected,
                    prior.as_deref(),
                    decision,
                    |other| claim.as_ref().is_none_or(|claim| claim.conflicts(other)),
                    || receiver.check_action().is_ok(),
                )?;
                // Set and Cancel own command guards. A Get's waiter can disappear during commit.
                if lookup
                    && expected.state != OutgoingState::ActionSucceeded
                    && matches!(decision, Some((OutgoingState::ActionSucceeded, ..)))
                {
                    drop(reply::GalleryRepair::arm::<p::SetProfilePhotoRequest>(
                        &receiver, true,
                    ));
                }
                Ok(next)
            })
            .await?;
        let Some((state, response, _)) = next else {
            return Ok(false);
        };
        job.state = state;
        job.response = response;
        job.last_outcome = None;
        job.revision += 1;
        Ok(true)
    }
}

fn validate_decision<A: Action>(
    request: &A,
    status: &A::Status,
    cancel: bool,
) -> Result<(), SendError> {
    status.validate()?;
    if !request.bound(status) || (cancel && status.state() == 1) {
        return Err(SendError::InvalidRequest);
    }
    Ok(())
}

fn reduce_action<A: Action>(
    job: &OutgoingJob,
    request: &A,
    status: &A::Status,
    known: Option<&[u8]>,
    cancel: bool,
) -> Result<Option<ReducedAction>, SendError> {
    validate_decision(request, status, cancel)?;
    let old = request.retained_status(job, known)?;
    reduce_status(status, old, known, A::SEND && !cancel, A::receipt)
}

pub(super) fn reduce_status<S: Status>(
    status: &S,
    old: Option<S>,
    known: Option<&[u8]>,
    allow_older: bool,
    receipt: impl FnOnce(S) -> Vec<u8>,
) -> Result<Option<ReducedAction>, SendError> {
    let known = known.map(decode::<S>).transpose()?;
    if let Some(old) = &old {
        old.validate()?;
        if allow_older && status.revision() < old.revision() && old.follows(status) {
            return Ok(None);
        }
    }
    let mut evidence = status.clone();
    if let Some(known) = &known {
        known.validate()?;
        if !status.follows(known) {
            return Err(SendError::Conflict);
        }
        evidence.remember_disclosed(known);
    }
    if let Some(old) = &old {
        if !evidence.follows(old) {
            return Err(SendError::Conflict);
        }
        evidence.remember_disclosed(old);
    }
    // Alternating partial disclosures can conflict across ordered slots.
    evidence.validate()?;
    if old.as_ref() == Some(status) && known.as_ref() == Some(&evidence) {
        return Ok(None);
    }
    let state = match status.state() {
        1 => OutgoingState::ActionPending,
        2 => OutgoingState::ActionProcessing,
        3 => OutgoingState::ActionSucceeded,
        4 => OutgoingState::ActionFailed,
        5 => OutgoingState::ActionCanceled,
        _ => return Err(SendError::InvalidRequest),
    };
    Ok(Some((
        state,
        receipt(status.clone()),
        evidence.encode_to_vec(),
    )))
}

/// Refresh eligibility in linear expected time while retaining the surviving FIFO rotation.
fn next_recovery_action(queue: &mut VecDeque<String>, due: Vec<String>) -> Option<String> {
    let eligible: HashSet<_> = due.iter().cloned().collect();
    let mut queued = HashSet::new();
    queue.retain(|id| eligible.contains(id) && queued.insert(id.clone()));
    for id in due {
        if queued.insert(id.clone()) {
            queue.push_back(id);
        }
    }
    let id = queue.pop_front()?;
    queue.push_back(id.clone());
    Some(id)
}

/// Domain query/cancel entry points cannot accidentally select another owner's retained job.
macro_rules! recovery_api {
    (@commands $get:ident, $cancel:ident, $($request:ty),+) => {
        impl Sending<'_> {
            /// Query the original durable domain keys without submitting a mutation.
            pub async fn $get(&self, job_id: String, cancel: Option<crate::CancelToken>) -> Result<OutgoingJob, SendError> { self.recover_owned(job_id, false, cancel, Some(&[$(<$request>::METHOD),+])).await }
            /// Request a domain cancellation decision; PROCESSING is not rollback.
            pub async fn $cancel(&self, job_id: String, cancel: Option<crate::CancelToken>) -> Result<OutgoingJob, SendError> { self.recover_owned(job_id, true, cancel, Some(&[$(<$request>::METHOD),+])).await }
        }
    };
    ($get:ident, $cancel:ident, $inspect:ident, $status:ty, $($request:ty),+) => {
        recovery_api!(@commands $get, $cancel, $($request),+);
        impl Sending<'_> {
            /// Offline retained identity snapshot, not a fresh body/file disclosure decision.
            pub async fn $inspect(&self, job_id: String) -> Result<Option<$status>, SendError> {
                let job = self.get(job_id).await?;
                if !action_state(job.state) { return Err(SendError::Conflict); }
                match job.method.as_str() { $(<$request>::METHOD => {
                    if job.response.is_empty() { return Ok(None); }
                    let request: $request = decode(&job.payload)?;
                    let status = request.submitted(&job.response)?;
                    status.validate()?; if !request.bound(&status) { return Err(SendError::InvalidRequest); } Ok(Some(status))
                }),+, _ => Err(SendError::InvalidRequest) }
            }
        }
    };
}
recovery_api!(
    get_send_status,
    cancel_send,
    retained_send_status,
    p::SendStatus,
    p::SendMediaRequest,
    p::SendAlbumRequest
);
recovery_api!(
    @commands get_chat_photo_update,
    cancel_chat_photo_update,
    p::EditChatPhotoRequest
);
recovery_api!(
    get_channel_photo_update,
    cancel_channel_photo_update,
    retained_channel_photo_update,
    p::ChannelPhotoUpdate,
    p::EditPhotoRequest
);
recovery_api!(
    @commands get_profile_photo_update,
    cancel_profile_photo_update,
    p::SetProfilePhotoRequest
);
recovery_api!(
    get_asset_change,
    cancel_asset_change,
    retained_asset_change,
    p::AssetChange,
    p::CreateStickerAssetRequest,
    p::UpdateStickerAssetRequest
);

impl Sending<'_> {
    async fn recover_owned(
        &self,
        id: String,
        cancel_action: bool,
        cancel: Option<crate::CancelToken>,
        methods: Option<&[&str]>,
    ) -> Result<OutgoingJob, SendError> {
        let _admission = SEND_ATTEMPTS.try_acquire().map_err(|_| SendError::Busy)?;
        let generation = self.client.session_state.generation();
        let mut scope = Scope::capture(self.client).await?;
        if cancel_action && scope.generation.is_none() {
            scope = scope.with_generation(generation.ok_or(SendError::ScopeChanged)?);
        }
        self.recover_in_scope(&scope, id, cancel_action, cancel, methods)
            .await
    }

    /// Run a point query or explicit cancellation under the caller's admission and captured scope.
    pub(super) async fn recover_in_scope(
        &self,
        scope: &Arc<Scope>,
        id: String,
        cancel_action: bool,
        cancel: Option<crate::CancelToken>,
        methods: Option<&[&str]>,
    ) -> Result<OutgoingJob, SendError> {
        let key = format!("{}:{}:{id}", scope.principal, scope.source);
        if !self
            .client
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.clone())
        {
            return Err(SendError::Busy);
        }
        let _flight = Flight {
            active: self.client.outgoing_active.clone(),
            key,
        };
        let job = scope
            .store(move |s, p, source| s.outgoing(p, source, &id))
            .await?
            .ok_or(SendError::NotFound)?;
        if methods.is_some_and(|methods| !methods.contains(&job.method.as_str())) {
            return Err(SendError::InvalidRequest);
        }
        macro_rules! run {
            ($ty:ty) => {
                self.run_action::<$ty>(scope, job, true, cancel_action, cancel)
                    .await
            };
        }
        match job.method.as_str() {
            p::SendMediaRequest::METHOD => run!(p::SendMediaRequest),
            p::SendAlbumRequest::METHOD => run!(p::SendAlbumRequest),
            p::EditChatPhotoRequest::METHOD => run!(p::EditChatPhotoRequest),
            p::EditPhotoRequest::METHOD => run!(p::EditPhotoRequest),
            p::SetProfilePhotoRequest::METHOD => run!(p::SetProfilePhotoRequest),
            p::CreateStickerAssetRequest::METHOD => run!(p::CreateStickerAssetRequest),
            p::UpdateStickerAssetRequest::METHOD => run!(p::UpdateStickerAssetRequest),
            _ => Err(SendError::InvalidRequest),
        }
    }
}

/// Best-effort local notice; consumers reread state and the delivery path checks the live scope.
async fn notify_send_status(scope: &Scope, status: &p::SendStatus) {
    if !scope.generation.as_ref().is_some_and(|g| g.returning) || scope.check().is_err() {
        return;
    }
    if let Ok(manager) = scope.caller().live_mgr().await {
        manager
            .emit_event(crate::SyncEvent::SendStatusChanged(
                crate::sync::MediaHintEvent {
                    notification: p::SendStatusChanged {
                        target: status.target,
                        idempotency_key: status.idempotency_key,
                        revision: status.revision,
                    },
                    principal: scope.principal.clone(),
                    epoch: scope.epoch,
                    source_revision: scope.revision,
                },
            ))
            .await;
    }
}

/// Current bodies come from ordinary authorized reads, never the original request or retained result.
async fn reconcile_send(
    scope: &Arc<Scope>,
    job: &OutgoingJob,
    status: &p::SendStatus,
    token: crate::CancelToken,
) -> Result<(), SendError> {
    let ids = status
        .accepted
        .iter()
        .filter_map(|r| r.message_id)
        .collect::<Vec<_>>();
    if ids.is_empty() {
        let job = job.clone();
        return scope
            .store(move |s, p, _| s.complete_send_hydration(p, &job))
            .await;
    }
    let key = job.target_key.clone();
    let fence = scope
        .store(move |s, p, _| s.capture_message_scope(p, &key))
        .await?;
    // Scope invalidation need not tombstone unknown old IDs. Preserve acceptance but
    // never let its later recovery adopt a revalidated history generation.
    if fence.generation() != job.cache_generation || fence.incarnation() != job.cache_incarnation {
        let retained = job.clone();
        scope
            .store(move |s, p, _| s.complete_send_hydration(p, &retained))
            .await?;
        return Err(SendError::ScopeChanged);
    }
    let requested = ids.len();
    let caller = scope.caller();
    let bytes = caller
        .call_raw_cancellable(
            tinkle_sdk_schema::sync::GET_MESSAGES_METHOD,
            p::GetMessagesRequest {
                target: status.target,
                message_ids: ids,
            }
            .encode_to_vec(),
            30_000,
            &token,
        )
        .await?;
    let response: p::GetMessagesResponse = decode(&bytes)?;
    // GetMessages can omit or reorder edited bodies. Only their disclosed identities are stable.
    let sender = actor(scope)?;
    let mut seen = HashSet::new();
    if response.messages.len() > requested
        || response.messages.iter().any(|m| {
            !seen.insert(m.message_id)
                || m.from_id != sender
                || m.target != status.target
                || !status
                    .accepted
                    .iter()
                    .any(|r| r.message_id == Some(m.message_id) && r.album_id == m.album_id)
                || m.accept_seq.is_none_or(|n| n <= 0)
                || m.scheduled_state == p::MessageScheduledState::Pending as i32
        })
    {
        return Err(SendError::InvalidRequest);
    }
    if response.messages.is_empty() {
        let retained = job.clone();
        return scope
            .store(move |s, p, _| s.complete_send_hydration(p, &retained))
            .await;
    }
    let mut ops = crate::cache_projector::project_messages_to_ops(
        &job.target_key,
        &response.messages,
        &Default::default(),
    )
    .map_err(|_| SendError::InvalidRequest)?;
    crate::cache_projector::merge_ops(
        &mut ops,
        crate::cache_projector::project_entities_to_ops(&response.users, &response.chats),
    )
    .map_err(|_| SendError::InvalidRequest)?;
    crate::cache_projector::rebase_file_origins(&mut ops, &job.target_key);
    let retained = job.clone();
    let visible = scope
        .store(move |s, p, _| s.hydrate_send_action(p, &retained, &ops, &fence))
        .await?;
    if !visible.is_empty() {
        notify_send_status(scope, status).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unchanged_profile_settlement_rejects_a_job_changed_during_reduction() {
        use crate::session_review_tests::support;

        let db = Arc::new(tinkle_sdk_storage::Storage::open_in_memory().unwrap());
        let client = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            support::source(),
            db.clone(),
        );
        client.set_principal_user_id(42).await;
        // Settlement is exercised without opening a transport.
        let scope = Scope::capture(&client).await.unwrap();
        let scope =
            scope.with_generation(crate::liveness::LiveGeneration::new(false, scope.revision));
        let prepared = OutgoingJob {
            job_id: "profile-cas".into(),
            source: scope.source.clone(),
            target_key: "target:user:42".into(),
            method: p::SetProfilePhotoRequest::METHOD.into(),
            payload: p::SetProfilePhotoRequest {
                request_id: "11111111-1111-4111-8111-111111111111".into(),
                expected_revision: 7,
                ..Default::default()
            }
            .encode_to_vec(),
            state: OutgoingState::ActionPrepared,
            response: vec![],
            last_outcome: None,
            revision: 0,
            cache_generation: 0,
            cache_incarnation: scope.incarnation,
        };
        db.insert_outgoing(&scope.principal, &prepared).unwrap();
        assert!(db
            .transition_outgoing_action(
                &scope.principal,
                &prepared,
                OutgoingState::ActionDispatching,
                &[],
                None,
            )
            .unwrap());
        let read = || {
            db.outgoing(&scope.principal, &prepared.source, &prepared.job_id)
                .unwrap()
                .unwrap()
        };
        let mut job = read();
        let old = job.clone();
        let result = scope
            .commit_action(&mut job, |prior, known| {
                assert_eq!(prior, &old);
                assert!(known.is_none());
                assert!(db
                    .transition_outgoing_action_with_evidence(
                        &scope.principal,
                        prior,
                        OutgoingState::ActionSucceeded,
                        &[2],
                        &[3],
                    )
                    .unwrap());
                Ok(None)
            })
            .await;
        assert!(matches!(result, Err(SendError::Conflict)));
        assert_eq!(job, old);
        assert_eq!(read().response, [2]);
    }

    /// Eligibility changes prune stale work without reordering survivors or duplicating slots.
    #[test]
    fn recovery_queue_preserves_fair_order_across_eligibility_changes() {
        let mut queue = VecDeque::from(["b".into(), "gone".into(), "a".into(), "b".into()]);
        let due = || vec!["a".into(), "b".into(), "c".into(), "c".into()];
        for expected in ["b", "a", "c", "b"] {
            assert_eq!(
                next_recovery_action(&mut queue, due()).as_deref(),
                Some(expected)
            );
            assert_eq!(queue.len(), 3);
        }
        assert_eq!(
            next_recovery_action(&mut queue, vec!["c".into(), "d".into()]).as_deref(),
            Some("c")
        );
        assert_eq!(queue, VecDeque::from(["d".into(), "c".into()]));
        assert_eq!(next_recovery_action(&mut queue, vec![]), None);
        assert!(queue.is_empty());
    }

    fn status() -> p::SendStatus {
        p::SendStatus {
            target: Some(room(7)),
            idempotency_key: i64::MIN,
            state: 3,
            revision: 3,
            failure: 0,
            accepted: [i64::MIN, 19]
                .into_iter()
                .enumerate()
                .map(|(i, key)| p::SendReceipt {
                    idempotency_key: key,
                    message_id: Some(10 + i as i64),
                    album_id: Some(70),
                    reference_withheld: Some(false),
                })
                .collect(),
            retain_until: Some(prost_types::Timestamp {
                seconds: 2_000_000_000,
                nanos: 0,
            }),
        }
    }

    #[test]
    fn selector_and_cancel_reducers_keep_local_album_ids_out_of_receipts() {
        let mut hidden = status();
        for slot in &mut hidden.accepted {
            slot.message_id = None;
            slot.album_id = None;
            slot.reference_withheld = Some(true);
        }
        let plain = hidden.encode_to_vec();
        let ids = [(19, 11)].into_iter().collect();
        let prior = send_evidence::encode(hidden.clone(), &ids).unwrap();
        assert_eq!(send_evidence::read(&prior).unwrap(), (hidden.clone(), ids));
        assert!(send_evidence::read(&plain).unwrap().1.is_empty());
        assert!(send_evidence::read(&[b"\0S\x01".as_slice(), &plain].concat()).is_err());
        assert!(send_evidence::read(&prior[..12]).is_err());
        let decide = |status: &p::SendStatus| {
            send_evidence::reduce(&prior, |raw| {
                // Selector-only and cancellation both reject older decisions.
                reduce_status(status, Some(hidden.clone()), Some(raw), false, |s| {
                    s.encode_to_vec()
                })
            })
        };
        assert!(decide(&hidden).unwrap().is_none());
        let mut wrong = status();
        wrong.accepted[1].message_id = Some(12);
        assert!(matches!(decide(&wrong), Err(SendError::Conflict)));
        let mut partial = status();
        partial.accepted[1] = hidden.accepted[1];
        let (_, receipt, remembered) = decide(&partial).unwrap().unwrap();
        assert_eq!(receipt, partial.encode_to_vec());
        assert_eq!(remembered, status().encode_to_vec());
    }

    /// Unknown states, partial albums, absent disclosure decisions and terminal regressions fail closed.
    #[test]
    fn status_lifecycle_and_ordered_disclosure_are_strict() {
        let original = status();
        original.validate().unwrap();
        for bad_state in [0, 6, -1] {
            let mut bad = original.clone();
            bad.state = bad_state;
            assert!(bad.validate().is_err());
        }
        let mut bad = original.clone();
        bad.accepted[0].reference_withheld = None;
        assert!(bad.validate().is_err());
        bad = original.clone();
        bad.accepted[1].album_id = Some(71);
        assert!(bad.validate().is_err());
        let mut hidden = original.clone();
        for r in &mut hidden.accepted {
            r.message_id = None;
            r.album_id = None;
            r.reference_withheld = Some(true);
        }
        hidden.validate().unwrap();
        assert!(hidden.follows(&original));
        let mut remembered = hidden.clone();
        remembered.remember_disclosed(&original);
        assert_eq!(remembered, original);
        let mut changed = original.clone();
        changed.accepted[0].message_id = Some(90);
        assert!(!changed.follows(&remembered));
        changed = original.clone();
        changed.accepted.reverse();
        assert!(!changed.follows(&original));
        assert!(!send_bound(&changed, original.target, &[i64::MIN, 19]));
        changed = original.clone();
        changed.state = 2;
        changed.revision = 4;
        assert!(!changed.follows(&original));
        let pending = p::SendStatus {
            target: original.target,
            idempotency_key: i64::MIN,
            state: 1,
            revision: 1,
            ..Default::default()
        };
        pending.validate().unwrap();
        let processing = p::SendStatus {
            state: 2,
            revision: 2,
            ..pending.clone()
        };
        processing.validate().unwrap();
        assert!(processing.follows(&pending));
        assert!(original.follows(&processing));
        assert!(!pending.follows(&processing));
        let incomplete = p::SendStatus {
            accepted: vec![original.accepted[0]],
            ..original.clone()
        };
        assert!(!send_bound(&incomplete, original.target, &[i64::MIN, 19]));
    }

    #[test]
    fn album_sidecars_require_complete_ordered_disclosed_bodies() {
        let mut status = status();
        let mut messages: Vec<_> = status
            .accepted
            .iter()
            .map(|receipt| p::Message {
                target: status.target,
                message_id: receipt.message_id.unwrap(),
                album_id: receipt.album_id,
                accept_seq: Some(receipt.message_id.unwrap()),
                ..Default::default()
            })
            .collect();
        assert!(send_bodies_bound(&status, &messages));
        assert!(send_bodies_bound(&status, &[]));
        assert!(!send_bodies_bound(&status, &messages[..1]));
        messages.swap(0, 1);
        assert!(!send_bodies_bound(&status, &messages));
        messages.swap(0, 1);
        status.accepted[1].reference_withheld = Some(true);
        status.accepted[1].message_id = None;
        status.accepted[1].album_id = None;
        assert!(!send_bodies_bound(&status, &messages));
    }

    /// Remembered IDs cannot be carried into a different domain key or asset selector.
    #[test]
    fn photo_and_asset_receipts_keep_immutable_keys_and_original_versions() {
        let original = p::ProfilePhotoUpdate {
            request_id: "11111111-1111-4111-8111-111111111111".into(),
            state: 3,
            revision: 2,
            photo_id: Some(7),
            reference_withheld: Some(false),
            gallery_revision: 8,
            retain_until: Some(prost_types::Timestamp {
                seconds: 2_000_000_000,
                nanos: 0,
            }),
            ..Default::default()
        };
        original.validate().unwrap();
        let mut bad = original.clone();
        bad.gallery_revision = 9;
        assert!(!bad.follows(&original));
        bad = original.clone();
        bad.photo_id = Some(8);
        assert!(!bad.follows(&original));
        let a = p::AssetChange {
            request_id: original.request_id.clone(),
            asset_id: Some(7),
            state: 3,
            revision: 2,
            accepted: Some(p::AssetReference {
                asset_id: 7,
                asset_version: 3,
            }),
            reference_withheld: Some(false),
            retain_until: original.retain_until,
            ..Default::default()
        };
        a.validate().unwrap();
        let mut b = a.clone();
        b.accepted.as_mut().unwrap().asset_id = 8;
        assert!(b.validate().is_err());
        b = a.clone();
        b.accepted.as_mut().unwrap().asset_version = 4;
        assert!(!b.follows(&a));
    }
}
