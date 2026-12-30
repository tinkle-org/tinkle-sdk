//! The actor's numeric key binds one room and one immutable input, not the current photo.
use super::*;
use crate::service_catalog::mutation_response::exact_fields;
use p::chat_photo_source::Input;
use tinkle_sdk_schema::methods::messagesservice as rpc;

fn exact_request(bytes: &[u8]) -> Result<p::EditChatPhotoRequest, SendError> {
    exact_fields(".tinkle.v1.EditChatPhotoRequest", bytes)
        .map_err(|_| SendError::InvalidRequest)?;
    decode(bytes)
}

pub(crate) fn operation_id(bytes: &[u8]) -> Result<i64, SendError> {
    let r = exact_request(bytes)?;
    (r.chat_id > 0 && r.operation_id > 0)
        .then_some(r.operation_id)
        .ok_or(SendError::InvalidRequest)
}

pub(crate) fn retained_request(
    job: &OutgoingJob,
    known: Option<&[u8]>,
) -> Result<p::EditChatPhotoRequest, SendError> {
    let request = p::EditChatPhotoRequest::original(&job.payload)?;
    if job.method != rpc::EDIT_CHAT_PHOTO
        || job.target_key != format!("target:room:{}", request.chat_id)
    {
        return Err(SendError::Conflict);
    }
    request.retained_status(job, known)?;
    Ok(request)
}

fn input(request: &p::EditChatPhotoRequest) -> Option<&Input> {
    request.photo.as_ref()?.input.as_ref()
}

pub(crate) fn direct_request(bytes: &[u8]) -> Result<p::EditChatPhotoRequest, SendError> {
    let r = exact_request(bytes)?;
    if matches!(input(&r), Some(Input::Empty(true))) {
        if r.chat_id <= 0 || r.operation_id != 0 {
            return Err(SendError::InvalidRequest);
        }
    } else {
        r.validate()?;
    }
    Ok(r)
}

pub(crate) fn check_edit(
    request: &p::EditChatPhotoRequest,
    response: &p::EditChatPhotoResponse,
) -> Result<(), SendError> {
    if request.operation_id == 0 {
        return (response.success && response.photo_update.is_none())
            .then_some(())
            .ok_or(SendError::InvalidRequest);
    }
    let status = response
        .photo_update
        .as_ref()
        .ok_or(SendError::InvalidRequest)?;
    response.check_commit(status)?;
    validate_decision(request, status, false)
}

pub(crate) fn check_channel_edit(
    request: &p::EditPhotoRequest,
    response: &p::EditPhotoResponse,
) -> Result<(), SendError> {
    let status = response
        .photo_update
        .as_ref()
        .ok_or(SendError::InvalidRequest)?;
    response.check_commit(status)?;
    validate_decision(request, status, false)
}

fn image(m: &p::ImageMetadata, measured: bool) -> bool {
    (1..=10_000).contains(&m.width)
        && (1..=10_000).contains(&m.height)
        && match m.format {
            0 => !measured,
            1 => !m.animated,
            2 => true,
            _ => false,
        }
        && m.validation
            .as_ref()
            .map_or(!measured, |v| v.profile == 2 && v.version == 1)
}

pub(crate) fn valid_representation(photo: &p::ChatPhoto) -> bool {
    representation(photo).is_ok()
}

fn representation(photo: &p::ChatPhoto) -> Result<&p::ImageMetadata, SendError> {
    let metadata = photo.metadata.as_ref().ok_or(SendError::InvalidRequest)?;
    if photo.photo_id <= 0
        || photo.file_id <= 0
        || photo.photo_id == photo.file_id
        || photo.has_video
        || photo.representation_revision.is_none_or(|r| r == 0)
        || !image(metadata, true)
        || photo
            .thumbnail
            .as_ref()
            .is_some_and(|t| !profile_receipt::thumbnail_fits(metadata, t.width, t.height))
        || photo.inline_preview.as_ref().is_some_and(|v| {
            crate::media::validate_tiny_preview(&v.jpeg).ok() != Some((v.width, v.height))
        })
    {
        return Err(SendError::InvalidRequest);
    }
    tinkle_sdk_schema::representations::validate_thumbnail(photo.file_id, photo.thumbnail.as_ref())
        .map_err(|_| SendError::InvalidRequest)?;
    Ok(metadata)
}

/// A status may stand alone. Any disclosed body must describe that same immutable main.
pub(crate) fn check_photo(
    original: Option<&p::EditChatPhotoRequest>,
    status: &p::ChatPhotoUpdate,
    photo: &p::ChatPhoto,
) -> Result<(), SendError> {
    let source = original
        .map(|r| r.photo.as_ref().ok_or(SendError::InvalidRequest))
        .transpose()?;
    check_source(
        source,
        status.state,
        status.reference_withheld,
        status.photo_id,
        photo,
    )
}

pub(crate) fn check_channel_photo(
    original: Option<&p::EditPhotoRequest>,
    status: &p::ChannelPhotoUpdate,
    photo: &p::ChatPhoto,
) -> Result<(), SendError> {
    let source = original
        .map(|r| r.photo.as_ref().ok_or(SendError::InvalidRequest))
        .transpose()?;
    check_source(
        source,
        status.state,
        status.reference_withheld,
        status.photo_id,
        photo,
    )
}

fn check_source(
    original: Option<&p::ChatPhotoSource>,
    state: i32,
    withheld: Option<bool>,
    photo_id: Option<i64>,
    photo: &p::ChatPhoto,
) -> Result<(), SendError> {
    if state != 3 || withheld != Some(false) || photo_id != Some(photo.photo_id) {
        return Err(SendError::InvalidRequest);
    }
    let metadata = representation(photo)?;
    let Some(source) = original else {
        return Ok(());
    };
    let matches = match &source.input {
        Some(Input::FileId(id)) => photo.file_id == *id && photo.inline_preview.is_none(),
        Some(Input::Photo(source)) => {
            source.file_id == photo.file_id
                && source.metadata.as_ref().is_none_or(|m| {
                    (m.width, m.height, m.animated)
                        == (metadata.width, metadata.height, metadata.animated)
                        && (m.format == 0 || m.format == metadata.format)
                })
                && photo
                    .inline_preview
                    .as_ref()
                    .is_none_or(|v| source.inline_preview.as_ref() == Some(v))
                && photo.thumbnail.as_ref().is_none_or(|t| {
                    source.thumbnail.as_ref().is_none_or(|s| {
                        (t.file_id, t.width, t.height) == (s.file_id, s.width, s.height)
                    })
                })
        }
        _ => false,
    };
    matches.then_some(()).ok_or(SendError::InvalidRequest)
}

impl Action for p::EditChatPhotoRequest {
    type Status = p::ChatPhotoUpdate;
    const METHOD: &'static str = rpc::EDIT_CHAT_PHOTO;
    const GET: &'static str = rpc::GET_CHAT_PHOTO_UPDATE;
    const CANCEL: &'static str = rpc::CANCEL_CHAT_PHOTO_UPDATE;

    fn original(bytes: &[u8]) -> Result<Self, SendError> {
        let r = exact_request(bytes)?;
        r.validate()?;
        Ok(r)
    }

    fn photo_claim(&self) -> Option<PhotoClaim> {
        Some(PhotoClaim::Chat(self.operation_id))
    }

    fn target(&self, _: i64) -> p::Target {
        room(self.chat_id)
    }

    fn validate(&self) -> Result<(), SendError> {
        if self.chat_id <= 0 || self.operation_id <= 0 {
            return Err(SendError::InvalidRequest);
        }
        if let Some(Input::Photo(source)) = input(self) {
            if source.metadata.as_ref().is_some_and(|m| {
                !image(m, false)
                    || source
                        .thumbnail
                        .as_ref()
                        .is_some_and(|t| !profile_receipt::thumbnail_fits(m, t.width, t.height))
            }) {
                return Err(SendError::InvalidRequest);
            }
        }
        validate_chat_source(self.photo.as_ref())
    }

    fn query(&self, cancel: bool) -> Vec<u8> {
        let (chat_id, operation_id) = (self.chat_id, self.operation_id);
        if cancel {
            p::CancelChatPhotoUpdateRequest {
                chat_id,
                operation_id,
            }
            .encode_to_vec()
        } else {
            p::GetChatPhotoUpdateRequest {
                chat_id,
                operation_id,
            }
            .encode_to_vec()
        }
    }

    fn submitted(&self, bytes: &[u8]) -> Result<Self::Status, SendError> {
        let response: p::EditChatPhotoResponse = decode(bytes)?;
        check_edit(self, &response)?;
        response.photo_update.ok_or(SendError::InvalidRequest)
    }

    fn retained_status(
        &self,
        job: &OutgoingJob,
        known: Option<&[u8]>,
    ) -> Result<Option<Self::Status>, SendError> {
        // A key collision is a definitive refusal of this input, not evidence
        // that the other binding belongs to this job. Never query or cancel it.
        if job
            .last_outcome
            .as_ref()
            .is_some_and(|o| o.code == crate::ErrorCode::AlreadyExists as i32)
        {
            return Err(SendError::Conflict);
        }
        let (_, status) = profile_operation::retained(job, self, known)?;
        if status
            .as_ref()
            .is_some_and(|s| Self::receipt(*s) != job.response)
        {
            return Err(SendError::Conflict);
        }
        Ok(status)
    }

    fn queried(&self, bytes: &[u8], cancel: bool) -> Result<Self::Status, SendError> {
        if cancel {
            return decode::<p::CancelChatPhotoUpdateResponse>(bytes)?
                .photo_update
                .ok_or(SendError::InvalidRequest);
        }
        let response: p::GetChatPhotoUpdateResponse = decode(bytes)?;
        let status = response.photo_update.ok_or(SendError::InvalidRequest)?;
        if let Some(photo) = response.photo {
            check_photo(Some(self), &status, &photo)?;
        }
        Ok(status)
    }

    fn receipt(status: Self::Status) -> Vec<u8> {
        p::EditChatPhotoResponse::retain(status).encode_to_vec()
    }

    fn bound(&self, status: &Self::Status) -> bool {
        bound(self, status)
    }
}

pub(crate) fn bound(request: &p::EditChatPhotoRequest, status: &p::ChatPhotoUpdate) -> bool {
    request.chat_id == status.chat_id
        && request.operation_id == status.operation_id
        && status.photo_id.is_none_or(|id| match input(request) {
            Some(Input::FileId(main)) => id != *main,
            Some(Input::Photo(source)) => id != source.file_id,
            _ => false,
        })
}

impl Sending<'_> {
    /// Offline receipt only. A remembered identity never restores a withheld reference.
    pub async fn retained_chat_photo_update(
        &self,
        job_id: String,
    ) -> Result<Option<p::ChatPhotoUpdate>, SendError> {
        let scope = Scope::capture(self.client).await?;
        let job = scope
            .store(move |db, p, s| db.outgoing(p, s, &job_id))
            .await?
            .ok_or(SendError::NotFound)?;
        if job.method != rpc::EDIT_CHAT_PHOTO {
            return Err(SendError::Conflict);
        }
        let request = p::EditChatPhotoRequest::original(&job.payload)?;
        if job.target_key != format!("target:room:{}", request.chat_id) {
            return Err(SendError::Conflict);
        }
        let claim = PhotoClaim::Chat(request.operation_id);
        let (job, known) = scope
            .store(move |db, p, _| {
                let known = db.check_photo_claim(p, &job, |other| claim.conflicts(other))?;
                Ok((job, known))
            })
            .await?;
        request.retained_status(&job, known.as_deref())
    }
}
