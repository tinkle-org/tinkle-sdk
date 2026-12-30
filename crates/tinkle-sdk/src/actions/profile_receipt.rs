//! Profile photo command bodies are live disclosure, never retained evidence.
use super::*;
use crate::service_catalog::mutation_response::exact_fields;
use tinkle_sdk_schema::methods::accountservice as rpc;

impl Action for p::SetProfilePhotoRequest {
    type Status = p::ProfilePhotoUpdate;
    const METHOD: &'static str = rpc::SET_PROFILE_PHOTO;
    const GET: &'static str = rpc::GET_PROFILE_PHOTO_UPDATE;
    const CANCEL: &'static str = rpc::CANCEL_PROFILE_PHOTO_UPDATE;

    fn original(bytes: &[u8]) -> Result<Self, SendError> {
        direct_request(bytes)
    }

    fn photo_claim(&self) -> Option<PhotoClaim> {
        Some(PhotoClaim::Profile(self.request_id.clone()))
    }

    fn target(&self, actor: i64) -> p::Target {
        user(actor)
    }

    fn validate(&self) -> Result<(), SendError> {
        if self.expected_revision == 0 || !uuid(&self.request_id) {
            return Err(SendError::InvalidRequest);
        }
        let s = self.source.as_ref().ok_or(SendError::InvalidRequest)?;
        let metadata = profile_metadata(s.metadata.as_ref())?;
        if s.thumbnail
            .as_ref()
            .is_some_and(|t| !thumbnail_fits(metadata, t.width, t.height))
        {
            return Err(SendError::InvalidRequest);
        }
        validate_visual(
            s.file_id,
            s.inline_preview.as_ref(),
            s.thumbnail.as_ref(),
            160,
        )
    }

    fn query(&self, cancel: bool) -> Vec<u8> {
        if cancel {
            p::CancelProfilePhotoUpdateRequest {
                request_id: self.request_id.clone(),
            }
            .encode_to_vec()
        } else {
            p::GetProfilePhotoUpdateRequest {
                request_id: self.request_id.clone(),
            }
            .encode_to_vec()
        }
    }

    fn submitted(&self, bytes: &[u8]) -> Result<Self::Status, SendError> {
        // Only the live path may carry a photo or update siblings. Stored receipts are
        // SDK-produced, so a merged or noncanonical encoding is not valid evidence.
        let (status, _) = submission(bytes)?;
        if Self::receipt(status.clone()) != bytes || !self.bound(&status) {
            return Err(SendError::InvalidRequest);
        }
        Ok(status)
    }

    fn submitted_live(&self, bytes: &[u8], scope: &Scope) -> Result<Self::Status, SendError> {
        // The command reply splitter already validated the original receipt wire.
        let (status, photo) = submission(bytes)?;
        check_photo(self, returning_actor(scope)?, &status, photo.as_ref())?;
        Ok(status)
    }

    fn retained_status(
        &self,
        job: &OutgoingJob,
        known: Option<&[u8]>,
    ) -> Result<Option<Self::Status>, SendError> {
        profile_operation::retained(job, self, known).map(|(_, status)| status)
    }

    fn queried(&self, bytes: &[u8], cancel: bool) -> Result<Self::Status, SendError> {
        if cancel {
            decode::<p::CancelProfilePhotoUpdateResponse>(bytes)?.photo_update
        } else {
            decode::<p::GetProfilePhotoUpdateResponse>(bytes)?.photo_update
        }
        .ok_or(SendError::InvalidRequest)
    }

    fn looked_up(&self, bytes: &[u8], scope: &Scope) -> Result<Self::Status, SendError> {
        // Check both singular fields before decoding can merge a contradictory photo.
        exact_fields(".tinkle.v1.GetProfilePhotoUpdateResponse", bytes)
            .map_err(|_| SendError::InvalidRequest)?;
        let response: p::GetProfilePhotoUpdateResponse = decode(bytes)?;
        let status = response.photo_update.ok_or(SendError::InvalidRequest)?;
        check_photo(
            self,
            returning_actor(scope)?,
            &status,
            response.photo.as_ref(),
        )?;
        Ok(status)
    }

    fn receipt(status: Self::Status) -> Vec<u8> {
        p::SetProfilePhotoResponse::retain(status).encode_to_vec()
    }

    fn bound(&self, status: &Self::Status) -> bool {
        self.request_id == status.request_id
            // Even a bodyless receipt cannot name the main file as the gallery entry.
            && status.photo_id.is_none_or(|id| self.source.as_ref().is_some_and(|s| s.file_id != id))
            // Selecting an already-selected entry does not advance the gallery.
            && (status.state != 3 || status.gallery_revision >= self.expected_revision)
    }
}

/// A malformed retained selector cannot prove that the UUID is free. Avoid media
/// validation under the writer lock; only the exact wire and selector matter here.
pub(super) fn conflicts(bytes: &[u8], id: &str) -> bool {
    exact_request(bytes).map_or(true, |r| !uuid(&r.request_id) || r.request_id == id)
}

pub(super) fn exact_request(bytes: &[u8]) -> Result<p::SetProfilePhotoRequest, SendError> {
    exact_fields(".tinkle.v1.SetProfilePhotoRequest", bytes)
        .map_err(|_| SendError::InvalidRequest)?;
    decode(bytes)
}

/// Inspect an original request without canonicalizing the bytes sent to the peer.
pub(crate) fn direct_request(bytes: &[u8]) -> Result<p::SetProfilePhotoRequest, SendError> {
    let request = exact_request(bytes)?;
    request.validate()?;
    Ok(request)
}

/// Check a live direct receipt after its independently framed updates have been split off.
pub(crate) fn direct_submission(
    request: &p::SetProfilePhotoRequest,
    owner: Option<i64>,
    bytes: &[u8],
) -> Result<p::SetProfilePhotoResponse, SendError> {
    let (status, photo) = submission(bytes)?;
    validate_decision(request, &status, false)?;
    if owner.is_none() && status.photo_id.is_some() {
        return Err(SendError::InvalidRequest);
    }
    check_photo(request, owner, &status, photo.as_ref())?;
    let mut response = p::SetProfilePhotoResponse::retain(status);
    response.photo = photo;
    Ok(response)
}

fn returning_actor(scope: &Scope) -> Result<Option<i64>, SendError> {
    if scope.generation.as_ref().is_some_and(|g| g.returning) {
        actor(scope).map(Some)
    } else {
        Ok(None)
    }
}

fn submission(bytes: &[u8]) -> Result<(p::ProfilePhotoUpdate, Option<p::ProfilePhoto>), SendError> {
    let mut response: p::SetProfilePhotoResponse = decode(bytes)?;
    let status = response
        .photo_update
        .take()
        .ok_or(SendError::InvalidRequest)?;
    response.check_commit(&status)?;
    Ok((status, response.photo))
}

/// Bind an optional body to the original source and this reply's disclosure only.
fn check_photo(
    request: &p::SetProfilePhotoRequest,
    owner: Option<i64>,
    status: &p::ProfilePhotoUpdate,
    photo: Option<&p::ProfilePhoto>,
) -> Result<(), SendError> {
    let Some(photo) = photo else { return Ok(()) };
    let source = request.source.as_ref().ok_or(SendError::InvalidRequest)?;
    // Disclosure can omit either sidecar, but only a thumbnail can be generated.
    if photo.file_id != source.file_id
        || photo.metadata != source.metadata
        || photo.thumbnail.as_ref().is_some_and(|t| {
            source.thumbnail.as_ref().is_some_and(|supplied| {
                (t.file_id, t.width, t.height)
                    != (supplied.file_id, supplied.width, supplied.height)
            })
        })
        || photo
            .inline_preview
            .as_ref()
            .is_some_and(|v| source.inline_preview.as_ref() != Some(v))
    {
        return Err(SendError::InvalidRequest);
    }
    check_disclosed_photo(owner, status, photo)
}

/// Validate the disclosed photo without assuming access to the original Set request.
pub(crate) fn check_disclosed_photo(
    owner: Option<i64>,
    status: &p::ProfilePhotoUpdate,
    photo: &p::ProfilePhoto,
) -> Result<(), SendError> {
    let metadata = profile_metadata(photo.metadata.as_ref())?;
    if status.state != 3
        || status.reference_withheld != Some(false)
        || !valid_photo_identity(photo)
        || status.photo_id != Some(photo.photo_id)
        || owner != Some(photo.user_id)
        || photo.representation_revision == Some(0)
    {
        return Err(SendError::InvalidRequest);
    }
    tinkle_sdk_schema::representations::validate_thumbnail(photo.file_id, photo.thumbnail.as_ref())
        .map_err(|_| SendError::InvalidRequest)?;
    if photo
        .thumbnail
        .as_ref()
        .is_some_and(|t| !thumbnail_fits(metadata, t.width, t.height))
        || photo.inline_preview.as_ref().is_some_and(|v| {
            crate::media::validate_tiny_preview(&v.jpeg).ok() != Some((v.width, v.height))
        })
    {
        return Err(SendError::InvalidRequest);
    }
    Ok(())
}

/// Disclosed entries must carry distinct gallery and file IDs and a valid insertion time.
pub(crate) fn valid_photo_identity(photo: &p::ProfilePhoto) -> bool {
    photo.photo_id > 0
        && photo.file_id > 0
        && photo.photo_id != photo.file_id
        && photo.created_at.as_ref().is_some_and(|t| {
            (1..=253_402_300_799).contains(&t.seconds) && (0..1_000_000_000).contains(&t.nanos)
        })
}

fn profile_metadata(metadata: Option<&p::ImageMetadata>) -> Result<&p::ImageMetadata, SendError> {
    let m = metadata.ok_or(SendError::InvalidRequest)?;
    if !(1..=4096).contains(&m.width)
        || !(1..=4096).contains(&m.height)
        || m.animated
        || !matches!(m.format, 1 | 2)
        || !m
            .validation
            .as_ref()
            .is_some_and(|v| v.profile == 1 && v.version == 1)
    {
        return Err(SendError::InvalidRequest);
    }
    Ok(m)
}

// Match the recipient photo contract: a smaller output, rounded on its short axis.
pub(super) fn thumbnail_fits(main: &p::ImageMetadata, width: u32, height: u32) -> bool {
    let (w, h) = (u64::from(width), u64::from(height));
    let (mw, mh) = (u64::from(main.width), u64::from(main.height));
    if !(1..=160).contains(&w) || !(1..=160).contains(&h) || w > mw || h > mh || w * h >= mw * mh {
        return false;
    }
    if mw >= mh {
        h == ((w * mh + mw / 2) / mw).max(1)
    } else {
        w == ((h * mw + mh / 2) / mh).max(1)
    }
}
