//! Single-attempt self gallery read, separate from representation refresh and photo writes.

use crate::{Account, CancelToken, Client, TinkleError, TrustSource};
use prost::Message as _;
use std::{path::Path, sync::Arc};
use tinkle_sdk_schema::{methods::accountservice::GET_PROFILE_PHOTOS, proto as p};

/// One retained gallery entry. A file ID is not a grant to download the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnerPhoto {
    /// Positive stable gallery-entry ID, distinct from the file ID.
    pub photo_id: i64,
    /// Positive main file ID for use with the exact profile-photo access reference.
    pub file_id: i64,
}

/// A single consistent self gallery snapshot from the authenticated server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerPhotoGallery {
    /// The admitted account, also needed for the native file access reference.
    pub owner_id: i64,
    /// The positive gallery revision from this snapshot, not a representation revision.
    pub gallery_revision: u64,
    /// The selected entry ID, or zero if the server explicitly reported no selection.
    pub selected_photo_id: i64,
    /// Entries in server order (newest insertion first), independent of selection.
    pub photos: Vec<OwnerPhoto>,
}

impl Account<'_> {
    /// Read the admitted account's gallery once. Never connects, retries, or updates the cache.
    /// A reply from a retired account, enrollment source, or connection is not published.
    pub async fn get_owner_photo_gallery(&self) -> Result<OwnerPhotoGallery, TinkleError> {
        self.read_owner_photo_gallery(None, &CancelToken::new())
            .await
            .map(|(gallery, _)| gallery)
    }

    /// Read a gallery only if the displayed owner still matches the admitted account.
    pub async fn get_owner_photo_gallery_for(
        &self,
        expected_owner: i64,
    ) -> Result<OwnerPhotoGallery, TinkleError> {
        self.read_owner_photo_gallery(Some(expected_owner), &CancelToken::new())
            .await
            .map(|(gallery, _)| gallery)
    }

    /// Reread the self gallery, then download the exact current photo to a host-protected path.
    pub async fn download_owner_photo(
        &self,
        expected_owner: i64,
        photo_id: i64,
        path: &Path,
        cancel: Option<CancelToken>,
    ) -> Result<(), TinkleError> {
        if photo_id <= 0 {
            return Err(TinkleError::Configuration("invalid owner photo ID".into()));
        }
        let cancel = cancel.unwrap_or_default();
        let (gallery, caller) = self
            .read_owner_photo_gallery(Some(expected_owner), &cancel)
            .await?;
        let photo = gallery
            .photos
            .iter()
            .find(|photo| photo.photo_id == photo_id)
            .ok_or_else(|| {
                TinkleError::Configuration("photo is not in the current owner gallery".into())
            })?;
        let context = p::FileAccessContext {
            reference: Some(p::file_access_context::Reference::ProfilePhoto(
                p::ProfilePhotoReference {
                    user_id: gallery.owner_id,
                    photo_id,
                },
            )),
        };
        // Use the gallery's captured account/application fence for the file read.
        crate::files::DownloadManager::new(caller)
            .download_to_path_with_context(photo.file_id, path, context, Some(cancel))
            .await?;
        Ok(())
    }

    async fn read_owner_photo_gallery(
        &self,
        expected_owner: Option<i64>,
        cancel: &CancelToken,
    ) -> Result<(OwnerPhotoGallery, Client), TinkleError> {
        let client = self.client;
        let authority = client.authorization.generation()?;
        let (epoch, revision) = client.transfer_application_fence()?;
        let generation = client.session_generation()?;
        if client
            .call_generation
            .as_ref()
            .is_some_and(|bound| !Arc::ptr_eq(bound, &generation))
        {
            return Err(retired());
        }
        let caller = client
            .for_application_scope(epoch, revision)
            .for_session_generation(generation.clone());
        // A source switch invalidates its revision before retiring the old socket.
        let check = || {
            authority.check(&caller)?;
            caller.check_call_admission(GET_PROFILE_PHOTOS)?;
            if generation.source_revision != revision
                || caller.is_locally_suspended()
                || caller.owner_gone().is_cancelled()
                || !caller.session_state.active_on(&generation)
            {
                return Err(retired());
            }
            Ok(())
        };
        check()?;
        let owner_id = match &*caller.trust_source.try_read().map_err(|_| retired())? {
            TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
            _ => None,
        }
        .filter(|id| *id > 0)
        .ok_or_else(unbound)?;
        if expected_owner.is_some_and(|owner| owner != owner_id)
            || *caller.principal.try_read().map_err(|_| retired())? != format!("user:{owner_id}")
        {
            return Err(unbound());
        }
        check()?;

        // Self is selected by omission, not by a caller-provided owner or an explicit zero.
        let request = p::GetProfilePhotosRequest { user_id: None };
        let bytes = caller
            .call_raw_cancellable(GET_PROFILE_PHOTOS, request.encode_to_vec(), 30_000, cancel)
            .await?;
        let gallery = decode_gallery(&bytes, owner_id)?;
        check()?;
        Ok((gallery, caller))
    }
}

fn retired() -> TinkleError {
    TinkleError::NotConnected("owner photo gallery scope retired".into())
}

fn unbound() -> TinkleError {
    TinkleError::Configuration("owner photo gallery requires the bound ACTIVE principal".into())
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid owner photo gallery".into())
}

/// Validate the snapshot as a whole; never return a partial gallery or infer selection.
fn decode_gallery(bytes: &[u8], owner_id: i64) -> Result<OwnerPhotoGallery, TinkleError> {
    // Keep the classic reader's 1 MiB ceiling, before decoding untrusted bytes.
    if bytes.len() > 1_048_576 {
        return Err(invalid());
    }
    let response = p::GetProfilePhotosResponse::decode(bytes).map_err(|_| invalid())?;
    let gallery_revision = response
        .gallery_revision
        .filter(|r| *r > 0)
        .ok_or_else(invalid)?;
    let selected_photo_id = response.selected_photo_id.ok_or_else(invalid)?;
    if selected_photo_id < 0 || response.photos.len() > 10 {
        return Err(invalid());
    }
    let mut photos: Vec<OwnerPhoto> = Vec::with_capacity(response.photos.len());
    for photo in response.photos {
        if photo.user_id != owner_id
            || photo.photo_id <= 0
            || photo.file_id <= 0
            || photos.iter().any(|entry| entry.photo_id == photo.photo_id)
        {
            return Err(invalid());
        }
        photos.push(OwnerPhoto {
            photo_id: photo.photo_id,
            file_id: photo.file_id,
        });
    }
    if selected_photo_id != 0
        && !photos
            .iter()
            .any(|photo| photo.photo_id == selected_photo_id)
    {
        return Err(invalid());
    }
    Ok(OwnerPhotoGallery {
        owner_id,
        gallery_revision,
        selected_photo_id,
        photos,
    })
}
