//! Protected-provider entry points. Request and origin evidence never enter the UI.
use super::FfiPreparedPhotoReplacement;
use crate::{FfiSendError, ServerTrustFfi, TinkleClient};
use std::sync::{Arc, Mutex};
use tinkle_sdk::photo_replacement::{
    ProfilePhotoOperation, ProfilePhotoOrigin, ProfilePhotoProgress, ProfilePhotoState,
};

#[derive(uniffi::Enum, Debug, PartialEq, Eq)]
pub enum PhotoOperationState {
    Prepared,
    Unconfirmed,
    Pending,
    Processing,
    Accepted,
    Failed,
    Canceled,
}

impl From<ProfilePhotoState> for PhotoOperationState {
    fn from(state: ProfilePhotoState) -> Self {
        match state {
            ProfilePhotoState::Prepared => Self::Prepared,
            ProfilePhotoState::Unconfirmed => Self::Unconfirmed,
            ProfilePhotoState::Pending => Self::Pending,
            ProfilePhotoState::Processing => Self::Processing,
            ProfilePhotoState::Accepted => Self::Accepted,
            ProfilePhotoState::Failed => Self::Failed,
            ProfilePhotoState::Canceled => Self::Canceled,
        }
    }
}

#[derive(uniffi::Enum)]
pub enum ProtectedPhotoProgress {
    Unconfirmed,
    Pending { revision: u64 },
    Processing { revision: u64 },
}

/// Original protected record. A missing origin must not be filled from current provisioning.
#[derive(uniffi::Record)]
pub struct ProtectedProfilePhoto {
    pub owner: i64,
    pub trust: ServerTrustFfi,
    pub host: String,
    pub port: u16,
    pub wire_epoch: String,
    pub database: String,
    pub incarnation: u64,
    pub job_id: String,
    pub request: Vec<u8>,
    pub progress: ProtectedPhotoProgress,
}

impl ProtectedProfilePhoto {
    fn origin<'a>(&'a self, trust: &'a tinkle_sdk::ServerTrust) -> ProfilePhotoOrigin<'a> {
        ProfilePhotoOrigin {
            owner: self.owner,
            trust,
            endpoint: (&self.host, self.port),
            wire_epoch: &self.wire_epoch,
            database: &self.database,
            incarnation: self.incarnation,
        }
    }
}

/// Native-only write capability. Neither a retained inspection nor a caller-created
/// record can be used to mint one.
#[derive(uniffi::Object)]
pub struct ProfilePhotoWrite(Mutex<Option<tinkle_sdk::photo_replacement::ProfilePhotoWrite>>);

#[uniffi::export]
impl ProfilePhotoWrite {
    pub fn original(&self) -> Result<ProtectedProfilePhoto, FfiSendError> {
        let guard = self.0.lock().map_err(|_| FfiSendError::Storage)?;
        let write = guard.as_ref().ok_or(FfiSendError::Conflict)?;
        let origin = write.origin()?;
        Ok(ProtectedProfilePhoto {
            owner: origin.owner,
            trust: ServerTrustFfi {
                server_public_key: origin.trust.server_public_key.to_vec(),
                server_key_id: origin.trust.server_key_id,
                scope: origin.trust.scope.clone(),
            },
            host: origin.endpoint.0.into(),
            port: origin.endpoint.1,
            wire_epoch: origin.wire_epoch.into(),
            database: origin.database.into(),
            incarnation: origin.incarnation,
            job_id: write.job_id().into(),
            request: write.request().into(),
            progress: ProtectedPhotoProgress::Unconfirmed,
        })
    }

    pub fn take_intent(&self) -> Result<Arc<ProfilePhotoIntent>, FfiSendError> {
        let write = self
            .0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .take()
            .ok_or(FfiSendError::Conflict)?;
        Ok(Arc::new(ProfilePhotoIntent(Mutex::new(Some(
            write.into_operation(),
        )))))
    }
}

/// Exactly one action can consume an inspection, even through concurrent native references.
#[derive(uniffi::Object)]
pub struct ProfilePhotoIntent(Mutex<Option<ProfilePhotoOperation>>);

impl ProfilePhotoIntent {
    fn take(&self) -> Result<ProfilePhotoOperation, FfiSendError> {
        self.0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .take()
            .ok_or(FfiSendError::Conflict)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl ProfilePhotoIntent {
    pub fn revision(&self) -> Result<i64, FfiSendError> {
        self.0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .as_ref()
            .map(ProfilePhotoOperation::revision)
            .ok_or(FfiSendError::Conflict)
    }

    pub fn state(&self) -> Result<PhotoOperationState, FfiSendError> {
        self.0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .as_ref()
            .map(|operation| operation.state().into())
            .ok_or(FfiSendError::Conflict)
    }

    pub async fn check(&self) -> Result<PhotoOperationState, FfiSendError> {
        Ok(self.take()?.check().await?.into())
    }

    pub async fn cancel(&self) -> Result<PhotoOperationState, FfiSendError> {
        Ok(self.take()?.cancel().await?.into())
    }

    pub async fn retry(&self) -> Result<PhotoOperationState, FfiSendError> {
        Ok(self.take()?.retry().await?.into())
    }

    pub async fn discard(&self) -> Result<(), FfiSendError> {
        Ok(self.take()?.discard().await?)
    }

    pub async fn dismiss(&self) -> Result<(), FfiSendError> {
        Ok(self.take()?.dismiss().await?)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn prepare_profile_photo_write(
        &self,
        owner: i64,
        prepared: Arc<FfiPreparedPhotoReplacement>,
        revision: String,
    ) -> Result<Arc<ProfilePhotoWrite>, FfiSendError> {
        let write = self
            .core_client()
            .sending()
            .prepare_profile_photo_write(owner, &prepared.0, &revision)
            .await?;
        Ok(Arc::new(ProfilePhotoWrite(Mutex::new(Some(write)))))
    }

    /// New mirrors require a surviving exact job. Never import a missing preparation.
    pub async fn reopen_profile_photo_write(
        &self,
        record: ProtectedProfilePhoto,
    ) -> Result<Arc<ProfilePhotoIntent>, FfiSendError> {
        if !matches!(record.progress, ProtectedPhotoProgress::Unconfirmed) {
            return Err(FfiSendError::Conflict);
        }
        let trust = record
            .trust
            .clone()
            .core()
            .map_err(|_| FfiSendError::ScopeChanged)?;
        let operation = self
            .core_client()
            .sending()
            .reopen_profile_photo_write(
                record.origin(&trust),
                record.job_id.clone(),
                &record.request,
            )
            .await?;
        Ok(Arc::new(ProfilePhotoIntent(Mutex::new(Some(operation)))))
    }

    pub async fn local_profile_photo_intent(
        &self,
        owner: i64,
        job_id: String,
        request: Vec<u8>,
    ) -> Result<Arc<ProfilePhotoIntent>, FfiSendError> {
        let operation = self
            .core_client()
            .sending()
            .local_profile_photo_operation(owner, job_id, &request)
            .await?;
        Ok(Arc::new(ProfilePhotoIntent(Mutex::new(Some(operation)))))
    }

    /// Only for a drained protected writer with independently preserved original scope.
    pub async fn adopt_profile_photo(
        &self,
        mut record: ProtectedProfilePhoto,
    ) -> Result<Arc<ProfilePhotoIntent>, FfiSendError> {
        let trust = record
            .trust
            .clone()
            .core()
            .map_err(|_| FfiSendError::ScopeChanged)?;
        let request = std::mem::take(&mut record.request);
        let progress = match record.progress {
            ProtectedPhotoProgress::Unconfirmed => ProfilePhotoProgress::Unconfirmed,
            ProtectedPhotoProgress::Pending { revision } => ProfilePhotoProgress::Pending(revision),
            ProtectedPhotoProgress::Processing { revision } => {
                ProfilePhotoProgress::Processing(revision)
            }
        };
        let operation = self
            .core_client()
            .sending()
            .adopt_profile_photo(
                record.origin(&trust),
                record.job_id.clone(),
                request,
                progress,
            )
            .await?;
        Ok(Arc::new(ProfilePhotoIntent(Mutex::new(Some(operation)))))
    }
}
