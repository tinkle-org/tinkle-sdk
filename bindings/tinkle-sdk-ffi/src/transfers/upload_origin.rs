//! Trusted native migration only. This record is not an application transfer identifier.
use super::*;
use crate::authored_sends::ProtectedAuthoredOrigin;
use tinkle_sdk::photo_replacement::ProfilePhotoOrigin;

#[derive(uniffi::Record)]
pub struct ProtectedUpload {
    pub origin: ProtectedAuthoredOrigin,
    pub enrollment_scope: String,
    pub options: FfiUploadOptions,
    pub size_bytes: i64,
    pub source_sha256: Vec<u8>,
    pub upload_id: Option<String>,
    pub file_id: Option<i64>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn adopt_upload(&self, record: ProtectedUpload) -> Result<(), FfiSendError> {
        let original = record.origin;
        let trust = original
            .trust
            .core()
            .map_err(|_| FfiSendError::InvalidRequest)?;
        let origin = ProfilePhotoOrigin {
            owner: original.owner,
            trust: &trust,
            endpoint: (&original.host, original.port),
            wire_epoch: &original.wire_epoch,
            database: &original.database,
            incarnation: original.incarnation,
        };
        let checkpoint = tinkle_sdk::sending::ProtectedUpload {
            enrollment_scope: record.enrollment_scope,
            options: record.options.into(),
            size_bytes: record.size_bytes,
            source_sha256: record
                .source_sha256
                .try_into()
                .map_err(|_| FfiSendError::InvalidRequest)?,
            upload_id: record.upload_id,
            file_id: record.file_id,
        };
        self.core_client()
            .sending()
            .adopt_upload(origin, checkpoint)
            .await?;
        Ok(())
    }
}
