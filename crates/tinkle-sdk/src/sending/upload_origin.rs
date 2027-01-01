//! An unscoped checkpoint cannot supply its own origin, even after a successful reopen.
use super::*;
use crate::photo_replacement::ProfilePhotoOrigin;
use tinkle_sdk_storage::media_transfers::{Measurement, RetainedUpload};

/// Original provider evidence for one upload. The namespace must have been
/// protected with the source, not inferred from the currently active account.
pub struct ProtectedUpload {
    pub enrollment_scope: String,
    pub options: crate::UploadParams,
    pub size_bytes: i64,
    pub source_sha256: [u8; 32],
    pub upload_id: Option<String>,
    pub file_id: Option<i64>,
}

impl Sending<'_> {
    /// Bind a previously unscoped checkpoint locally, after the old writer drains.
    /// No file is opened and no Begin, part, completion or abort is sent.
    pub async fn adopt_upload(
        &self,
        origin: ProfilePhotoOrigin<'_>,
        record: ProtectedUpload,
    ) -> Result<(), SendError> {
        let scope = Scope::capture(self.client).await?;
        actions::profile_operation::check_writer_origin(&scope, &origin).await?;
        let deployment = crate::files::transfer_namespace(
            &*scope.client.trust_source.read().await,
            &scope.principal,
        );
        if record.enrollment_scope != deployment {
            return Err(SendError::ScopeChanged);
        }
        let options = record.options;
        if !(1..=256).contains(&options.idempotency_key.len())
            || record.size_bytes < 0
            || options.file_name.as_ref().is_some_and(|s| s.len() > 1024)
            || options.mime_type.as_ref().is_some_and(|s| s.len() > 256)
            || options
                .sha256
                .as_deref()
                .is_some_and(|v| v != record.source_sha256)
            || options.processing_intent == Some(p::MediaProcessingIntent::Unspecified)
        {
            return Err(SendError::InvalidRequest);
        }
        let id = crate::files::upload_job_id(&options.idempotency_key);
        let begin = p::BeginUploadRequest {
            idempotency_key: options.idempotency_key,
            size_bytes: record.size_bytes,
            file_name: options.file_name,
            mime_type: options.mime_type,
            sha256: options.sha256.map(Into::into),
            processing_intent: options.processing_intent.map(|v| v as i32),
        };
        let proof = crate::files::upload_proof(&begin, &record.source_sha256);
        let facts = Measurement {
            deployment,
            incarnation: scope.incarnation,
            total: record.size_bytes,
            digest: record.source_sha256,
            representation: None,
        };
        let database = origin.database.to_owned();
        scope
            .store(move |db, p, _| {
                db.adopt_upload(
                    p,
                    RetainedUpload {
                        database: &database,
                        job_id: &id,
                        proof: &proof,
                        upload_id: record.upload_id.as_deref(),
                        file_id: record.file_id,
                        facts: &facts,
                    },
                )
            })
            .await
    }
}
