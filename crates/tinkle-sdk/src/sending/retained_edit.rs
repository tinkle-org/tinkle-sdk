//! Reuse a completed preparation without invoking an encoder or resuming an upload.
use super::{preparation_job, AttachmentManifest, Scope, Sending};
use crate::TinkleError;
use prost::Message;
use tinkle_sdk_schema::proto::{self as p, media_source::Media};
use tinkle_sdk_storage::StorageError;

fn unavailable() -> TinkleError {
    TinkleError::Codec("replacement attachment unavailable".into())
}

#[derive(PartialEq)]
struct Prepared {
    source: p::MediaSource,
    files: Vec<(i64, [u8; 32])>,
}

fn retained(
    db: &crate::Storage,
    principal: &str,
    source: &str,
    deployment: &str,
    key: &str,
) -> Result<Prepared, StorageError> {
    let id = preparation_job(source, key);
    let completed = |job_id: &str, namespace: &str| {
        db.file_transfer_intent(principal, job_id)?
            .map(|intent| intent.job)
            .filter(|job| {
                job.kind == "upload"
                    && job.state == "complete"
                    && job.file_scope == namespace
                    && job.file_id > 0
            })
            .ok_or(StorageError::IntentConflict)
    };
    let parent = completed(&id, source)?;
    let child = |part| completed(&format!("upload:{id}:{part}"), deployment);
    let manifest = AttachmentManifest::decode(&parent.session_json)
        .map_err(|_| StorageError::IntentConflict)?;
    if parent.temp_path != manifest.artifact_path || child("main")?.file_id != parent.file_id {
        return Err(StorageError::IntentConflict);
    }
    let mut files = vec![(parent.file_id, manifest.output_sha256)];
    let mut source = p::MediaSource::decode(&*manifest.media_source)
        .map_err(|_| StorageError::IntentConflict)?;
    let (main, thumbnail) = match source.media.as_mut() {
        Some(Media::Photo(v)) => (&mut v.file_id, Some(&mut v.thumbnail)),
        Some(Media::Video(v)) => (&mut v.file_id, Some(&mut v.thumbnail)),
        Some(Media::Document(v)) if v.attributes.is_empty() => {
            (&mut v.file_id, Some(&mut v.thumbnail))
        }
        Some(Media::Audio(v)) => (&mut v.file_id, Some(&mut v.thumbnail)),
        Some(Media::Voice(v)) => (&mut v.file_id, None),
        _ => return Err(StorageError::IntentConflict),
    };
    if *main != 0 || thumbnail.as_ref().is_some_and(|v| v.is_some()) {
        return Err(StorageError::IntentConflict);
    }
    *main = parent.file_id;
    if let Some(t) = manifest.thumbnail {
        let file_id = child("thumbnail")?.file_id;
        if file_id == parent.file_id {
            return Err(StorageError::IntentConflict);
        }
        files.push((file_id, t.sha256));
        *thumbnail.ok_or(StorageError::IntentConflict)? = Some(p::ThumbnailSource {
            file_id,
            width: t.width,
            height: t.height,
        });
    }
    Ok(Prepared { source, files })
}

impl Sending<'_> {
    /// Resolve an ordered selection against the current enrollment without reuploading.
    pub(super) async fn prepared_sources(
        scope: &std::sync::Arc<Scope>,
        keys: Vec<String>,
    ) -> Result<Vec<p::MediaSource>, super::SendError> {
        if !(1..=10).contains(&keys.len())
            || keys
                .iter()
                .enumerate()
                .any(|(index, k)| !(1..=200).contains(&k.len()) || keys[..index].contains(k))
        {
            return Err(super::SendError::InvalidRequest);
        }
        let namespace = crate::files::transfer_namespace(
            &*scope.client.trust_source.read().await,
            &scope.principal,
        );
        let sources = scope
            .store(move |db, p, s| {
                keys.iter()
                    .map(|key| retained(db, p, s, &namespace, key).map(|v| v.source))
                    .collect::<Result<Vec<_>, _>>()
            })
            .await?;
        for source in &sources {
            crate::services::validate_media(Some(source))?;
        }
        Ok(sources)
    }

    pub(crate) async fn retained_edit_media(
        &self,
        owner: i64,
        incarnation: u64,
        key: String,
    ) -> Result<p::MediaSource, TinkleError> {
        if !(1..=200).contains(&key.len()) {
            return Err(unavailable());
        }
        let scope = Scope::capture(self.client)
            .await
            .map_err(|_| unavailable())?;
        if scope.principal != format!("user:{owner}") || scope.cache_incarnation() != incarnation {
            return Err(unavailable());
        }
        let deployment = crate::files::transfer_namespace(
            &*scope.client.trust_source.read().await,
            &scope.principal,
        );
        let load = || {
            let key = key.clone();
            let deployment = deployment.clone();
            scope.store(move |db, principal, source| {
                retained(db, principal, source, &deployment, &key)
            })
        };
        let prepared = load().await.map_err(|_| unavailable())?;
        crate::services::validate_media(Some(&prepared.source))?;
        for &(file_id, digest) in &prepared.files {
            scope.check().map_err(|_| unavailable())?;
            // No context: only the authenticated uploader can authorize this file.
            let info = self
                .client
                .files()
                .get_file_info(p::GetFileInfoRequest {
                    file_id,
                    file_access_context: None,
                })
                .await?;
            if !info.file.is_some_and(|f| {
                f.file_id == file_id && f.size_bytes >= 0 && f.sha256.as_ref() == digest
            }) {
                return Err(unavailable());
            }
        }
        if load().await.map_err(|_| unavailable())? != prepared {
            return Err(unavailable());
        }
        Ok(prepared.source)
    }
}
