//! Trusted native adapter for the existing photo replacement writer.

use crate::FfiSendError;
use std::sync::Arc;
use tinkle_sdk::photo_replacement::{PhotoTarget, PreparedPhotoReplacement};

mod operation;
pub use operation::*;
mod visual;
pub use visual::*;
mod visual_job;
pub use visual_job::*;

/// Target of the existing native journal and photo RPC routes.
#[derive(Clone, Copy, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum FfiPhotoReplacementTarget {
    Profile,
    Room { id: i64 },
    Channel { id: i64 },
}

impl From<FfiPhotoReplacementTarget> for PhotoTarget {
    fn from(target: FfiPhotoReplacementTarget) -> Self {
        match target {
            FfiPhotoReplacementTarget::Profile => Self::Profile,
            FfiPhotoReplacementTarget::Room { id } => Self::Room(id),
            FfiPhotoReplacementTarget::Channel { id } => Self::Channel(id),
        }
    }
}

/// Parse the existing target vocabulary and exact decimal ID.
#[uniffi::export]
pub fn photo_replacement_target(
    kind: String,
    id: String,
) -> Result<FfiPhotoReplacementTarget, FfiSendError> {
    Ok(match PhotoTarget::parse(&kind, &id)? {
        PhotoTarget::Profile => FfiPhotoReplacementTarget::Profile,
        PhotoTarget::Room(id) => FfiPhotoReplacementTarget::Room { id },
        PhotoTarget::Channel(id) => FfiPhotoReplacementTarget::Channel { id },
    })
}

/// Validated source bound to one target, with no foreign constructor or dispatch methods.
#[derive(uniffi::Object)]
pub struct FfiPreparedPhotoReplacement(PreparedPhotoReplacement);

/// Validate metadata from a completed preparation, without copying preview or thumbnail values.
#[uniffi::export]
pub fn prepare_photo_replacement(
    target: FfiPhotoReplacementTarget,
    file_info: Vec<u8>,
    media_source: Vec<u8>,
    output_sha256: Vec<u8>,
) -> Result<Arc<FfiPreparedPhotoReplacement>, FfiSendError> {
    let prepared = PhotoTarget::from(target).prepare(&file_info, &media_source, &output_sha256)?;
    Ok(Arc::new(FfiPreparedPhotoReplacement(prepared)))
}

#[uniffi::export]
impl FfiPreparedPhotoReplacement {
    /// Mint a new keyed request. The native writer preserves these exact bytes for replay.
    pub fn request(&self, revision: String) -> Result<Vec<u8>, FfiSendError> {
        Ok(self.0.request(&revision)?)
    }
}

/// Derive get/cancel bytes from the original journaled request and confirm its target.
#[uniffi::export]
pub fn photo_replacement_selector(
    target: FfiPhotoReplacementTarget,
    request: Vec<u8>,
) -> Result<Vec<u8>, FfiSendError> {
    Ok(PhotoTarget::from(target).selector(&request)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use tinkle_sdk_schema::proto as p;

    #[test]
    fn native_adapter_preserves_full_width_target_and_keyed_selector() {
        let target = photo_replacement_target("room".into(), i64::MAX.to_string()).unwrap();
        assert_eq!(target, FfiPhotoReplacementTarget::Room { id: i64::MAX });
        let file_info = p::FileInfo {
            file_id: 42,
            size_bytes: 50,
            sha256: vec![3; 32].into(),
            ..Default::default()
        }
        .encode_to_vec();
        let media_source = p::MediaSource {
            media: Some(p::media_source::Media::Photo(p::PhotoSource {
                file_id: 42,
                metadata: Some(p::ImageMetadata {
                    width: 100,
                    height: 200,
                    ..Default::default()
                }),
                ..Default::default()
            })),
        }
        .encode_to_vec();
        assert!(matches!(
            prepare_photo_replacement(target, file_info.clone(), media_source.clone(), vec![2; 32]),
            Err(FfiSendError::InvalidRequest)
        ));
        let prepared =
            prepare_photo_replacement(target, file_info, media_source, vec![3; 32]).unwrap();
        let bytes = prepared.request(String::new()).unwrap();
        let request = p::EditChatPhotoRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(request.chat_id, i64::MAX);
        assert!(request.operation_id > 0);
        assert!(matches!(
            photo_replacement_selector(FfiPhotoReplacementTarget::Room { id: 42 }, bytes.clone()),
            Err(FfiSendError::InvalidRequest)
        ));
        assert_eq!(
            photo_replacement_selector(target, bytes).unwrap(),
            p::GetChatPhotoUpdateRequest {
                chat_id: i64::MAX,
                operation_id: request.operation_id,
            }
            .encode_to_vec()
        );
    }
}
