//! Preparation and retained selectors for the native photo replacement writer.

pub use crate::sending::actions::{profile_operation::*, VisualAction};
use crate::SendError;
use prost::encoding::{decode_key, decode_varint, WireType};
use prost::Message as _;
use rand::RngCore as _;
use std::num::NonZeroU64;
use tinkle_sdk_schema::proto as p;

const MAX_WIRE_BYTES: usize = 1_048_576;
const MAX_IMAGE_BYTES: u64 = 10_000_000;

/// A native journal target. Room and channel IDs must fit a positive wire int64.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhotoTarget {
    Profile,
    Room(i64),
    Channel(i64),
}

impl PhotoTarget {
    /// Parse the same canonical target strings used to name the existing journal slots.
    pub fn parse(kind: &str, id: &str) -> Result<Self, SendError> {
        match kind {
            "profile" if id.is_empty() => Ok(Self::Profile),
            "room" => Ok(Self::Room(positive_id(decimal(id)?.get())?)),
            "channel" => Ok(Self::Channel(positive_id(decimal(id)?.get())?)),
            _ => Err(SendError::InvalidRequest),
        }
    }

    /// Validate prepared attachment evidence without fetching or decoding image bytes.
    pub fn prepare(
        self,
        file_info: &[u8],
        media_source: &[u8],
        output_sha256: &[u8],
    ) -> Result<PreparedPhotoReplacement, SendError> {
        let profile = self == Self::Profile;
        // Tag zero cannot occur on the wire. Room/channel did not inspect MIME or animation.
        let [file, size, digest, mime] = fields(file_info, [1, 2, 3, if profile { 4 } else { 0 }])?;
        let [photo] = fields(media_source, [1])?;
        let [file_id, metadata] = fields(photo.bytes()?, [1, 2])?;
        let [width, height, animated] =
            fields(metadata.bytes()?, [1, 2, if profile { 3 } else { 0 }])?;
        let file_id = file_id.number()?;
        if file.number()? != file_id
            || !(1..=MAX_IMAGE_BYTES).contains(&size.number()?)
            || output_sha256.len() != 32
            || digest.bytes()? != output_sha256
        {
            return Err(SendError::InvalidRequest);
        }
        let file_id = positive_id(file_id)?;
        let (width, height) = (width.number()?, height.number()?);
        let max = if profile { 4096 } else { 10_000 };
        if !(1..=max).contains(&width) || !(1..=max).contains(&height) {
            return Err(SendError::InvalidRequest);
        }
        // The legacy writer omitted optional previews/thumbnails; keep the exact source shape.
        let source = match self {
            Self::Profile if animated.number()? == 0 => {
                let format = match mime.bytes()? {
                    b"image/png" => p::ImageFormat::Png,
                    b"image/webp" => p::ImageFormat::Webp,
                    _ => return Err(SendError::InvalidRequest),
                };
                Source::Profile(p::ProfilePhotoSource {
                    file_id,
                    metadata: Some(p::ImageMetadata {
                        width: u32::try_from(width).map_err(|_| SendError::InvalidRequest)?,
                        height: u32::try_from(height).map_err(|_| SendError::InvalidRequest)?,
                        animated: false,
                        format: format as i32,
                        validation: Some(p::MediaValidation {
                            profile: p::MediaValidationProfile::StrictLossless as i32,
                            version: 1,
                        }),
                    }),
                    ..Default::default()
                })
            }
            Self::Room(id) if id > 0 => Source::Room { id, file_id },
            Self::Channel(id) if id > 0 => Source::Channel { id, file_id },
            _ => return Err(SendError::InvalidRequest),
        };
        Ok(PreparedPhotoReplacement(source))
    }

    /// Derive the get/cancel selector from same-wire-epoch journal bytes, never rewriting them.
    pub fn selector(self, request: &[u8]) -> Result<Vec<u8>, SendError> {
        Ok(match self {
            Self::Profile => {
                let [revision, key] = fields(request, [2, 3])?;
                if revision.number()? == 0 {
                    return Err(SendError::InvalidRequest);
                }
                p::GetProfilePhotoUpdateRequest {
                    request_id: request_id(key)?,
                }
                .encode_to_vec()
            }
            Self::Room(id) | Self::Channel(id) => {
                let [target, key] = fields(request, [1, 3])?;
                if positive_id(target.number()?)? != id {
                    return Err(SendError::InvalidRequest);
                }
                match self {
                    Self::Room(_) => p::GetChatPhotoUpdateRequest {
                        chat_id: id,
                        operation_id: positive_id(key.number()?)?,
                    }
                    .encode_to_vec(),
                    _ => p::GetPhotoUpdateRequest {
                        channel_id: id,
                        request_id: request_id(key)?,
                    }
                    .encode_to_vec(),
                }
            }
        })
    }
}

#[derive(Debug)]
enum Source {
    Profile(p::ProfilePhotoSource),
    Room { id: i64, file_id: i64 },
    Channel { id: i64, file_id: i64 },
}

/// Validated replacement source, bound to the target before a key is issued.
#[derive(Debug)]
pub struct PreparedPhotoReplacement(Source);

impl PreparedPhotoReplacement {
    pub(crate) fn profile_request(
        &self,
        revision: &str,
    ) -> Result<p::SetProfilePhotoRequest, SendError> {
        let Source::Profile(source) = &self.0 else {
            return Err(SendError::InvalidRequest);
        };
        Ok(p::SetProfilePhotoRequest {
            source: Some(source.clone()),
            expected_revision: decimal(revision)?.get(),
            request_id: crate::publications::key().map_err(|_| SendError::Random)?,
        })
    }

    /// Encode a new intent. Retries use the original bytes, not a second call here.
    pub fn request(&self, revision: &str) -> Result<Vec<u8>, SendError> {
        let photo = |file_id| {
            Some(p::ChatPhotoSource {
                input: Some(p::chat_photo_source::Input::FileId(file_id)),
            })
        };
        Ok(match &self.0 {
            Source::Profile(_) => self.profile_request(revision)?.encode_to_vec(),
            Source::Room { id, file_id } if revision.is_empty() => p::EditChatPhotoRequest {
                chat_id: *id,
                photo: photo(*file_id),
                operation_id: room_key()?,
            }
            .encode_to_vec(),
            Source::Channel { id, file_id } if revision.is_empty() => p::EditPhotoRequest {
                channel_id: *id,
                photo: photo(*file_id),
                request_id: crate::publications::key().map_err(|_| SendError::Random)?,
            }
            .encode_to_vec(),
            _ => return Err(SendError::InvalidRequest),
        })
    }
}

fn decimal(text: &str) -> Result<NonZeroU64, SendError> {
    if text.len() > 20 || text.starts_with('0') || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(SendError::InvalidRequest);
    }
    text.parse().map_err(|_| SendError::InvalidRequest)
}

fn positive_id(value: u64) -> Result<i64, SendError> {
    i64::try_from(value)
        .ok()
        .filter(|id| *id > 0)
        .ok_or(SendError::InvalidRequest)
}

fn request_id(field: Field<'_>) -> Result<String, SendError> {
    let id = std::str::from_utf8(field.bytes()?).map_err(|_| SendError::InvalidRequest)?;
    if !tinkle_sdk_schema::sync::session_id(id) {
        return Err(SendError::InvalidRequest);
    }
    Ok(id.to_owned())
}

pub(crate) fn room_key() -> Result<i64, SendError> {
    for _ in 0..8 {
        let mut bytes = [0; 8];
        rand::rngs::OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|_| SendError::Random)?;
        let key = i64::from_le_bytes(bytes) & i64::MAX;
        if key != 0 {
            return Ok(key);
        }
    }
    Err(SendError::Random)
}

#[derive(Clone, Copy)]
enum Field<'a> {
    Absent,
    Number(u64),
    Bytes(&'a [u8]),
    Fixed,
}

impl<'a> Field<'a> {
    fn number(self) -> Result<u64, SendError> {
        match self {
            Self::Absent => Ok(0),
            Self::Number(value) => Ok(value),
            _ => Err(SendError::InvalidRequest),
        }
    }

    fn bytes(self) -> Result<&'a [u8], SendError> {
        match self {
            Self::Bytes(value) => Ok(value),
            _ => Err(SendError::InvalidRequest),
        }
    }
}

// The compatibility reader keeps raw widths and rejects duplicate selected fields;
// ordinary prost message decoding can truncate uint32s or accept the last scalar.
fn fields<const N: usize>(mut wire: &[u8], tags: [u32; N]) -> Result<[Field<'_>; N], SendError> {
    let invalid = |_| SendError::InvalidRequest;
    if wire.len() > MAX_WIRE_BYTES {
        return Err(SendError::InvalidRequest);
    }
    let mut values = [Field::Absent; N];
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(invalid)?;
        let field = match kind {
            WireType::Varint => Field::Number(decode_varint(&mut wire).map_err(invalid)?),
            WireType::LengthDelimited => {
                let len = decode_varint(&mut wire).map_err(invalid)?;
                let len = usize::try_from(len).map_err(|_| SendError::InvalidRequest)?;
                let (value, rest) = wire
                    .split_at_checked(len)
                    .ok_or(SendError::InvalidRequest)?;
                wire = rest;
                Field::Bytes(value)
            }
            WireType::ThirtyTwoBit | WireType::SixtyFourBit => {
                prost::encoding::skip_field(kind, tag, &mut wire, Default::default())
                    .map_err(invalid)?;
                Field::Fixed
            }
            _ => return Err(SendError::InvalidRequest),
        };
        for (wanted, value) in tags.iter().zip(&mut values) {
            if tag == *wanted {
                if !matches!(value, Field::Absent) {
                    return Err(SendError::InvalidRequest);
                }
                *value = field;
                break;
            }
        }
    }
    Ok(values)
}

#[cfg(test)]
mod tests;
