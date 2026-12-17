//! Viewer-specific snapshots. Never merge these into shared user or file projections.
use super::{p, Admission, Client, ContactScope, TinkleError, MAX_RESPONSE_BYTES};
use prost::{
    encoding::{decode_key, decode_varint, skip_field, WireType},
    Message,
};
use std::future::{poll_fn, Future};
use syntra_core::SyntraError;
use tinkle_sdk_schema::methods::usersservice::{GET_USERS, GET_USER_COMPLETE};

#[derive(Debug, thiserror::Error)]
pub enum UserReadError {
    #[error("expected a positive account ID")]
    InvalidOwner,
    #[error("expected a positive user ID")]
    InvalidUser,
    #[error("viewer does not match the active account")]
    OwnerMismatch,
    #[error("user read scope changed")]
    ScopeChanged,
    #[error("invalid user service response")]
    InvalidResponse,
    #[error(transparent)]
    Client(#[from] TinkleError),
}

use UserReadError as E;

impl From<Admission> for E {
    fn from(error: Admission) -> Self {
        match error {
            Admission::InvalidOwner => Self::InvalidOwner,
            Admission::OwnerMismatch => Self::OwnerMismatch,
            Admission::ScopeChanged => Self::ScopeChanged,
            Admission::Client(error) => Self::Client(error),
        }
    }
}

/// One slot per requested ID. Empty does not distinguish missing from unavailable.
#[derive(PartialEq, Eq)]
pub enum UserLookup {
    Empty { user_id: i64 },
    Data { profile: Box<UserProfile> },
}

#[derive(PartialEq, Eq)]
pub struct UserProfile {
    pub user_id: i64,
    pub phone_number: Option<String>,
    pub username: Option<String>,
    pub photo: Option<UserPhoto>,
    pub name: Option<String>,
    pub about: Option<String>,
    pub verified: Option<bool>,
    pub premium: Option<bool>,
    pub fake: Option<bool>,
    pub scam: Option<bool>,
    pub bot: Option<bool>,
    pub deleted: Option<bool>,
    /// None means unavailable or withheld, not offline.
    pub presence: Option<UserPresence>,
}

#[derive(PartialEq, Eq)]
pub enum UserPresence {
    Online,
    Offline {
        last_seen: Option<UserLastSeen>,
    },
    /// Explicit EmptyStatus, distinct from an omitted snapshot.
    Unknown,
}

#[derive(PartialEq, Eq)]
pub struct UserLastSeen {
    pub unix_seconds: i64,
    pub nanos: i32,
}

fn presence(value: p::UserPresence) -> Result<UserPresence, E> {
    use p::user_presence::Status;
    Ok(match value.status.ok_or(E::InvalidResponse)? {
        Status::Online(_) => UserPresence::Online,
        Status::Empty(_) => UserPresence::Unknown,
        Status::Offline(offline) => UserPresence::Offline {
            last_seen: match offline.last_seen {
                None => None,
                Some(t)
                    if (-62_135_596_800..=253_402_300_799).contains(&t.seconds)
                        && (0..1_000_000_000).contains(&t.nanos) =>
                {
                    Some(UserLastSeen {
                        unix_seconds: t.seconds,
                        nanos: t.nanos,
                    })
                }
                Some(_) => return Err(E::InvalidResponse),
            },
        },
    })
}

/// A disclosed reference is not a file access grant.
#[derive(PartialEq, Eq)]
pub struct UserPhoto {
    pub file_id: i64,
    pub photo_id: i64,
    pub inline_preview: Option<UserPhotoPreview>,
    pub representation_revision: Option<u64>,
    pub thumbnail: Option<UserPhotoThumbnail>,
}

#[derive(PartialEq, Eq)]
pub struct UserPhotoPreview {
    pub width: u32,
    pub height: u32,
    pub jpeg: Vec<u8>,
}

#[derive(PartialEq, Eq)]
pub struct UserPhotoThumbnail {
    pub file_id: i64,
    pub width: u32,
    pub height: u32,
}

fn photo(value: p::UserPhoto) -> Result<UserPhoto, E> {
    if value.file_id <= 0 || value.photo_id <= 0 || value.representation_revision == Some(0) {
        return Err(E::InvalidResponse);
    }
    tinkle_sdk_schema::representations::validate_thumbnail(value.file_id, value.thumbnail.as_ref())
        .map_err(|_| E::InvalidResponse)?;
    let inline_preview = if let Some(v) = value.inline_preview {
        if crate::media::validate_tiny_preview(&v.jpeg).ok() != Some((v.width, v.height)) {
            return Err(E::InvalidResponse);
        }
        Some(UserPhotoPreview {
            width: v.width,
            height: v.height,
            jpeg: v.jpeg.to_vec(),
        })
    } else {
        None
    };
    Ok(UserPhoto {
        file_id: value.file_id,
        photo_id: value.photo_id,
        inline_preview,
        representation_revision: value.representation_revision,
        thumbnail: value.thumbnail.map(|t| UserPhotoThumbnail {
            file_id: t.file_id,
            width: t.width,
            height: t.height,
        }),
    })
}

fn body<'a>(wire: &mut &'a [u8], kind: WireType) -> Result<&'a [u8], E> {
    if kind != WireType::LengthDelimited {
        return Err(E::InvalidResponse);
    }
    let len = decode_varint(wire).map_err(|_| E::InvalidResponse)?;
    let len = usize::try_from(len).map_err(|_| E::InvalidResponse)?;
    let (body, rest) = wire.split_at_checked(len).ok_or(E::InvalidResponse)?;
    *wire = rest;
    Ok(body)
}

fn message_field<'a>(wire: &mut &'a [u8]) -> Result<(u32, &'a [u8]), E> {
    let (tag, kind) = decode_key(wire).map_err(|_| E::InvalidResponse)?;
    Ok((tag, body(wire, kind)?))
}

fn one_case(mut wire: &[u8]) -> Result<(u32, &[u8]), E> {
    let field = message_field(&mut wire)?;
    if !wire.is_empty() {
        return Err(E::InvalidResponse);
    }
    Ok(field)
}

// Prost merges singular fields and keeps the last oneof. A second ID must not
// relabel another user's data, nor may a second status override a disclosure.
pub(crate) fn check_profile(mut wire: &[u8]) -> Result<(), E> {
    let mut seen = 0u16;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| E::InvalidResponse)?;
        if tag <= 13 {
            if seen & (1 << tag) != 0 {
                return Err(E::InvalidResponse);
            }
            seen |= 1 << tag;
        }
        match tag {
            13 => match one_case(body(&mut wire, kind)?)? {
                (1..=3, []) => {}
                (2, offline) => {
                    // A present last_seen is a single, independently disclosed timestamp.
                    let (1, _) = one_case(offline)? else {
                        return Err(E::InvalidResponse);
                    };
                }
                _ => return Err(E::InvalidResponse),
            },
            7..=12 if kind == WireType::Varint => {
                if decode_varint(&mut wire).map_err(|_| E::InvalidResponse)? > 1 {
                    return Err(E::InvalidResponse);
                }
            }
            _ => skip_field(kind, tag, &mut wire, Default::default())
                .map_err(|_| E::InvalidResponse)?,
        }
    }
    Ok(())
}

// The two schema messages expose the same fields but are distinct generated types.
macro_rules! profile_decoder {
    ($name:ident, $ty:ty) => {
        fn $name(bytes: &[u8], user_id: i64) -> Result<UserProfile, E> {
            check_profile(bytes)?;
            let v = <$ty>::decode(bytes).map_err(|_| E::InvalidResponse)?;
            if v.id != user_id {
                return Err(E::InvalidResponse);
            }
            Ok(UserProfile {
                user_id: v.id,
                phone_number: v.phone_number,
                username: v.username,
                photo: v.photo.map(photo).transpose()?,
                name: v.name,
                about: v.about,
                verified: v.verified,
                premium: v.premium,
                fake: v.fake,
                scam: v.scam,
                bot: v.bot,
                deleted: v.deleted,
                presence: v.presence.map(presence).transpose()?,
            })
        }
    };
}
profile_decoder!(user_data, p::user::UserData);
profile_decoder!(complete, p::GetUserCompleteResponse);

pub(crate) fn cached_profile(bytes: &[u8], id: i64) -> Result<UserProfile, E> {
    let profile = complete(bytes, id)?;
    if profile.presence.is_some()
        || profile.deleted == Some(true)
        || profile
            .photo
            .as_ref()
            .is_some_and(|p| p.inline_preview.is_some())
    {
        return Err(E::InvalidResponse);
    }
    Ok(profile)
}

// Consume exactly one User envelope per input before allocating the next row.
fn batch(mut wire: &[u8], ids: &[i64], out: &mut Vec<UserLookup>) -> Result<(), E> {
    for &user_id in ids {
        let (1, row) = message_field(&mut wire)? else {
            return Err(E::InvalidResponse);
        };
        out.push(match one_case(row)? {
            (1, mut empty) => {
                if decode_key(&mut empty).ok() != Some((1, WireType::Varint))
                    || decode_varint(&mut empty).ok() != Some(user_id as u64)
                    || !empty.is_empty()
                {
                    return Err(E::InvalidResponse);
                }
                UserLookup::Empty { user_id }
            }
            (2, body) => UserLookup::Data {
                profile: Box::new(user_data(body, user_id)?),
            },
            _ => return Err(E::InvalidResponse),
        });
    }
    if !wire.is_empty() {
        return Err(E::InvalidResponse);
    }
    Ok(())
}

impl ContactScope {
    async fn user_read(&self, request: impl Message, timeout_ms: u32) -> Result<Vec<u8>, E> {
        let payload = request.encode_to_vec();
        let mut call = std::pin::pin!(self.caller.call_raw(self.method, payload, timeout_ms));
        // Initialization may have waited behind another request that withdrew access.
        let bytes = poll_fn(|cx| {
            self.check()?;
            call.as_mut().poll(cx).map_err(|mut error| {
                if let TinkleError::Syntra(SyntraError::Rpc { message, .. }) = &mut error {
                    *message = "user read failed".into();
                }
                E::Client(error)
            })
        })
        .await?;
        if bytes.len() > MAX_RESPONSE_BYTES {
            return Err(E::InvalidResponse);
        }
        Ok(bytes)
    }
}

impl Client {
    /// Read ordered slots (including duplicate IDs) in batches of at most 100.
    /// Empty input still checks the viewer locally. No partial results on error.
    pub async fn load_users(
        &self,
        owner: i64,
        ids: Vec<i64>,
    ) -> Result<Vec<UserLookup>, UserReadError> {
        if owner <= 0 {
            return Err(E::InvalidOwner);
        }
        if ids.iter().any(|&id| id <= 0) {
            return Err(E::InvalidUser);
        }
        let budget = self.call_budget(30_000)?;
        let scope = ContactScope::capture(self, owner, GET_USERS).await?;
        let mut users = Vec::new();
        for chunk in ids.chunks(100) {
            let request = p::GetUsersRequest {
                users: chunk
                    .iter()
                    .map(|&user_id| p::UserInput { user_id })
                    .collect(),
            };
            let bytes = scope
                .user_read(request, Self::remaining_timeout_ms(&budget)?)
                .await?;
            batch(&bytes, chunk, &mut users)?;
        }
        scope.check()?;
        Ok(users)
    }

    /// Fetch a fresh viewer-filtered profile. NotFound remains an RPC error.
    pub async fn load_user_profile(
        &self,
        owner: i64,
        user_id: i64,
    ) -> Result<UserProfile, UserReadError> {
        if owner <= 0 {
            return Err(E::InvalidOwner);
        }
        if user_id <= 0 {
            return Err(E::InvalidUser);
        }
        let scope = ContactScope::capture(self, owner, GET_USER_COMPLETE).await?;
        let bytes = scope
            .user_read(p::GetUserCompleteRequest { user_id }, 30_000)
            .await?;
        let profile = complete(&bytes, user_id)?;
        scope.check()?;
        Ok(profile)
    }
}
