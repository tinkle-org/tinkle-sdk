use super::{core, FfiError, TinkleClient};
use crate::FfiThumbnail;

#[derive(Debug, thiserror::Error, uniffi::Error)]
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
    #[error("user read failed: {error}")]
    Client { error: FfiError },
}

impl From<core::UserReadError> for UserReadError {
    fn from(error: core::UserReadError) -> Self {
        use core::UserReadError as E;
        match error {
            E::InvalidOwner => Self::InvalidOwner,
            E::InvalidUser => Self::InvalidUser,
            E::OwnerMismatch => Self::OwnerMismatch,
            E::ScopeChanged => Self::ScopeChanged,
            E::InvalidResponse => Self::InvalidResponse,
            E::Client(error) => Self::Client {
                error: error.into(),
            },
        }
    }
}

#[derive(uniffi::Enum)]
pub enum UserLookup {
    Empty { user_id: i64 },
    Data { profile: Box<UserProfile> },
}

impl From<core::UserLookup> for UserLookup {
    fn from(row: core::UserLookup) -> Self {
        match row {
            core::UserLookup::Empty { user_id } => Self::Empty { user_id },
            core::UserLookup::Data { profile } => Self::Data {
                profile: Box::new((*profile).into()),
            },
        }
    }
}

#[derive(uniffi::Record)]
pub struct UserLastSeen {
    pub unix_seconds: i64,
    pub nanos: i32,
}

#[derive(uniffi::Enum)]
pub enum UserPresence {
    Online,
    Offline { last_seen: Option<UserLastSeen> },
    Unknown,
}

impl From<core::UserPresence> for UserPresence {
    fn from(value: core::UserPresence) -> Self {
        match value {
            core::UserPresence::Online => Self::Online,
            core::UserPresence::Unknown => Self::Unknown,
            core::UserPresence::Offline { last_seen } => Self::Offline {
                last_seen: last_seen.map(|t| UserLastSeen {
                    unix_seconds: t.unix_seconds,
                    nanos: t.nanos,
                }),
            },
        }
    }
}

#[derive(uniffi::Record)]
pub struct UserPhotoPreview {
    pub width: u32,
    pub height: u32,
    pub jpeg: Vec<u8>,
}

#[derive(uniffi::Record)]
pub struct UserPhoto {
    pub file_id: i64,
    pub photo_id: i64,
    pub inline_preview: Option<UserPhotoPreview>,
    pub representation_revision: Option<u64>,
    pub thumbnail: Option<FfiThumbnail>,
}

impl From<core::UserPhoto> for UserPhoto {
    fn from(value: core::UserPhoto) -> Self {
        Self {
            file_id: value.file_id,
            photo_id: value.photo_id,
            inline_preview: value.inline_preview.map(|p| UserPhotoPreview {
                width: p.width,
                height: p.height,
                jpeg: p.jpeg,
            }),
            representation_revision: value.representation_revision,
            thumbnail: value.thumbnail.map(|t| FfiThumbnail {
                file_id: t.file_id,
                width: t.width,
                height: t.height,
            }),
        }
    }
}

#[derive(uniffi::Record)]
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
    /// Neither an omitted snapshot nor Unknown means offline.
    pub presence: Option<UserPresence>,
}

impl From<core::UserProfile> for UserProfile {
    fn from(v: core::UserProfile) -> Self {
        Self {
            user_id: v.user_id,
            phone_number: v.phone_number,
            username: v.username,
            photo: v.photo.map(Into::into),
            name: v.name,
            about: v.about,
            verified: v.verified,
            premium: v.premium,
            fake: v.fake,
            scam: v.scam,
            bot: v.bot,
            deleted: v.deleted,
            presence: v.presence.map(Into::into),
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn load_users(
        &self,
        owner: i64,
        ids: Vec<i64>,
    ) -> Result<Vec<UserLookup>, UserReadError> {
        Ok(self
            .core_client()
            .load_users(owner, ids)
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub async fn load_user_profile(
        &self,
        owner: i64,
        user_id: i64,
    ) -> Result<UserProfile, UserReadError> {
        Ok(self
            .core_client()
            .load_user_profile(owner, user_id)
            .await?
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UniFfiTag;
    use uniffi::{Lift, Lower};

    #[tokio::test]
    async fn exports_preserve_local_rejection_and_client_errors() {
        let c = crate::client::disconnected_test_client();
        assert!(matches!(
            c.load_users(0, vec![]).await,
            Err(UserReadError::InvalidOwner)
        ));
        assert!(matches!(
            c.load_user_profile(42, 0).await,
            Err(UserReadError::InvalidUser)
        ));
        assert!(matches!(
            c.load_users(42, vec![7]).await,
            Err(UserReadError::Client {
                error: FfiError::NotConnected
            })
        ));
    }

    #[test]
    fn user_slots_round_trip_without_defaulting_disclosures() {
        let rows = vec![
            UserLookup::from(core::UserLookup::Empty { user_id: 7 }),
            UserLookup::from(core::UserLookup::Data {
                profile: Box::new(core::UserProfile {
                    user_id: i64::MAX,
                    phone_number: None,
                    username: Some(String::new()),
                    photo: Some(core::UserPhoto {
                        file_id: 8,
                        photo_id: 9,
                        inline_preview: None,
                        representation_revision: Some(u64::MAX),
                        thumbnail: Some(core::UserPhotoThumbnail {
                            file_id: 10,
                            width: 24,
                            height: 16,
                        }),
                    }),
                    name: Some("李".into()),
                    about: None,
                    verified: Some(false),
                    premium: None,
                    fake: None,
                    scam: None,
                    bot: None,
                    deleted: None,
                    presence: Some(core::UserPresence::Offline {
                        last_seen: Some(core::UserLastSeen {
                            unix_seconds: 0,
                            nanos: 1,
                        }),
                    }),
                }),
            }),
        ];
        let buf = <Vec<UserLookup> as Lower<UniFfiTag>>::lower(rows);
        let rows = <Vec<UserLookup> as Lift<UniFfiTag>>::try_lift(buf).unwrap();
        let [UserLookup::Empty { user_id: 7 }, UserLookup::Data { profile }] = rows.as_slice()
        else {
            panic!("wrong slots")
        };
        assert_eq!(profile.user_id, i64::MAX);
        assert_eq!(profile.username.as_deref(), Some(""));
        assert_eq!(profile.phone_number, None);
        assert_eq!((profile.verified, profile.premium), (Some(false), None));
        let photo = profile.photo.as_ref().unwrap();
        assert_eq!(photo.representation_revision, Some(u64::MAX));
        assert_eq!(photo.thumbnail.unwrap().file_id, 10);
        assert!(matches!(
            profile.presence,
            Some(UserPresence::Offline {
                last_seen: Some(UserLastSeen {
                    unix_seconds: 0,
                    nanos: 1
                })
            })
        ));
    }
}
