//! Native account edits. Challenge state stays inside the core.
use crate::{FfiError, TinkleClient};
use std::sync::Arc;

#[derive(uniffi::Record)]
pub struct ProfilePatch {
    pub name: Option<String>,
    pub about: Option<String>,
}

impl From<ProfilePatch> for tinkle_sdk::ProfilePatch {
    fn from(p: ProfilePatch) -> Self {
        Self {
            name: p.name,
            about: p.about,
        }
    }
}

#[derive(uniffi::Record)]
pub struct UsernameCheck {
    pub valid: bool,
    pub available: bool,
}

#[derive(uniffi::Enum)]
pub enum IdentityOutcome {
    Confirmed,
    Unconfirmed,
}

impl From<tinkle_sdk::IdentityOutcome> for IdentityOutcome {
    fn from(value: tinkle_sdk::IdentityOutcome) -> Self {
        match value {
            tinkle_sdk::IdentityOutcome::Confirmed => Self::Confirmed,
            tinkle_sdk::IdentityOutcome::Unconfirmed => Self::Unconfirmed,
        }
    }
}

#[derive(uniffi::Enum)]
pub enum OwnerPhotoReceipt {
    Confirmed {
        gallery_revision: u64,
        selected_photo_id: i64,
    },
    Unconfirmed,
}

impl From<tinkle_sdk::OwnerPhotoReceipt> for OwnerPhotoReceipt {
    fn from(value: tinkle_sdk::OwnerPhotoReceipt) -> Self {
        match value {
            tinkle_sdk::OwnerPhotoReceipt::Confirmed {
                gallery_revision,
                selected_photo_id,
            } => Self::Confirmed {
                gallery_revision,
                selected_photo_id,
            },
            tinkle_sdk::OwnerPhotoReceipt::Unconfirmed => Self::Unconfirmed,
        }
    }
}

#[derive(uniffi::Object)]
pub struct PhoneChangeChallenge {
    inner: tinkle_sdk::PhoneChangeChallenge,
}

#[uniffi::export(async_runtime = "tokio")]
impl PhoneChangeChallenge {
    /// Submit once. After interruption or uncertainty, await profile repair.
    pub async fn submit_code(&self, code: String) -> Result<IdentityOutcome, FfiError> {
        Ok(self.inner.submit_code(code).await?.into())
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn patch_profile(
        &self,
        owner: i64,
        patch: ProfilePatch,
    ) -> Result<IdentityOutcome, FfiError> {
        Ok(self
            .core_client()
            .account()
            .patch_profile(owner, patch.into())
            .await?
            .into())
    }

    pub async fn check_username(
        &self,
        owner: i64,
        username: String,
    ) -> Result<UsernameCheck, FfiError> {
        let check = self
            .core_client()
            .account()
            .check_username(owner, username)
            .await?;
        Ok(UsernameCheck {
            valid: check.valid,
            available: check.available,
        })
    }

    pub async fn change_username(
        &self,
        owner: i64,
        username: String,
    ) -> Result<IdentityOutcome, FfiError> {
        Ok(self
            .core_client()
            .account()
            .change_username(owner, username)
            .await?
            .into())
    }

    pub async fn begin_phone_change(
        &self,
        owner: i64,
        phone_number: String,
        lang_code: String,
    ) -> Result<Arc<PhoneChangeChallenge>, FfiError> {
        let inner = self
            .core_client()
            .account()
            .begin_phone_change(owner, phone_number, lang_code)
            .await?;
        Ok(Arc::new(PhoneChangeChallenge { inner }))
    }

    pub async fn select_owner_photo(
        &self,
        owner: i64,
        photo_id: i64,
        expected_revision: u64,
    ) -> Result<OwnerPhotoReceipt, FfiError> {
        Ok(self
            .core_client()
            .account()
            .select_owner_photo(owner, photo_id, expected_revision)
            .await?
            .into())
    }

    pub async fn delete_owner_photo(
        &self,
        owner: i64,
        photo_id: i64,
        expected_revision: u64,
    ) -> Result<OwnerPhotoReceipt, FfiError> {
        Ok(self
            .core_client()
            .account()
            .delete_owner_photo(owner, photo_id, expected_revision)
            .await?
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_clears_survive_the_boundary() {
        let patch: tinkle_sdk::ProfilePatch = ProfilePatch {
            name: None,
            about: Some(String::new()),
        }
        .into();
        assert_eq!(patch.name, None);
        assert_eq!(patch.about.as_deref(), Some(""));
        let receipt: OwnerPhotoReceipt = tinkle_sdk::OwnerPhotoReceipt::Confirmed {
            gallery_revision: u64::MAX,
            selected_photo_id: 0,
        }
        .into();
        assert!(matches!(
            receipt,
            OwnerPhotoReceipt::Confirmed {
                gallery_revision: u64::MAX,
                selected_photo_id: 0
            }
        ));
    }
}
