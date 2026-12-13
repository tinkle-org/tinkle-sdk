use crate::{FfiError, TinkleClient};
use tinkle_sdk::contact_reads as core;

mod users;
mod writes;
pub use users::*;
pub use writes::*;

#[derive(uniffi::Record)]
pub struct Contact {
    pub user_id: i64,
    pub first_name: String,
    pub last_name: Option<String>,
    pub phone: String,
    pub custom_id: String,
}

#[derive(uniffi::Record)]
pub struct ContactList {
    pub contacts: Vec<Contact>,
    pub saved_count: i32,
}

impl From<core::Contact> for Contact {
    fn from(c: core::Contact) -> Self {
        Self {
            user_id: c.user_id,
            first_name: c.first_name,
            last_name: c.last_name,
            phone: c.phone,
            custom_id: c.custom_id,
        }
    }
}

impl From<core::ContactList> for ContactList {
    fn from(list: core::ContactList) -> Self {
        Self {
            contacts: list.contacts.into_iter().map(Into::into).collect(),
            saved_count: list.saved_count,
        }
    }
}

#[derive(uniffi::Record)]
pub struct SavedContact {
    pub phone: String,
    pub first_name: String,
    pub last_name: Option<String>,
    pub saved_at_unix_ms: Option<i64>,
}

impl From<core::SavedContact> for SavedContact {
    fn from(c: core::SavedContact) -> Self {
        Self {
            phone: c.phone,
            first_name: c.first_name,
            last_name: c.last_name,
            saved_at_unix_ms: c.saved_at_unix_ms,
        }
    }
}

#[derive(uniffi::Record)]
pub struct BlockedPeersPage {
    pub peer_ids: Vec<i64>,
    pub total_count: i32,
    pub offset: i32,
}

impl From<core::BlockedPeersPage> for BlockedPeersPage {
    fn from(page: core::BlockedPeersPage) -> Self {
        Self {
            peer_ids: page.peer_ids,
            total_count: page.total_count,
            offset: page.offset,
        }
    }
}

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum ContactReadError {
    #[error("expected a positive account ID")]
    InvalidOwner,
    #[error("contact owner does not match the active account")]
    OwnerMismatch,
    #[error("expected a nonnegative offset and a limit of 1–100")]
    InvalidPage,
    #[error("contact read scope changed")]
    ScopeChanged,
    #[error("invalid contact service response")]
    InvalidResponse,
    #[error("contact read failed: {error}")]
    Client { error: FfiError },
}

impl From<core::ContactReadError> for ContactReadError {
    fn from(e: core::ContactReadError) -> Self {
        use core::ContactReadError as E;
        match e {
            E::InvalidOwner => Self::InvalidOwner,
            E::OwnerMismatch => Self::OwnerMismatch,
            E::InvalidPage => Self::InvalidPage,
            E::ScopeChanged => Self::ScopeChanged,
            E::InvalidResponse => Self::InvalidResponse,
            E::Client(error) => Self::Client {
                error: error.into(),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
#[must_use]
pub enum ContactBlockOutcome {
    Confirmed,
    Unconfirmed,
}

impl From<core::ContactBlockOutcome> for ContactBlockOutcome {
    fn from(outcome: core::ContactBlockOutcome) -> Self {
        match outcome {
            core::ContactBlockOutcome::Confirmed => Self::Confirmed,
            core::ContactBlockOutcome::Unconfirmed => Self::Unconfirmed,
        }
    }
}

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum ContactBlockError {
    #[error("expected a positive account ID")]
    InvalidOwner,
    #[error("expected another user's positive ID")]
    InvalidUser,
    #[error("contact owner does not match the active account")]
    OwnerMismatch,
    #[error("contact command scope changed")]
    ScopeChanged,
    #[error("contact command failed: {error}")]
    Client { error: FfiError },
}

impl From<core::ContactBlockError> for ContactBlockError {
    fn from(error: core::ContactBlockError) -> Self {
        use core::ContactBlockError as E;
        match error {
            E::InvalidOwner => Self::InvalidOwner,
            E::InvalidUser => Self::InvalidUser,
            E::OwnerMismatch => Self::OwnerMismatch,
            E::ScopeChanged => Self::ScopeChanged,
            E::Client(error) => Self::Client {
                error: error.into(),
            },
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn block_user(
        &self,
        owner: i64,
        user_id: i64,
    ) -> Result<ContactBlockOutcome, ContactBlockError> {
        Ok(self.core_client().block_user(owner, user_id).await?.into())
    }

    pub async fn unblock_user(
        &self,
        owner: i64,
        user_id: i64,
    ) -> Result<ContactBlockOutcome, ContactBlockError> {
        Ok(self
            .core_client()
            .unblock_user(owner, user_id)
            .await?
            .into())
    }

    pub async fn load_contacts(&self, owner: i64) -> Result<ContactList, ContactReadError> {
        Ok(self.core_client().load_contacts(owner).await?.into())
    }

    pub async fn load_saved_contacts(
        &self,
        owner: i64,
    ) -> Result<Vec<SavedContact>, ContactReadError> {
        Ok(self
            .core_client()
            .load_saved_contacts(owner)
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub async fn load_blocked_peers(
        &self,
        owner: i64,
        offset: i32,
        limit: i32,
    ) -> Result<BlockedPeersPage, ContactReadError> {
        Ok(self
            .core_client()
            .load_blocked_peers(owner, offset, limit)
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
    async fn block_commands_preserve_admission_errors_and_uncertainty() {
        let c = crate::client::disconnected_test_client();
        assert!(matches!(
            c.block_user(42, 42).await,
            Err(ContactBlockError::InvalidUser)
        ));
        assert!(matches!(
            c.unblock_user(0, 42).await,
            Err(ContactBlockError::InvalidOwner)
        ));
        assert!(matches!(
            c.unblock_user(42, i64::MAX).await,
            Err(ContactBlockError::Client {
                error: FfiError::NotConnected
            })
        ));
        for (outcome, expected) in [
            (
                core::ContactBlockOutcome::Confirmed,
                ContactBlockOutcome::Confirmed,
            ),
            (
                core::ContactBlockOutcome::Unconfirmed,
                ContactBlockOutcome::Unconfirmed,
            ),
        ] {
            let buf = <ContactBlockOutcome as Lower<UniFfiTag>>::lower(outcome.into());
            assert_eq!(
                <ContactBlockOutcome as Lift<UniFfiTag>>::try_lift(buf).unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn exports_distinguish_invalid_input_from_disconnection() {
        let c = crate::client::disconnected_test_client();
        assert!(matches!(
            c.load_contacts(0).await,
            Err(ContactReadError::InvalidOwner)
        ));
        assert!(matches!(
            c.load_blocked_peers(42, -1, 10).await,
            Err(ContactReadError::InvalidPage)
        ));
        assert!(matches!(
            c.load_saved_contacts(42).await,
            Err(ContactReadError::Client {
                error: FfiError::NotConnected
            })
        ));
    }

    #[test]
    fn service_status_survives_the_contact_error_boundary() {
        let error = tinkle_sdk::TinkleError::Syntra(syntra_core::SyntraError::Rpc {
            code: tinkle_sdk::ErrorCode::Unimplemented,
            raw_code: None,
            message: "contact read failed".into(),
        });
        let error = ContactReadError::from(core::ContactReadError::Client(error));
        let buf = <ContactReadError as Lower<UniFfiTag>>::lower(error);
        let error = <ContactReadError as Lift<UniFfiTag>>::try_lift(buf).unwrap();
        assert!(matches!(error, ContactReadError::Client {
            error: FfiError::Rpc { code, unknown_outcome: false, .. }
        } if code == tinkle_sdk::ErrorCode::Unimplemented as i32));
    }

    #[test]
    fn records_round_trip_wide_ids_optional_fields_and_server_totals() {
        let contacts = ContactList::from(core::ContactList {
            contacts: vec![core::Contact {
                user_id: i64::MAX,
                first_name: "李".into(),
                last_name: None,
                phone: "+12025550123".into(),
                custom_id: "001".into(),
            }],
            saved_count: 3,
        });
        let buf = <ContactList as Lower<UniFfiTag>>::lower(contacts);
        let list = <ContactList as Lift<UniFfiTag>>::try_lift(buf).unwrap();
        let c = &list.contacts[0];
        assert_eq!(
            (list.saved_count, c.user_id, c.last_name.as_ref()),
            (3, i64::MAX, None)
        );
        assert_eq!(
            (&*c.first_name, &*c.phone, &*c.custom_id),
            ("李", "+12025550123", "001")
        );
        let saved = SavedContact::from(core::SavedContact {
            phone: "+12025550127".into(),
            first_name: "A".into(),
            last_name: Some(String::new()),
            saved_at_unix_ms: Some(0),
        });
        let buf = <SavedContact as Lower<UniFfiTag>>::lower(saved);
        let s = <SavedContact as Lift<UniFfiTag>>::try_lift(buf).unwrap();
        assert_eq!(
            (s.last_name.as_deref(), s.saved_at_unix_ms),
            (Some(""), Some(0))
        );
        let page = BlockedPeersPage::from(core::BlockedPeersPage {
            peer_ids: vec![i64::MAX, 7],
            total_count: i32::MAX,
            offset: 2,
        });
        let buf = <BlockedPeersPage as Lower<UniFfiTag>>::lower(page);
        let page = <BlockedPeersPage as Lift<UniFfiTag>>::try_lift(buf).unwrap();
        assert_eq!(
            (page.offset, page.total_count, page.peer_ids),
            (2, i32::MAX, vec![i64::MAX, 7])
        );
    }
}
