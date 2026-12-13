use super::{core, Contact, FfiError, TinkleClient};

/// One entry with a client correlation ID and at least one of user ID or phone.
#[derive(uniffi::Record)]
pub struct ContactInput {
    pub user_id: Option<i64>,
    pub first_name: String,
    pub last_name: Option<String>,
    pub phone: Option<String>,
    pub custom_id: String,
}

impl From<ContactInput> for core::ContactInput {
    fn from(c: ContactInput) -> Self {
        Self {
            user_id: c.user_id,
            first_name: c.first_name,
            last_name: c.last_name,
            phone: c.phone,
            custom_id: c.custom_id,
        }
    }
}

/// A committed entry. A zero user ID indicates an unresolved number.
#[derive(uniffi::Record)]
pub struct ImportedContact {
    pub user_id: i64,
    pub custom_id: String,
}

/// Explicit retries are separate from committed entries. Never replay an unconfirmed batch.
#[derive(uniffi::Enum)]
#[must_use]
pub enum ImportContactsOutcome {
    Confirmed {
        imported_contacts: Vec<ImportedContact>,
        retry_contacts: Vec<Contact>,
    },
    Unconfirmed,
}

impl From<core::ImportContactsOutcome> for ImportContactsOutcome {
    fn from(outcome: core::ImportContactsOutcome) -> Self {
        match outcome {
            core::ImportContactsOutcome::Confirmed {
                imported_contacts,
                retry_contacts,
            } => Self::Confirmed {
                imported_contacts: imported_contacts
                    .into_iter()
                    .map(|c| ImportedContact {
                        user_id: c.user_id,
                        custom_id: c.custom_id,
                    })
                    .collect(),
                retry_contacts: retry_contacts.into_iter().map(Into::into).collect(),
            },
            core::ImportContactsOutcome::Unconfirmed => Self::Unconfirmed,
        }
    }
}

/// Only a correlated, resolved contact confirms the add.
#[derive(uniffi::Enum)]
#[must_use]
pub enum AddContactOutcome {
    Confirmed { contact: Contact },
    Unconfirmed,
}

impl From<core::AddContactOutcome> for AddContactOutcome {
    fn from(outcome: core::AddContactOutcome) -> Self {
        match outcome {
            core::AddContactOutcome::Confirmed { contact } => Self::Confirmed {
                contact: contact.into(),
            },
            core::AddContactOutcome::Unconfirmed => Self::Unconfirmed,
        }
    }
}

/// A confirmed deletion report may still contain failed custom IDs.
#[derive(uniffi::Enum)]
#[must_use]
pub enum DeleteContactsOutcome {
    Confirmed {
        success: bool,
        deleted_count: i32,
        failed_custom_ids: Vec<String>,
    },
    Unconfirmed,
}

impl From<core::DeleteContactsOutcome> for DeleteContactsOutcome {
    fn from(outcome: core::DeleteContactsOutcome) -> Self {
        match outcome {
            core::DeleteContactsOutcome::Confirmed {
                success,
                deleted_count,
                failed_custom_ids,
            } => Self::Confirmed {
                success,
                deleted_count,
                failed_custom_ids,
            },
            core::DeleteContactsOutcome::Unconfirmed => Self::Unconfirmed,
        }
    }
}

/// An unconfirmed saved-number deletion may have committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
#[must_use]
pub enum SavedContactsOutcome {
    Confirmed,
    Unconfirmed,
}

impl From<core::SavedContactsOutcome> for SavedContactsOutcome {
    fn from(outcome: core::SavedContactsOutcome) -> Self {
        match outcome {
            core::SavedContactsOutcome::Confirmed => Self::Confirmed,
            core::SavedContactsOutcome::Unconfirmed => Self::Unconfirmed,
        }
    }
}

/// Local validation, admission or definite rejection of a contact command.
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum ContactWriteError {
    #[error("expected a positive account ID")]
    InvalidOwner,
    #[error("invalid contact input or batch")]
    InvalidInput,
    #[error("contact owner does not match the active account")]
    OwnerMismatch,
    #[error("contact command scope changed")]
    ScopeChanged,
    #[error("contact command already in progress")]
    InProgress,
    #[error("contact command failed: {error}")]
    Client { error: FfiError },
}

impl From<core::ContactWriteError> for ContactWriteError {
    fn from(error: core::ContactWriteError) -> Self {
        use core::ContactWriteError as E;
        match error {
            E::InvalidOwner => Self::InvalidOwner,
            E::InvalidInput => Self::InvalidInput,
            E::OwnerMismatch => Self::OwnerMismatch,
            E::ScopeChanged => Self::ScopeChanged,
            E::InProgress => Self::InProgress,
            E::Client(error) => Self::Client {
                error: error.into(),
            },
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Submit a single batch of up to 500 entries, without automatic retry.
    pub async fn import_contacts(
        &self,
        owner: i64,
        contacts: Vec<ContactInput>,
    ) -> Result<ImportContactsOutcome, ContactWriteError> {
        Ok(self
            .core_client()
            .import_contacts(owner, contacts.into_iter().map(Into::into).collect())
            .await?
            .into())
    }

    /// Add one contact for the active owner.
    pub async fn add_contact(
        &self,
        owner: i64,
        input: ContactInput,
    ) -> Result<AddContactOutcome, ContactWriteError> {
        Ok(self
            .core_client()
            .add_contact(owner, input.into())
            .await?
            .into())
    }

    /// Delete by client-assigned custom IDs.
    pub async fn delete_contacts(
        &self,
        owner: i64,
        custom_ids: Vec<String>,
    ) -> Result<DeleteContactsOutcome, ContactWriteError> {
        Ok(self
            .core_client()
            .delete_contacts(owner, custom_ids)
            .await?
            .into())
    }

    /// Delete only the specified saved numbers.
    pub async fn delete_saved_contacts(
        &self,
        owner: i64,
        phones: Vec<String>,
    ) -> Result<SavedContactsOutcome, ContactWriteError> {
        Ok(self
            .core_client()
            .delete_saved_contacts(owner, phones)
            .await?
            .into())
    }

    /// Clear all saved non-account numbers for the active owner.
    pub async fn clear_saved_contacts(
        &self,
        owner: i64,
    ) -> Result<SavedContactsOutcome, ContactWriteError> {
        Ok(self.core_client().clear_saved_contacts(owner).await?.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UniFfiTag;
    use uniffi::{Lift, Lower};

    #[tokio::test]
    async fn contact_write_exports_distinguish_validation_from_admission() {
        let c = crate::client::disconnected_test_client();
        let entry = ContactInput {
            user_id: Some(i64::MAX),
            first_name: "Ada".into(),
            last_name: None,
            phone: None,
            custom_id: "a".into(),
        };
        let buf = <ContactInput as Lower<UniFfiTag>>::lower(entry);
        let entry = <ContactInput as Lift<UniFfiTag>>::try_lift(buf).unwrap();
        assert!(matches!(
            c.add_contact(42, entry).await,
            Err(ContactWriteError::Client {
                error: FfiError::NotConnected
            })
        ));
        assert!(matches!(
            c.import_contacts(42, vec![]).await,
            Err(ContactWriteError::InvalidInput)
        ));
        assert!(matches!(
            c.delete_contacts(42, vec!["a".into(); 2]).await,
            Err(ContactWriteError::InvalidInput)
        ));
        assert!(matches!(
            c.delete_saved_contacts(42, vec!["bad".into()]).await,
            Err(ContactWriteError::InvalidInput)
        ));
        assert!(matches!(
            c.clear_saved_contacts(0).await,
            Err(ContactWriteError::InvalidOwner)
        ));
    }

    #[test]
    fn contact_write_outcomes_round_trip_retries_failures_and_uncertainty() {
        let result = core::ImportContactsOutcome::Confirmed {
            imported_contacts: vec![core::ImportedContact {
                custom_id: "001".into(),
                user_id: i64::MAX,
            }],
            retry_contacts: vec![core::Contact {
                user_id: 0,
                custom_id: "002".into(),
                first_name: "李".into(),
                last_name: Some(String::new()),
                phone: "+12025550123".into(),
            }],
        };
        let buf = <ImportContactsOutcome as Lower<UniFfiTag>>::lower(result.into());
        let ImportContactsOutcome::Confirmed {
            imported_contacts,
            retry_contacts,
        } = <ImportContactsOutcome as Lift<UniFfiTag>>::try_lift(buf).unwrap()
        else {
            panic!("expected report")
        };
        let imported = &imported_contacts[0];
        assert_eq!(
            (imported.custom_id.as_str(), imported.user_id),
            ("001", i64::MAX)
        );
        let retry = &retry_contacts[0];
        assert_eq!(
            (
                retry.custom_id.as_str(),
                retry.first_name.as_str(),
                retry.last_name.as_deref(),
                retry.phone.as_str(),
                retry.user_id
            ),
            ("002", "李", Some(""), "+12025550123", 0)
        );

        let result = core::DeleteContactsOutcome::Confirmed {
            success: false,
            deleted_count: 1,
            failed_custom_ids: vec!["002".into()],
        };
        let buf = <DeleteContactsOutcome as Lower<UniFfiTag>>::lower(result.into());
        assert!(
            matches!(<DeleteContactsOutcome as Lift<UniFfiTag>>::try_lift(buf).unwrap(),
            DeleteContactsOutcome::Confirmed { success: false, deleted_count: 1, failed_custom_ids } if failed_custom_ids == ["002"])
        );
        let buf = <AddContactOutcome as Lower<UniFfiTag>>::lower(
            core::AddContactOutcome::Unconfirmed.into(),
        );
        assert!(matches!(
            <AddContactOutcome as Lift<UniFfiTag>>::try_lift(buf).unwrap(),
            AddContactOutcome::Unconfirmed
        ));
        let buf = <SavedContactsOutcome as Lower<UniFfiTag>>::lower(
            core::SavedContactsOutcome::Confirmed.into(),
        );
        assert_eq!(
            <SavedContactsOutcome as Lift<UniFfiTag>>::try_lift(buf).unwrap(),
            SavedContactsOutcome::Confirmed
        );
    }
}
