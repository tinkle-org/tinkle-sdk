use super::{contact, p, rpc, Admission, Client, Contact, ContactScope, TinkleError};
use prost::Message;
use std::collections::{HashMap, HashSet};
use tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT;

mod reply;

/// One address-book entry. A supplied user ID takes precedence over the phone.
#[derive(Clone, PartialEq, Eq)]
pub struct ContactInput {
    pub user_id: Option<i64>,
    pub first_name: String,
    pub last_name: Option<String>,
    pub phone: Option<String>,
    pub custom_id: String,
}

/// A committed import. Zero means that the number did not resolve to a user.
#[derive(PartialEq, Eq)]
pub struct ImportedContact {
    pub user_id: i64,
    pub custom_id: String,
}

/// A confirmed partition includes explicit retries, not permission to replay the batch.
#[derive(PartialEq, Eq)]
#[must_use]
pub enum ImportContactsOutcome {
    Confirmed {
        imported_contacts: Vec<ImportedContact>,
        retry_contacts: Vec<Contact>,
    },
    Unconfirmed,
}

/// Only a correlated, resolved contact confirms the add.
#[derive(PartialEq, Eq)]
#[must_use]
pub enum AddContactOutcome {
    Confirmed { contact: Contact },
    Unconfirmed,
}

/// A confirmed report may include partial or complete failure.
#[derive(PartialEq, Eq)]
#[must_use]
pub enum DeleteContactsOutcome {
    Confirmed {
        success: bool,
        deleted_count: i32,
        failed_custom_ids: Vec<String>,
    },
    Unconfirmed,
}

/// Saved-number operations require a positive acknowledgment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum SavedContactsOutcome {
    Confirmed,
    Unconfirmed,
}

/// Local rejection or definite refusal. An ambiguous attempt returns Unconfirmed instead.
#[derive(Debug, thiserror::Error)]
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
    #[error(transparent)]
    Client(#[from] TinkleError),
}

use ContactWriteError as E;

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

pub(crate) fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && id.chars().count() <= 255 && !id.chars().any(char::is_control)
}

fn valid_phone(phone: &str) -> bool {
    phone.strip_prefix('+').is_some_and(|digits| {
        (2..=15).contains(&digits.len())
            && !digits.starts_with('0')
            && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

fn valid_name(first: &str, last: Option<&str>) -> bool {
    !first.trim().is_empty()
        && !first.chars().any(char::is_control)
        && !last.is_some_and(|name| name.chars().any(char::is_control))
}

impl ContactInput {
    fn checked(self, owner: i64) -> Result<p::ContactInput, E> {
        if !valid_id(&self.custom_id)
            || !valid_name(&self.first_name, self.last_name.as_deref())
            || self.user_id.is_none() && self.phone.is_none()
            || self.user_id.is_some_and(|id| id <= 0 || id == owner)
            || self
                .phone
                .as_deref()
                .is_some_and(|phone| !valid_phone(phone))
        {
            return Err(E::InvalidInput);
        }
        Ok(p::ContactInput {
            user_id: self.user_id,
            first_name: self.first_name,
            last_name: self.last_name,
            phone: self.phone,
            custom_id: self.custom_id,
        })
    }
}

fn selectors(values: &[String], valid: fn(&str) -> bool) -> Result<HashSet<&str>, E> {
    let mut seen = HashSet::new();
    // Each nonempty string needs at least a tag, a length and one payload byte.
    if values.is_empty()
        || values.len() > UNARY_REQUEST_LIMIT / 3
        || !values.iter().all(|v| valid(v) && seen.insert(v.as_str()))
    {
        return Err(E::InvalidInput);
    }
    Ok(seen)
}

// Reserve the method, not private contact data. Never queue another attempt behind it.
struct Flight<'a>(&'a ContactScope);

impl<'a> Flight<'a> {
    fn reserve(scope: &'a ContactScope) -> Result<Self, E> {
        let mut active = scope
            .caller
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !active.insert(scope.method.into()) {
            return Err(E::InProgress);
        }
        Ok(Self(scope))
    }
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.0
            .caller
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(self.0.method);
    }
}

impl Client {
    async fn write_contacts<T>(
        &self,
        owner: i64,
        method: &'static str,
        request: &impl Message,
        project: impl FnOnce(&[u8]) -> Option<T>,
        unconfirmed: T,
    ) -> Result<T, E> {
        if request.encoded_len() > UNARY_REQUEST_LIMIT {
            return Err(E::InvalidInput);
        }
        let scope = ContactScope::capture(self, owner, method).await?;
        let _flight = Flight::reserve(&scope)?;
        Ok(scope
            .attempt(request.encode_to_vec(), None, project)
            .await?
            .unwrap_or(unconfirmed))
    }

    /// Submit one batch of 1–500 entries. Retry entries are returned, never resubmitted.
    pub async fn import_contacts(
        &self,
        owner: i64,
        contacts: Vec<ContactInput>,
    ) -> Result<ImportContactsOutcome, ContactWriteError> {
        if !(1..=500).contains(&contacts.len()) {
            return Err(E::InvalidInput);
        }
        let request = p::ImportContactsRequest {
            contacts: contacts
                .into_iter()
                .map(|c| c.checked(owner))
                .collect::<Result<_, _>>()?,
        };
        let mut pending = HashMap::new();
        for c in &request.contacts {
            if pending.insert(c.custom_id.as_str(), c).is_some() {
                return Err(E::InvalidInput);
            }
        }
        self.write_contacts(
            owner,
            rpc::IMPORT_CONTACTS,
            &request,
            |wire| reply::import(owner, pending, wire),
            ImportContactsOutcome::Unconfirmed,
        )
        .await
    }

    /// Add one contact on the asserted owner's current connection.
    pub async fn add_contact(
        &self,
        owner: i64,
        input: ContactInput,
    ) -> Result<AddContactOutcome, ContactWriteError> {
        let request = p::AddContactRequest {
            contact: Some(input.checked(owner)?),
        };
        self.write_contacts(
            owner,
            rpc::ADD_CONTACT,
            &request,
            |wire| reply::add(owner, request.contact.as_ref()?, wire),
            AddContactOutcome::Unconfirmed,
        )
        .await
    }

    /// Delete by distinct client-assigned IDs, preserving the server's failure list.
    pub async fn delete_contacts(
        &self,
        owner: i64,
        custom_ids: Vec<String>,
    ) -> Result<DeleteContactsOutcome, ContactWriteError> {
        let request = p::DeleteContactsRequest { custom_ids };
        let ids = selectors(&request.custom_ids, valid_id)?;
        self.write_contacts(
            owner,
            rpc::DELETE_CONTACTS,
            &request,
            |wire| reply::delete(ids, wire),
            DeleteContactsOutcome::Unconfirmed,
        )
        .await
    }

    /// Delete only the specified saved E.164 numbers. An empty list never clears all.
    pub async fn delete_saved_contacts(
        &self,
        owner: i64,
        phones: Vec<String>,
    ) -> Result<SavedContactsOutcome, ContactWriteError> {
        selectors(&phones, valid_phone)?;
        self.write_contacts(
            owner,
            rpc::DELETE_BY_PHONES,
            &p::DeleteByPhonesRequest { phones },
            reply::saved,
            SavedContactsOutcome::Unconfirmed,
        )
        .await
    }

    /// Explicitly clear the owner's non-account saved contacts once.
    pub async fn clear_saved_contacts(
        &self,
        owner: i64,
    ) -> Result<SavedContactsOutcome, ContactWriteError> {
        self.write_contacts(
            owner,
            rpc::RESET_SAVED,
            &p::ResetSavedRequest {},
            reply::saved,
            SavedContactsOutcome::Unconfirmed,
        )
        .await
    }
}
