//! Local directory projections. Observe the shared account revision and reread on change.
use crate::{
    contact_reads::{Contact, SavedContact, UserProfile},
    FfiError, TinkleClient,
};

/// A cache miss is distinct from explicit unavailability.
#[derive(uniffi::Enum)]
pub enum LocalUser {
    Unknown { user_id: i64 },
    Unavailable { user_id: i64 },
    Visible { profile: Box<UserProfile> },
}

impl From<tinkle_sdk::LocalUser> for LocalUser {
    fn from(row: tinkle_sdk::LocalUser) -> Self {
        match row {
            tinkle_sdk::LocalUser::Unknown { user_id } => Self::Unknown { user_id },
            tinkle_sdk::LocalUser::Unavailable { user_id } => Self::Unavailable { user_id },
            tinkle_sdk::LocalUser::Visible { profile } => Self::Visible {
                profile: Box::new((*profile).into()),
            },
        }
    }
}

/// Continue after the last examined ID, even for an empty page.
#[derive(uniffi::Record)]
pub struct LocalUserMatches {
    pub revision: i64,
    pub profiles: Vec<UserProfile>,
    pub next_after: Option<i64>,
}

/// Registered contacts with their original custom identifiers.
#[derive(uniffi::Record)]
pub struct LocalContacts {
    pub revision: i64,
    pub contacts: Vec<Contact>,
    pub saved_count: i32,
    pub next_offset: Option<u32>,
}

/// Saved numbers in service order.
#[derive(uniffi::Record)]
pub struct LocalSavedContacts {
    pub revision: i64,
    pub contacts: Vec<SavedContact>,
    pub next_offset: Option<u32>,
}

/// Complete describes scan coverage, not whether this is the final local page.
#[derive(uniffi::Record)]
pub struct LocalBlockedPeers {
    pub revision: i64,
    pub peer_ids: Vec<i64>,
    pub total_count: i32,
    pub complete: bool,
    pub next_offset: Option<u32>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Search only the viewer's committed basic profiles. Start at zero.
    pub async fn search_local_users(
        &self,
        owner: i64,
        text: String,
        after: i64,
    ) -> Result<LocalUserMatches, FfiError> {
        let v = self
            .core_client()
            .search_local_users(owner, text, after)
            .await?;
        Ok(LocalUserMatches {
            revision: v.revision,
            profiles: v.profiles.into_iter().map(Into::into).collect(),
            next_after: v.next_after,
        })
    }
    /// Up to 100 ordered basic slots, including duplicates and misses.
    pub async fn local_users(&self, owner: i64, ids: Vec<i64>) -> Result<Vec<LocalUser>, FfiError> {
        Ok(self
            .core_client()
            .local_users(owner, ids)
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }
    /// The viewer's extended projection, without a basic-profile fallback.
    pub async fn local_user_profile(
        &self,
        owner: i64,
        user_id: i64,
    ) -> Result<LocalUser, FfiError> {
        Ok(self
            .core_client()
            .local_user_profile(owner, user_id)
            .await?
            .into())
    }
    /// Empty text lists all. Restart pagination on revision change.
    pub async fn local_contacts(
        &self,
        owner: i64,
        text: String,
        offset: u32,
        limit: u32,
    ) -> Result<Option<LocalContacts>, FfiError> {
        Ok(self
            .core_client()
            .local_contacts(owner, text, offset, limit)
            .await?
            .map(|v| LocalContacts {
                revision: v.revision,
                contacts: v.contacts.into_iter().map(Into::into).collect(),
                saved_count: v.saved_count,
                next_offset: v.next_offset,
            }))
    }
    /// Empty text lists all. None means no current coverage.
    pub async fn local_saved_contacts(
        &self,
        owner: i64,
        text: String,
        offset: u32,
        limit: u32,
    ) -> Result<Option<LocalSavedContacts>, FfiError> {
        Ok(self
            .core_client()
            .local_saved_contacts(owner, text, offset, limit)
            .await?
            .map(|v| LocalSavedContacts {
                revision: v.revision,
                contacts: v.contacts.into_iter().map(Into::into).collect(),
                next_offset: v.next_offset,
            }))
    }
    /// Page the committed block scan without requesting another server page.
    pub async fn local_blocked_peers(
        &self,
        owner: i64,
        offset: u32,
        limit: u32,
    ) -> Result<Option<LocalBlockedPeers>, FfiError> {
        Ok(self
            .core_client()
            .local_blocked_peers(owner, offset, limit)
            .await?
            .map(|v| LocalBlockedPeers {
                revision: v.revision,
                peer_ids: v.peer_ids,
                total_count: v.total_count,
                complete: v.complete,
                next_offset: v.next_offset,
            }))
    }
    /// None if the scan cannot establish membership.
    pub async fn local_is_blocked(
        &self,
        owner: i64,
        user_id: i64,
    ) -> Result<Option<bool>, FfiError> {
        Ok(self.core_client().local_is_blocked(owner, user_id).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniffi::{Lift, Lower};
    #[test]
    fn ordered_unknown_and_unavailable_round_trip() {
        let rows = vec![
            LocalUser::Unknown { user_id: i64::MAX },
            LocalUser::Unavailable { user_id: 7 },
            LocalUser::Unavailable { user_id: 7 },
        ];
        let buf = <Vec<LocalUser> as Lower<crate::UniFfiTag>>::lower(rows);
        let rows = <Vec<LocalUser> as Lift<crate::UniFfiTag>>::try_lift(buf).unwrap();
        assert!(matches!(
            rows.as_slice(),
            [
                LocalUser::Unknown { user_id: i64::MAX },
                LocalUser::Unavailable { user_id: 7 },
                LocalUser::Unavailable { user_id: 7 }
            ]
        ));
    }
}
