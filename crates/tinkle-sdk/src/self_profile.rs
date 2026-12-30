//! The active account's private profile. Admission never depends on a cached row.

#[path = "self_profile/local.rs"]
mod local;
pub(crate) use local::account_scope;
pub(crate) use local::AccountProducer;
pub(crate) use local::ProfileDemand;
pub use local::SelfProfileSubscription;

#[cfg(test)]
tokio::task_local! {
    pub(crate) static ACCOUNT_SCOPE_HOLD: (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
}

use super::{CallProgress, Client};
use crate::{Account, CancelToken, TinkleError, TrustSource};
use prost::Message;
use std::sync::Arc;
use syntra_core::SyntraError;
use tinkle_sdk_schema::{methods::usersservice::GET_USER_COMPLETE, proto as p};
use zeroize::Zeroizing;

/// Personal data for the current account only. Keep outside logs and host caches.
#[derive(PartialEq, Eq)]
pub struct SelfProfile {
    /// Positive ID from the authenticated enrollment, verified against the reply.
    pub user_id: i64,
    /// Required `+` followed by 7–15 ASCII digits, first digit nonzero.
    pub phone: String,
    /// Up to 100 Unicode scalar values. Empty when the account has no name.
    pub display_name: String,
}

impl std::fmt::Debug for SelfProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SelfProfile(<redacted>)")
    }
}

impl Account<'_> {
    /// Fetch the current owner's profile once, accepting at most 64 KiB before decoding.
    /// An unavailable or changed session is an error, not evidence of absent enrollment.
    pub async fn get_self_profile(&self) -> Result<SelfProfile, TinkleError> {
        disclosed(self.fetch_owner().await?)
    }

    async fn fetch_owner(&self) -> Result<Option<(SelfProfile, OwnerDetails)>, TinkleError> {
        let client = self.client;
        let (epoch, revision) = client.transfer_application_fence()?;
        let generation = client.session_generation()?;
        if client
            .call_generation
            .as_ref()
            .is_some_and(|bound| !Arc::ptr_eq(bound, &generation))
        {
            return Err(retired());
        }
        let caller = client
            .for_application_scope(epoch, revision)
            .for_session_generation(generation);
        let user_id = caller.check_owner_read(None)?;
        let progress = CallProgress {
            expected_owner: Some(user_id),
            ..Default::default()
        };
        let budget = caller.call_budget(30_000)?;
        let bytes = caller
            .call_initialized_with_budget(
                GET_USER_COMPLETE,
                Zeroizing::new(p::GetUserCompleteRequest { user_id }.encode_to_vec()),
                &budget,
                &CancelToken::new(),
                Some(&progress),
                None,
            )
            .await
            .map_err(|mut error| {
                // A peer diagnostic could echo the owner's personal data.
                if let TinkleError::Syntra(SyntraError::Rpc { message, .. }) = &mut error {
                    *message = "self profile request failed".into();
                }
                error
            })?;
        let profile = decode_owner(&bytes, user_id)?;
        caller.check_call_admission_progress(GET_USER_COMPLETE, Some(&progress))?;
        Ok(profile)
    }
}

impl Client {
    /// Resolve self from ACTIVE enrollment, then recheck the same owner after admission
    /// waits and at delivery. A cache principal alone is never proof of identity.
    pub(crate) fn check_owner_read(&self, expected: Option<i64>) -> Result<i64, TinkleError> {
        let _install = self
            .enrollment_lock
            .try_read()
            .map_err(|_| TinkleError::SecureStore)?;
        let source = self.trust_source.try_read().map_err(|_| retired())?;
        let principal = self.principal.try_read().map_err(|_| retired())?;
        let owner = match &*source {
            TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
            _ => None,
        };
        let (_, revision) = self.transfer_application_fence()?;
        if self.is_locally_suspended()
            || self.owner_gone().is_cancelled()
            || self.retirement.has_pending_loss()
            || !self.call_generation.as_ref().is_some_and(|generation| {
                generation.source_revision == revision && self.session_state.active_on(generation)
            })
        {
            return Err(retired());
        }
        owner
            .filter(|&id| id > 0 && expected.is_none_or(|value| value == id))
            .filter(|id| *principal == format!("user:{id}"))
            .ok_or_else(|| {
                TinkleError::Configuration("self profile requires the ACTIVE principal".into())
            })
    }
}

fn retired() -> TinkleError {
    TinkleError::NotConnected("self profile scope unavailable".into())
}

struct OwnerDetails {
    username: Option<String>,
    about: Option<String>,
}

#[cfg(test)]
fn decode_profile(bytes: &[u8], user_id: i64) -> Result<SelfProfile, TinkleError> {
    disclosed(decode_owner(bytes, user_id)?)
}

fn disclosed(row: Option<(SelfProfile, OwnerDetails)>) -> Result<SelfProfile, TinkleError> {
    row.map(|(profile, _)| profile)
        .ok_or_else(|| TinkleError::Codec("invalid self profile".into()))
}

fn decode_owner(
    bytes: &[u8],
    user_id: i64,
) -> Result<Option<(SelfProfile, OwnerDetails)>, TinkleError> {
    let invalid = || TinkleError::Codec("invalid self profile".into());
    if user_id <= 0 || bytes.len() > 64 * 1024 {
        return Err(invalid());
    }
    crate::contact_reads::check_profile(bytes).map_err(|_| invalid())?;
    let user = p::GetUserCompleteResponse::decode(bytes).map_err(|_| invalid())?;
    if user.id != user_id || user.deleted == Some(true) {
        return Err(invalid());
    }
    let Some(phone) = user.phone_number else {
        // The phone is viewer-filtered. Its omission can settle a read, never
        // disclose the other fields or establish that the account was deleted.
        crate::service_catalog::mutation_response::exact_fields(
            ".tinkle.v1.GetUserCompleteResponse",
            bytes,
        )
        .map_err(|_| invalid())?;
        if user.name.is_some_and(|s| s.chars().count() > 100)
            || user.username.is_some_and(|s| s.len() > 64)
            || user.about.is_some_and(|s| s.chars().count() > 500)
            || user.photo.is_some_and(|photo| {
                photo.photo_id <= 0
                    || photo.file_id <= 0
                    || photo.representation_revision == Some(0)
                    || tinkle_sdk_schema::representations::validate_thumbnail(
                        photo.file_id,
                        photo.thumbnail.as_ref(),
                    )
                    .is_err()
                    || photo.inline_preview.is_some_and(|v| {
                        crate::media::validate_tiny_preview(&v.jpeg).ok()
                            != Some((v.width, v.height))
                    })
            })
        {
            return Err(invalid());
        }
        if let Some(p::user_presence::Status::Offline(offline)) =
            user.presence.and_then(|p| p.status)
        {
            if offline
                .last_seen
                .is_some_and(|t| !(-62_135_596_800..=253_402_300_799).contains(&t.seconds))
            {
                return Err(invalid());
            }
        }
        return Ok(None);
    };
    let display_name = user.name.unwrap_or_default();
    Ok(Some((
        checked_profile(user_id, phone, display_name)?,
        OwnerDetails {
            username: user.username.filter(|s| s.len() <= 64),
            about: user.about.filter(|s| s.chars().count() <= 500),
        },
    )))
}

fn checked_profile(
    user_id: i64,
    phone: String,
    display_name: String,
) -> Result<SelfProfile, TinkleError> {
    let invalid = || TinkleError::Codec("invalid self profile".into());
    let digits = phone.strip_prefix('+').ok_or_else(invalid)?;
    if !(7..=15).contains(&digits.len())
        || digits.starts_with('0')
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || display_name.chars().count() > 100
    {
        return Err(invalid());
    }
    Ok(SelfProfile {
        user_id,
        phone,
        display_name,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response() -> p::GetUserCompleteResponse {
        p::GetUserCompleteResponse {
            id: i64::MAX,
            phone_number: Some("+12025550148".into()),
            username: Some("private_username".into()),
            about: Some("private bio".into()),
            photo: Some(Default::default()),
            premium: Some(true),
            ..Default::default()
        }
    }

    #[test]
    fn projects_only_the_owner_and_defaults_an_absent_name() {
        let mut user = response();
        let profile = decode_profile(&user.encode_to_vec(), i64::MAX).unwrap();
        assert_eq!(profile.user_id, i64::MAX);
        assert_eq!(profile.phone, "+12025550148");
        assert_eq!(profile.display_name, "");
        assert_eq!(format!("{profile:?}"), "SelfProfile(<redacted>)");

        for phone in ["+1234567", "+123456789012345"] {
            user.phone_number = Some(phone.into());
            user.name = Some("🦀".repeat(100));
            let profile = decode_profile(&user.encode_to_vec(), user.id).unwrap();
            assert_eq!(profile.phone, phone);
            assert_eq!(profile.display_name, "🦀".repeat(100));
        }
    }

    #[test]
    fn rejects_malformed_foreign_incomplete_and_oversized_profiles() {
        let reject = |bytes: &[u8]| {
            assert!(matches!(
                decode_profile(bytes, i64::MAX),
                Err(TinkleError::Codec(message)) if message == "invalid self profile"
            ));
        };
        reject(&[0x12, 5, b'+']);
        reject(
            &p::GetUserCompleteResponse {
                deleted: Some(true),
                ..response()
            }
            .encode_to_vec(),
        );
        let mut user = response();
        user.id = 42;
        reject(&user.encode_to_vec());
        user.id = i64::MAX;
        for phone in [
            None,
            Some(""),
            Some("12345678"),
            Some("+0234567"),
            Some("+123456"),
            Some("+123456a"),
            Some("+1234567890123456"),
        ] {
            user.phone_number = phone.map(String::from);
            reject(&user.encode_to_vec());
        }
        let mut user = response();
        user.name = Some("a".repeat(101));
        reject(&user.encode_to_vec());
    }

    #[test]
    fn only_a_valid_exact_owner_can_withhold_the_phone() {
        let mut user = p::GetUserCompleteResponse {
            id: 42,
            name: Some("Owner".into()),
            ..Default::default()
        };
        let bytes = user.encode_to_vec();
        assert!(decode_owner(&bytes, 42).unwrap().is_none());
        assert!(decode_profile(&bytes, 42).is_err());
        assert!(decode_owner(&bytes, 43).is_err());
        for suffix in [
            &[8, 42][..],
            &[18, 0],
            &[96, 1],
            &[96, 2],
            &[34, 0],
            &[112, 1],
        ] {
            assert!(decode_owner(&[bytes.as_slice(), suffix].concat(), 42).is_err());
        }
        user.name = Some("x".repeat(101));
        assert!(decode_owner(&user.encode_to_vec(), 42).is_err());
    }

    #[test]
    fn response_limit_includes_undisclosed_fields() {
        let mut user = response();
        user.about = None;
        // Field 6 takes a one-byte key and three length bytes at this size.
        let length = 64 * 1024 - user.encoded_len() - 4;
        user.about = Some("x".repeat(length));
        assert_eq!(user.encoded_len(), 64 * 1024);
        assert!(decode_profile(&user.encode_to_vec(), user.id).is_ok());
        user.about = Some("x".repeat(length + 1));
        assert!(matches!(
            decode_profile(&user.encode_to_vec(), user.id),
            Err(TinkleError::Codec(_))
        ));
    }
}
