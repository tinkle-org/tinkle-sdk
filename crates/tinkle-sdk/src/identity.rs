//! Single-attempt identity commands for the displayed, admitted account.
use crate::{
    authorization::EnrollmentEpoch, liveness::LiveGeneration, Account, Client, ErrorCode,
    TinkleError, TrustSource,
};
use prost::{
    encoding::{decode_key, decode_varint, skip_field, WireType},
    Message,
};
use std::{
    future::{poll_fn, Future},
    sync::Arc,
};
use syntra_core::SyntraError;
use tinkle_sdk_schema::{methods::accountservice as rpc, proto as p};
use zeroize::{Zeroize, Zeroizing};

/// Omission preserves the field. A present empty about clears it.
#[derive(Default)]
pub struct ProfilePatch {
    pub name: Option<String>,
    pub about: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct UsernameCheck {
    pub valid: bool,
    pub available: bool,
}

/// After uncertainty, wait for coordinator repair before making a new decision.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum IdentityOutcome {
    Confirmed,
    Unconfirmed,
}

#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum OwnerPhotoReceipt {
    /// Zero explicitly means no selection.
    Confirmed {
        gallery_revision: u64,
        selected_photo_id: i64,
    },
    /// Reconcile the gallery before another edit. Never replay the request.
    Unconfirmed,
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid identity command or reply".into())
}
fn stale() -> TinkleError {
    TinkleError::Configuration("identity operation expired or replaced".into())
}

fn valid_username(value: &str) -> bool {
    (5..=32).contains(&value.len())
        && value.as_bytes()[0].is_ascii_alphabetic()
        && !value.contains("__")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn valid_name(value: &str) -> bool {
    !value.trim().is_empty() && value.chars().count() <= 100 && !value.chars().any(char::is_control)
}

fn valid_about(value: &str) -> bool {
    value.chars().count() <= 500
        && !value
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
}

fn valid_time(ts: &prost_types::Timestamp) -> bool {
    (0..1_000_000_000).contains(&ts.nanos) && (1..=253_402_300_799).contains(&ts.seconds)
}

// Both replies have three singular fields. Reject duplicate IDs, merged expiry
// times and non-boolean flags before decoding can erase the contradiction.
fn decode_query<T: Message + Default>(bytes: &[u8], method: &str) -> Result<T, TinkleError> {
    if bytes.len() > 4096 {
        return Err(invalid());
    }
    let mut wire = bytes;
    let mut seen = 0u8;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        if tag > 3 || seen & (1 << tag) != 0 {
            return Err(invalid());
        }
        seen |= 1 << tag;
        if method == rpc::VALIDATE_USERNAME && tag <= 2 {
            if kind != WireType::Varint || decode_varint(&mut wire).map_err(|_| invalid())? > 1 {
                return Err(invalid());
            }
        } else if method == rpc::SEND_CHANGE_PHONE_CODE
            && tag == 2
            && kind == WireType::LengthDelimited
        {
            let len = prost::decode_length_delimiter(&mut wire).map_err(|_| invalid())?;
            let (mut timestamp, rest) = wire.split_at_checked(len).ok_or_else(invalid)?;
            let mut fields = 0u8;
            while !timestamp.is_empty() {
                let (field, kind) = decode_key(&mut timestamp).map_err(|_| invalid())?;
                if field > 2 || fields & (1 << field) != 0 || kind != WireType::Varint {
                    return Err(invalid());
                }
                fields |= 1 << field;
                let value = decode_varint(&mut timestamp).map_err(|_| invalid())?;
                if field == 2 && value >= 1_000_000_000 {
                    return Err(invalid());
                }
            }
            wire = rest;
        } else {
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        }
    }
    T::decode(bytes).map_err(|_| invalid())
}

fn sanitized(mut error: TinkleError) -> TinkleError {
    if let TinkleError::Syntra(SyntraError::Rpc { message, .. }) = &mut error {
        message.zeroize();
        *message = "identity request failed".into();
    }
    error
}

struct Scope {
    caller: Client,
    generation: Arc<LiveGeneration>,
    authority: EnrollmentEpoch,
    owner: i64,
}

impl Scope {
    fn capture(client: &Client, owner: i64, method: &str) -> Result<Self, TinkleError> {
        let authority = client.authorization.generation()?.for_endpoint(client);
        let (epoch, revision) = client.transfer_application_fence()?;
        let generation = client.session_generation()?;
        if client
            .bound_transfer_generation()
            .is_some_and(|g| !Arc::ptr_eq(g, &generation))
        {
            return Err(stale());
        }
        let caller = client
            .for_view_scope(epoch, revision)
            .for_session_generation(generation.clone());
        let scope = Self {
            caller,
            generation,
            authority,
            owner,
        };
        scope.check(method)?;
        Ok(scope)
    }

    fn check(&self, method: &str) -> Result<(), TinkleError> {
        let c = &self.caller;
        self.authority.check(c)?;
        let _install = c
            .enrollment_lock
            .try_lock()
            .map_err(|_| TinkleError::SecureStore)?;
        c.cache_read_admission(method, &format!("user:{}", self.owner))?;
        let source = c.trust_source.try_read().map_err(|_| stale())?;
        if self.owner <= 0
            || !matches!(&*source, TrustSource::Returning { enrollment, .. }
                if enrollment.active_user_id == Some(self.owner))
            || c.transfer_application_fence()?.1 != self.generation.source_revision
            || !c.session_state.active_on(&self.generation)
            || c.is_locally_suspended()
            || c.owner_gone().is_cancelled()
            || c.retirement.has_pending_loss()
        {
            return Err(stale());
        }
        Ok(())
    }

    // A protected namespace can be replaced without a change of user ID or socket.
    async fn revalidate(&self, method: &str) -> Result<(), TinkleError> {
        self.check(method)?;
        if self.generation.profile.get().is_some() {
            crate::client::self_profile::account_scope(&self.caller, self.owner).await?;
            self.check(method)?;
        }
        Ok(())
    }

    // Recheck before polling through initialization waits, not just on entry.
    async fn attempt<T>(
        &self,
        method: &str,
        call: impl Future<Output = Result<T, TinkleError>>,
    ) -> Result<T, TinkleError> {
        let mut call = std::pin::pin!(call);
        let result = poll_fn(|cx| {
            self.check(method)?;
            call.as_mut().poll(cx)
        })
        .await
        .map_err(sanitized);
        if let Err(error) = &result {
            // The call's own denial withdraws active authorization. Preserve its
            // status, but never forward a refusal across a source/socket switch.
            if matches!(
                error.code(),
                ErrorCode::PermissionDenied | ErrorCode::Unauthenticated
            ) {
                self.authority.check(&self.caller)?;
                self.caller.transfer_application_fence()?;
                if !Arc::ptr_eq(&self.caller.session_generation()?, &self.generation) {
                    return Err(stale());
                }
            } else {
                self.revalidate(method).await?;
            }
        }
        result
    }

    async fn query(
        &self,
        method: &str,
        request: &impl Message,
    ) -> Result<Zeroizing<Vec<u8>>, TinkleError> {
        let bytes = Zeroizing::new(
            self.attempt(
                method,
                self.caller
                    .call_raw(method, request.encode_to_vec(), 30_000),
            )
            .await?,
        );
        self.revalidate(method).await?;
        Ok(bytes)
    }

    async fn withdraw_gallery(
        &self,
        method: &str,
        expected_revision: u64,
    ) -> Result<Option<GalleryRepair<'_>>, TinkleError> {
        if self.generation.profile.get().is_none() {
            return Ok(None);
        }
        // A snapshot at this exact revision can disprove a contradictory receipt.
        // A miss never triggers a fetch or grants permission to edit.
        let before = self
            .caller
            .account()
            .local_owner_photo_gallery(self.owner)
            .await?
            .map(|snapshot| snapshot.value)
            .filter(|gallery| gallery.revision == expected_revision);
        // Arm before the SQLite await: withdrawal may commit after cancellation.
        let repair = GalleryRepair {
            _producer: self.caller.account_producer()?,
            before,
            generation: &self.generation,
            changes: [p::Update {
                change: Some(p::update::Change::ProfilePhotosChanged(
                    p::ProfilePhotosChanged {
                        user_id: self.owner,
                    },
                )),
            }],
        };
        crate::preferences::invalidate(&self.caller, self.owner, &repair.changes).await?;
        self.check(method)?;
        Ok(Some(repair))
    }

    async fn mutate<R, T>(
        &self,
        method: &str,
        call: impl Future<Output = Result<R, TinkleError>>,
        project: impl FnOnce(R) -> Option<T>,
    ) -> Result<Option<T>, TinkleError> {
        let _producer = self.caller.account_producer()?;
        // A dropped waiter may have lost a commit, even outside the original runtime.
        let mut repair = Repair {
            generation: Some(&self.generation),
            runtime: tokio::runtime::Handle::current(),
        };
        let result = match self.attempt(method, call).await {
            Ok(reply) => project(reply),
            Err(
                error @ TinkleError::Syntra(SyntraError::Rpc {
                    raw_code: None,
                    code:
                        ErrorCode::InvalidArgument
                        | ErrorCode::AlreadyExists
                        | ErrorCode::NotFound
                        | ErrorCode::PermissionDenied
                        | ErrorCode::Unauthenticated
                        | ErrorCode::FailedPrecondition
                        | ErrorCode::Aborted
                        | ErrorCode::Unimplemented,
                    ..
                }),
            ) => {
                repair.generation = None;
                return Err(error);
            }
            Err(TinkleError::Codec(_)) => {
                // An undecodable response may hide sibling withdrawals.
                self.generation.account_updates.all();
                None
            }
            Err(_) => None,
        };
        // Fence local reads before the protected-store wait, even without a hint.
        drop(repair);
        // A stale socket after handoff cannot prove rollback or deliver a receipt.
        if result.is_none() || self.revalidate(method).await.is_err() {
            return Ok(None);
        }
        Ok(result)
    }
}

// Even a definitive refusal needs a fresh gallery after pre-dispatch withdrawal.
struct GalleryRepair<'a> {
    _producer: Option<crate::client::self_profile::AccountProducer>,
    before: Option<crate::PrivateGallery>,
    generation: &'a LiveGeneration,
    changes: [p::Update; 1],
}

impl Drop for GalleryRepair<'_> {
    fn drop(&mut self) {
        self.generation.account_updates.hints(&self.changes);
    }
}

struct Repair<'a> {
    generation: Option<&'a LiveGeneration>,
    runtime: tokio::runtime::Handle,
}
impl Drop for Repair<'_> {
    fn drop(&mut self) {
        if let Some(generation) = self.generation {
            let _runtime = self.runtime.enter();
            generation.invalidate_profile();
        }
    }
}

impl IdentityOutcome {
    fn from_match(value: Option<bool>) -> Self {
        if value == Some(true) {
            Self::Confirmed
        } else {
            Self::Unconfirmed
        }
    }
}

impl Account<'_> {
    pub async fn patch_profile(
        &self,
        owner: i64,
        patch: ProfilePatch,
    ) -> Result<IdentityOutcome, TinkleError> {
        if (patch.name.is_none() && patch.about.is_none())
            || patch.name.as_ref().is_some_and(|s| !valid_name(s))
            || patch.about.as_ref().is_some_and(|s| !valid_about(s))
        {
            return Err(invalid());
        }
        let scope = Scope::capture(self.client, owner, rpc::UPDATE_PROFILE)?;
        scope.revalidate(rpc::UPDATE_PROFILE).await?;
        let request = p::UpdateProfileRequest {
            name: patch.name.clone(),
            about: patch.about.clone(),
        };
        scope
            .mutate(
                rpc::UPDATE_PROFILE,
                scope.caller.account().update_profile(request),
                |reply| {
                    let profile = reply.profile?;
                    Some(
                        (profile.name.is_empty() || valid_name(&profile.name))
                            && valid_about(&profile.about)
                            && patch.name.is_none_or(|v| v == profile.name)
                            && patch.about.is_none_or(|v| v == profile.about),
                    )
                },
            )
            .await
            .map(IdentityOutcome::from_match)
    }

    /// Check only; a positive reply does not reserve the name.
    pub async fn check_username(
        &self,
        owner: i64,
        username: String,
    ) -> Result<UsernameCheck, TinkleError> {
        let scope = Scope::capture(self.client, owner, rpc::VALIDATE_USERNAME)?;
        scope.revalidate(rpc::VALIDATE_USERNAME).await?;
        if !valid_username(&username) {
            return Ok(UsernameCheck {
                valid: false,
                available: false,
            });
        }
        let bytes = scope
            .query(
                rpc::VALIDATE_USERNAME,
                &p::ValidateUsernameRequest { username },
            )
            .await?;
        let reply: p::ValidateUsernameResponse = decode_query(&bytes, rpc::VALIDATE_USERNAME)?;
        scope.check(rpc::VALIDATE_USERNAME)?;
        if reply.available && !reply.valid || reply.valid && !reply.reason.is_empty() {
            return Err(invalid());
        }
        Ok(UsernameCheck {
            valid: reply.valid,
            available: reply.available,
        })
    }

    pub async fn change_username(
        &self,
        owner: i64,
        username: String,
    ) -> Result<IdentityOutcome, TinkleError> {
        if !valid_username(&username) {
            return Err(invalid());
        }
        let scope = Scope::capture(self.client, owner, rpc::UPDATE_USERNAME)?;
        scope.revalidate(rpc::UPDATE_USERNAME).await?;
        let request = p::UpdateUsernameRequest {
            username: username.clone(),
        };
        scope
            .mutate(
                rpc::UPDATE_USERNAME,
                scope.caller.account().update_username(request),
                |reply| {
                    let assigned = reply.username?;
                    Some(
                        // Assignment may return the canonical lowercase spelling.
                        (assigned.username == username
                            || assigned.username == username.to_ascii_lowercase())
                            && assigned.assigned_at.as_ref().is_none_or(valid_time),
                    )
                },
            )
            .await
            .map(IdentityOutcome::from_match)
    }

    pub async fn select_owner_photo(
        &self,
        owner: i64,
        photo_id: i64,
        expected_revision: u64,
    ) -> Result<OwnerPhotoReceipt, TinkleError> {
        if photo_id <= 0 || expected_revision == 0 {
            return Err(invalid());
        }
        let scope = Scope::capture(self.client, owner, rpc::SELECT_PROFILE_PHOTO)?;
        let gallery = scope
            .withdraw_gallery(rpc::SELECT_PROFILE_PHOTO, expected_revision)
            .await?;
        let before = gallery.as_ref().and_then(|g| g.before.as_ref());
        let request = p::SelectProfilePhotoRequest {
            photo_id,
            expected_revision,
        };
        let result = scope
            .mutate(
                rpc::SELECT_PROFILE_PHOTO,
                scope.caller.account().select_profile_photo(request),
                |reply| {
                    let photo = reply.photo?;
                    (photo.user_id == owner
                        && photo.photo_id == photo_id
                        && photo.file_id > 0
                        && before.is_none_or(|g| {
                            g.ids.contains(&photo_id)
                                && (g.selected == photo_id)
                                    == (reply.gallery_revision == expected_revision)
                        })
                        && photo.representation_revision != Some(0)
                        && photo.created_at.as_ref().is_none_or(valid_time)
                        && tinkle_sdk_schema::representations::validate_thumbnail(
                            photo.file_id,
                            photo.thumbnail.as_ref(),
                        )
                        .is_ok()
                        // A no-op may retain its revision. Changes need not be contiguous.
                        && reply.gallery_revision >= expected_revision)
                        .then_some(OwnerPhotoReceipt::Confirmed {
                            gallery_revision: reply.gallery_revision,
                            selected_photo_id: photo_id,
                        })
                },
            )
            .await?;
        Ok(result.unwrap_or(OwnerPhotoReceipt::Unconfirmed))
    }

    pub async fn delete_owner_photo(
        &self,
        owner: i64,
        photo_id: i64,
        expected_revision: u64,
    ) -> Result<OwnerPhotoReceipt, TinkleError> {
        if photo_id <= 0 || expected_revision == 0 {
            return Err(invalid());
        }
        let scope = Scope::capture(self.client, owner, rpc::DELETE_PROFILE_PHOTO)?;
        let gallery = scope
            .withdraw_gallery(rpc::DELETE_PROFILE_PHOTO, expected_revision)
            .await?;
        let before = gallery.as_ref().and_then(|g| g.before.as_ref());
        let request = p::DeleteProfilePhotoRequest {
            photo_id,
            expected_revision,
        };
        let result = scope
            .mutate(
                rpc::DELETE_PROFILE_PHOTO,
                scope.caller.account().delete_profile_photo(request),
                |reply| {
                    (reply.deleted
                        && reply.selected_photo_id >= 0
                        && reply.selected_photo_id != photo_id
                        && before.is_none_or(|g| {
                            g.ids.contains(&photo_id)
                                && reply.selected_photo_id
                                    == if g.selected == photo_id {
                                        0
                                    } else {
                                        g.selected
                                    }
                        })
                        && reply.gallery_revision > expected_revision)
                        .then_some(OwnerPhotoReceipt::Confirmed {
                            gallery_revision: reply.gallery_revision,
                            selected_photo_id: reply.selected_photo_id,
                        })
                },
            )
            .await?;
        Ok(result.unwrap_or(OwnerPhotoReceipt::Unconfirmed))
    }
}

mod phone;
pub use phone::PhoneChangeChallenge;
