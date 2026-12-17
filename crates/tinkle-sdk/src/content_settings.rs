//! Owner-only content settings. The server offers a toggle, not a conditional write.

use super::{CallProgress, Client};
use crate::{Account, CancelToken, ErrorCode, TinkleError};
use prost::Message;
use std::sync::{atomic::Ordering, Arc};
use syntra_core::SyntraError;
use tinkle_sdk_schema::{
    methods::accountservice::{GET_CONTENT_SETTINGS, SET_CONTENT_SETTING},
    proto as p,
};
use zeroize::Zeroizing;

/// Whether the authenticated account has enabled the sensitive content scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SensitiveContentPreference {
    Disabled,
    Enabled,
}

/// Evidence for one explicit request. A later observation cannot prove who changed the setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum SensitiveContentOutcome {
    /// The initial read matched; no toggle was sent.
    AlreadySet,
    /// The toggle reply contained the requested state.
    Confirmed,
    /// Never replay. If the recovery read failed, load again before a new user decision.
    Unconfirmed {
        observed: Option<SensitiveContentPreference>,
    },
}

impl Account<'_> {
    /// Read the current preference. `owner` guards the displayed account and is never sent.
    pub async fn load_sensitive_content(
        &self,
        owner: i64,
    ) -> Result<SensitiveContentPreference, TinkleError> {
        ContentScope::capture(self.client, owner)?.read().await
    }

    /// Read first and toggle at most once. Overlapping setters on this client are rejected.
    /// Another device can race the read. After cancellation reload instead of repeating.
    pub async fn set_sensitive_content(
        &self,
        owner: i64,
        desired: SensitiveContentPreference,
    ) -> Result<SensitiveContentOutcome, TinkleError> {
        // Both public spellings must leave the same durable miss after handoff.
        if self
            .client
            .session_generation()
            .ok()
            .is_some_and(|g| g.profile.get().is_some())
        {
            return self.change_sensitive_content(owner, desired).await;
        }
        self.set_sensitive_content_once(owner, desired).await
    }

    pub(crate) async fn set_sensitive_content_once(
        &self,
        owner: i64,
        desired: SensitiveContentPreference,
    ) -> Result<SensitiveContentOutcome, TinkleError> {
        use SensitiveContentOutcome::*;

        let scope = ContentScope::capture(self.client, owner)?;
        let _writer = ContentWriter::reserve(self.client)?;
        if scope.read().await? == desired {
            return Ok(AlreadySet);
        }

        // Keep dispatch evidence separate from the preflight read.
        let progress = scope.progress();
        let request = p::SetContentSettingRequest {
            scopes: vec![SENSITIVE],
        };
        match scope.call(SET_CONTENT_SETTING, request, &progress).await {
            Ok(state) if state == desired => Ok(Confirmed),
            Err(error) if !progress.dispatched.load(Ordering::SeqCst) || refused(&error) => {
                Err(error)
            }
            // A mismatched or unusable reply is not permission to toggle again.
            _ => Ok(Unconfirmed {
                observed: scope.read().await.ok(),
            }),
        }
    }
}

// Use the client's shared flight set, not a lifecycle lock across network I/O.
// The method path is disjoint from principal-prefixed outgoing job keys.
pub(super) struct ContentWriter<'a>(&'a Client);

impl<'a> ContentWriter<'a> {
    pub(super) fn reserve(client: &'a Client) -> Result<Self, TinkleError> {
        if !client
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(SET_CONTENT_SETTING.into())
        {
            return Err(TinkleError::Sync("content change in progress".into()));
        }
        Ok(Self(client))
    }
}

impl Drop for ContentWriter<'_> {
    fn drop(&mut self) {
        self.0
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(SET_CONTENT_SETTING);
    }
}

struct ContentScope {
    caller: Client,
    _producer: Option<crate::client::self_profile::AccountProducer>,
    owner: i64,
    budget: syntra_runtime::elapsed::ElapsedDeadline,
}

impl ContentScope {
    fn capture(client: &Client, owner: i64) -> Result<Self, TinkleError> {
        if owner <= 0 {
            return Err(TinkleError::Configuration("positive owner required".into()));
        }
        let (epoch, revision) = client.transfer_application_fence()?;
        let generation = client.session_generation()?;
        if client
            .bound_transfer_generation()
            .is_some_and(|bound| !Arc::ptr_eq(bound, &generation))
        {
            return Err(TinkleError::NotConnected("content scope retired".into()));
        }
        let caller = client
            .for_application_scope(epoch, revision)
            .for_session_generation(generation);
        caller.check_owner_read(Some(owner))?;
        let producer = caller.account_producer()?;
        Ok(Self {
            caller,
            _producer: producer,
            owner,
            budget: client.call_budget(30_000)?,
        })
    }

    fn progress(&self) -> CallProgress {
        CallProgress {
            expected_owner: Some(self.owner),
            ..Default::default()
        }
    }

    async fn read(&self) -> Result<SensitiveContentPreference, TinkleError> {
        self.call(
            GET_CONTENT_SETTINGS,
            p::GetContentSettingsRequest {},
            &self.progress(),
        )
        .await
    }

    async fn call(
        &self,
        method: &'static str,
        request: impl Message,
        progress: &CallProgress,
    ) -> Result<SensitiveContentPreference, TinkleError> {
        self.revalidate().await?;
        let bytes = self
            .caller
            .call_initialized_with_budget(
                method,
                Zeroizing::new(request.encode_to_vec()),
                &self.budget,
                &CancelToken::new(),
                Some(progress),
                None,
            )
            .await
            .map_err(|mut error| {
                if let TinkleError::Syntra(SyntraError::Rpc { message, .. }) = &mut error {
                    *message = "content settings request failed".into();
                }
                error
            })?;
        if let Err(error) = crate::service_catalog::mutation_response::validate(method, &bytes) {
            if method == SET_CONTENT_SETTING {
                let _ =
                    Box::pin(crate::preferences::unusable_reply(&self.caller, self.owner)).await;
            }
            return Err(error);
        }
        if method == SET_CONTENT_SETTING {
            let reply = p::SetContentSettingResponse::decode(bytes.as_slice())
                .map_err(|_| TinkleError::Codec("invalid content settings".into()))?;
            let siblings: Vec<_> = reply
                .updates
                .iter()
                .filter(|u| !matches!(u.change, Some(p::update::Change::ContentSettingsChanged(_))))
                .cloned()
                .collect();
            crate::preferences::reply_account_hints(&self.caller, self.owner, &siblings).await?;
        }
        let state = decode(&bytes, method)
            .ok_or_else(|| TinkleError::Codec("invalid content settings".into()))?;
        self.revalidate().await?;
        self.caller
            .check_call_admission_progress(method, Some(progress))?;
        Ok(state)
    }

    async fn revalidate(&self) -> Result<(), TinkleError> {
        self.caller.check_owner_read(Some(self.owner))?;
        if self
            .caller
            .bound_transfer_generation()
            .is_some_and(|g| g.profile.get().is_some())
        {
            crate::client::self_profile::account_scope(&self.caller, self.owner).await?;
            self.caller.check_owner_read(Some(self.owner))?;
        }
        Ok(())
    }
}

fn refused(error: &TinkleError) -> bool {
    matches!(
        error,
        TinkleError::Syntra(SyntraError::Rpc {
            raw_code: None,
            code: ErrorCode::InvalidArgument
                | ErrorCode::FailedPrecondition
                | ErrorCode::Unauthenticated
                | ErrorCode::PermissionDenied
                | ErrorCode::Unimplemented
                | ErrorCode::NotFound,
            ..
        })
    )
}

const SENSITIVE: i32 = p::ContentScope::Sensitive as i32;

fn field<'a>(wire: &mut &'a [u8]) -> Option<(u32, &'a [u8])> {
    use prost::encoding::{decode_key, decode_varint, WireType::LengthDelimited};
    let (tag, LengthDelimited) = decode_key(wire).ok()? else {
        return None;
    };
    let len = usize::try_from(decode_varint(wire).ok()?).ok()?;
    let (body, rest) = wire.split_at_checked(len)?;
    *wire = rest;
    Some((tag, body))
}

// Only the method's settings can confirm the preference. Check cardinality before
// prost can merge duplicate settings or collapse multiple changes in one Update.
fn decode(mut wire: &[u8], method: &str) -> Option<SensitiveContentPreference> {
    let mut state = None;
    while !wire.is_empty() {
        match field(&mut wire)? {
            (1, body) if state.is_none() => {
                state = Some(preference(body)?);
            }
            (2, body) if method == SET_CONTENT_SETTING => {
                // Validate each envelope and known payload, leaving future cases opaque.
                let mut update = body;
                field(&mut update)?;
                if !update.is_empty() {
                    return None;
                }
                p::Update::decode(body).ok()?;
            }
            _ => return None,
        }
    }
    state
}

fn preference(mut settings: &[u8]) -> Option<SensitiveContentPreference> {
    use prost::encoding::{decode_key, decode_varint, WireType};
    use SensitiveContentPreference::*;

    if settings.is_empty() {
        return Some(Disabled);
    }
    // Repeated enum field 1 may be packed or unpacked. Only one scope is defined.
    match decode_key(&mut settings).ok()? {
        (1, WireType::LengthDelimited) => {
            let length = usize::try_from(decode_varint(&mut settings).ok()?).ok()?;
            if length != settings.len() {
                return None;
            }
            if length == 0 {
                return Some(Disabled);
            }
        }
        (1, WireType::Varint) => {}
        _ => return None,
    }
    let scope = decode_varint(&mut settings).ok()?;
    (scope == SENSITIVE as u64 && settings.is_empty()).then_some(Enabled)
}
