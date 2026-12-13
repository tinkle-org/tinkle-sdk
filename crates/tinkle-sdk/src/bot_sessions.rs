//! Human-owner operations on bot runtime sessions, not bot authentication.
use super::{CallProgress, Client};
use crate::{Bots, CancelToken, TinkleError};
use prost::Message;
use std::{collections::HashSet, sync::atomic::Ordering, sync::Arc};
use syntra_core::{ErrorCode, SyntraError};
use tinkle_sdk_schema::{
    methods::botsservice::{GET_BOT_SESSIONS, REVOKE_BOT_SESSION},
    proto as p,
};
use zeroize::Zeroizing;

/// One owner-visible runtime session. Times are Unix seconds plus fractional nanoseconds.
#[derive(Clone, PartialEq, Eq)]
pub struct BotRuntimeSession {
    /// Server-issued session UUID, not a credential or a human device ID.
    pub id: String,
    pub created_at_seconds: i64,
    pub created_at_nanos: i32,
    /// Current key deadline; rotation can change it without changing the session ID.
    pub expires_at_seconds: i64,
    pub expires_at_nanos: i32,
}

impl std::fmt::Debug for BotRuntimeSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BotRuntimeSession(<redacted>)")
    }
}

/// Evidence returned by a single revoke attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum RevokeBotSessionOutcome {
    /// A current server reply confirmed revocation (or its exact retained retry).
    Revoked,
    /// The request may have taken effect, but no usable positive reply was observed.
    Unconfirmed,
}

pub(super) fn owns(method: &str) -> bool {
    matches!(method, GET_BOT_SESSIONS | REVOKE_BOT_SESSION)
}

impl Bots<'_> {
    /// Read one complete active runtime-session snapshot on the bound human device session.
    /// Bot ownership is checked by the server. The SDK does not cache or retry the read.
    pub async fn load_bot_sessions(
        &self,
        bot_id: i64,
    ) -> Result<Vec<BotRuntimeSession>, TinkleError> {
        validate_bot_id(bot_id)?;
        let caller = self.client.bot_session_scope()?;
        let request = p::GetBotSessionsRequest { bot_id };
        let bytes = caller
            .call_bot_session_rpc(GET_BOT_SESSIONS, &request, None)
            .await?;
        let snapshot =
            p::GetBotSessionsResponse::decode(bytes.as_slice()).map_err(|_| invalid_snapshot())?;
        let mut sessions = Vec::with_capacity(snapshot.sessions.len());
        for session in snapshot.sessions {
            let created = session.created_at.ok_or_else(invalid_snapshot)?;
            let expires = session.expires_at.ok_or_else(invalid_snapshot)?;
            if !canonical_uuid(&session.id)
                || !valid_timestamp(&created)
                || !valid_timestamp(&expires)
                || (created.seconds, created.nanos) >= (expires.seconds, expires.nanos)
            {
                return Err(invalid_snapshot());
            }
            sessions.push(BotRuntimeSession {
                id: session.id,
                created_at_seconds: created.seconds,
                created_at_nanos: created.nanos,
                expires_at_seconds: expires.seconds,
                expires_at_nanos: expires.nanos,
            });
        }
        let mut ids = HashSet::new();
        if sessions.iter().any(|session| !ids.insert(&session.id)) {
            return Err(invalid_snapshot());
        }
        caller.check_bot_session_scope()?;
        Ok(sessions)
    }

    /// Request synchronous revocation of one runtime session. Never resends or queries the list.
    /// Dropping this future is not proof of rollback. A later list only shows current state.
    pub async fn revoke_bot_session(
        &self,
        bot_id: i64,
        session_id: &str,
    ) -> Result<RevokeBotSessionOutcome, TinkleError> {
        use RevokeBotSessionOutcome::*;

        validate_bot_id(bot_id)?;
        if !canonical_uuid(session_id) {
            return Err(TinkleError::Codec(
                "canonical nonzero bot runtime session UUID required".into(),
            ));
        }
        let caller = self.client.bot_session_scope()?;
        let request = p::RevokeBotSessionRequest {
            bot_id,
            session_id: session_id.into(),
        };
        let progress = CallProgress::default();
        match caller
            .call_bot_session_rpc(REVOKE_BOT_SESSION, &request, Some(&progress))
            .await
        {
            // Require a single canonical true, not a conflicting duplicate or arbitrary nonzero.
            Ok(bytes)
                if bytes == (p::RevokeBotSessionResponse { revoked: true }).encode_to_vec()
                    && caller.check_bot_session_scope().is_ok() =>
            {
                Ok(Revoked)
            }
            Err(error)
                if !progress.dispatched.load(Ordering::SeqCst) || definite_refusal(&error) =>
            {
                Err(error)
            }
            _ => Ok(Unconfirmed),
        }
    }
}

impl Client {
    fn bot_session_scope(&self) -> Result<Self, TinkleError> {
        let (epoch, revision) = self.transfer_application_fence()?;
        let generation = self.session_generation()?;
        if self
            .call_generation
            .as_ref()
            .is_some_and(|bound| !Arc::ptr_eq(bound, &generation))
        {
            return Err(retired());
        }
        let caller = self
            .for_application_scope(epoch, revision)
            .for_session_generation(generation);
        caller.check_bot_session_scope()?;
        Ok(caller)
    }

    /// Recheck the original scope at handoff and before releasing a successful reply.
    pub(super) fn check_bot_session_scope(&self) -> Result<(), TinkleError> {
        match self.check_owner_read(None) {
            Ok(_) => Ok(()),
            Err(TinkleError::Configuration(_)) => Err(TinkleError::Configuration(
                "bot runtime sessions require the bound ACTIVE human principal".into(),
            )),
            Err(TinkleError::NotConnected(_)) => Err(retired()),
            Err(other) => Err(other),
        }
    }

    async fn call_bot_session_rpc(
        &self,
        method: &'static str,
        request: &impl Message,
        progress: Option<&CallProgress>,
    ) -> Result<Vec<u8>, TinkleError> {
        let budget = self.call_budget(30_000)?;
        self.call_initialized_with_budget(
            method,
            Zeroizing::new(request.encode_to_vec()),
            &budget,
            &CancelToken::new(),
            progress,
            None,
        )
        .await
        .map_err(opaque_status)
    }
}

fn validate_bot_id(bot_id: i64) -> Result<(), TinkleError> {
    if bot_id <= 0 {
        return Err(TinkleError::Codec("positive owned bot ID required".into()));
    }
    Ok(())
}

fn canonical_uuid(id: &str) -> bool {
    crate::enrollment::uuid(id) && !id.bytes().any(|b| b.is_ascii_uppercase())
}

fn valid_timestamp(time: &prost_types::Timestamp) -> bool {
    (-62_135_596_800..=253_402_300_799).contains(&time.seconds)
        && (0..1_000_000_000).contains(&time.nanos)
}

fn retired() -> TinkleError {
    TinkleError::NotConnected("bot runtime session scope retired".into())
}

fn invalid_snapshot() -> TinkleError {
    TinkleError::Codec("invalid bot runtime session snapshot".into())
}

fn opaque_status(error: TinkleError) -> TinkleError {
    match error {
        TinkleError::Syntra(SyntraError::Rpc { code, raw_code, .. }) => SyntraError::Rpc {
            code,
            raw_code,
            message: if code == ErrorCode::NotFound {
                "bot or runtime session not found"
            } else {
                "bot runtime session request failed"
            }
            .into(),
        }
        .into(),
        other => other,
    }
}

fn definite_refusal(error: &TinkleError) -> bool {
    matches!(error, TinkleError::Syntra(SyntraError::Rpc { .. }))
        && !error.is_unknown_outcome()
        // A peer can fail delivery after running the handler, e.g. on a result bound.
        && !matches!(
            error.code(),
            ErrorCode::Cancelled | ErrorCode::ResourceExhausted | ErrorCode::DataLoss | ErrorCode::Unspecified
        )
}
