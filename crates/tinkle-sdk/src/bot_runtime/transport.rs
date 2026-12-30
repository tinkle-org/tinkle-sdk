//! One owner, one sticky route, at most one live or retiring transport.
use super::BotError;
use crate::{
    enrollment::wipe_bytes, liveness::join_retained_transport,
    service_catalog::mutation_response::exact_fields, Client, ClientConfig, TinkleError,
    TrustSource,
};
use prost::Message;
use std::{sync::atomic::AtomicU16, time::Duration};
use syntra_core::{ErrorCode, SyntraError};
use syntra_runtime::CancelToken;
use tinkle_sdk_schema::{
    methods::{
        self, authservice as auth, botsservice as bots, connectionservice as conn,
        messagesservice as dm,
    },
    proto as p,
};
use zeroize::Zeroizing;

/// This is the inner target policy. InitConnect is never itself a legal target.
fn allowed(returning: bool, method: &str) -> bool {
    if returning {
        matches!(
            method,
            conn::KEEP_ALIVE
                | auth::ROTATE_ENROLLMENT
                | bots::GET_COMMANDS
                | bots::SET_COMMANDS
                | bots::CLEAR_COMMANDS
                | bots::GET_BOT_PROFILE
                | bots::UPDATE_BOT_PROFILE
                | bots::GET_LAUNCH_TARGET
                | bots::SET_LAUNCH_TARGET
                | bots::SET_REQUESTED_GROUP_SCOPES
                | bots::SET_REQUESTED_BROADCAST_SCOPES
                | dm::SEND_MESSAGE
                | dm::GET_MESSAGES
        )
    } else {
        matches!(
            method,
            auth::SIGN_IN_BOT
                | auth::RESUME_ENROLLMENT
                | auth::ACTIVATE_ENROLLMENT
                | auth::GET_ENROLLMENT_DISPOSITION
        )
    }
}

#[derive(Default)]
pub(crate) struct Transport {
    port: AtomicU16,
    handle: Option<syntra_net::tcp::ClientHandle>,
    returning: bool,
    initialized: bool,
    parked: bool,
}

struct Attempt<'a> {
    cancel: CancelToken,
    retire: Option<&'a syntra_net::tcp::ClientHandle>,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        // Explicitly signal Syntra on waiter drop. This cannot roll back an effect.
        self.cancel.cancel();
        if let Some(handle) = self.retire {
            // Fence abandoned initialization or enrollment without dropping the join owner.
            handle.suspend();
        }
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.suspend();
        }
    }
}

impl Transport {
    pub(crate) fn retire_incoming(&mut self) {
        self.initialized = false;
        if let Some(handle) = &self.handle {
            handle.suspend();
        }
    }

    pub(crate) fn incoming(&self) -> Result<syntra_runtime::Initiator, BotError> {
        self.handle
            .as_ref()
            .filter(|h| self.returning && self.initialized && !h.conn.is_closed())
            .map(|h| h.conn.clone())
            .ok_or(BotError::NotAdmitted)
    }

    pub(crate) async fn close(&mut self) -> Result<(), BotError> {
        self.initialized = false;
        if !join_retained_transport(&mut self.handle).await {
            return Err(BotError::Transport);
        }
        Ok(())
    }

    pub(crate) async fn open(
        &mut self,
        config: &ClientConfig,
        source: TrustSource,
    ) -> Result<(), BotError> {
        self.close().await?;
        if self.parked {
            return Err(BotError::Transport);
        }
        self.returning = matches!(source, TrustSource::Returning { .. });
        let security = source.security().map_err(|_| BotError::Invalid)?;
        let budget = syntra_net::EstablishmentBudget::new(
            syntra_runtime::elapsed::ElapsedClock::new(),
            Duration::from_secs(15),
        )
        .map_err(|_| BotError::Transport)?;
        let stream = Client::dial_pinned(config, &self.port, &budget)
            .await
            .map_err(|_| BotError::Transport)?;
        // Keep the establishment future out of the nested enrollment polls in debug builds.
        self.handle = Some(
            Box::pin(syntra_net::tcp::connect_stream_with_budget(
                stream,
                security,
                Vec::new(),
                config.connection.clone(),
                Default::default(),
                budget,
            ))
            .await
            .map_err(|error| {
                // A failed proof cannot switch routes or expose capabilities
                // through another mode. Recovery requires a new host decision.
                self.parked = matches!(
                    TinkleError::from_establishment(error),
                    TinkleError::TrustRejected | TinkleError::EstablishmentFailed
                );
                BotError::Transport
            })?,
        );
        Ok(())
    }

    /// Only typed, already checked commands reach here. Never retry a wrapped mutation.
    pub(crate) async fn invoke(
        &mut self,
        config: &ClientConfig,
        method: &str,
        payload: Zeroizing<Vec<u8>>,
    ) -> Result<Zeroizing<Vec<u8>>, BotError> {
        if !allowed(self.returning, method) {
            return Err(BotError::Invalid);
        }
        let handle = self.handle.as_ref().ok_or(BotError::NotAdmitted)?;
        let initialize = !self.initialized;
        let one_shot = !self.returning || method == auth::ROTATE_ENROLLMENT;
        let (path, mut encoded) = if initialize {
            let init = p::InitConnectRequest {
                client: Some(config.client_info.proto()),
                method: method.into(),
                payload: bytes::Bytes::from_owner(payload),
            };
            (conn::INIT_CONNECT, Zeroizing::new(init.encode_to_vec()))
        } else {
            (method, payload)
        };
        let mut attempt = Attempt {
            cancel: CancelToken::new(),
            retire: (initialize || one_shot).then_some(handle),
        };
        let timeout = if matches!(method, conn::KEEP_ALIVE | auth::GET_ENROLLMENT_DISPOSITION) {
            5_000
        } else {
            30_000
        };
        let mut reply = Zeroizing::new(
            handle
                .conn
                // The pinned Syntra API takes Vec ownership. Transfer it only at handoff.
                .call_cancellable(
                    path,
                    std::mem::take(&mut *encoded),
                    timeout,
                    &attempt.cancel,
                )
                .await
                .map_err(|error| match error {
                    SyntraError::Rpc {
                        code: ErrorCode::Unauthenticated,
                        ..
                    } => BotError::Denied,
                    SyntraError::Rpc {
                        code: ErrorCode::Unavailable,
                        ..
                    } => BotError::Unavailable,
                    SyntraError::Rpc { code, .. } => BotError::Rejected(code),
                    _ => BotError::Transport,
                })?,
        );
        if initialize {
            check_wire(conn::INIT_CONNECT, &reply)?;
            let mut init = p::InitConnectResponse::default();
            let result = init.merge(reply.as_slice());
            reply = Zeroizing::new(init.payload.to_vec());
            wipe_bytes(std::mem::take(&mut init.payload));
            result.map_err(|_| BotError::InvalidReply)?;
        }
        check_wire(method, &reply)?;
        if !one_shot {
            self.initialized = true;
            attempt.retire = None;
        }
        Ok(reply)
    }
}

fn check_wire(method: &str, bytes: &[u8]) -> Result<(), BotError> {
    let info = methods::RPC_INVENTORY
        .iter()
        .find(|m| m.path == method)
        .ok_or(BotError::Invalid)?;
    exact_fields(info.output_type, bytes).map_err(|_| BotError::InvalidReply)
}

#[test]
fn inner_target_policy_is_closed_over_the_published_inventory() {
    for (returning, count) in [(true, 13), (false, 4)] {
        assert_eq!(
            methods::RPC_INVENTORY
                .iter()
                .filter(|m| allowed(returning, m.path))
                .count(),
            count
        );
        for path in [
            conn::INIT_CONNECT,
            "/unknown",
            dm::GET_HISTORY,
            dm::LIST_MESSAGE_CHANGES,
            bots::ALLOW_MESSAGES_FROM,
            bots::CAN_MESSAGE_ME,
            bots::LIST_OWNED_BOTS,
            methods::accountservice::REGISTER_PUSH,
            methods::updatesservice::LIST_UPDATES,
        ] {
            assert!(!allowed(returning, path));
        }
        assert_eq!(allowed(returning, auth::SIGN_IN_BOT), !returning);
        assert_eq!(allowed(returning, dm::SEND_MESSAGE), returning);
    }
}
