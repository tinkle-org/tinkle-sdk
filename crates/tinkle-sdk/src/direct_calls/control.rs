use super::{conflict, invalid, millis, signals::Lane, Commands};
use crate::TinkleError;
use p::call::State;
use prost::Message;
use std::future::{poll_fn, Future};
use tinkle_sdk_schema::{methods::callsservice, proto as p};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum Terminal {
    Cancel = 1,
    Decline = 2,
    End = 3,
}

pub fn timestamp_ms(t: prost_types::Timestamp) -> Result<i64, TinkleError> {
    if !(1..=253_402_300_799).contains(&t.seconds) || !(0..1_000_000_000).contains(&t.nanos) {
        return Err(invalid());
    }
    Ok(t.seconds * 1000 + i64::from(t.nanos / 1_000_000))
}
fn expired(t: Option<prost_types::Timestamp>) -> Result<bool, TinkleError> {
    Ok(i128::from(timestamp_ms(t.ok_or_else(invalid)?)?) <= i128::from(millis()?))
}
pub(super) fn live_invitation(row: &p::Call) -> Result<bool, TinkleError> {
    match row.state {
        Some(State::Ringing(r)) => Ok(!expired(r.expires_at)?),
        _ => Ok(false),
    }
}

pub(crate) fn check_endpoint_lifetime(row: &p::Call) -> Result<(), TinkleError> {
    match row.state {
        Some(State::Active(_)) => Ok(()),
        Some(State::Connecting(r)) if !expired(r.expires_at)? => Ok(()),
        _ => Err(invalid()),
    }
}

impl Commands {
    pub(super) fn check_active(&self) -> Result<(), TinkleError> {
        let _install = self
            .client
            .enrollment_lock
            .try_read()
            .map_err(|_| TinkleError::SecureStore)?;
        self.store.check().map_err(|_| conflict())?;
        self.client
            .cache_read_admission(callsservice::GET_CALL, &format!("user:{}", self.owner))?;
        let source = self
            .client
            .trust_source
            .try_read()
            .map_err(|_| conflict())?;
        if !matches!(&*source, crate::TrustSource::Returning { enrollment, .. }
            if enrollment.active_user_id == Some(self.owner))
        {
            return Err(TinkleError::SignedOut);
        }
        let (_, revision) = self.client.transfer_application_fence()?;
        let generation = self
            .client
            .bound_transfer_generation()
            .ok_or_else(conflict)?;
        if generation.source_revision != revision
            || self.client.is_locally_suspended()
            || self.client.retirement.has_pending_loss()
            || !self.client.session_state.active_on(generation)
        {
            return Err(TinkleError::NotConnected(
                "direct call session retired".into(),
            ));
        }
        Ok(())
    }

    // A denial can leave this socket open. Fence queued work as well as late successes,
    // without translating a returned RPC error into an empty discovery or confirmation.
    pub async fn while_active<T>(
        &self,
        operation: impl Future<Output = Result<T, TinkleError>>,
    ) -> Result<T, TinkleError> {
        let mut operation = std::pin::pin!(operation);
        let value = poll_fn(|cx| {
            self.check_active()?;
            operation.as_mut().poll(cx)
        })
        .await
        .map_err(|mut error| {
            if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut error {
                *message = "direct call request failed".into();
            }
            error
        })?;
        self.check_active()?;
        Ok(value)
    }

    pub(super) async fn check_mode(
        &self,
        mode: i32,
    ) -> Result<p::GetCallConfigurationResponse, TinkleError> {
        let cfg = self
            .client
            .calls()
            .get_call_configuration(Default::default())
            .await?;
        if !cfg.profiles.contains(&1)
            || !cfg.media_kinds.contains(&mode)
            || cfg.max_signal_bytes == 0
            || cfg.max_pending_signals == 0
            || cfg.max_active_calls == 0
            || cfg.signal_ttl_seconds == 0
            || cfg.ringing_timeout_seconds == 0
            || cfg.connecting_timeout_seconds == 0
        {
            return Err(invalid());
        }
        Ok(cfg)
    }
    fn validate_row(&self, row: p::Call, exact: Option<i64>) -> Result<p::Call, TinkleError> {
        if !super::valid_call_identity(&row, self.owner)
            || exact.is_some_and(|id| row.call_id != id)
        {
            return Err(invalid());
        }
        Ok(row)
    }
    async fn exact(&self, id: i64) -> Result<p::Call, TinkleError> {
        if id <= 0 {
            return Err(invalid());
        }
        let r = self
            .client
            .calls()
            .get_call(p::GetCallRequest {
                selector: Some(p::get_call_request::Selector::CallId(id)),
            })
            .await?
            .call
            .ok_or_else(invalid)?;
        self.validate_row(r, Some(id))
    }
    /// Never records a receipt, changes the durable selection, or opens an endpoint.
    pub async fn discover(
        &self,
        exact: Option<i64>,
        known: Option<i64>,
    ) -> Result<Option<p::Call>, TinkleError> {
        if let Some(id) = exact {
            return self.exact(id).await.map(Some);
        }
        if let Some(id) = self.selected().await? {
            return self.exact(id).await.map(Some);
        }
        let rows = self
            .client
            .calls()
            .list_active_calls(Default::default())
            .await?
            .calls;
        if rows.len() > 256 {
            return Err(invalid());
        }
        let mut best = None;
        let mut incoming = None;
        let mut seen = std::collections::HashSet::new();
        for row in rows {
            let row = self.validate_row(row, None)?;
            if !seen.insert(row.call_id) {
                return Err(invalid());
            }
            match row.state {
                Some(State::Ringing(r)) if expired(r.expires_at)? => continue,
                Some(State::Connecting(r)) if expired(r.expires_at)? => continue,
                Some(State::Ended(_)) => continue,
                Some(State::Ringing(_)) if row.callee_id == self.owner => {
                    incoming.get_or_insert(row);
                }
                _ => {
                    best.get_or_insert(row);
                }
            }
        }
        let best = incoming.or(best);
        if best.is_none() {
            if let Some(id) = known {
                return self.exact(id).await.map(Some);
            }
        }
        Ok(best)
    }
    pub async fn dial_summary(&self, peer: i64, video: bool) -> Result<p::Call, TinkleError> {
        let id = self.start(peer, video).await?;
        let row = self.exact(id).await?;
        if row.caller_id != self.owner
            || row.callee_id != peer
            || (row.requested_media == 2) != video
            || self.selected().await? != Some(id)
        {
            return Err(conflict());
        }
        Ok(row)
    }

    pub async fn answer_summary(&self, id: i64) -> Result<p::Call, TinkleError> {
        self.answer(id).await?;
        let row = self.while_active(self.exact(id)).await?;
        check_endpoint_lifetime(&row)?;
        let selection = self.row().await?;
        self.check_active()?;
        let socket = self.client.bound_send_generation().ok_or_else(conflict)?;
        let slot = socket.fresh_direct_call.lock().map_err(|_| conflict())?;
        if !matches!(&*slot, Some((call,rev,super::EndpointState::Answer(before,_))) if *call==id && *rev==selection.revision && super::follows(before,&row))
        {
            return Err(conflict());
        }
        Ok(row)
    }

    /// Explicit recovery reads the original key or selection. Never reissue a mutation.
    pub async fn resume_selected(&self) -> Result<Option<p::Call>, TinkleError> {
        let Some(id) = self.recover().await? else {
            return Ok(None);
        };
        let row = self.exact(id).await?;
        if self.selected().await? != Some(id) {
            return Err(conflict());
        }
        if matches!(row.state, Some(State::Ended(_))) {
            return self.finish(id, Terminal::End, None).await.map(Some);
        }
        Ok(Some(row))
    }

    pub async fn hang_up(&self, id: i64) -> Result<p::Call, TinkleError> {
        let socket = self.client.bound_send_generation().ok_or_else(conflict)?;
        let lane = socket
            .direct_lane
            .lock()
            .map_err(|_| conflict())?
            .upgrade()
            .ok_or_else(conflict)?;
        lane.previous(self.owner, id)?;
        self.finish(id, Terminal::End, Some(&lane)).await
    }

    /// Serialize the read/dispatch/readback across all controllers on this socket. Never
    /// upgrade an invitation action to hangup. An ambiguous dispatch is read-only on retry.
    pub async fn finish(
        &self,
        id: i64,
        intent: Terminal,
        lane: Option<&Lane>,
    ) -> Result<p::Call, TinkleError> {
        let socket = self.client.bound_send_generation().ok_or_else(conflict)?;
        let _guard = socket.direct_terminal.lock().await;
        let initial = self.row().await?;
        let selected = (initial.selected == Some(id)).then_some(initial.revision);
        let row = self.exact(id).await?;
        self.check_active()?;
        if lane.is_some_and(|l| {
            l.on_socket(self) && l.previous(self.owner, id).is_ok() && !l.matches_call(self, &row)
        }) {
            return Err(conflict());
        }
        let settle = async |ended: p::Call| {
            let originals = self
                .store
                .store(move |db, p, d| db.direct_terminals(p, d, id))
                .await
                .map_err(|_| conflict())?;
            for bytes in originals {
                let original = p::Call::decode(bytes.as_slice()).map_err(|_| invalid())?;
                self.validate_row(original, Some(id))?;
                validate_terminal_readback(&original, &ended)?;
            }
            self.check_active()?;
            // Once termination is established, storage failure may leave a
            // selection to clear, never an endpoint that can keep publishing.
            if let Some(revision) = selected {
                if self.row().await?.revision != revision {
                    return Err(conflict());
                }
                let mut slot = socket.fresh_direct_call.lock().map_err(|_| conflict())?;
                if slot.as_ref().is_some_and(|(_, rev, _)| *rev > revision) {
                    return Err(conflict());
                }
                // A restored selection may already have a pending private
                // read but no installed lane. Fence that preparation too.
                *slot = Some((id, revision, super::EndpointState::Ended));
                let prior = socket
                    .direct_peer
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                socket.call_visibility.retire_direct_peer(prior);
            }
            self.store
                .store(move |db, p, d| db.settle_direct_terminal(p, d, id, None, selected))
                .await
                .map_err(|_| conflict())
        };
        if matches!(row.state, Some(State::Ended(_))) {
            // Only this new read may settle its own selection. A previous
            // waiter may have been dropped after the tombstone committed.
            settle(row).await?;
            return Ok(row);
        }
        let api = self.client.calls();
        match intent {
            Terminal::Cancel
                if row.caller_id == self.owner && selected.is_some() && live_invitation(&row)? => {}
            Terminal::Decline if row.callee_id == self.owner && live_invitation(&row)? => (),
            Terminal::End
                if matches!(row.state, Some(State::Connecting(_) | State::Active(_)))
                    && selected.is_some() =>
            {
                let lane = lane.ok_or_else(conflict)?;
                let session = api
                    .get_call_connection(p::GetCallConnectionRequest { call_id: id })
                    .await?
                    .connection
                    .and_then(|c| c.session);
                if !lane.matches_call(self, &row)
                    || session.as_ref() != Some(&lane.previous(self.owner, id)?)
                {
                    return Err(conflict());
                }
            }
            _ => return Err(conflict()),
        }
        if self.row().await?.revision != initial.revision {
            return Err(conflict());
        }
        self.check_active()?;
        // A second call must not overwrite an unresolved terminal attempt.
        self.store
            .store(move |db, p, d| {
                db.reserve_direct_terminal(
                    p,
                    d,
                    initial.revision,
                    id,
                    intent as u8,
                    row.encode_to_vec(),
                )
            })
            .await
            .map_err(|_| conflict())?;
        self.check_active()?;
        if intent == Terminal::End && !lane.is_some_and(|l| l.matches_call(self, &row)) {
            return Err(conflict());
        }
        let result = match intent {
            Terminal::Cancel => api
                .cancel_call(p::CancelCallRequest { call_id: id })
                .await
                .map(|_| ()),
            Terminal::Decline => api
                .decline_call(p::DeclineCallRequest { call_id: id })
                .await
                .map(|_| ()),
            Terminal::End => api
                .end_call(p::EndCallRequest { call_id: id })
                .await
                .map(|_| ()),
        };
        if let Err(e) = &result {
            if matches!(
                e,
                TinkleError::Syntra(syntra_core::error::SyntraError::Rpc { .. })
            ) && !e.is_unknown_outcome()
            {
                self.store
                    .store(move |db, p, d| {
                        db.settle_direct_terminal(p, d, id, Some(intent as u8), None)
                    })
                    .await
                    .map_err(|_| conflict())?;
            }
        }
        let readback = self.exact(id).await;
        if let Err(stale) = self.check_active() {
            return Err(result.err().unwrap_or(stale));
        }
        let current = match readback {
            Ok(current) => current,
            Err(error) => return Err(result.err().unwrap_or(error)),
        };
        if matches!(current.state, Some(State::Ended(_))) {
            validate_terminal_readback(&row, &current)?;
            settle(current).await?;
            return Ok(current);
        }
        Err(result.err().unwrap_or_else(conflict))
    }
}

fn validate_terminal_readback(before: &p::Call, after: &p::Call) -> Result<(), TinkleError> {
    if !super::follows(before, after) {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
#[path = "terminal_tests.rs"]
mod terminal_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{liveness::LiveGeneration, session_review_tests::support, Client, Enrollment};
    use std::sync::Arc;

    async fn active() -> (Client, Commands) {
        let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            crate::TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            Arc::new(crate::Storage::open_in_memory().unwrap()),
        );
        client.set_principal_user_id(42).await;
        let socket = LiveGeneration::new(true, client.retirement.revision());
        client.session_state.network(socket, true);
        client.session_state.authentication(true);
        let commands = client.direct_commands(42).await.unwrap();
        commands.check_active().unwrap();
        (client, commands)
    }

    #[tokio::test]
    async fn late_success_requires_original_active_owner_and_socket() {
        let (client, cmd) = active().await;
        assert!(client.direct_commands(73).await.is_err());
        let generation = client.session_generation().unwrap();
        let late = cmd
            .while_active(async {
                client.session_state.denial(generation.clone());
                Ok(None::<p::Call>)
            })
            .await;
        assert!(matches!(late, Err(TinkleError::NotConnected(_))));
        assert!(generation.open.load(std::sync::atomic::Ordering::SeqCst));
        let next = LiveGeneration::new(true, generation.source_revision);
        client.session_state.network(next, true);
        client.session_state.authentication(true);
        assert!(cmd.check_active().is_err());
        let cmd = client.direct_commands(42).await.unwrap();
        let held = cmd.while_active(async {
            tokio::task::yield_now().await;
            Ok(())
        });
        tokio::pin!(held);
        assert!(futures_util::poll!(&mut held).is_pending());
        client.set_principal_user_id(73).await;
        client.set_principal_user_id(42).await;
        assert!(held.await.is_err());
    }

    #[tokio::test]
    async fn denial_preserves_rpc_status_without_peer_text() {
        let (client, cmd) = active().await;
        let error = cmd
            .while_active(async {
                client.session_state.denial(client.session_generation()?);
                Err::<(), _>(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                    code: syntra_core::ErrorCode::PermissionDenied,
                    raw_code: None,
                    message: "private diagnostic".into(),
                }))
            })
            .await
            .unwrap_err();
        assert_eq!(error.code(), syntra_core::ErrorCode::PermissionDenied);
        assert!(!error.to_string().contains("private diagnostic"));
    }

    #[tokio::test]
    async fn exact_identity_and_terminal_revision_must_match() {
        let (_client, cmd) = active().await;
        let at = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let row = p::Call {
            call_id: 7,
            caller_id: 42,
            callee_id: 73,
            revision: 9,
            profile: 1,
            requested_media: 2,
            created_at: at(1),
            state: Some(State::Active(p::CallActive { started_at: at(3) })),
            ..Default::default()
        };
        assert!(cmd.validate_row(row, Some(8)).is_err());
        assert!(cmd.validate_row(row, Some(7)).is_ok());
        let ended = p::Call {
            revision: 10,
            state: Some(State::Ended(p::CallEnded {
                ended_at: at(4),
                ..Default::default()
            })),
            ..row
        };
        validate_terminal_readback(&row, &ended).unwrap();
        for bad in [
            p::Call {
                revision: 9,
                ..ended
            },
            p::Call {
                caller_id: 74,
                ..ended
            },
            p::Call {
                callee_id: 74,
                ..ended
            },
            p::Call {
                requested_media: 1,
                ..ended
            },
        ] {
            assert!(validate_terminal_readback(&row, &bad).is_err());
        }
    }
}
