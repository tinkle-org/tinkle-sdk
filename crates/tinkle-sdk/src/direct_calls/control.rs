use super::{conflict, invalid, millis, signals::Lane, Commands};
use crate::TinkleError;
use p::call::State;
use tinkle_sdk_schema::proto as p;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Terminal {
    Cancel,
    Decline,
    End,
}

fn expired(t: Option<prost_types::Timestamp>) -> Result<bool, TinkleError> {
    let t = t.ok_or_else(invalid)?;
    if t.seconds <= 0 || !(0..1_000_000_000).contains(&t.nanos) {
        return Err(invalid());
    }
    Ok(i128::from(t.seconds) * 1000 + i128::from(t.nanos) / 1_000_000 <= i128::from(millis()?))
}
pub(super) fn live_invitation(row: &p::Call) -> Result<bool, TinkleError> {
    match row.state {
        Some(State::Ringing(r)) => Ok(!expired(r.expires_at)?),
        _ => Ok(false),
    }
}

impl Commands {
    pub(super) async fn check_mode(&self, mode: i32) -> Result<(), TinkleError> {
        let cfg = self
            .client
            .calls()
            .get_call_configuration(Default::default())
            .await?;
        if !cfg.profiles.contains(&1)
            || !cfg.media_kinds.contains(&mode)
            || cfg.max_signal_bytes == 0
        {
            return Err(invalid());
        }
        Ok(())
    }
    fn validate_row(&self, row: p::Call) -> Result<p::Call, TinkleError> {
        if row.call_id <= 0
            || row.revision == 0
            || row.caller_id <= 0
            || row.callee_id <= 0
            || row.caller_id == row.callee_id
            || ![row.caller_id, row.callee_id].contains(&self.owner)
            || row.profile != 1
            || !matches!(row.requested_media, 1 | 2)
            || row.state.is_none()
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
        if r.call_id != id {
            return Err(invalid());
        }
        self.validate_row(r)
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
        for row in rows {
            let row = self.validate_row(row)?;
            match row.state {
                Some(State::Ringing(r)) if expired(r.expires_at)? => continue,
                Some(State::Connecting(r)) if expired(r.expires_at)? => continue,
                Some(State::Ended(_)) => continue,
                Some(State::Ringing(_)) if row.callee_id == self.owner => return Ok(Some(row)),
                _ => {
                    best.get_or_insert(row);
                }
            }
        }
        if best.is_none() {
            if let Some(id) = known {
                return self.exact(id).await.map(Some);
            }
        }
        Ok(best)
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
        let mut dispatched = socket.direct_terminal.lock().await;
        let row = self.exact(id).await?;
        if matches!(row.state, Some(State::Ended(_))) {
            self.release(id).await?;
            return Ok(row);
        }
        if *dispatched == Some((id, intent)) {
            return Err(conflict());
        }
        let api = self.client.calls();
        match intent {
            Terminal::Cancel
                if row.caller_id == self.owner
                    && live_invitation(&row)?
                    && self.selected().await? == Some(id) => {}
            Terminal::Decline if row.callee_id == self.owner && live_invitation(&row)? => (),
            Terminal::End
                if matches!(row.state, Some(State::Connecting(_) | State::Active(_)))
                    && self.selected().await? == Some(id) =>
            {
                let lane = lane.ok_or_else(conflict)?;
                let session = api
                    .get_call_connection(p::GetCallConnectionRequest { call_id: id })
                    .await?
                    .connection
                    .and_then(|c| c.session);
                if !lane.on_socket(self)
                    || session.as_ref() != Some(&lane.previous(self.owner, id)?)
                {
                    return Err(conflict());
                }
            }
            _ => return Err(conflict()),
        }
        *dispatched = Some((id, intent));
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
                *dispatched = None
            }
        }
        let current = self.exact(id).await?;
        if matches!(current.state, Some(State::Ended(_))) {
            if let Some(lane) = lane {
                lane.close();
            }
            self.release(id).await?;
            return Ok(current);
        }
        Err(result.err().unwrap_or_else(conflict))
    }
}
