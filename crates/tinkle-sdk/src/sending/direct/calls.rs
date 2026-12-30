//! Direct calls return an identity, a private endpoint, or only an acknowledgement.
//! Shared updates are reread hints, never authority to ring or run a media engine.
use super::*;
use crate::direct_calls;
use p::call::State;
use tinkle_sdk_schema::methods::callsservice as c;

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid direct call command or receipt".into())
}

pub(super) enum Selection {
    Start { peer: i64, media: i32 },
    Accept(i64),
    Terminal(i64),
    Restart { call: i64, generation: u64 },
    Report { call: i64, camera: bool },
}

fn endpoint(session: Option<&p::CallSession>) -> Result<&p::CallSession, TinkleError> {
    session
        .filter(|s| s.call_id > 0 && !s.session_id.is_empty() && s.generation > 0)
        .ok_or_else(invalid)
}

impl Selection {
    pub(super) fn presentation_fence(
        &self,
        caller: &Client,
    ) -> Result<Option<crate::call_updates::Watch>, TinkleError> {
        let id = match self {
            Self::Terminal(id) | Self::Restart { call: id, .. } => *id,
            _ => return Ok(None),
        };
        let generation = caller.bound_transfer_generation().ok_or_else(closed)?;
        Ok(Some(generation.call_visibility.watch(
            crate::call_updates::Scope::PresentationBarrier(p::call_reference::Kind::CallId(id)),
        )))
    }

    pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        macro_rules! request {
            ($ty:ident) => {
                p::$ty::decode(bytes).map_err(|_| invalid())?
            };
        }
        macro_rules! terminal {
            ($ty:ident) => {{
                let r = request!($ty);
                if r.call_id <= 0 {
                    return Err(invalid());
                }
                (Self::Terminal(r.call_id), r.encode_to_vec())
            }};
        }
        let result = match method {
            c::START_CALL => {
                let r = request!(StartCallRequest);
                direct_calls::check_dial_key(&r.idempotency_key)?;
                if r.callee_id <= 0 || r.profile != 1 || !matches!(r.requested_media, 1 | 2) {
                    return Err(invalid());
                }
                (
                    Self::Start {
                        peer: r.callee_id,
                        media: r.requested_media,
                    },
                    r.encode_to_vec(),
                )
            }
            c::ACCEPT_CALL => {
                let r = request!(AcceptCallRequest);
                if r.call_id <= 0 || r.profile != 1 {
                    return Err(invalid());
                }
                (Self::Accept(r.call_id), r.encode_to_vec())
            }
            c::CANCEL_CALL => terminal!(CancelCallRequest),
            c::DECLINE_CALL => terminal!(DeclineCallRequest),
            c::END_CALL => terminal!(EndCallRequest),
            c::RESTART_CALL_CONNECTION => {
                let r = request!(RestartCallConnectionRequest);
                let s = endpoint(r.session.as_ref())?;
                (
                    Self::Restart {
                        call: s.call_id,
                        generation: s.generation,
                    },
                    r.encode_to_vec(),
                )
            }
            c::REPORT_CALL_CONNECTION_STATE => {
                let r = request!(ReportCallConnectionStateRequest);
                let s = endpoint(r.session.as_ref())?;
                if r.sequence == 0 || !matches!(r.state, 1..=4) {
                    return Err(invalid());
                }
                (
                    Self::Report {
                        call: s.call_id,
                        camera: false,
                    },
                    r.encode_to_vec(),
                )
            }
            c::SET_CALL_MEDIA_STATE => {
                let r = request!(SetCallMediaStateRequest);
                let s = endpoint(r.session.as_ref())?;
                if r.sequence == 0 {
                    return Err(invalid());
                }
                let camera = r.state.ok_or_else(invalid)?.camera_enabled;
                (
                    Self::Report {
                        call: s.call_id,
                        camera,
                    },
                    r.encode_to_vec(),
                )
            }
            _ => return Err(invalid()),
        };
        Ok(result)
    }

    pub(super) fn admit(&self, caller: &Client) -> Result<(), TinkleError> {
        let owner = caller.check_owner_read(None)?;
        if matches!(self, Self::Start { peer, .. } if *peer == owner) {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) fn validate(
        self,
        rpc: &MethodInfo,
        caller: &Client,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
    ) -> Result<Checked, TinkleError> {
        let receipt = mutation_response::action_receipt(rpc.path, raw, entries).and_then(|wire| {
            let owner = caller.check_owner_read(None)?;
            let (id, private_generation) = match self {
                Self::Start { .. } => {
                    let r = p::StartCallResponse::decode(&*wire).map_err(|_| invalid())?;
                    if r.call_id <= 0 {
                        return Err(invalid());
                    }
                    (r.call_id, None)
                }
                Self::Accept(id) => {
                    let r = p::AcceptCallResponse::decode(&*wire).map_err(|_| invalid())?;
                    let s = endpoint(r.session.as_ref())?;
                    if s.call_id != id {
                        return Err(invalid());
                    }
                    (id, Some(s.generation))
                }
                Self::Restart { call, generation } => {
                    let r =
                        p::RestartCallConnectionResponse::decode(&*wire).map_err(|_| invalid())?;
                    let connection = r.connection.ok_or_else(invalid)?;
                    let s = endpoint(connection.session.as_ref())?;
                    // The pin promises a new generation, not a unit increment
                    // or a particular spelling of the opaque session ID.
                    if s.call_id != call || s.generation <= generation {
                        return Err(invalid());
                    }
                    direct_calls::check_relays(&connection)?;
                    (call, Some(s.generation))
                }
                Self::Terminal(id) | Self::Report { call: id, .. } => {
                    if !wire.is_empty() {
                        return Err(invalid());
                    }
                    (id, None)
                }
            };
            self.check_hints(rpc.path, owner, id, private_generation, entries)?;
            Ok(wire)
        });
        rooms::repair_body_hints(entries, receipt.is_ok());
        Ok(Checked {
            bytes: receipt?,
            positives: vec![],
            bodies: vec![],
        })
    }

    /// No hint is required or substituted for a receipt. Contradictory identity,
    /// termination or a newer endpoint can nevertheless veto disclosure.
    fn check_hints(
        &self,
        method: &str,
        owner: i64,
        id: i64,
        private_generation: Option<u64>,
        entries: &[p::Update],
    ) -> Result<(), TinkleError> {
        let mut rows = Vec::new();
        for entry in entries {
            let row = match &entry.change {
                Some(Change::CallChanged(v)) => {
                    let Some(row) = v.call.as_ref().filter(|r| r.call_id == id) else {
                        continue;
                    };
                    row
                }
                Some(Change::CallConnectionRefreshRequired(v))
                    if v.call_id == id && private_generation.is_some_and(|g| g < v.generation) =>
                {
                    return Err(invalid());
                }
                _ => continue,
            };
            if !direct_calls::valid_call_identity(row, owner)
                || matches!(method, c::ACCEPT_CALL | c::DECLINE_CALL) && row.callee_id != owner
                || method == c::CANCEL_CALL && row.caller_id != owner
                || matches!(self, Self::Start { peer, media }
                    if row.caller_id != owner || row.callee_id != *peer || row.requested_media != *media)
                || matches!(self, Self::Report { camera: true, .. }) && row.requested_media == 1
            {
                return Err(invalid());
            }
            rows.push(row);
        }
        // A newer hint must not hide a conflict between two older siblings.
        rows.sort_unstable_by_key(|row| row.revision);
        if rows
            .windows(2)
            .any(|pair| !direct_calls::follows(pair[0], pair[1]))
        {
            return Err(invalid());
        }
        if let Some(row) = rows.last() {
            if matches!(self, Self::Terminal(_)) && !matches!(row.state, Some(State::Ended(_))) {
                return Err(invalid());
            }
            if private_generation.is_some() {
                direct_calls::control::check_endpoint_lifetime(row)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(seconds: i64) -> Option<prost_types::Timestamp> {
        Some(prost_types::Timestamp { seconds, nanos: 0 })
    }

    fn call(revision: u64, state: State) -> p::Call {
        p::Call {
            call_id: 17,
            caller_id: 73,
            callee_id: 42,
            profile: 1,
            requested_media: 2,
            created_at: at(1),
            revision,
            state: Some(state),
            ..Default::default()
        }
    }

    fn hint(call: p::Call) -> p::Update {
        p::Update {
            change: Some(Change::CallChanged(p::CallChanged { call: Some(call) })),
        }
    }

    #[test]
    fn newest_hint_cannot_hide_conflicting_older_revisions() {
        let active = call(2, State::Active(p::CallActive { started_at: at(3) }));
        let conflict = p::Call {
            caller_media: Some(Default::default()),
            ..active
        };
        let ended = call(
            3,
            State::Ended(p::CallEnded {
                ended_at: at(4),
                ..Default::default()
            }),
        );
        let check = |rows: [p::Call; 3]| {
            Selection::Terminal(17).check_hints(c::END_CALL, 42, 17, None, &rows.map(hint))
        };
        assert!(check([ended, active, active]).is_ok());
        assert!(check([ended, active, conflict]).is_err());
        assert!(check([active, ended, conflict]).is_err());
        assert!(check([active, conflict, ended]).is_err());
    }

    #[test]
    fn expired_or_inconsistent_hints_veto_private_receipts() {
        let connecting = call(
            2,
            State::Connecting(p::CallConnecting {
                accepted_at: at(3),
                expires_at: at(5),
            }),
        );
        let active = |seconds| {
            call(
                3,
                State::Active(p::CallActive {
                    started_at: at(seconds),
                }),
            )
        };
        let check = |rows: &[p::Update]| {
            Selection::Accept(17).check_hints(c::ACCEPT_CALL, 42, 17, Some(1), rows)
        };
        assert!(check(&[]).is_ok());
        assert!(check(&[hint(connecting)]).is_err());
        assert!(check(&[hint(active(4)), hint(connecting)]).is_ok());
        assert!(check(&[hint(active(2)), hint(connecting)]).is_err());
        assert!(check(&[hint(active(6)), hint(connecting)]).is_err());
        let changed_start = p::Call {
            revision: 4,
            ..active(5)
        };
        assert!(check(&[hint(active(4)), hint(changed_start)]).is_err());
    }
}
