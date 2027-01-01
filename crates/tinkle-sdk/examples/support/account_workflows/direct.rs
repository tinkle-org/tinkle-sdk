use super::*;
use tinkle_sdk_schema::methods::callsservice as rpc;

#[derive(Default)]
pub(super) struct Peer {
    dialed: bool,
    acknowledged: Option<i64>,
    accepted: Option<i64>,
    listed: bool,
    answered: bool,
    consumed: u64,
    microphone: bool,
    ended: Vec<i64>,
}

impl Peer {
    pub(super) fn reply(&mut self, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
        let incoming = if self.ended.contains(&83) { 86 } else { 83 };
        let session = || CallSession {
            call_id: incoming,
            session_id: "fixture-local".into(),
            generation: 7,
        };
        let at = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        Some(match method {
            rpc::GET_CALL_CONFIGURATION => payload(GetCallConfigurationResponse {
                profiles: vec![1],
                media_kinds: vec![1, 2],
                max_signal_bytes: 8192,
                max_pending_signals: 32,
                signal_ttl_seconds: 60,
                max_active_calls: 3,
                ringing_timeout_seconds: 60,
                connecting_timeout_seconds: 60,
            }),
            rpc::START_CALL => {
                let dial = StartCallRequest::decode(bytes).ok()?;
                if self.dialed
                    || dial.callee_id != 73
                    || dial.requested_media != 2
                    || dial.idempotency_key.is_empty()
                {
                    return Some(error());
                }
                self.dialed = true;
                payload(StartCallResponse {
                    call_id: i64::MAX,
                    ..Default::default()
                })
            }
            rpc::GET_CALL => {
                let get_call_request::Selector::CallId(id) =
                    GetCallRequest::decode(bytes).ok()?.selector?
                else {
                    return Some(error());
                };
                let outgoing = id == i64::MAX && self.dialed;
                if !outgoing && !matches!(id, 83..=85) && id != incoming {
                    return Some(error());
                }
                let ended = self.ended.contains(&id);
                let active = self.accepted == Some(id);
                payload(GetCallResponse {
                    call: Some(Call {
                        call_id: if id == 85 { 84 } else { id },
                        caller_id: if outgoing { OWNER } else { 73 },
                        callee_id: if outgoing { 73 } else { OWNER },
                        profile: 1,
                        requested_media: if outgoing { 2 } else { 1 },
                        created_at: at(1),
                        revision: if ended {
                            u64::MAX
                        } else if active {
                            2
                        } else {
                            1
                        },
                        state: Some(if ended {
                            call::State::Ended(CallEnded {
                                ended_at: at(4),
                                duration_seconds: active.then_some(0),
                                reason: if active {
                                    1
                                } else if outgoing {
                                    3
                                } else {
                                    2
                                },
                            })
                        } else if active {
                            call::State::Active(CallActive { started_at: at(3) })
                        } else {
                            call::State::Ringing(CallRinging {
                                expires_at: at(4_000_000_000),
                                received_at: None,
                            })
                        }),
                        ..Default::default()
                    }),
                })
            }
            rpc::ACKNOWLEDGE_INCOMING_CALL
                if self.acknowledged != Some(incoming)
                    && AcknowledgeIncomingCallRequest::decode(bytes).ok()?.call_id == incoming =>
            {
                self.acknowledged = Some(incoming);
                payload(AcknowledgeIncomingCallResponse::default())
            }
            rpc::ACCEPT_CALL
                if self.acknowledged == Some(incoming)
                    && self.accepted != Some(incoming)
                    && AcceptCallRequest::decode(bytes).ok()?.call_id == incoming =>
            {
                self.accepted = Some(incoming);
                self.consumed = 0;
                self.listed = false;
                self.answered = false;
                payload(AcceptCallResponse {
                    session: Some(session()),
                    ..Default::default()
                })
            }
            rpc::GET_CALL_CONNECTION
                if self.accepted == Some(incoming)
                    && GetCallConnectionRequest::decode(bytes).ok()?.call_id == incoming =>
            {
                payload(GetCallConnectionResponse {
                    connection: Some(CallConnection {
                        session: Some(session()),
                        relay_only: true,
                        ice_servers: vec![call_connection::IceServer {
                            urls: vec!["turns:relay.invalid".into()],
                            username: "fixture".into(),
                            credential: "fixture".into(),
                            expires_at: at(4_000_000_000),
                        }],
                    }),
                })
            }
            rpc::LIST_CALL_SIGNALS
                if self.accepted == Some(incoming)
                    && ListCallSignalsRequest::decode(bytes).ok()?.session == Some(session()) =>
            {
                use call_signal_payload::{Candidate, IceTarget, Kind};
                self.listed = true;
                let candidate = IceTarget {
                    mid: Some("0".into()),
                    line: None,
                    ufrag: "remote".into(),
                };
                let end = IceTarget {
                    mid: None,
                    line: Some(0),
                    ufrag: "remote".into(),
                };
                let signals = [
                    Kind::Offer("v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=ice-ufrag:remote\r\n".into()),
                    Kind::Candidate(Candidate {
                        candidate: "candidate:1 1 udp 1234 192.0.2.10 43121 typ relay".into(),
                        target: Some(candidate),
                    }),
                    Kind::EndOfCandidates(end),
                ];
                payload(ListCallSignalsResponse {
                    signals: signals
                        .into_iter()
                        .enumerate()
                        .skip(self.consumed as usize)
                        .map(|(index, kind)| CallSignal {
                            position: index as u64 + 1,
                            session: Some(session()),
                            expires_at: at(4_000_000_000),
                            payload: Some(CallSignalPayload { kind: Some(kind) }),
                        })
                        .collect(),
                    acknowledged_through: self.consumed,
                })
            }
            rpc::SEND_CALL_SIGNAL if self.listed && !self.answered => {
                let request = SendCallSignalRequest::decode(bytes).ok()?;
                if request.session != Some(session())
                    || request.sequence != 1
                    || !matches!(
                        request.payload?.kind,
                        Some(call_signal_payload::Kind::Answer(_))
                    )
                {
                    return Some(error());
                }
                self.answered = true;
                payload(SendCallSignalResponse { sequence: 1 })
            }
            rpc::ACKNOWLEDGE_CALL_SIGNALS if self.answered && self.consumed < 3 => {
                let ack = AcknowledgeCallSignalsRequest::decode(bytes).ok()?;
                if ack.session != Some(session()) || ack.through_position != self.consumed + 1 {
                    return Some(error());
                }
                self.consumed += 1;
                payload(AcknowledgeCallSignalsResponse::default())
            }
            rpc::SET_CALL_MEDIA_STATE if incoming == 83 && !self.microphone => {
                let request = SetCallMediaStateRequest::decode(bytes).ok()?;
                if request.session != Some(session())
                    || request.sequence != 1
                    || !request
                        .state
                        .is_some_and(|s| s.microphone_enabled && !s.camera_enabled)
                {
                    return Some(error());
                }
                self.microphone = true;
                payload(SetCallMediaStateResponse::default())
            }
            rpc::CANCEL_CALL
                if self.dialed && CancelCallRequest::decode(bytes).ok()?.call_id == i64::MAX =>
            {
                self.ended.push(i64::MAX);
                payload(CancelCallResponse::default())
            }
            rpc::DECLINE_CALL if DeclineCallRequest::decode(bytes).ok()?.call_id == 84 => {
                self.ended.push(84);
                payload(DeclineCallResponse::default())
            }
            rpc::END_CALL
                if self.accepted == Some(incoming)
                    && EndCallRequest::decode(bytes).ok()?.call_id == incoming =>
            {
                self.ended.push(incoming);
                payload(EndCallResponse::default())
            }
            _ => return None,
        })
    }
}
