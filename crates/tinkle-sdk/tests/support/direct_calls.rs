use super::*;
use tinkle_sdk::direct_calls::signals::Effect;
use tinkle_sdk::direct_calls::{control::Terminal, signals::MediaChange};
use tinkle_sdk_schema::methods::callsservice as m;
use tinkle_sdk_schema::proto::call_signal_payload::{Candidate, IceTarget, Kind};

#[derive(Default)]
struct Peer {
    start: Option<p::StartCallRequest>,
    sends: Vec<p::SendCallSignalRequest>,
    acks: Vec<u64>,
    candidate: Option<Candidate>,
    generation: u64,
    ended: bool,
    hangs: usize,
    ringing: bool,
    cancels: usize,
    deny_report: bool,
    media: Vec<p::SetCallMediaStateRequest>,
}
impl Peer {
    fn session(&self) -> p::CallSession {
        p::CallSession {
            call_id: 83,
            generation: self.generation,
            session_id: "fixture-local".into(),
        }
    }
    fn reply(&mut self, path: &str, bytes: &[u8]) -> Vec<u8> {
        match path {
            m::LIST_ACTIVE_CALLS => p::ListActiveCallsResponse {
                calls: vec![p::Call {
                    call_id: 84,
                    caller_id: 71,
                    callee_id: 42,
                    revision: 1,
                    profile: 1,
                    requested_media: 1,
                    state: Some(p::call::State::Ringing(p::CallRinging {
                        expires_at: Some(prost_types::Timestamp {
                            seconds: 4_000_000_000,
                            nanos: 0,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            m::CANCEL_CALL => {
                self.cancels += 1;
                self.ringing = false;
                vec![255]
            } // acceptance wins during cancel
            m::START_CALL => {
                assert!(self.start.is_none());
                self.start = Some(p::StartCallRequest::decode(bytes).unwrap());
                vec![255]
            } // committed, lost decodable reply
            m::GET_CALL => {
                if let Some(p::get_call_request::Selector::IdempotencyKey(k)) =
                    p::GetCallRequest::decode(bytes).unwrap().selector
                {
                    assert_eq!(k, self.start.as_ref().unwrap().idempotency_key)
                }
                p::GetCallResponse {
                    call: Some(p::Call {
                        call_id: 83,
                        caller_id: 42,
                        callee_id: 71,
                        profile: 1,
                        requested_media: 2,
                        revision: 1,
                        state: Some(if self.ended {
                            p::call::State::Ended(Default::default())
                        } else if self.ringing {
                            p::call::State::Ringing(p::CallRinging {
                                expires_at: Some(prost_types::Timestamp {
                                    seconds: 4_000_000_000,
                                    nanos: 0,
                                }),
                                ..Default::default()
                            })
                        } else {
                            p::call::State::Active(Default::default())
                        }),
                        ..Default::default()
                    }),
                }
                .encode_to_vec()
            }
            m::GET_CALL_CONFIGURATION => p::GetCallConfigurationResponse {
                max_signal_bytes: 8192,
                profiles: vec![1],
                media_kinds: vec![1, 2],
                ..Default::default()
            }
            .encode_to_vec(),
            m::END_CALL => {
                self.hangs += 1;
                self.ended = true;
                vec![255]
            } // lost success; only read back
            m::SET_CALL_MEDIA_STATE => {
                self.media
                    .push(p::SetCallMediaStateRequest::decode(bytes).unwrap());
                if self.media.len() == 1 {
                    vec![255]
                } else {
                    vec![]
                }
            }
            m::GET_CALL_CONNECTION => p::GetCallConnectionResponse {
                connection: Some(p::CallConnection {
                    session: Some(self.session()),
                    relay_only: true,
                    ..Default::default()
                }),
            }
            .encode_to_vec(),
            m::SEND_CALL_SIGNAL => {
                let r = p::SendCallSignalRequest::decode(bytes).unwrap();
                assert_eq!(r.session, Some(self.session()));
                let n = r.sequence;
                self.sends.push(r);
                p::SendCallSignalResponse { sequence: n }.encode_to_vec()
            }
            m::LIST_CALL_SIGNALS => {
                let answered = self.acks.len() >= 2;
                let kind = if answered {
                    self.candidate.clone().map(Kind::Candidate)
                } else {
                    Some(Kind::Answer("fixture-answer".into()))
                };
                p::ListCallSignalsResponse {
                    acknowledged_through: u64::from(answered),
                    signals: kind
                        .into_iter()
                        .map(|kind| p::CallSignal {
                            session: Some(self.session()),
                            position: if answered { 2 } else { 1 },
                            payload: Some(p::CallSignalPayload { kind: Some(kind) }),
                            expires_at: Some(prost_types::Timestamp {
                                seconds: 4_000_000_000,
                                nanos: 0,
                            }),
                        })
                        .collect(),
                }
                .encode_to_vec()
            }
            m::ACKNOWLEDGE_CALL_SIGNALS => {
                let r = p::AcknowledgeCallSignalsRequest::decode(bytes).unwrap();
                self.acks.push(r.through_position);
                if self.acks.len() == 1 {
                    vec![255]
                } else {
                    vec![]
                }
            }
            m::RESTART_CALL_CONNECTION => {
                assert_eq!(
                    p::RestartCallConnectionRequest::decode(bytes)
                        .unwrap()
                        .session,
                    Some(self.session())
                );
                self.generation += 1;
                vec![255]
            }
            methods::accountservice::GET_SESSIONS => vec![],
            _ => panic!("unexpected fixture method"),
        }
    }
}

#[tokio::test]
async fn direct_call_lost_dial_engine_receipt_redelivery_and_socket_fence() {
    exercise(false).await;
}
#[tokio::test]
async fn direct_call_denied_media_requires_local_stop() {
    exercise(true).await;
}
async fn exercise(deny_report: bool) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let peer = Arc::new(Mutex::new(Peer {
        generation: 7,
        deny_report,
        ..Peer::default()
    }));
    let remote = peer.clone();
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let remote = remote.clone();
                async move {
                    let mut peer = remote.lock().unwrap();
                    let bytes = peer.reply(&req.method, &req.payload);
                    let outcome = if req.method == m::SET_CALL_MEDIA_STATE && peer.deny_report {
                        rpc_result::Outcome::Error(syntra_core::proto::RpcError {
                            code: 7,
                            message: String::new(),
                        })
                    } else {
                        rpc_result::Outcome::Payload(bytes)
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    });
    let db = Arc::new(tinkle_sdk::Storage::open_in_memory().unwrap());
    let c = Client::new_sqlite(cfg, returning(), db);
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    let _host = server.await.unwrap();
    assert!(c.direct_commands(71).await.is_err());
    let cmd = c.direct_commands(42).await.unwrap();
    for _ in 0..2 {
        assert_eq!(cmd.discover(None, None).await.unwrap().unwrap().call_id, 84);
        assert_eq!(cmd.selected().await.unwrap(), None)
    }
    cmd.import(None, None).await.unwrap();
    assert_eq!(cmd.start(71, true).await.unwrap(), 83);
    assert_eq!(cmd.recover().await.unwrap(), Some(83));
    let lane = cmd.prepare_lane(83, None, false).await.unwrap().unwrap();
    assert!(lane.caller());
    assert!(lane.accepted(1).await.is_err());
    let offer = p::CallSignalPayload {
        kind: Some(p::call_signal_payload::Kind::Offer("fixture-offer".into())),
    }
    .encode_to_vec();
    lane.send(offer.clone()).await.unwrap();
    assert!(lane.send(offer).await.is_err());
    assert!(matches!(
        lane.next().await.unwrap(),
        Effect::Apply { position: 1, .. }
    ));
    assert!(peer.lock().unwrap().acks.is_empty());
    assert!(lane.next().await.is_err());
    // No decodable ACK: local acceptance must survive even if the server did not advance.
    let _ = lane.accepted(1).await;
    assert!(matches!(lane.next().await.unwrap(), Effect::Empty));
    // An unrepresentable host effect must leave position 2 unissued and the lane readable.
    let mut candidate = Candidate {
        candidate: "candidate:1 1 UDP 100 192.0.2.1 5000 typ relay".into(),
        target: None,
    };
    peer.lock().unwrap().candidate = Some(candidate.clone());
    assert!(matches!(
        lane.next().await,
        Err(tinkle_sdk::TinkleError::Codec(_))
    ));
    assert!(lane.accepted(2).await.is_err());
    candidate.target = Some(IceTarget {
        mid: None,
        line: Some(0),
        ufrag: "fixture".into(),
    });
    peer.lock().unwrap().candidate = Some(candidate);
    assert!(matches!(
        lane.next().await.unwrap(),
        Effect::Apply { position: 2, .. }
    ));
    assert_eq!(peer.lock().unwrap().acks, [1, 1]);
    lane.accepted(2).await.unwrap();
    assert_eq!(peer.lock().unwrap().acks, [1, 1, 2]);
    let old = lane.previous(42, 83).unwrap();
    let next = c
        .direct_commands(42)
        .await
        .unwrap()
        .prepare_lane(83, Some(old), true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.previous(42, 83).unwrap().generation, 8);
    assert!(lane.next().await.is_err()); // replacement alone retires old host handles
    let commands = c.direct_commands(42).await.unwrap();
    assert!(commands.discover(None, None).await.unwrap().is_some());
    peer.lock().unwrap().ringing = true;
    assert!(commands.finish(83, Terminal::Cancel, None).await.is_err());
    assert_eq!(peer.lock().unwrap().cancels, 1);
    assert_eq!(peer.lock().unwrap().hangs, 0);
    assert!(commands.finish(83, Terminal::Cancel, None).await.is_err()); // invitation advanced before tap arrived
    assert!(commands.finish(83, Terminal::Decline, None).await.is_err());
    assert!(commands
        .finish(83, Terminal::End, Some(&lane))
        .await
        .is_err());
    assert_eq!(peer.lock().unwrap().hangs, 0);
    let report = next
        .media_observed(MediaChange::Camera, false, true)
        .unwrap()
        .unwrap();
    let failure = next.deliver(&report).await.unwrap_err();
    assert!(next.stop_required(&report));
    if deny_report {
        assert_eq!(failure.code(), syntra_core::ErrorCode::PermissionDenied);
        c.stop().await;
        return;
    }
    let off = next
        .media_observed(MediaChange::Stopped, false, false)
        .unwrap()
        .unwrap();
    next.deliver(&off).await.unwrap();
    assert!(!next.stop_required(&report));
    assert!(next
        .media_observed(MediaChange::Reconcile, false, false)
        .unwrap()
        .is_none());
    let seq = peer
        .lock()
        .unwrap()
        .media
        .iter()
        .map(|r| r.sequence)
        .collect::<Vec<_>>();
    assert_eq!(seq, [1, 2]);
    let (a, b) = tokio::join!(
        commands.finish(83, Terminal::End, Some(&next)),
        commands.finish(83, Terminal::End, Some(&next))
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(peer.lock().unwrap().hangs, 1);
    c.stop().await;
    assert!(next.check().is_err());
    assert!(next.accepted(1).await.is_err());
}
