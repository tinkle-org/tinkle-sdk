use super::*;
use tinkle_sdk::direct_calls::signals::Effect;
use tinkle_sdk::direct_calls::{control::Terminal, signals::MediaChange};
use tinkle_sdk_schema::methods::callsservice as m;
use tinkle_sdk_schema::proto::call_signal_payload::{Candidate, IceTarget, Kind};

fn at(seconds: i64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp { seconds, nanos: 0 })
}

fn ringing() -> p::call::State {
    p::call::State::Ringing(p::CallRinging {
        expires_at: at(4_000_000_000),
        received_at: None,
    })
}

fn active() -> p::call::State {
    p::call::State::Active(p::CallActive { started_at: at(3) })
}

fn ended() -> p::call::State {
    p::call::State::Ended(p::CallEnded {
        ended_at: at(4),
        ..Default::default()
    })
}

#[derive(Default)]
struct Peer {
    page: Option<p::ListCallSignalsResponse>,
    limit: Option<u32>,
    presentations: p::ListCallPresentationsResponse,
    start: Option<p::StartCallRequest>,
    lookup_override: Option<p::Call>,
    sends: Vec<p::SendCallSignalRequest>,
    acks: Vec<u64>,
    candidate: Option<Candidate>,
    generation: u64,
    ended: bool,
    hangs: usize,
    ringing: bool,
    cancels: usize,
    cancel_succeeds: bool,
    deny_answer_at: Option<&'static str>,
    accepted: bool,
    declined: bool,
    deny_decline: bool,
    extra_call: Option<p::Call>,
    methods: Vec<String>,
    deny_report: bool,
    media: Vec<p::SetCallMediaStateRequest>,
}
impl Peer {
    fn session(&self) -> p::CallSession {
        p::CallSession {
            call_id: if self.accepted { 84 } else { 83 },
            generation: self.generation,
            session_id: "fixture-local".into(),
        }
    }
    fn incoming(&self) -> p::Call {
        p::Call {
            call_id: 84,
            caller_id: 71,
            callee_id: 42,
            revision: if self.declined || self.accepted { 2 } else { 1 },
            profile: 1,
            requested_media: 1,
            created_at: at(1),
            state: Some(if self.declined {
                ended()
            } else if self.accepted {
                active()
            } else {
                ringing()
            }),
            ..Default::default()
        }
    }
    fn reply(&mut self, path: &str, bytes: &[u8]) -> Vec<u8> {
        if path != methods::accountservice::GET_SESSIONS {
            self.methods.push(path.to_owned());
        }
        match path {
            m::LIST_CALL_PRESENTATIONS => {
                assert_eq!(
                    p::ListCallPresentationsRequest::decode(bytes)
                        .unwrap()
                        .call
                        .unwrap()
                        .kind,
                    Some(p::call_reference::Kind::CallId(83))
                );
                self.presentations.encode_to_vec()
            }
            m::START_CALL_PRESENTATION => {
                let request = p::StartCallPresentationRequest::decode(bytes).unwrap();
                assert_eq!(
                    request.endpoint.unwrap().endpoint,
                    Some(p::call_presentation_endpoint::Endpoint::Direct(
                        self.session()
                    ))
                );
                let share = p::CallPresentation {
                    call: Some(p::CallReference {
                        kind: Some(p::call_reference::Kind::CallId(83)),
                    }),
                    presentation_id: request.presentation_id,
                    presenter_user_id: 42,
                    participant_id: None,
                    started_at: at(100),
                };
                self.presentations.revision += 1;
                self.presentations.presentations.push(share.clone());
                p::StartCallPresentationResponse {
                    presentation: Some(share),
                    updates: vec![],
                }
                .encode_to_vec()
            }
            m::STOP_CALL_PRESENTATION => {
                let request = p::StopCallPresentationRequest::decode(bytes).unwrap();
                assert_eq!(
                    request.endpoint.unwrap().endpoint,
                    Some(p::call_presentation_endpoint::Endpoint::Direct(
                        self.session()
                    ))
                );
                assert_eq!(
                    self.presentations
                        .presentations
                        .pop()
                        .unwrap()
                        .presentation_id,
                    request.presentation_id
                );
                self.presentations.revision += 1;
                vec![]
            }
            m::LIST_ACTIVE_CALLS => p::ListActiveCallsResponse {
                calls: std::iter::once(self.incoming())
                    .chain(self.extra_call)
                    .collect(),
            }
            .encode_to_vec(),
            m::ACKNOWLEDGE_INCOMING_CALL => {
                assert_eq!(
                    p::AcknowledgeIncomingCallRequest::decode(bytes)
                        .unwrap()
                        .call_id,
                    84
                );
                p::AcknowledgeIncomingCallResponse::default().encode_to_vec()
            }
            m::ACCEPT_CALL => {
                let r = p::AcceptCallRequest::decode(bytes).unwrap();
                assert_eq!((r.call_id, r.profile), (84, 1));
                self.accepted = self.deny_answer_at != Some(path);
                p::AcceptCallResponse {
                    session: self.accepted.then(|| self.session()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::DECLINE_CALL => {
                assert_eq!(p::DeclineCallRequest::decode(bytes).unwrap().call_id, 84);
                self.declined = !self.deny_decline;
                p::DeclineCallResponse::default().encode_to_vec()
            }
            m::CANCEL_CALL => {
                assert_eq!(p::CancelCallRequest::decode(bytes).unwrap().call_id, 83);
                self.cancels += 1;
                self.ringing = false;
                if self.cancel_succeeds {
                    self.ended = true;
                    return p::CancelCallResponse::default().encode_to_vec();
                }
                vec![255]
            } // acceptance wins during cancel
            m::START_CALL => {
                assert!(self.start.is_none());
                self.start = Some(p::StartCallRequest::decode(bytes).unwrap());
                vec![255]
            } // committed, lost decodable reply
            m::GET_CALL => {
                use p::get_call_request::Selector;
                match p::GetCallRequest::decode(bytes).unwrap().selector.unwrap() {
                    Selector::CallId(84) => {
                        return p::GetCallResponse {
                            call: Some(self.incoming()),
                        }
                        .encode_to_vec();
                    }
                    Selector::CallId(id) => assert_eq!(id, 83),
                    Selector::IdempotencyKey(k) => {
                        assert_eq!(k, self.start.as_ref().unwrap().idempotency_key);
                        if let Some(call) = self.lookup_override {
                            return p::GetCallResponse { call: Some(call) }.encode_to_vec();
                        }
                    }
                }
                p::GetCallResponse {
                    call: Some(p::Call {
                        call_id: 83,
                        caller_id: 42,
                        callee_id: 71,
                        profile: 1,
                        requested_media: 2,
                        created_at: at(1),
                        revision: if self.ringing {
                            1
                        } else if self.ended && !self.cancel_succeeds {
                            3
                        } else {
                            2
                        },
                        state: Some(if self.ended {
                            ended()
                        } else if self.ringing {
                            ringing()
                        } else {
                            active()
                        }),
                        ..Default::default()
                    }),
                }
                .encode_to_vec()
            }
            m::GET_CALL_CONFIGURATION => p::GetCallConfigurationResponse {
                max_signal_bytes: self.limit.unwrap_or(8192),
                profiles: vec![1],
                media_kinds: vec![1, 2],
                max_pending_signals: 256,
                max_active_calls: 1,
                signal_ttl_seconds: 120,
                ringing_timeout_seconds: 60,
                connecting_timeout_seconds: 60,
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
            m::GET_CALL_CONNECTION => {
                let r = p::GetCallConnectionRequest::decode(bytes).unwrap();
                assert_eq!(r.call_id, self.session().call_id);
                p::GetCallConnectionResponse {
                    connection: Some(p::CallConnection {
                        session: Some(self.session()),
                        relay_only: true,
                        ice_servers: vec![p::call_connection::IceServer {
                            urls: vec!["turns:relay.invalid".into()],
                            username: "fixture".into(),
                            credential: "fixture".into(),
                            expires_at: Some(prost_types::Timestamp {
                                seconds: 4_000_000_000,
                                nanos: 0,
                            }),
                        }],
                    }),
                }
                .encode_to_vec()
            }
            m::SEND_CALL_SIGNAL => {
                let r = p::SendCallSignalRequest::decode(bytes).unwrap();
                assert_eq!(r.session, Some(self.session()));
                let n = r.sequence;
                self.sends.push(r);
                p::SendCallSignalResponse { sequence: n }.encode_to_vec()
            }
            m::LIST_CALL_SIGNALS => {
                if let Some(page) = &self.page {
                    return page.encode_to_vec();
                }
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
async fn direct_configuration_and_private_winner_gate_the_voice_endpoint() {
    let peer = Arc::new(Mutex::new(Peer {
        generation: 7,
        limit: Some(0),
        ..Peer::default()
    }));
    let (client, host) = connected(peer.clone()).await;
    let cmd = client.direct_commands(42).await.unwrap();
    assert!(cmd.start(71, false).await.is_err());
    assert!(cmd.answer(84).await.is_err());
    assert_eq!(
        peer.lock().unwrap().methods,
        [
            m::GET_CALL_CONFIGURATION,
            m::GET_CALL,
            m::GET_CALL_CONFIGURATION
        ]
    );
    assert_eq!(cmd.selected().await.unwrap(), None);
    peer.lock().unwrap().limit = Some(8192);
    let answered = cmd.answer_summary(84).await.unwrap();
    assert_eq!(answered.call_id, 84);
    assert_eq!(answered.callee_id, 42);
    assert!(matches!(answered.state, Some(p::call::State::Active(_))));
    let lane = cmd.prepare_lane(84, None, false).await.unwrap().unwrap();
    assert_eq!(lane.previous(42, 84).unwrap().generation, 7);
    assert!(!lane.video());
    assert!(lane.report_media(1, false, true).await.is_err());
    assert!(lane
        .media_observed(MediaChange::Camera, false, true)
        .is_err());
    assert_eq!(lane.relays().unwrap().len(), 1);
    let trace = peer.lock().unwrap().methods.clone();
    let methods: Vec<_> = trace.iter().map(String::as_str).collect();
    assert!(methods.ends_with(&[
        m::ACKNOWLEDGE_INCOMING_CALL,
        m::ACCEPT_CALL,
        m::GET_CALL,
        m::GET_CALL,
        m::GET_CALL_CONNECTION,
        m::GET_CALL_CONFIGURATION
    ]));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn private_notifications_only_wake_the_matching_live_engine() {
    use p::update::Change;
    use std::time::Duration;
    use tinkle_sdk::call_media::MediaCall;
    use tokio::time::timeout;

    let peer = Arc::new(Mutex::new(Peer {
        generation: 7,
        ..Peer::default()
    }));
    let (client, host) = connected(peer.clone()).await;
    let notify = |change| {
        host.host.notify(
            prost_types::Any {
                type_url: tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),
                value: p::Update {
                    change: Some(change),
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        )
    };
    let signal = |call_id, generation| {
        Change::CallSignalsAvailable(p::CallSignalsAvailable {
            call_id,
            generation,
        })
    };
    let cmd = client.direct_commands(42).await.unwrap();
    let id = 84;
    cmd.answer(id).await.unwrap();
    let call = MediaCall::Direct { id };
    let notices = client.subscribe_call_effects(42, call).await.unwrap();
    let lane = cmd
        .prepare_lane(id, None, false)
        .await
        .unwrap()
        .unwrap()
        .attach()
        .unwrap();
    let ticket = lane.media_ticket();
    ticket.claim(&client, 42, call).unwrap();
    let before = peer.lock().unwrap().methods.clone();
    for wake in [signal(83, 7), signal(id, 6), signal(id, 8)] {
        notify(wake).await.unwrap();
    }
    assert!(timeout(Duration::from_millis(100), notices.next())
        .await
        .is_err());
    for _ in 0..2 {
        notify(signal(id, 7)).await.unwrap();
        let wake = timeout(Duration::from_secs(2), notices.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(wake.signals && !wake.status);
        assert!(ticket.current());
    }
    notify(Change::CallConnectionRefreshRequired(
        p::CallConnectionRefreshRequired {
            call_id: id,
            generation: 8,
        },
    ))
    .await
    .unwrap();
    let refresh = timeout(Duration::from_secs(2), notices.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(refresh.status && !refresh.signals);
    assert!(!ticket.current() && lane.check().is_err());
    assert_eq!(before, peer.lock().unwrap().methods);
    notices.stop();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn direct_signal_pages_require_current_contiguous_engine_acceptance() {
    let peer = Arc::new(Mutex::new(Peer {
        generation: 7,
        ..Peer::default()
    }));
    let (client, host) = connected(peer.clone()).await;
    let cmd = client.direct_commands(42).await.unwrap();
    assert_eq!(cmd.start(71, true).await.unwrap(), 83);
    let lane = cmd.prepare_lane(83, None, false).await.unwrap().unwrap();
    let offer = || {
        p::CallSignalPayload {
            kind: Some(Kind::Offer("fixture-offer".into())),
        }
        .encode_to_vec()
    };
    lane.send(offer()).await.unwrap();
    assert!(lane.send(offer()).await.is_err());
    let session = lane.previous(42, 83).unwrap();
    let signal = |position| p::CallSignal {
        position,
        session: Some(session.clone()),
        expires_at: at(4_000_000_000),
        payload: Some(p::CallSignalPayload {
            kind: Some(if position == 1 {
                Kind::Answer("fixture-answer".into())
            } else {
                Kind::EndOfCandidates(IceTarget {
                    mid: None,
                    line: Some(0),
                    ufrag: "fixture".into(),
                })
            }),
        }),
    };
    let page = |signals| {
        peer.lock().unwrap().page = Some(p::ListCallSignalsResponse {
            signals,
            acknowledged_through: 0,
        });
    };
    for bad in [
        vec![signal(2)],
        vec![signal(1), signal(1)],
        vec![signal(1), signal(3), signal(2)],
        vec![p::CallSignal {
            expires_at: at(1),
            ..signal(1)
        }],
        vec![p::CallSignal {
            session: Some(p::CallSession {
                generation: 6,
                ..session.clone()
            }),
            ..signal(1)
        }],
    ] {
        page(bad);
        assert!(lane.next().await.is_err());
        assert!(lane.accepted(1).await.is_err());
    }
    page((1..=256).map(signal).collect());
    assert!(matches!(
        lane.next().await.unwrap(),
        Effect::Apply { position: 1, .. }
    ));
    assert!(lane.accepted(2).await.is_err());
    assert!(peer.lock().unwrap().acks.is_empty());
    let _ = lane.accepted(1).await;
    page(vec![p::CallSignal {
        payload: signal(2).payload,
        ..signal(1)
    }]);
    assert!(lane.next().await.is_err());
    assert_eq!(peer.lock().unwrap().acks, [1]);
    peer.lock().unwrap().page = None;
    assert!(matches!(lane.next().await.unwrap(), Effect::Empty));
    assert_eq!(peer.lock().unwrap().acks, [1, 1]);
    let replacement = client
        .direct_commands(42)
        .await
        .unwrap()
        .prepare_lane(83, Some(session), true)
        .await
        .unwrap()
        .unwrap();
    assert!(lane.send(offer()).await.is_err());
    replacement.send(offer()).await.unwrap();
    peer.lock().unwrap().acks.clear();
    assert!(matches!(
        replacement.next().await.unwrap(),
        Effect::Apply { position: 1, .. }
    ));
    replacement.close();
    assert!(replacement.accepted(1).await.is_err());
    {
        let remote = peer.lock().unwrap();
        assert_eq!(
            remote
                .sends
                .iter()
                .map(|s| (s.session.as_ref().unwrap().generation, s.sequence))
                .collect::<Vec<_>>(),
            [(7, 1), (8, 1)]
        );
        assert!(remote.acks.is_empty());
        assert_eq!(
            remote
                .methods
                .iter()
                .filter(|s| s.as_str() == m::SEND_CALL_SIGNAL)
                .count(),
            2
        );
        assert_eq!(
            remote
                .methods
                .iter()
                .filter(|s| s.as_str() == m::ACKNOWLEDGE_CALL_SIGNALS)
                .count(),
            2
        );
        assert_eq!(
            remote
                .methods
                .iter()
                .filter(|s| s.as_str() == m::LIST_CALL_SIGNALS)
                .count(),
            10
        );
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn direct_call_lost_dial_engine_receipt_redelivery_and_socket_fence() {
    exercise(false).await;
}
#[tokio::test]
async fn direct_call_denied_media_requires_local_stop() {
    exercise(true).await;
}
async fn connected(peer: Arc<Mutex<Peer>>) -> (Client, syntra_net::tcp::HostHandle) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let remote = peer.clone();
                async move {
                    let mut peer = remote.lock().unwrap();
                    let bytes = peer.reply(&req.method, &req.payload);
                    let outcome = if (req.method == m::SET_CALL_MEDIA_STATE && peer.deny_report)
                        || (req.method == m::DECLINE_CALL && peer.deny_decline)
                        || peer.deny_answer_at == Some(req.method.as_str())
                    {
                        rpc_result::Outcome::Error(syntra_core::proto::RpcError {
                            code: syntra_core::ErrorCode::PermissionDenied as i32,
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
    (c, server.await.unwrap())
}

#[tokio::test]
async fn malformed_lifecycle_does_not_consume_the_original_dial_key() {
    use p::call::State;
    let outgoing = p::Call {
        call_id: 83,
        caller_id: 42,
        callee_id: 71,
        requested_media: 2,
        profile: 1,
        revision: 2,
        state: Some(active()),
        ..Default::default()
    };
    let peer = Arc::new(Mutex::new(Peer {
        lookup_override: Some(outgoing),
        ..Peer::default()
    }));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    assert!(cmd.start(71, true).await.is_err());
    assert_eq!(cmd.selected().await.unwrap(), None);
    for state in [
        State::Ringing(Default::default()),
        State::Ringing(p::CallRinging {
            expires_at: at(3),
            received_at: at(3),
        }),
        State::Connecting(p::CallConnecting {
            accepted_at: None,
            expires_at: at(4_000_000_000),
        }),
        State::Connecting(p::CallConnecting {
            accepted_at: at(3),
            expires_at: None,
        }),
        State::Connecting(p::CallConnecting {
            accepted_at: at(3),
            expires_at: at(3),
        }),
        State::Active(Default::default()),
        State::Active(p::CallActive { started_at: at(1) }),
        State::Ended(Default::default()),
        State::Ended(p::CallEnded {
            ended_at: Some(prost_types::Timestamp {
                seconds: 4,
                nanos: 1_000_000_000,
            }),
            ..Default::default()
        }),
    ] {
        peer.lock().unwrap().lookup_override = Some(p::Call {
            created_at: at(2),
            state: Some(state),
            ..outgoing
        });
        assert!(cmd.recover().await.is_err(), "{state:?}");
        assert_eq!(cmd.selected().await.unwrap(), None);
    }
    peer.lock().unwrap().lookup_override = None;
    assert_eq!(cmd.recover().await.unwrap(), Some(83));
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn incoming_call_cannot_hide_a_malformed_or_duplicate_row() {
    let peer = Arc::new(Mutex::new(Peer::default()));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    let duplicate = peer.lock().unwrap().incoming();
    for extra in [p::Call::default(), duplicate] {
        peer.lock().unwrap().extra_call = Some(extra);
        assert!(cmd.discover(None, None).await.is_err());
        assert_eq!(cmd.selected().await.unwrap(), None);
    }
    assert_eq!(
        peer.lock().unwrap().methods,
        [m::LIST_ACTIVE_CALLS, m::LIST_ACTIVE_CALLS]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn cancel_call_releases_selected_caller_after_ended_readback() {
    let peer = Arc::new(Mutex::new(Peer {
        ringing: true,
        cancel_succeeds: true,
        ..Peer::default()
    }));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    assert!(matches!(
        cmd.finish(83, Terminal::Cancel, None).await,
        Err(tinkle_sdk::TinkleError::Sync(_))
    ));
    assert_eq!(peer.lock().unwrap().methods, [m::GET_CALL]);
    cmd.select(83).await.unwrap();
    let row = cmd.finish(83, Terminal::Cancel, None).await.unwrap();
    assert_eq!((row.call_id, row.revision), (83, 2));
    assert!(matches!(row.state, Some(p::call::State::Ended(_))));
    assert_eq!(cmd.selected().await.unwrap(), None);
    assert_eq!(
        peer.lock().unwrap().methods,
        [m::GET_CALL, m::GET_CALL, m::CANCEL_CALL, m::GET_CALL]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn answer_acknowledges_before_accept_and_opens_fresh_callee_lane() {
    let peer = Arc::new(Mutex::new(Peer {
        generation: 7,
        ..Peer::default()
    }));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    let id = cmd.discover(None, None).await.unwrap().unwrap().call_id;
    assert_eq!(cmd.selected().await.unwrap(), None);
    cmd.answer(id).await.unwrap();
    assert_eq!(cmd.selected().await.unwrap(), Some(84));
    let lane = cmd.prepare_lane(id, None, false).await.unwrap().unwrap();
    assert!(!lane.caller());
    assert_eq!(lane.previous(42, 84).unwrap().generation, 7);
    assert_eq!(
        peer.lock().unwrap().methods,
        [
            m::LIST_ACTIVE_CALLS,
            m::GET_CALL,
            m::GET_CALL_CONFIGURATION,
            m::ACKNOWLEDGE_INCOMING_CALL,
            m::ACCEPT_CALL,
            m::GET_CALL,
            m::GET_CALL_CONNECTION,
            m::GET_CALL_CONFIGURATION,
        ]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn answer_denied_acknowledgement_never_selects_or_accepts() {
    let peer = Arc::new(Mutex::new(Peer {
        deny_answer_at: Some(m::ACKNOWLEDGE_INCOMING_CALL),
        ..Peer::default()
    }));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    let error = cmd.answer(84).await.unwrap_err();
    assert_eq!(error.code(), syntra_core::ErrorCode::PermissionDenied);
    assert_eq!(cmd.selected().await.unwrap(), None);
    assert_eq!(
        peer.lock().unwrap().methods,
        [
            m::GET_CALL,
            m::GET_CALL_CONFIGURATION,
            m::ACKNOWLEDGE_INCOMING_CALL,
        ]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn answer_denied_accept_releases_selection_without_unauthorized_readback() {
    let peer = Arc::new(Mutex::new(Peer {
        deny_answer_at: Some(m::ACCEPT_CALL),
        ..Peer::default()
    }));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    let error = cmd.answer(84).await.unwrap_err();
    assert_eq!(error.code(), syntra_core::ErrorCode::PermissionDenied);
    assert_eq!(cmd.selected().await.unwrap(), None);
    assert_eq!(
        peer.lock().unwrap().methods,
        [
            m::GET_CALL,
            m::GET_CALL_CONFIGURATION,
            m::ACKNOWLEDGE_INCOMING_CALL,
            m::ACCEPT_CALL,
        ]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn intervening_decline_does_not_rearm_an_uncertain_cancel() {
    let peer = Arc::new(Mutex::new(Peer {
        ringing: true,
        ..Peer::default()
    }));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    cmd.select(83).await.unwrap();
    assert!(cmd.finish(83, Terminal::Cancel, None).await.is_err());
    cmd.finish(84, Terminal::Decline, None).await.unwrap();
    peer.lock().unwrap().ringing = true;
    assert!(cmd.finish(83, Terminal::Cancel, None).await.is_err());
    assert_eq!(peer.lock().unwrap().cancels, 1);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn decline_call_releases_selection_only_after_ended_readback() {
    let peer = Arc::new(Mutex::new(Peer::default()));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    let id = cmd.discover(None, None).await.unwrap().unwrap().call_id;
    cmd.select(id).await.unwrap();
    let row = cmd.finish(id, Terminal::Decline, None).await.unwrap();
    assert_eq!((row.call_id, row.revision), (84, 2));
    assert!(matches!(row.state, Some(p::call::State::Ended(_))));
    assert_eq!(cmd.selected().await.unwrap(), None);
    assert_eq!(
        peer.lock().unwrap().methods,
        [
            m::LIST_ACTIVE_CALLS,
            m::GET_CALL,
            m::DECLINE_CALL,
            m::GET_CALL
        ]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn decline_call_rejects_caller_and_preserves_ringing_selection_on_denial() {
    let peer = Arc::new(Mutex::new(Peer {
        ringing: true,
        deny_decline: true,
        ..Peer::default()
    }));
    let (c, host) = connected(peer.clone()).await;
    let cmd = c.direct_commands(42).await.unwrap();
    assert!(matches!(
        cmd.finish(83, Terminal::Decline, None).await,
        Err(tinkle_sdk::TinkleError::Sync(_))
    ));
    assert_eq!(peer.lock().unwrap().methods, [m::GET_CALL]);
    cmd.select(84).await.unwrap();
    let error = cmd.finish(84, Terminal::Decline, None).await.unwrap_err();
    assert_eq!(error.code(), syntra_core::ErrorCode::PermissionDenied);
    assert_eq!(cmd.selected().await.unwrap(), Some(84));
    assert_eq!(
        peer.lock().unwrap().methods,
        [m::GET_CALL, m::GET_CALL, m::DECLINE_CALL, m::GET_CALL]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn direct_presentation_requires_consent_exact_presenter_and_monotonic_list() {
    let peer = Arc::new(Mutex::new(Peer {
        generation: 7,
        ..Default::default()
    }));
    let (c, host) = connected(peer.clone()).await;
    let commands = c.direct_commands(42).await.unwrap();
    commands.import(None, None).await.unwrap();
    assert_eq!(commands.start(71, true).await.unwrap(), 83);
    let lane = commands
        .prepare_lane(83, None, false)
        .await
        .unwrap()
        .unwrap();
    assert!(lane.start_presentation(false).await.is_err());
    peer.lock().unwrap().presentations.revision = 8;
    let id = lane.start_presentation(true).await.unwrap();
    assert!(lane.permits_presentation(&id));
    let good = peer.lock().unwrap().presentations.clone();
    for variant in 0..3 {
        let mut bad = good.clone();
        match variant {
            0 => bad.revision -= 1,
            1 => bad.presentations.push(bad.presentations[0].clone()),
            _ => bad.presentations[0].presenter_user_id = 71,
        }
        peer.lock().unwrap().presentations = bad;
        assert!(lane.list_presentations().await.is_err());
        assert!(!lane.permits_presentation(&id));
    }
    peer.lock().unwrap().presentations = good;
    assert!(lane.stop_presentation("wrong".into()).await.is_err());
    lane.stop_presentation(id.clone()).await.unwrap();
    assert!(!lane.permits_presentation(&id));
    assert!(lane.list_presentations().await.unwrap().is_empty());
    lane.close();
    assert!(lane.list_presentations().await.is_err());
    c.close().await;
    host.close().await;
}

async fn exercise(deny_report: bool) {
    let peer = Arc::new(Mutex::new(Peer {
        generation: 7,
        deny_report,
        ..Peer::default()
    }));
    let (c, _host) = connected(peer.clone()).await;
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
    assert!(!peer
        .lock()
        .unwrap()
        .methods
        .iter()
        .any(|p| p == m::DECLINE_CALL));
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
