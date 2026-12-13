//! Single-call iOS consumer fixture. Each loopback listener has its own enrollment
//! store; after activation it accepts only that device's verified Returning proof.
#[path = "support/mobile_acceptance.rs"]
mod mobile_acceptance;
#[allow(dead_code)]
#[path = "../tests/support/mod.rs"]
mod support;

use prost::Message as Wire;
use std::{
    sync::{Arc, Mutex, Weak},
    time::{Duration, SystemTime},
};
use syntra_core::{
    proto::{frame, Frame, RpcResult},
    secure_channel::Mode,
};
use syntra_runtime::{HandlerOutcome, Host};
use tinkle_sdk_schema::{methods::callsservice as rpc, proto::*};
use tokio::net::TcpListener;

const CALL: i64 = 51;
const GENERATION: u64 = 7;
const OWNER: [i64; 3] = [71, 42, 42];
fn time(after: u64) -> Option<prost_types::Timestamp> {
    Some((SystemTime::now() + Duration::from_secs(after)).into())
}
#[derive(Default)]
struct Lab {
    call: Option<Call>,
    winner: Option<usize>,
    receipt: [bool; 3],
    sessions: [CallSession; 3],
    hosts: [Weak<Host>; 3],
    connected: [bool; 3],
    inbox: [Vec<CallSignal>; 3],
    ack: [u64; 3],
    listed: [u64; 3],
    observations: [u64; 3],
}
impl Lab {
    fn live(&self) -> bool {
        self.winner.is_some()
            && !matches!(
                self.call.as_ref().and_then(|c| c.state),
                Some(call::State::Ended(_))
            )
    }
    fn peer(&self, i: usize) -> Option<usize> {
        if !self.live() {
            return None;
        }
        if i == 0 {
            self.winner
        } else {
            (self.winner == Some(i)).then_some(0)
        }
    }
    fn session(&self, i: usize, s: Option<CallSession>) -> Option<usize> {
        (s.as_ref()? == &self.sessions[i]).then_some(())?;
        self.peer(i)
    }
    fn rpc(
        &mut self,
        i: usize,
        path: &str,
        bytes: &[u8],
        notices: &mut Vec<(Arc<Host>, Update)>,
    ) -> Option<Vec<u8>> {
        macro_rules! req {
            ($t:ty) => {
                <$t>::decode(bytes).ok()?
            };
        }
        let mut changed = false;
        let response = match path {
            rpc::GET_CALL_CONFIGURATION => GetCallConfigurationResponse {
                profiles: vec![1],
                media_kinds: vec![1, 2],
                max_signal_bytes: 262144,
                max_pending_signals: 64,
                signal_ttl_seconds: 120,
                ringing_timeout_seconds: 120,
                connecting_timeout_seconds: 120,
                max_active_calls: 1,
            }
            .encode_to_vec(),
            rpc::START_CALL => {
                let r = req!(StartCallRequest);
                (self.call.is_none()
                    && i == 0
                    && r.callee_id == OWNER[1]
                    && r.requested_media == 2
                    && r.profile == 1
                    && r.idempotency_key.len() == 36)
                    .then_some(())?;
                self.call = Some(Call {
                    call_id: CALL,
                    revision: 0,
                    caller_id: OWNER[0],
                    callee_id: OWNER[1],
                    requested_media: 2,
                    created_at: time(0),
                    profile: 1,
                    state: Some(call::State::Ringing(CallRinging {
                        expires_at: time(120),
                        received_at: None,
                    })),
                    ..Default::default()
                });
                changed = true;
                StartCallResponse {
                    call_id: CALL,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::LIST_ACTIVE_CALLS => ListActiveCallsResponse {
                calls: self
                    .call
                    .iter()
                    .filter(|c| !matches!(c.state, Some(call::State::Ended(_))))
                    .copied()
                    .collect(),
            }
            .encode_to_vec(),
            rpc::GET_CALL
                if req!(GetCallRequest).selector
                    == Some(get_call_request::Selector::CallId(CALL)) =>
            {
                GetCallResponse {
                    call: Some(self.call?),
                }
                .encode_to_vec()
            }
            rpc::ACKNOWLEDGE_INCOMING_CALL
                if i != 0 && req!(AcknowledgeIncomingCallRequest).call_id == CALL =>
            {
                let Some(call::State::Ringing(r)) = &mut self.call.as_mut()?.state else {
                    return None;
                };
                self.receipt[i] = true;
                if r.received_at.is_none() {
                    r.received_at = time(0);
                    changed = true;
                }
                vec![]
            }
            rpc::ACCEPT_CALL => {
                let r = req!(AcceptCallRequest);
                (i != 0
                    && self.receipt[i]
                    && self.winner.is_none()
                    && r.profile == 1
                    && r.call_id == CALL)
                    .then_some(())?;
                self.winner = Some(i);
                self.call.as_mut()?.state = Some(call::State::Connecting(CallConnecting {
                    accepted_at: time(0),
                    expires_at: time(120),
                }));
                changed = true;
                AcceptCallResponse {
                    session: Some(self.sessions[i].clone()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::GET_CALL_CONNECTION if req!(GetCallConnectionRequest).call_id == CALL => {
                self.peer(i)?;
                GetCallConnectionResponse {
                    connection: Some(CallConnection {
                        session: Some(self.sessions[i].clone()),
                        relay_only: true,
                        ice_servers: vec![call_connection::IceServer {
                            urls: vec![format!(
                                "turn:127.0.0.1:{}?transport=tcp",
                                std::env::var("LAB_TURN_PORT").ok()?
                            )],
                            username: "lab".into(),
                            credential: std::env::var("LAB_TURN_PASSWORD").ok()?,
                            expires_at: time(120),
                        }],
                    }),
                }
                .encode_to_vec()
            }
            rpc::SEND_CALL_SIGNAL => {
                let r = req!(SendCallSignalRequest);
                let j = self.session(i, r.session)?;
                let queue = &mut self.inbox[j];
                (queue.len() < 64 && r.sequence == queue.len() as u64 + 1).then_some(())?;
                let p = r.payload?;
                (p.encoded_len() <= 262144).then_some(())?;
                use call_signal_payload::Kind::*;
                match p.kind.as_ref()? {
                    Offer(_) if i == 0 && queue.is_empty() => (),
                    Answer(_) if i != 0 && queue.is_empty() => (),
                    Candidate(c)
                        if !queue.is_empty()
                            && c.candidate.split_ascii_whitespace().nth(7) == Some("relay") => {}
                    EndOfCandidates(_) if !queue.is_empty() => (),
                    _ => return None,
                }
                queue.push(CallSignal {
                    session: Some(self.sessions[j].clone()),
                    position: r.sequence,
                    payload: Some(p),
                    expires_at: time(120),
                });
                notices.push((
                    self.hosts[j].upgrade()?,
                    Update {
                        change: Some(update::Change::CallSignalsAvailable(CallSignalsAvailable {
                            call_id: CALL,
                            generation: GENERATION,
                        })),
                    },
                ));
                SendCallSignalResponse {
                    sequence: r.sequence,
                }
                .encode_to_vec()
            }
            rpc::LIST_CALL_SIGNALS => {
                self.session(i, req!(ListCallSignalsRequest).session)?;
                self.listed[i] = self.inbox[i].len() as u64;
                ListCallSignalsResponse {
                    acknowledged_through: self.ack[i],
                    signals: self.inbox[i][self.ack[i] as usize..].to_vec(),
                }
                .encode_to_vec()
            }
            rpc::ACKNOWLEDGE_CALL_SIGNALS => {
                let r = req!(AcknowledgeCallSignalsRequest);
                self.session(i, r.session)?;
                (r.through_position == self.ack[i] + 1 && r.through_position <= self.listed[i])
                    .then_some(())?;
                self.ack[i] = r.through_position;
                vec![]
            }
            rpc::REPORT_CALL_CONNECTION_STATE => {
                let r = req!(ReportCallConnectionStateRequest);
                let j = self.session(i, r.session)?;
                (r.sequence == self.observations[i] + 1).then_some(())?;
                self.observations[i] = r.sequence;
                self.connected[i] = r.state == 2;
                if self.connected[i]
                    && self.connected[j]
                    && matches!(self.call.as_ref()?.state, Some(call::State::Connecting(_)))
                {
                    self.call.as_mut()?.state = Some(call::State::Active(CallActive {
                        started_at: time(0),
                    }));
                    changed = true;
                }
                vec![]
            }
            rpc::SET_CALL_MEDIA_STATE => {
                let r = req!(SetCallMediaStateRequest);
                self.session(i, r.session)?;
                let media = r.state?;
                let c = self.call.as_mut()?;
                if i == 0 {
                    c.caller_media = Some(media)
                } else {
                    c.callee_media = Some(media)
                };
                changed = true;
                vec![]
            }
            rpc::END_CALL if self.peer(i).is_some() && req!(EndCallRequest).call_id == CALL => {
                let c = self.call.as_mut()?;
                c.state = Some(call::State::Ended(CallEnded {
                    reason: 1,
                    ended_at: time(0),
                    duration_seconds: None,
                }));
                c.caller_media = None;
                c.callee_media = None;
                changed = true;
                self.inbox = Default::default();
                vec![]
            }
            _ => return None,
        };
        if changed {
            let c = self.call.as_mut()?;
            c.revision += 1;
            for host in self.hosts.iter().filter_map(Weak::upgrade) {
                notices.push((
                    host,
                    Update {
                        change: Some(update::Change::CallChanged(CallChanged { call: Some(*c) })),
                    },
                ));
            }
        }
        Some(response)
    }
}

async fn serve(listener: TcpListener, i: usize, lab: Arc<Mutex<Lab>>) -> anyhow::Result<()> {
    let auth = mobile_acceptance::Authority::for_user(OWNER[i]);
    loop {
        let socket = listener.accept().await?.0;
        let mut security = support::server_security();
        if auth.active() {
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(auth.clone()));
        }
        let (lab, auth, mode) = (lab.clone(), auth.clone(), security.mode);
        tokio::spawn(async move {
            let handle = support::accept_with_security(socket, security, move |r, host| {
                let (lab, auth) = (lab.clone(), auth.clone());
                async move {
                    let mut notices = vec![];
                    let result = if mode == Mode::Returning
                        && r.method.starts_with("/tinkle.v1.CallsService/")
                    {
                        let mut lab = lab.lock().unwrap();
                        lab.hosts[i] = Arc::downgrade(&host);
                        let reply = lab.rpc(i, &r.method, &r.payload, &mut notices);
                        if let Some((label, _, _)) = tinkle_sdk_schema::methods::ALL_METHODS
                            .iter()
                            .find(|row| row.0 == r.method)
                        {
                            eprintln!("device={i} {label} accepted={}", reply.is_some());
                        }
                        match reply {
                            Some(bytes) => HandlerOutcome::Payload(bytes),
                            None => HandlerOutcome::error(
                                syntra_core::ErrorCode::PermissionDenied,
                                "fixture refused call operation",
                            ),
                        }
                    } else {
                        auth.reply(mode, &r.method, &r.payload)
                    };
                    for (host, u) in notices {
                        let _ = host
                            .notify(
                                prost_types::Any {
                                    type_url: tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),
                                    value: u.encode_to_vec(),
                                }
                                .encode_to_vec(),
                            )
                            .await;
                    }
                    let outcome = match result {
                        HandlerOutcome::Payload(b) => {
                            syntra_core::proto::rpc_result::Outcome::Payload(b)
                        }
                        HandlerOutcome::Error { code, message } => {
                            syntra_core::proto::rpc_result::Outcome::Error(
                                syntra_core::proto::RpcError {
                                    code: code as i32,
                                    message,
                                },
                            )
                        }
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            })
            .await;
            if let Ok(mut h) = handle {
                while !h.is_closed() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                let _ = h.shutdown_transport(Duration::from_secs(2)).await;
            }
        });
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let lab = Arc::new(Mutex::new(Lab {
        sessions: std::array::from_fn(|_| CallSession {
            call_id: CALL,
            generation: GENERATION,
            session_id: format!("{:032x}", rand::random::<u128>()),
        }),
        ..Default::default()
    }));
    let mut ports = vec![];
    for i in 0..3 {
        let l = TcpListener::bind("127.0.0.1:0").await?;
        ports.push(l.local_addr()?.port());
        tokio::spawn(serve(l, i, lab.clone()));
    }
    // Only public trust and ports enter the XCTest environment.
    println!(
        "{}",
        serde_json::json!({"ports":ports,"pin":support::trust().server_public_key})
    );
    std::future::pending().await
}
