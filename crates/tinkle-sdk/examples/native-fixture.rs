//! Host-only mobile test harness. Application traffic is encrypted Syntra TCP
//! using the published SDK. A separate loopback JSON control socket allocates
//! fixtures and reads request logs; it is never a client transport or SDK API.
#[path = "support/account_workflows.rs"]
mod account_workflows;
#[cfg(test)]
#[path = "support/account_workflows_probe.rs"]
mod account_workflows_probe;
#[path = "support/cloud_bootstrap.rs"]
mod cloud_bootstrap;
#[cfg(test)]
#[path = "support/cloud_probe.rs"]
mod cloud_probe;
#[path = "support/messages_display.rs"]
mod messages_display;
#[path = "support/mobile_acceptance.rs"]
mod mobile_acceptance;
#[path = "support/paired_owner.rs"]
mod paired_owner;
#[cfg(test)]
#[path = "support/paired_room_probe.rs"]
mod paired_room_probe;
#[path = "support/received_chat.rs"]
mod received_chat;
#[path = "support/room_call.rs"]
mod room_call;
#[path = "support/send_ownership.rs"]
mod send_ownership;
#[path = "support/visible_list.rs"]
mod visible_list;
use prost::Message;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use syntra_core::secure_channel::{
    generate_server_key, Carrier, Mode, Secret32, ServerConfig, VerifiedIdentity,
};
use syntra_net::AuthenticatorFactory;
use syntra_runtime::{
    AllowAnonymous, AuthError, Authenticator, ConnectionConfig, FnHandler, HandlerOutcome,
};
use tinkle_sdk_schema::proto::{
    target, ConfirmSessionRequest, ConfirmSessionResponse, GetHistoryRequest, GetHistoryResponse,
    GetSessionsResponse, KeepAliveRequest, KeepAliveResponse, ListMessageChangesRequest,
    ListMessageChangesResponse, RevokeSessionRequest, RevokeSessionResponse, Session, TargetChange,
    TargetChangeKind,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;

struct Gateway {
    account_workflows: Option<Arc<account_workflows::Fixture>>,
    cloud: Option<cloud_bootstrap::Link>,
    mobile: Option<mobile_acceptance::Authority>,
    retirement: Option<CancellationToken>,
    pair: Option<Arc<received_chat::Pair>>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
    stop: CancellationToken,
    log: Arc<Mutex<Value>>,
    /// Weak transport owners for opt-in presentation delivery; never prolong a closed connection.
    hosts: Arc<Mutex<Vec<std::sync::Weak<syntra_runtime::Host>>>>,
}

/// Fixed synthetic key matching the Rust ACTIVE fixture, not an account authority store.
struct SessionReviewKeys;

impl syntra_core::secure_channel::KeyStore for SessionReviewKeys {
    /// This opt-in projection fixture proves encrypted transport, not enrollment policy.
    fn lookup(
        &self,
        _: &syntra_core::secure_channel::Context,
    ) -> Result<Secret32, syntra_core::secure_channel::Error> {
        Ok(Secret32::new([0x22; 32]))
    }
}

impl Gateway {
    /// Stop admission and join every accepted socket/transport before replying.
    async fn shutdown(&mut self) -> anyhow::Result<()> {
        self.stop.cancel();
        (&mut self.task).await?
    }
}

impl Drop for Gateway {
    /// Retains transport cleanup ownership when a control waiter disappears.
    fn drop(&mut self) {
        // The task retains its connection joins if a control waiter is dropped.
        self.stop.cancel();
    }
}

/// Maps a decoded application target to the fixture's nonsecret log key.
fn key(target: &Option<tinkle_sdk_schema::proto::Target>) -> String {
    match target.as_ref().and_then(|t| t.kind) {
        Some(target::Kind::UserId(id)) => format!("target:user:{id}"),
        Some(target::Kind::ChatId(id)) => format!("target:room:{id}"),
        None => "invalid".into(),
    }
}

#[tokio::main]
/// Starts the loopback control listener and reports its bound port to the runner.
async fn main() -> anyhow::Result<()> {
    let port = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "48080".into())
        .parse::<u16>()?;
    let control = TcpListener::bind(("127.0.0.1", port)).await?;
    println!("{}", control.local_addr()?.port());
    serve_control(control).await
}

/// Serve independent control connections; one disconnected consumer is not fatal.
async fn serve_control(control: TcpListener) -> anyhow::Result<()> {
    let mut gateways: HashMap<u64, Gateway> = HashMap::new();
    let mut next_id = 0u64;
    loop {
        let Ok((stream, _)) = control.accept().await else {
            continue;
        };
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        if !matches!(
            tokio::time::timeout(Duration::from_secs(2), stream.read_line(&mut line)).await,
            Ok(Ok(count)) if count > 0
        ) {
            continue;
        }
        let Ok(request) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if gateways
            .get(&request["id"].as_u64().unwrap_or(0))
            .is_some_and(|g| g.account_workflows.is_some())
            && !account_workflows::valid_control(&request)
        {
            let reply = json!({"error":"invalid account workflows control"});
            deliver_reply(stream.get_mut(), &reply, None, &mut gateways).await;
            continue;
        }
        let mut created = None;
        let reply = match request["op"].as_str() {
            Some("create") => {
                if request.get("account_workflows").is_some()
                    && !account_workflows::valid_create(&request)
                {
                    let reply = json!({"error":"invalid account workflows fixture options"});
                    deliver_reply(stream.get_mut(), &reply, None, &mut gateways).await;
                    continue;
                }
                let account_workflows = (request["account_workflows"] == true)
                    .then(|| Arc::new(account_workflows::Fixture::default()));
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let port = listener.local_addr()?.port();
                // Explicit opt-in matches the Rust-validated enrollment vector.
                // Synthetic test key only; ordinary fixtures retain fresh random keys.
                let enrollment_review = request["enrollment_review"].as_bool() == Some(true);
                let lose_text_reply = request["lose_text_reply"] == true;
                let history_fixture = request["messages_display"] == true;
                // Returning is a separate explicit projection-test mode. It must not
                // weaken the Bootstrap-only restore-denial fixture's admission.
                let session_review = request["session_review"].as_bool() == Some(true);
                let mobile = (request["mobile_acceptance"].as_bool() == Some(true)
                    && !session_review
                    && !enrollment_review)
                    .then(|| {
                        mobile_acceptance::Authority::default()
                            .with_push_fixture(request["push_fixture"] == true)
                    });
                // Targeted revocation uses an explicit session-list fixture.
                let targeted_revocation =
                    session_review && request["targeted_revocation"].as_bool() == Some(true);
                let sessions = Arc::new(Mutex::new(if targeted_revocation {
                    [
                        ("22222222-2222-4222-8222-222222222222", true, false),
                        ("78e5c289-656b-4428-a091-2dddf6828465", false, true),
                        ("96007910-fd5b-4ef2-bf0c-2e4ae1d44b1b", false, true),
                    ]
                    .into_iter()
                    .map(|(id, current, unconfirmed)| Session {
                        id: id.into(),
                        device_model: "synthetic-revocation-device".into(),
                        app_build: "00042".into(),
                        current,
                        unconfirmed,
                        ..Default::default()
                    })
                    .collect::<Vec<_>>()
                } else {
                    vec![]
                }));
                let (private, public) = if enrollment_review || session_review {
                    (
                        Secret32::new([0x33; 32]),
                        [
                            0x7b, 0x0d, 0x47, 0xd9, 0x34, 0x27, 0xf8, 0x31, 0x11, 0x60, 0x78, 0x1c,
                            0x7c, 0x73, 0x3f, 0xd8, 0x9f, 0x88, 0x97, 0x0a, 0xef, 0x49, 0x0d, 0x8a,
                            0xa0, 0xee, 0x19, 0xa4, 0xcb, 0x8a, 0x1b, 0x14,
                        ],
                    )
                } else {
                    generate_server_key()?
                };
                let scope = if enrollment_review || session_review {
                    "fixture"
                } else {
                    "tinkle-mobile-fixture"
                };
                let log = Arc::new(Mutex::new(
                    json!({"requests": [], "history": [], "admissions": [], "confirmations": [], "revocations": [], "revocation_mutations": 0}),
                ));
                let same_owner = request["paired_owner"] == true && mobile.is_some();
                let paired_room = request["paired_room"] == true && mobile.is_some();
                let sends = mobile
                    .as_ref()
                    .and_then(|_| {
                        send_ownership::Fixture::new(
                            request["send_kind"].as_str()?,
                            request["send_reply"].as_str()?,
                            request["send_schedule"].as_str()?,
                        )
                    })
                    .map(Arc::new);
                let paired = same_owner
                    || paired_room
                    || sends.is_some()
                    || request["paired_list"] == true && mobile.is_some();
                let second = paired.then(if same_owner {
                    mobile_acceptance::Authority::second_device
                } else {
                    mobile_acceptance::Authority::paired_sender
                });
                let live_list = paired || request["visible_list"] == true;
                let pair = mobile
                    .clone()
                    .filter(|_| request["received_chat"] == true || live_list)
                    .map(|authority| received_chat::Pair::new(authority, public, port, live_list));
                let task_pair = pair.clone();
                let room = mobile
                    .as_ref()
                    .and_then(|_| {
                        if paired_room {
                            room_call::Room::paired(
                                request["room_call"].as_str()?,
                                request["lose_end_reply"] == true,
                            )
                        } else {
                            room_call::Room::new(request["room_call"].as_str()?)
                        }
                    })
                    .map(|r| Arc::new(Mutex::new(r)));
                let task_log = log.clone();
                let hosts = Arc::new(Mutex::new(Vec::new()));
                let task_hosts = hosts.clone();
                let deletions = request["deletions"].as_array().cloned().unwrap_or_default();
                let stop = CancellationToken::new();
                let (cloud_tx, mut transitions): (cloud_bootstrap::Link, _) =
                    tokio::sync::mpsc::channel(1);
                let cloud = (account_workflows.is_some()
                    || mobile.is_some() && request["cloud_bootstrap"] == true)
                    .then_some(cloud_tx);
                // A retirement fixture has exactly one enrollment and no other authority mode.
                let retirement = if request["remote_retirement"] == true {
                    if mobile.is_none()
                        || pair.is_some()
                        || cloud.is_some()
                        || room.is_some()
                        || history_fixture
                        || lose_text_reply
                        || request["push_fixture"] == true
                    {
                        let reply = json!({"error":"retirement requires a plain mobile fixture"});
                        deliver_reply(stream.get_mut(), &reply, None, &mut gateways).await;
                        continue;
                    }
                    log.lock().unwrap()["retirement"] =
                        json!({"committed":false,"disposition_attempts":0,"logout_attempts":0});
                    Some(stop.child_token())
                } else {
                    None
                };
                let task_retirement = retirement.clone();
                let mut rev = cloud.as_ref().map(|_| 1);
                let task_stop = stop.clone();
                let fixture_authority = mobile.clone();
                let task_account_workflows = account_workflows.clone();
                let task = tokio::spawn(async move {
                    let mut connections = tokio::task::JoinSet::new();
                    let mut result = Ok(());
                    let address = listener.local_addr()?;
                    let mut listener = Some(listener);
                    let mut generation_stop = task_stop.child_token();
                    let mut offline_since = None;
                    let mut connection_id = 0u64;
                    loop {
                        let accepted = tokio::select! {
                            biased;
                            _ = task_stop.cancelled() => break,
                            joined = connections.join_next(), if !connections.is_empty() => {
                                if let Some(joined) = joined {
                                    if let Err(error) = joined.map_err(anyhow::Error::from).and_then(|r| r) {
                                        result = Err(error);
                                    }
                                }
                                continue;
                            }
                            Some((transition,reply))=transitions.recv(), if rev.is_some()=>{
                                use cloud_bootstrap::Transition::*;
                                let state=match transition {
                                    Disconnect if (task_account_workflows.is_some() || rev==Some(1)) && listener.is_some()=>{
                                        // Refuse TCP before retiring live sockets. Accept-then-EOF is an
                                        // unverified secure handshake, not an offline endpoint.
                                        drop(listener.take());
                                        generation_stop.cancel();
                                        offline_since=Some(tokio::time::Instant::now());
                                        json!({"offline":true})
                                    }
                                    Advance if listener.is_none()=>{
                                        if connections.is_empty() && offline_since.is_some_and(|at| at.elapsed()>=Duration::from_secs(2)) {
                                            rev=Some(2);
                                            generation_stop=task_stop.child_token();
                                            listener=Some(TcpListener::bind(address).await?);
                                            json!({"rev":2})
                                        } else {json!({"draining":true})}
                                    }
                                    _=>json!({"error":"invalid cloud transition"}),
                                };
                                let _=reply.send(state);continue;
                            }
                            accepted = async {match &listener { Some(l)=>l.accept().await,None=>std::future::pending().await }} => accepted,
                        };
                        let Ok((socket, _)) = accepted else { break };
                        connection_id += 1;
                        let socket_id = connection_id;
                        let log = task_log.clone();
                        let deletions = deletions.clone();
                        let sessions = sessions.clone();
                        let hosts = task_hosts.clone();
                        let mobile = mobile.clone();
                        let pair = task_pair.clone();
                        // One address/pin for both installs. B enrolls first; only after its
                        // Returning socket exists can the runner launch A. Admission still
                        // requires the selected account's own activated key, handle and epoch.
                        let second_phase =
                            paired && pair.as_ref().unwrap().receiver_host.lock().unwrap().1 != 0;
                        let mobile = if second_phase { second.clone() } else { mobile };
                        let account_workflows = task_account_workflows.clone();
                        let mobile = account_workflows.as_ref().map(|f| f.authority()).or(mobile);
                        let account = mobile.as_ref().map(|a| a.account());
                        if paired {
                            visible_list::event(&log, json!({"accept":socket_id}));
                        }
                        let room = room.clone();
                        let sends = sends.clone();
                        let security = ServerConfig {
                            mode: if session_review || mobile.as_ref().is_some_and(|a| a.active()) {
                                Mode::Returning
                            } else {
                                Mode::Bootstrap
                            },
                            carrier: Carrier::Tcp,
                            server_key_id: 7,
                            scope: scope.as_bytes().to_vec(),
                            private_key: Secret32::new(*private.expose()),
                            store: if let Some(pair) = pair.as_ref().filter(|_| !paired) {
                                Some(pair.clone())
                            } else if let Some(authority) = mobile.as_ref() {
                                Some(Arc::new(authority.clone()))
                            } else if session_review {
                                Some(Arc::new(SessionReviewKeys))
                            } else {
                                None
                            },
                        };
                        let stop = match (&task_retirement, security.mode) {
                            (Some(returning_stop), Mode::Returning) => returning_stop.clone(),
                            _ => generation_stop.clone(),
                        };
                        let trace_retirement = task_retirement.is_some();
                        connections.spawn(async move {
                            let admission_log = log.clone();
                            let sender = Arc::new(std::sync::atomic::AtomicBool::new(false));
                            let (verified_sender, admission_pair) = (sender.clone(), pair.clone());
                            let admission_device = mobile.clone();
                            let factory: Arc<dyn AuthenticatorFactory> = Arc::new(move |identity: &VerifiedIdentity| -> Result<Arc<dyn Authenticator>, AuthError> {
                                 verified_sender.store(if paired {second_phase} else {admission_pair.as_ref().is_some_and(|p| p.is_sender(identity.context()))}, std::sync::atomic::Ordering::SeqCst);
                                  if paired { visible_list::event(&admission_log, json!({"identity":account,"socket":socket_id,"returning":identity.context().mode == Mode::Returning})); }
                                  if same_owner && second_phase && identity.context().mode == Mode::Returning {
                                      visible_list::event(&admission_log, json!({"independent_active_device":admission_pair.as_ref().unwrap().receiver.independent_active_device(admission_device.as_ref().unwrap()), "socket":socket_id}));
                                  }
                                 if live_list && identity.context().mode == Mode::Returning {
                                     visible_list::event(&admission_log, json!({"admit":socket_id, "sender":verified_sender.load(std::sync::atomic::Ordering::SeqCst)}));
                                 }
                                admission_log.lock().unwrap()["admissions"].as_array_mut().unwrap().push(json!(match identity.context().mode {
                                    Mode::Bootstrap => "bootstrap",
                                    Mode::Returning => "returning",
                                }));
                                Ok(Arc::new(AllowAnonymous))
                            });
                            let initialized = Arc::new(std::sync::atomic::AtomicBool::new(false));
                            let mode = security.mode;
                            let (rpc_pair, rpc_sender) = (pair.clone(), sender.clone());
                            let handler = FnHandler(move |method: String, payload: Vec<u8>, cancel| {
                                let log = log.clone();
                                let deletions = deletions.clone();
                                let initialized = initialized.clone();
                                let sessions = sessions.clone();
                                let mobile = mobile.clone();
                                let room = room.clone();
                                let sends = sends.clone();
                                let account_workflows = account_workflows.clone();
                                let (pair, sender) = (rpc_pair.clone(), rpc_sender.clone());
                                async move {
                                    if let Some(fixture) = account_workflows {
                                        return fixture.dispatch(mobile.as_ref().unwrap(), mode, socket_id, &initialized, &method, &payload, cancel).await;
                                    }
                                    let wrapped = method == "/tinkle.v1.ConnectionService/InitConnect";
                                    let (method, payload) = if wrapped {
                                        let Ok(request) = tinkle_sdk_schema::proto::InitConnectRequest::decode(payload.as_slice()) else { return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "invalid initialization") };
                                        let Some(info) = request.client else { return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "client labels required") };
                                        if [&info.device_model, &info.platform, &info.os_version, &info.app_version, &info.app_build].iter().any(|s| s.trim().is_empty()) { return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "client labels required"); }
                                        initialized.store(true, std::sync::atomic::Ordering::SeqCst);
                                        (request.method, request.payload.to_vec())
                                    } else {
                                        (method, payload)
                                    };
                                    if trace_retirement {
                                        use tinkle_sdk_schema::methods::{accountservice, authservice};
                                        let counter = match method.as_str() {
                                            accountservice::LOGOUT => Some("logout_attempts"),
                                            authservice::GET_ENROLLMENT_DISPOSITION => Some("disposition_attempts"),
                                            _ => None,
                                        };
                                        if let Some(counter) = counter {
                                            let mut log = log.lock().unwrap();
                                            let count = &mut log["retirement"][counter];
                                            *count = json!(count.as_u64().unwrap() + 1);
                                        }
                                        if method == authservice::GET_ENROLLMENT_DISPOSITION && !wrapped {
                                            return HandlerOutcome::error(syntra_core::ErrorCode::FailedPrecondition, "use a fresh disposition connection");
                                        }
                                    }
                                    if !initialized.load(std::sync::atomic::Ordering::SeqCst) { return HandlerOutcome::error(syntra_core::ErrorCode::FailedPrecondition, "initialize first"); }
                                    let result = if let Some(authority) = mobile {
                                        if paired && mode == Mode::Bootstrap {
                                            let name = tinkle_sdk_schema::methods::ALL_METHODS.iter().find(|e| e.0 == method).map_or("unknown", |e| e.0.rsplit('/').next().unwrap());
                                            visible_list::event(&log,json!({"bootstrap_rpc":name,"socket":socket_id}));
                                        }
                                        let send_attempt = if lose_text_reply && method == tinkle_sdk_schema::methods::messagesservice::SEND_MESSAGE {
                                            let mut trace = log.lock().unwrap();
                                            let n = trace["text_attempts"].as_u64().unwrap_or(0) + 1;
                                            trace["text_attempts"] = json!(n);
                                            n
                                        } else { 0 };
                                        let outcome = if history_fixture {
                                            messages_display::reply(&authority, mode, &method, &payload, &log)
                                        } else if let Some(rev) = rev {
                                            cloud_bootstrap::reply(rev, &authority, mode, &method, &payload, &log)
                                        } else if let Some(pair) = pair.filter(|_| mode == Mode::Returning) {
                                            if live_list && method != tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE {
                                                let name = tinkle_sdk_schema::methods::ALL_METHODS.iter().find(|e| e.0 == method).map_or("unknown", |e| e.0.rsplit('/').next().unwrap());
                                                visible_list::event(&log,json!({"rpc":name,"socket":socket_id,"sender":sender.load(std::sync::atomic::Ordering::SeqCst)}));
                                            }
                                              if let Some(sends) = sends {
                                                  sends.reply(&authority, &pair, (&method, &payload), socket_id, &log, cancel).await
                                              } else if paired_room {
                                                  if let Some(room) = room {
                                                      room_call::paired_reply(&room, &pair, room_call::Dispatch {method:&method,bytes:&payload,actor:authority.account(),socket:socket_id}, &log, cancel).await.unwrap_or_else(||authority.reply(mode,&method,&payload))
                                                  } else { HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument,"missing paired room") }
                                              } else if same_owner {
                                                 pair.owner_reply(&authority,&method,&payload,&log,socket_id,second_phase).await
                                             } else if sender.load(std::sync::atomic::Ordering::SeqCst) {
                                                 pair.sender_reply(&method,&payload,&log,paired.then_some(&authority)).await.unwrap_or_else(|| HandlerOutcome::error(syntra_core::ErrorCode::PermissionDenied,"not a sender operation"))
                                            } else if live_list {
                                                pair.list_reply(&method,&payload,&log,socket_id).unwrap_or_else(||cloud_bootstrap::reply(1,&authority,mode,&method,&payload,&log))
                                            } else { pair.receiver_read(&method,&payload).unwrap_or_else(||authority.reply(mode,&method,&payload)) }
                                        } else if let Some(room) = room.filter(|_| mode == Mode::Returning) {
                                            let outcome = room.lock().unwrap().reply(&method, &payload, &log);
                                            outcome.unwrap_or_else(|| authority.reply(mode, &method, &payload))
                                        } else { authority.reply(mode, &method, &payload) };
                                        if matches!(outcome, HandlerOutcome::Payload(_)) {
                                            let mut log = log.lock().unwrap();
                                            log["requests"].as_array_mut().unwrap().push(json!(method));
                                        }
                                        // The harness observes the committed row then kills the sender before this reply.
                                        if send_attempt == 1 { tokio::time::sleep(Duration::from_secs(60)).await; }
                                        outcome
                                    } else { match method.as_str() {
                                        // Synthetic replies exercise the real native projection only;
                                        // no account membership or review eligibility is modeled.
                                        tinkle_sdk_schema::methods::accountservice::CONFIRM_SESSION if session_review => {
                                            let Ok(req) = ConfirmSessionRequest::decode(payload.as_slice()) else {
                                                return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "bad fixture confirmation");
                                            };
                                            log.lock().unwrap()["confirmations"].as_array_mut().unwrap().push(json!(req.session_id));
                                            match req.session_id.as_str() {
                                                "78e5c289-656b-4428-a091-2dddf6828465" => HandlerOutcome::Payload(ConfirmSessionResponse {
                                                    session: Some(Session {
                                                        id: req.session_id, device_model: "projection-device".into(),
                                                        platform: "android-fixture".into(), system_version: "36-fixture".into(),
                                                        app_version: "9.8.7-fixture".into(), app_build: "00042".into(),
                                                        created_date: i64::MAX - 1, active_date: i64::MAX,
                                                        ip: "192.0.2.42".into(), country: "ZZ".into(), region: "projection-region".into(),
                                                        current: false, unconfirmed: false,
                                                    }),
                                                    updates: vec![],
                                                }.encode_to_vec()),
                                                "96007910-fd5b-4ef2-bf0c-2e4ae1d44b1b" => HandlerOutcome::error(syntra_core::ErrorCode::PermissionDenied, "synthetic fixture confirmation denied"),
                                                _ => HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "unknown fixture session"),
                                            }
                                        }
                                        tinkle_sdk_schema::methods::accountservice::GET_SESSIONS if session_review => {
                                            HandlerOutcome::Payload(GetSessionsResponse { sessions: sessions.lock().unwrap().clone() }.encode_to_vec())
                                        }
                                        // Synthetic list mutation for SDK response-loss/no-replay coverage,
                                        // not authority proof: no enrollment retirement or closure is modeled.
                                        tinkle_sdk_schema::methods::accountservice::REVOKE_SESSION if targeted_revocation => {
                                            let Ok(req) = RevokeSessionRequest::decode(payload.as_slice()) else {
                                                return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "bad fixture revocation");
                                            };
                                            if req.session_id != "78e5c289-656b-4428-a091-2dddf6828465" {
                                                return HandlerOutcome::error(syntra_core::ErrorCode::NotFound, "unknown fixture revocation target");
                                            }
                                            let mut log = log.lock().unwrap();
                                            let executions = log["revocations"].as_array_mut().unwrap();
                                            if executions.len() >= 8 {
                                                return HandlerOutcome::error(syntra_core::ErrorCode::ResourceExhausted, "fixture revocation limit");
                                            }
                                            executions.push(json!(req.session_id));
                                            let mut sessions = sessions.lock().unwrap();
                                            let before = sessions.len();
                                            sessions.retain(|session| session.id != req.session_id);
                                            let revoked = before != sessions.len();
                                            if revoked {
                                                log["revocation_mutations"] = json!(log["revocation_mutations"].as_u64().unwrap() + 1);
                                            }
                                            HandlerOutcome::Payload(RevokeSessionResponse { revoked, updates: vec![] }.encode_to_vec())
                                        }
                                        tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE if session_review => {
                                            let Ok(req) = KeepAliveRequest::decode(payload.as_slice()) else {
                                                return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "bad fixture keepalive");
                                            };
                                            HandlerOutcome::Payload(KeepAliveResponse { sequence: req.sequence }.encode_to_vec())
                                        }
                                        "/tinkle.v1.MessagesService/ListMessageChanges" => {
                                            let Ok(req) = ListMessageChangesRequest::decode(&*payload) else { return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "bad fixture request") };
                                            let target_key = key(&req.target);
                                            let (kind, id) = match req.target.and_then(|t| t.kind) {
                                                Some(target::Kind::UserId(id)) => ("user", id),
                                                Some(target::Kind::ChatId(id)) => ("room", id),
                                                None => return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "missing target"),
                                            };
                                            log.lock().unwrap()["requests"].as_array_mut().unwrap().push(json!({"target_kind":kind,"target_id":id,"after_accept_seq":req.after_accept_seq}));
                                            let deletion = req.after_accept_seq == 0 && deletions.iter().any(|d| d.as_str() == Some(&target_key));
                                            HandlerOutcome::Payload(ListMessageChangesResponse {
                                                changes: if deletion { vec![TargetChange { message_id:101, kind: TargetChangeKind::Deleted as i32, message:None, accept_seq:1, ..Default::default() }] } else { vec![] },
                                                more_available: Some(false), last_accept_seq: if deletion {1} else {req.after_accept_seq},
                                            }.encode_to_vec())
                                        }
                                        "/tinkle.v1.MessagesService/GetHistory" => {
                                            let Ok(req) = GetHistoryRequest::decode(&*payload) else { return HandlerOutcome::error(syntra_core::ErrorCode::InvalidArgument, "bad fixture request") };
                                            log.lock().unwrap()["history"].as_array_mut().unwrap().push(json!(key(&req.target)));
                                            HandlerOutcome::Payload(GetHistoryResponse { more_available:Some(false), ..Default::default() }.encode_to_vec())
                                        }
                                        _ => HandlerOutcome::error(syntra_core::ErrorCode::Unimplemented, "fixture method unavailable"),
                                    }};
                                    match result {
                                        HandlerOutcome::Payload(payload) if wrapped => HandlerOutcome::Payload(tinkle_sdk_schema::proto::InitConnectResponse { payload: payload.into() }.encode_to_vec()),
                                        other => other,
                                    }
                                }
                            });
                            // The pinned accept API owns partial I/O inline until ready;
                            // cancelling it drops the socket before any pump is handed off.
                            let accepted = tokio::select! {
                                biased;
                                _ = stop.cancelled() => return Ok(()),
                                accepted = syntra_net::tcp::accept_stream(socket, &security, factory, Arc::new(handler), ConnectionConfig::default(), Default::default()) => accepted,
                            };
                            if let Ok(mut handle) = accepted {
                                if let Some(pair) = pair.filter(|_| mode == Mode::Returning) {
                                    if !sender.load(std::sync::atomic::Ordering::SeqCst) {
                                        *pair.receiver_host.lock().unwrap() = (Arc::downgrade(&handle.host),socket_id);
                                    } else if same_owner {
                                        *pair.second_host.lock().unwrap() = (Arc::downgrade(&handle.host),socket_id);
                                    }
                                }
                                {
                                    let mut hosts=hosts.lock().unwrap();
                                    hosts.retain(|h: &std::sync::Weak<syntra_runtime::Host>|h.strong_count()>0);
                                    // The control hook is a bounded test observation, not server admission.
                                    if hosts.len()<16 {hosts.push(Arc::downgrade(&handle.host));}
                                }
                                while !handle.is_closed() {
                                    tokio::select! {
                                        _ = stop.cancelled() => break,
                                        _ = tokio::time::sleep(Duration::from_millis(10)) => {}
                                    }
                                }
                                // An expired wait retains the same owner/budget, never
                                // permission to abort its carrier cleanup task.
                                while handle.shutdown_transport(syntra_net::Limits::default().close_timeout).await?
                                    != syntra_net::pump::TransportShutdown::Complete
                                {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                            }
                            Ok(())
                        });
                    }
                    drop(listener);
                    task_stop.cancel();
                    while let Some(joined) = connections.join_next().await {
                        if let Err(error) = joined.map_err(anyhow::Error::from).and_then(|r| r) {
                            result = Err(error);
                        }
                    }
                    result
                });
                next_id += 1;
                gateways.insert(
                    next_id,
                    Gateway {
                        account_workflows,
                        cloud,
                        mobile: fixture_authority,
                        retirement,
                        pair: pair.filter(|_| !paired), // no reference control client in the paired lane
                        task,
                        stop,
                        log,
                        hosts,
                    },
                );
                created = Some(next_id);
                json!({"id": next_id, "port": port, "pin": public})
            }
            Some(
                op @ ("cloud_disconnect"
                | "cloud_advance"
                | "account_workflows_offline"
                | "account_workflows_online"),
            ) => {
                match gateways
                    .get(&request["id"].as_u64().unwrap_or(0))
                    .filter(|g| {
                        !op.starts_with("account_workflows_")
                            || g.account_workflows.is_some()
                                && account_workflows::simple_control(&request)
                    })
                    .and_then(|g| g.cloud.as_ref())
                {
                    Some(link) => {
                        use cloud_bootstrap::Transition::*;
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        let _ = link
                            .send((
                                if matches!(op, "cloud_disconnect" | "account_workflows_offline") {
                                    Disconnect
                                } else {
                                    Advance
                                },
                                tx,
                            ))
                            .await;
                        rx.await
                            .unwrap_or_else(|_| json!({"error":"gateway closed"}))
                    }
                    None => json!({"error":"not a cloud fixture"}),
                }
            }
            Some("reference_remove") => {
                match gateways
                    .get(&request["id"].as_u64().unwrap_or(0))
                    .and_then(|g| g.pair.as_ref())
                {
                    Some(pair) => json!({"removed":pair.remove().await.ok()}),
                    None => json!({"error":"not a received chat fixture"}),
                }
            }
            Some("reference_send") => {
                let pair = gateways
                    .get(&request["id"].as_u64().unwrap_or(0))
                    .and_then(|g| g.pair.as_ref());
                match (pair, request["text"].as_str()) {
                    (Some(pair), Some(text)) => json!({"sent":pair.send(text).await.ok()}),
                    _ => json!({"error":"not a received chat fixture"}),
                }
            }
            Some("reaction_effect") => {
                let Some(gateway) = gateways.get(&request["id"].as_u64().unwrap_or(0)) else {
                    continue;
                };
                let hosts: Vec<_> = gateway
                    .hosts
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(std::sync::Weak::upgrade)
                    .collect();
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_secs() as i64;
                let hint = tinkle_sdk_schema::proto::MessageChanged {
                    target: Some(tinkle_sdk_schema::proto::Target {
                        kind: Some(target::Kind::UserId(7)),
                    }),
                    message_id: 11,
                    body_revision: 3,
                    change_kind: TargetChangeKind::Reaction as i32,
                    reaction_effect: Some(tinkle_sdk_schema::proto::ReactionEffect {
                        actor_id: 42,
                        operation_id: "33333333-3333-4333-8333-333333333333".into(),
                        expires_at: Some(prost_types::Timestamp {
                            seconds: now + 4,
                            nanos: 0,
                        }),
                        reactions: vec![tinkle_sdk_schema::proto::Reaction {
                            emoticon: "x".into(),
                            custom_emoji_id: 77,
                            asset_version: Some(4),
                        }],
                    }),
                    ..Default::default()
                };
                let bytes = prost_types::Any {
                    type_url: "type.googleapis.com/tinkle.v1.MessageChanged".into(),
                    value: hint.encode_to_vec(),
                }
                .encode_to_vec();
                let mut notified = 0;
                for host in hosts {
                    for _ in 0..2 {
                        if host.notify(bytes.clone()).await.is_ok() {
                            notified += 1;
                        }
                    }
                }
                json!({"notified":notified})
            }
            Some(op) if op.starts_with("account_workflows_") => {
                match gateways.get(&request["id"].as_u64().unwrap_or(0)) {
                    Some(gateway) => match &gateway.account_workflows {
                        Some(fixture) => fixture.control(&request, &gateway.hosts).await,
                        None => json!({"error":"not an account workflows fixture"}),
                    },
                    None => json!({"error":"unknown fixture"}),
                }
            }
            Some("requests") => gateways
                .get(&request["id"].as_u64().unwrap_or(0))
                .map(|g| {
                    let mut log = g.log.lock().unwrap().clone();
                    if let Some(fixture) = &g.account_workflows {
                        log["account_workflows"] = fixture.snapshot();
                    }
                    log
                })
                .unwrap_or_else(|| json!({"error":"unknown fixture"})),
            Some("expect_restore") => match gateways
                .get(&request["id"].as_u64().unwrap_or(0))
                .filter(|gateway| gateway.retirement.is_none())
                .and_then(|gateway| {
                    gateway
                        .account_workflows
                        .as_ref()
                        .map(|f| f.authority())
                        .or_else(|| gateway.mobile.clone())
                }) {
                Some(authority) => {
                    authority.expect_disposition_probe();
                    json!({"armed":true})
                }
                None => json!({"error":"not a mobile fixture"}),
            },
            Some("retire_enrollment") => match gateways
                .get(&request["id"].as_u64().unwrap_or(0))
                .and_then(|g| Some((g.mobile.as_ref()?, g.retirement.as_ref()?, &g.log)))
            {
                Some((authority, stop, log)) => {
                    let mut trace = log.lock().unwrap();
                    if !trace["admissions"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|mode| mode == "returning")
                        || !authority.retire_current()
                    {
                        json!({"error":"no admitted active enrollment"})
                    } else {
                        // Commit the exact tombstone before the old socket can trigger observation.
                        trace["retirement"]["committed"] = json!(true);
                        stop.cancel();
                        json!({"retired":true})
                    }
                }
                None => json!({"error":"not a retirement fixture"}),
            },
            Some("close") => {
                if let Some(mut gateway) = gateways.remove(&request["id"].as_u64().unwrap_or(0)) {
                    if gateway.shutdown().await.is_err() {
                        continue;
                    }
                }
                json!({"closed":true})
            }
            _ => json!({"error":"unknown operation"}),
        };
        deliver_reply(stream.get_mut(), &reply, created, &mut gateways).await;
    }
}

/// A failed control delivery owns cleanup of any fixture it just allocated.
async fn deliver_reply(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    reply: &Value,
    created: Option<u64>,
    gateways: &mut HashMap<u64, Gateway>,
) {
    if !matches!(
        tokio::time::timeout(
            Duration::from_secs(2),
            stream.write_all(format!("{reply}\n").as_bytes())
        )
        .await,
        Ok(Ok(()))
    ) {
        if let Some(mut gateway) = created.and_then(|id| gateways.remove(&id)) {
            let _ = gateway.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinkle_sdk::{SecretBlob, SecureEnrollmentStore, SecureStoreError, SecureWrite};
    use tokio::{io::AsyncReadExt, net::TcpStream};

    /// Keep one operation across client restarts, failing selected writes before publication.
    #[derive(Default)]
    struct InterruptedStore {
        record: Mutex<Option<(String, SecureWrite, SecretBlob)>>,
        fail_next: Mutex<Option<SecureWrite>>,
    }

    impl InterruptedStore {
        /// Check publication without printing the operation or protected record on failure.
        fn assert_candidate(&self, id: &str, previous: &SecretBlob) {
            let stored = self.record.lock().unwrap();
            let (operation, kind, blob) = stored.as_ref().expect("missing enrollment record");
            assert!(operation == id);
            assert_eq!(*kind, SecureWrite::Candidate);
            assert!(!blob.expose_secret().is_empty());
            assert!(blob.expose_secret() != previous.expose_secret());
        }
    }

    #[async_trait::async_trait]
    impl SecureEnrollmentStore for InterruptedStore {
        async fn clear(&self) -> Result<(), SecureStoreError> {
            self.record.lock().unwrap().take();
            Ok(())
        }

        async fn commit(
            &self,
            kind: SecureWrite,
            id: &str,
            record: &SecretBlob,
        ) -> Result<(), SecureStoreError> {
            if self.fail_next.lock().unwrap().take() == Some(kind) {
                return Err(SecureStoreError);
            }
            *self.record.lock().unwrap() = Some((
                id.into(),
                kind,
                SecretBlob::new(record.expose_secret().to_vec()),
            ));
            Ok(())
        }

        async fn load_operation(&self, id: &str) -> Result<Option<SecretBlob>, SecureStoreError> {
            Ok(self
                .record
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(stored, _, _)| stored == id)
                .map(|(_, _, record)| SecretBlob::new(record.expose_secret().to_vec())))
        }

        async fn load_active(&self) -> Result<Option<SecretBlob>, SecureStoreError> {
            Ok(self
                .record
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(_, kind, _)| *kind == SecureWrite::Active)
                .map(|(_, _, record)| SecretBlob::new(record.expose_secret().to_vec())))
        }
    }

    #[tokio::test]
    async fn encrypted_resume_enrollment_before_and_after_activation() -> anyhow::Result<()> {
        for cloud in [false, true] {
            verify_enrollment_recovery(cloud).await?;
        }
        Ok(())
    }

    async fn verify_enrollment_recovery(cloud: bool) -> anyhow::Result<()> {
        use tinkle_sdk::{SignInDetails, TinkleError};
        use tinkle_sdk_schema::{
            methods::authservice,
            proto::{DeviceEnrollmentState, SendCodeRequest},
        };

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(serve_control(listener));
        let result = tokio::time::timeout(Duration::from_secs(20), async {
            let fixture = control(
                address,
                json!({"op":"create","mobile_acceptance":true,"cloud_bootstrap":cloud}),
            )
            .await;
            let ctl = |op| control(address, json!({"op":op,"id":fixture["id"]}));
            let dir = tempfile::tempdir()?;
            let restart = || cloud_probe::sqlite_client(&fixture, &dir.path().join("cache.sqlite"));
            let store = Arc::new(InterruptedStore::default());
            let id = {
                let client = restart()?;
                client.connect().await?;
                let phone = String::from("+12025550147");
                let code = client
                    .auth()
                    .send_code(SendCodeRequest {
                        phone_number: phone.clone(),
                        lang_code: "en".into(),
                    })
                    .await?;
                let op = client.prepare_enrollment(store.clone()).await?;
                let details = SignInDetails::new(phone, "123456".into(), code.verification_id)?;
                *store.fail_next.lock().unwrap() = Some(SecureWrite::Candidate);
                assert!(matches!(
                    client.auth().sign_in(details, &op).await,
                    Err(TinkleError::SecureStore)
                ));
                client.close().await;
                op.operation_id().to_owned()
            };
            let mut expected = {
                let client = restart()?;
                let op = client.load_enrollment_operation(store.clone(), &id).await?;
                let pending = store.load_operation(&id).await?.unwrap();
                let staged = client.auth().resume_enrollment(&op).await?;
                assert_eq!(staged.status().state, DeviceEnrollmentState::Staged as i32);
                store.assert_candidate(&id, &pending);
                *store.fail_next.lock().unwrap() = Some(SecureWrite::Active);
                assert!(matches!(
                    client.auth().activate_enrollment(&staged).await,
                    Err(TinkleError::SecureStore)
                ));
                client.close().await;
                staged.status().clone()
            };
            assert!(store.load_active().await?.is_none());
            assert_eq!(ctl("expect_restore").await["armed"], true);
            let client = restart()?;
            let op = client.load_enrollment_operation(store.clone(), &id).await?;
            let previous = store.load_operation(&id).await?.unwrap();
            let recovered = client.auth().resume_enrollment(&op).await?;
            expected.state = DeviceEnrollmentState::Active as i32;
            assert!(recovered.status() == &expected);
            store.assert_candidate(&id, &previous);
            assert!(store.load_active().await?.is_none());
            assert!(client.auth().activate_enrollment(&recovered).await? == expected);
            client.account().get_sessions().await?;
            client.close().await;
            let trace = ctl("requests").await;
            if cloud {
                let events = trace["cloud"].as_array().unwrap();
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| event["name"] == "ResumeEnrollment"
                            && event["ok"] == true
                            && event["returning"] == false)
                        .count(),
                    2
                );
            }
            assert!(
                trace["admissions"]
                    == json!([
                        "bootstrap",
                        "bootstrap",
                        "bootstrap",
                        "bootstrap",
                        "bootstrap",
                        "bootstrap",
                        "returning"
                    ])
            );
            assert!(trace["requests"].as_array().unwrap().starts_with(&[
                json!(authservice::SEND_CODE),
                json!(authservice::SIGN_IN),
                json!(authservice::RESUME_ENROLLMENT),
                json!(authservice::ACTIVATE_ENROLLMENT),
                json!(authservice::RESUME_ENROLLMENT),
                json!(authservice::ACTIVATE_ENROLLMENT),
            ]));
            assert_eq!(ctl("close").await["closed"], true);
            anyhow::Ok(())
        })
        .await;
        server.abort();
        let _ = server.await;
        result?
    }

    #[tokio::test]
    async fn remote_retirement_uses_verified_disposition_after_socket_loss() -> anyhow::Result<()> {
        use tinkle_sdk::{
            EnrollmentObservation, SessionAuthorization, SessionCleanup, SessionSignOutReason,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(serve_control(listener));
        let result = tokio::time::timeout(Duration::from_secs(20), async {
            let plain = control(address, json!({"op":"create","mobile_acceptance":true})).await;
            let fixture = control(
                address,
                json!({"op":"create","mobile_acceptance":true,"remote_retirement":true}),
            )
            .await;
            let ctl = |op| control(address, json!({"op":op,"id":fixture["id"]}));
            assert!(ctl("retire_enrollment").await["error"].is_string());
            assert!(ctl("expect_restore").await["error"].is_string());

            let dir = tempfile::tempdir()?;
            let client = cloud_probe::sqlite_client(&fixture, &dir.path().join("cache.sqlite"))?;
            cloud_probe::enroll_as(&client, dir.path(), "+12025550147").await?;
            client.start_foreground_sync().await?;
            client.account().get_sessions().await?;
            let state = client.subscribe_session_state().await?;
            assert_eq!(
                state.next().await.unwrap().status.authorization,
                SessionAuthorization::Active
            );
            assert_eq!(ctl("retire_enrollment").await, json!({"retired":true}));
            assert!(ctl("retire_enrollment").await["error"].is_string());
            while let Some(observed) = state.next().await {
                if observed.status.cleanup == SessionCleanup::Complete {
                    assert_eq!(observed.reason, Some(SessionSignOutReason::SessionRetired));
                    assert_eq!(
                        observed.status.authorization,
                        SessionAuthorization::SignedOut
                    );
                    assert_eq!(
                        observed.status.enrollment_observation,
                        EnrollmentObservation::Retired
                    );
                    break;
                }
            }
            state.stop();
            assert_eq!(
                client.session_status().await.cleanup,
                SessionCleanup::Complete
            );
            client.close().await;

            let trace = ctl("requests").await;
            assert_eq!(
                trace["retirement"],
                json!({"committed":true,"disposition_attempts":1,"logout_attempts":0})
            );
            assert!(trace["requests"].as_array().unwrap().contains(&json!(
                tinkle_sdk_schema::methods::authservice::GET_ENROLLMENT_DISPOSITION
            )));
            assert_eq!(ctl("close").await, json!({"closed":true}));
            let plain_ctl = |op| control(address, json!({"op":op,"id":plain["id"]}));
            assert!(plain_ctl("retire_enrollment").await["error"].is_string());
            assert!(plain_ctl("requests").await.get("retirement").is_none());
            assert_eq!(plain_ctl("close").await, json!({"closed":true}));
            anyhow::Ok(())
        })
        .await;
        server.abort();
        let _ = server.await;
        result?
    }

    #[tokio::test]
    async fn paired_list_has_no_control_sender() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_control(listener));
        let f = control(
            address,
            json!({"op":"create", "mobile_acceptance":true, "paired_list":true}),
        )
        .await;
        for op in ["reference_send", "reference_remove"] {
            let reply = control(
                address,
                json!({"op":op,"id":f["id"],"text":"Reference negative"}),
            )
            .await;
            assert!(reply["error"].is_string());
        }
        let trace = control(address, json!({"op":"requests","id":f["id"]})).await;
        assert_eq!(trace["admissions"], json!([]));
        assert_eq!(
            control(address, json!({"op":"close","id":f["id"]})).await["closed"],
            true
        );
        server.abort();
        let _ = server.await;
    }

    /// Exchanges one control message with an independently bound fixture server.
    pub(super) async fn control(address: std::net::SocketAddr, request: Value) -> Value {
        let mut stream = BufReader::new(TcpStream::connect(address).await.unwrap());
        stream
            .get_mut()
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let mut reply = String::new();
        stream.read_line(&mut reply).await.unwrap();
        serde_json::from_str(&reply).unwrap()
    }

    #[tokio::test]
    /// Synthetic Returning replies test transport/projection only, not account authority policy.
    async fn session_review_projects_confirmation_and_returns_typed_denial() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(serve_control(listener));
            let fixture = control(address, json!({"op":"create", "session_review":true})).await;
            let mut config = tinkle_sdk::ClientConfig::new(
                "127.0.0.1",
                tinkle_sdk::ClientInfo::new(
                    "fixture".into(),
                    "test".into(),
                    "1".into(),
                    "1".into(),
                    "0001".into(),
                    Default::default(),
                )
                .unwrap(),
            );
            config.primary_port = fixture["port"].as_u64().unwrap().try_into().unwrap();
            config.fallback_port = None;
            // These synthetic ACTIVE values match the Rust-owned enrollment vector.
            let status = tinkle_sdk_schema::proto::DeviceEnrollmentStatus {
                operation_id: "11111111-1111-4111-8111-111111111111".into(),
                session_id: "22222222-2222-4222-8222-222222222222".into(),
                handle: vec![8; 8].into(),
                enrollment_epoch: 1,
                account_auth_epoch: 1,
                user_id: 42,
                scope: tinkle_sdk_schema::proto::DeviceKeyScope::Account as i32,
                state: tinkle_sdk_schema::proto::DeviceEnrollmentState::Active as i32,
                expires_at: Some(prost_types::Timestamp {
                    seconds: 253_402_300_799,
                    nanos: 0,
                }),
            };
            let client = tinkle_sdk::Client::new(
                config,
                tinkle_sdk::TrustSource::Returning {
                    trust: tinkle_sdk::ServerTrust {
                        server_public_key: serde_json::from_value(fixture["pin"].clone()).unwrap(),
                        server_key_id: 7,
                        scope: "fixture".into(),
                    },
                    enrollment: tinkle_sdk::Enrollment::from_active_status([0x22; 32], &status)
                        .unwrap(),
                },
                tinkle_sdk::InMemoryCursorStore::new(),
            );
            client
                .connect()
                .await
                .expect("session-review fixture must admit synthetic Returning");
            let id = "78e5c289-656b-4428-a091-2dddf6828465";
            let session = client.account().confirm_session(id).await.unwrap();
            assert_eq!(session.id, id);
            assert_eq!(session.device_model, "projection-device");
            assert_eq!(session.platform, "android-fixture");
            assert_eq!(session.system_version, "36-fixture");
            assert_eq!(session.app_version, "9.8.7-fixture");
            assert_eq!(session.app_build, "00042");
            assert_eq!(session.created_date, i64::MAX - 1);
            assert_eq!(session.active_date, i64::MAX);
            assert_eq!(session.ip, "192.0.2.42");
            assert_eq!(session.country, "ZZ");
            assert_eq!(session.region, "projection-region");
            assert!(!session.current && !session.unconfirmed);
            let denied = "96007910-fd5b-4ef2-bf0c-2e4ae1d44b1b";
            let error = client.account().confirm_session(denied).await.unwrap_err();
            assert!(matches!(error, tinkle_sdk::TinkleError::Syntra(error)
                if error.code() == syntra_core::ErrorCode::PermissionDenied));
            let log = control(address, json!({"op":"requests", "id":fixture["id"]})).await;
            assert_eq!(log["confirmations"], json!([id, denied]));
            assert_eq!(log["admissions"], json!(["returning"]));
            client.close().await;
            control(address, json!({"op":"close", "id":fixture["id"]})).await;
            server.abort();
            let _ = server.await;
        })
        .await
        .expect("synthetic session-review fixture timed out");
    }

    #[tokio::test]
    /// Confirms verified admissions distinguish Bootstrap from a valid Returning credential.
    async fn enrollment_review_admits_bootstrap_but_rejects_returning() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(serve_control(listener));
            let fixture = control(address, json!({"op":"create", "enrollment_review":true})).await;
            let trust = tinkle_sdk::ServerTrust {
                server_public_key: serde_json::from_value(fixture["pin"].clone()).unwrap(),
                server_key_id: 7,
                scope: "fixture".into(),
            };
            let mut config = tinkle_sdk::ClientConfig::new(
                "127.0.0.1",
                tinkle_sdk::ClientInfo::new(
                    "fixture".into(),
                    "test".into(),
                    "1".into(),
                    "1".into(),
                    "1".into(),
                    Default::default(),
                )
                .unwrap(),
            );
            config.primary_port = fixture["port"].as_u64().unwrap().try_into().unwrap();
            config.fallback_port = None;
            let bootstrap = tinkle_sdk::Client::new(
                config.clone(),
                tinkle_sdk::TrustSource::Bootstrap(trust.clone()),
                tinkle_sdk::InMemoryCursorStore::new(),
            );
            bootstrap.connect().await.unwrap();
            // Await a real RPC so the server's verified-identity callback has run.
            assert!(bootstrap
                .auth()
                .send_code(tinkle_sdk_schema::proto::SendCodeRequest {
                    phone_number: "+14155550123".into(),
                    lang_code: "en".into(),
                })
                .await
                .is_err());
            let status = tinkle_sdk_schema::proto::DeviceEnrollmentStatus {
                operation_id: "11111111-1111-4111-8111-111111111111".into(),
                session_id: "22222222-2222-4222-8222-222222222222".into(),
                handle: vec![8; 8].into(),
                enrollment_epoch: 1,
                account_auth_epoch: 1,
                user_id: 42,
                scope: tinkle_sdk_schema::proto::DeviceKeyScope::Account as i32,
                state: tinkle_sdk_schema::proto::DeviceEnrollmentState::Active as i32,
                expires_at: Some(prost_types::Timestamp {
                    seconds: 253_402_300_799,
                    nanos: 0,
                }),
            };
            let returning = tinkle_sdk::Client::new(
                config,
                tinkle_sdk::TrustSource::Returning {
                    trust,
                    enrollment: tinkle_sdk::Enrollment::from_active_status([0x22; 32], &status)
                        .unwrap(),
                },
                tinkle_sdk::InMemoryCursorStore::new(),
            );
            assert!(
                returning.connect().await.is_err(),
                "Bootstrap-only fixture must reject a retained Returning source"
            );
            assert_eq!(
                control(address, json!({"op":"requests", "id":fixture["id"]})).await["admissions"],
                json!(["bootstrap"])
            );
            returning.stop().await;
            bootstrap.stop().await;
            control(address, json!({"op":"close", "id":fixture["id"]})).await;
            server.abort();
            let _ = server.await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    /// Closing a gateway joins both established transports and incomplete handshakes.
    async fn close_joins_live_transport_and_stalled_socket() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(serve_control(listener));
            let fixture = control(address, json!({"op":"create"})).await;
            let port = fixture["port"].as_u64().unwrap() as u16;
            let mut stalled = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let info = tinkle_sdk::ClientInfo::new(
                "fixture".into(),
                "test".into(),
                "1".into(),
                "1".into(),
                "1".into(),
                Default::default(),
            )
            .unwrap();
            let mut config = tinkle_sdk::ClientConfig::new("127.0.0.1", info);
            config.primary_port = port;
            config.fallback_port = None;
            let client = tinkle_sdk::Client::new(
                config,
                tinkle_sdk::TrustSource::Bootstrap(tinkle_sdk::ServerTrust {
                    server_public_key: serde_json::from_value(fixture["pin"].clone()).unwrap(),
                    server_key_id: 7,
                    scope: "tinkle-mobile-fixture".into(),
                }),
                tinkle_sdk::InMemoryCursorStore::new(),
            );
            client.connect().await.unwrap();
            assert_eq!(
                control(address, json!({"op":"close", "id":fixture["id"]})).await["closed"],
                true
            );
            assert!(matches!(stalled.read(&mut [0]).await, Ok(0) | Err(_)));
            let rebound = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
            while client.is_connected().await {
                tokio::task::yield_now().await;
            }
            client.close().await;
            assert_eq!(
                control(address, json!({"op":"unknown"})).await["error"],
                "unknown operation"
            );
            drop(rebound);
            server.abort();
            let _ = server.await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    /// A failed creation reply drains its gateway without stopping unrelated fixtures.
    async fn failed_reply_joins_only_its_new_gateway() {
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task_finished = finished.clone();
        let task = tokio::spawn(async move {
            task_stop.cancelled().await;
            tokio::task::yield_now().await;
            task_finished.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        });
        let mut gateways = HashMap::from([(
            7,
            Gateway {
                account_workflows: None,
                cloud: None,
                mobile: None,
                retirement: None,
                pair: None,
                task,
                stop,
                log: Default::default(),
                hosts: Default::default(),
            },
        )]);
        let (mut writer, reader) = tokio::io::duplex(1);
        drop(reader);
        deliver_reply(&mut writer, &json!({}), None, &mut gateways).await;
        assert_eq!(
            gateways.len(),
            1,
            "ordinary reply failure preserves fixtures"
        );
        deliver_reply(&mut writer, &json!({}), Some(7), &mut gateways).await;
        assert!(gateways.is_empty());
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
    }
}
