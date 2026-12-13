//! Encrypted loopback tests of the Rust-only human-owner bot session facade.
#![cfg(not(target_arch = "wasm32"))]

#[allow(dead_code)]
mod support;

use prost::Message;
use prost_types::Timestamp;
use std::{future::Future, sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use syntra_net::tcp::HostHandle;
use tinkle_sdk::{
    Client, Enrollment, ErrorCode, InMemoryCursorStore,
    RevokeBotSessionOutcome::{Revoked, Unconfirmed},
    TinkleError, TrustSource,
};
use tinkle_sdk_schema::{
    methods::{
        accountservice::GET_SESSIONS,
        botsservice::{GET_BOT_SESSIONS, REVOKE_BOT_SESSION},
        connectionservice::KEEP_ALIVE,
    },
    proto as p,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(5);
const OWNER: i64 = 42;
const BOT: i64 = 9_000_000_001;
const ID: &str = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const OTHER: &str = "11111111-2222-4333-8444-555555555555";
const INVALID: [&str; 3] = [
    "00000000-0000-0000-0000-000000000000",
    "AAAAAAAA-bbbb-4ccc-8ddd-eeeeeeeeeeee",
    "not-a-session",
];

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, ctx: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        if ctx.epoch == 1 && ctx.handle == [8; 8] {
            Ok(Secret32::new([9; 32]))
        } else {
            Err(secure_channel::Error::Authentication)
        }
    }
}

fn returning() -> TrustSource {
    let status = p::DeviceEnrollmentStatus {
        operation_id: "11111111-1111-4111-8111-111111111111".into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        scope: p::DeviceKeyScope::Account as i32,
        state: p::DeviceEnrollmentState::Active as i32,
        user_id: OWNER,
        account_auth_epoch: 1,
        expires_at: Some(time(4_102_444_800, 0)),
    };
    TrustSource::Returning {
        trust: support::trust(),
        enrollment: Enrollment::from_active_status([9; 32], &status).unwrap(),
    }
}

type Reply = oneshot::Sender<Outcome>;
type Calls = mpsc::Receiver<(RpcRequest, Reply)>;

async fn connect(
    listener: &TcpListener,
    dial: impl Future<Output = Result<(), TinkleError>>,
    mode: Mode,
) -> (HostHandle, Calls) {
    let mut security = support::server_security();
    if mode == Mode::Returning {
        security.mode = mode;
        security.store = Some(Arc::new(Keys));
    }
    let (tx, calls) = mpsc::channel(4);
    let (connected, host) = tokio::join!(dial, async {
        let stream = listener.accept().await.unwrap().0;
        support::accept_with_security(stream, security, move |req, _| {
            let tx = tx.clone();
            async move {
                let outcome = match req.method.as_str() {
                    GET_SESSIONS => Outcome::Payload(vec![]),
                    KEEP_ALIVE => payload(p::KeepAliveResponse {
                        sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                            .unwrap()
                            .sequence,
                    }),
                    _ => {
                        let (reply, rx) = oneshot::channel();
                        tx.send((req, reply)).await.unwrap();
                        rx.await.unwrap_or_else(|_| error(ErrorCode::Cancelled))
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
        .await
        .unwrap()
    });
    connected.unwrap();
    (host, calls)
}

async fn fixture(source: TrustSource, principal: i64) -> (Client, HostHandle, Calls, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mode = match source {
        TrustSource::Returning { .. } => Mode::Returning,
        _ => Mode::Bootstrap,
    };
    let client = Client::new(
        support::config(listener.local_addr().unwrap()),
        source,
        InMemoryCursorStore::new(),
    );
    client.set_principal_user_id(principal).await;
    let (host, calls) = connect(&listener, client.connect(), mode).await;
    (client, host, calls, listener)
}

async fn expect(calls: &mut Calls, method: &str) -> Reply {
    let (req, reply) = calls.recv().await.unwrap();
    assert_eq!(req.method, method);
    let expected = match method {
        GET_BOT_SESSIONS => p::GetBotSessionsRequest { bot_id: BOT }.encode_to_vec(),
        REVOKE_BOT_SESSION => p::RevokeBotSessionRequest {
            bot_id: BOT,
            session_id: ID.into(),
        }
        .encode_to_vec(),
        _ => panic!("unexpected method {method}"),
    };
    assert_eq!(req.payload, expected);
    reply
}

async fn respond(calls: &mut Calls, method: &str, outcome: Outcome) {
    expect(calls, method).await.send(outcome).unwrap();
}

fn error(code: ErrorCode) -> Outcome {
    Outcome::Error(RpcError {
        code: code as i32,
        message: format!("foreign diagnostic {BOT} {ID}"),
    })
}

fn payload(message: impl Message) -> Outcome {
    Outcome::Payload(message.encode_to_vec())
}

fn time(seconds: i64, nanos: i32) -> Timestamp {
    Timestamp { seconds, nanos }
}

fn session(id: &str) -> p::BotRuntimeSession {
    p::BotRuntimeSession {
        id: id.into(),
        created_at: Some(time(1_800_000_000, 123)),
        expires_at: Some(time(4_102_444_800, 456)),
    }
}

fn list(sessions: Vec<p::BotRuntimeSession>) -> Outcome {
    payload(p::GetBotSessionsResponse { sessions })
}

fn confirmed() -> Outcome {
    payload(p::RevokeBotSessionResponse { revoked: true })
}

#[tokio::test]
async fn loads_fresh_ordered_sessions_and_revokes_only_the_selected_session() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), OWNER).await;
        let bots = client.bots();
        let mut other = session(OTHER);
        other.expires_at = Some(time(1_800_000_000, 124));
        let (sessions, ()) = tokio::join!(
            bots.load_bot_sessions(BOT),
            respond(&mut calls, GET_BOT_SESSIONS, list(vec![other, session(ID)]))
        );
        let sessions = sessions.unwrap();
        assert_eq!(sessions.len(), 2);
        assert_eq!(sessions[0].id, OTHER);
        assert_eq!(sessions[0].expires_at_nanos, 124);
        let selected = &sessions[1];
        assert_eq!(selected.id, ID);
        assert_eq!(selected.created_at_seconds, 1_800_000_000);
        assert_eq!(selected.created_at_nanos, 123);
        assert_eq!(selected.expires_at_seconds, 4_102_444_800);
        assert_eq!(selected.expires_at_nanos, 456);
        assert_eq!(format!("{selected:?}"), "BotRuntimeSession(<redacted>)");
        let (result, ()) = tokio::join!(
            bots.revoke_bot_session(BOT, &selected.id),
            respond(&mut calls, REVOKE_BOT_SESSION, confirmed())
        );
        assert_eq!(result.unwrap(), Revoked);
        let (fresh, ()) = tokio::join!(
            bots.load_bot_sessions(BOT),
            respond(&mut calls, GET_BOT_SESSIONS, list(vec![]))
        );
        assert!(fresh.unwrap().is_empty());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn both_methods_require_active_returning_and_matching_human_before_io() {
    timeout(WAIT, async {
        for (source, principal, code) in [
            (support::source(), OWNER, ErrorCode::Unavailable),
            (returning(), 0, ErrorCode::FailedPrecondition),
            (returning(), OWNER + 1, ErrorCode::FailedPrecondition),
        ] {
            let (client, host, calls, _) = fixture(source, principal).await;
            let bots = client.bots();
            assert_eq!(bots.load_bot_sessions(BOT).await.unwrap_err().code(), code);
            assert_eq!(
                bots.revoke_bot_session(BOT, ID).await.unwrap_err().code(),
                code
            );
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rejects_malformed_bot_and_session_ids_before_io() {
    timeout(WAIT, async {
        let (client, host, calls, _) = fixture(returning(), OWNER).await;
        let bots = client.bots();
        for bot in [0, -1] {
            assert!(matches!(
                bots.load_bot_sessions(bot).await,
                Err(TinkleError::Codec(_))
            ));
            assert!(matches!(
                bots.revoke_bot_session(bot, ID).await,
                Err(TinkleError::Codec(_))
            ));
        }
        for id in INVALID {
            let err = bots.revoke_bot_session(BOT, id).await.unwrap_err();
            assert!(matches!(err, TinkleError::Codec(_)));
            assert!(!format!("{err:?}").contains(id));
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn malformed_ids_duplicates_and_invalid_timestamps_reject_the_entire_snapshot() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), OWNER).await;
        let bots = client.bots();
        let mut replies = vec![Outcome::Payload(vec![10, 5, 1])];
        for id in INVALID.into_iter().chain([ID]) {
            replies.push(list(vec![session(ID), session(id)]));
        }
        let start = session(OTHER).created_at;
        let end = session(OTHER).expires_at;
        for (created_at, expires_at) in [
            (None, end),
            (start, None),
            (start, start),
            (end, start),
            (start, Some(time(1_800_000_000, 122))),
            (Some(time(-62_135_596_801, 0)), end),
            (start, Some(time(253_402_300_800, 0))),
            (Some(time(1, -1)), end),
            (start, Some(time(4_102_444_800, 1_000_000_000))),
        ] {
            replies.push(list(vec![
                session(ID),
                p::BotRuntimeSession {
                    created_at,
                    expires_at,
                    ..session(OTHER)
                },
            ]));
        }
        for reply in replies {
            let (result, ()) = tokio::join!(
                bots.load_bot_sessions(BOT),
                respond(&mut calls, GET_BOT_SESSIONS, reply)
            );
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn foreign_bot_and_session_denials_preserve_codes_and_redact_peer_details() {
    timeout(WAIT, async {
        for method in [GET_BOT_SESSIONS, REVOKE_BOT_SESSION] {
            for code in [ErrorCode::NotFound, ErrorCode::PermissionDenied] {
                let (client, host, mut calls, _) = fixture(returning(), OWNER).await;
                let bots = client.bots();
                let (err, ()) = tokio::join!(
                    async {
                        if method == GET_BOT_SESSIONS {
                            bots.load_bot_sessions(BOT).await.unwrap_err()
                        } else {
                            bots.revoke_bot_session(BOT, ID).await.unwrap_err()
                        }
                    },
                    respond(&mut calls, method, error(code))
                );
                assert_eq!(err.code(), code);
                let diagnostic = format!("{err} {err:?}");
                assert!(!diagnostic.contains("foreign diagnostic"));
                assert!(!diagnostic.contains(ID));
                assert!(!diagnostic.contains(&BOT.to_string()));
                if code == ErrorCode::PermissionDenied {
                    assert!(bots.load_bot_sessions(BOT).await.is_err());
                    assert!(bots.revoke_bot_session(BOT, ID).await.is_err());
                }
                assert!(calls.is_empty());
                client.close().await;
                host.close().await;
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn owner_change_or_open_channel_denial_withholds_list_and_revoke_confirmation() {
    timeout(WAIT, async {
        for switch_owner in [true, false] {
            let (client, host, mut calls, _) = fixture(returning(), OWNER).await;
            // Complete initialization so both requests can be held at the gateway.
            client.account().get_sessions().await.unwrap();
            let bots = client.bots();
            let (read, ()) = tokio::join!(bots.load_bot_sessions(BOT), async {
                let pending = expect(&mut calls, GET_BOT_SESSIONS).await;
                let (revoke, ()) = tokio::join!(bots.revoke_bot_session(BOT, ID), async {
                    let confirmation = expect(&mut calls, REVOKE_BOT_SESSION).await;
                    if switch_owner {
                        client.set_principal_user_id(OWNER + 1).await;
                        assert_eq!(client.principal().await, "user:43");
                        // Principal replacement can already have closed the socket.
                        let _ = pending.send(list(vec![session(ID)]));
                        let _ = confirmation.send(confirmed());
                    } else {
                        let denial = error(ErrorCode::Unauthenticated);
                        let (result, ()) = tokio::join!(
                            bots.load_bot_sessions(BOT),
                            respond(&mut calls, GET_BOT_SESSIONS, denial)
                        );
                        assert_eq!(result.unwrap_err().code(), ErrorCode::Unauthenticated);
                        pending.send(list(vec![session(ID)])).unwrap();
                        confirmation.send(confirmed()).unwrap();
                    }
                });
                assert_eq!(revoke.unwrap(), Unconfirmed);
            });
            assert!(read.is_err());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ambiguous_revoke_replies_never_confirm_replay_or_trigger_a_read() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), OWNER).await;
        let bots = client.bots();
        for reply in [
            payload(p::RevokeBotSessionResponse { revoked: false }),
            Outcome::Payload(vec![8]),
            Outcome::Payload(vec![8, 2]),
            Outcome::Payload(vec![8, 0, 8, 1]),
            error(ErrorCode::DeadlineExceeded),
            error(ErrorCode::Unavailable),
            error(ErrorCode::ResourceExhausted),
            error(ErrorCode::Cancelled),
        ] {
            let (result, ()) = tokio::join!(
                bots.revoke_bot_session(BOT, ID),
                respond(&mut calls, REVOKE_BOT_SESSION, reply)
            );
            assert_eq!(result.unwrap(), Unconfirmed);
            assert!(calls.is_empty());
        }
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lost_revoke_reply_is_unconfirmed_and_not_replayed_on_reconnect() {
    timeout(WAIT, async {
        let (client, host, mut calls, listener) = fixture(returning(), OWNER).await;
        let bots = client.bots();
        let (result, ()) = tokio::join!(bots.revoke_bot_session(BOT, ID), async {
            let _lost = expect(&mut calls, REVOKE_BOT_SESSION).await;
            host.close().await;
        });
        assert_eq!(result.unwrap(), Unconfirmed);
        assert!(calls.is_empty());
        let (host, mut calls) = connect(&listener, client.reconnect(), Mode::Returning).await;
        let (fresh, ()) = tokio::join!(
            bots.load_bot_sessions(BOT),
            respond(&mut calls, GET_BOT_SESSIONS, list(vec![]))
        );
        assert!(fresh.unwrap().is_empty());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dropping_dispatched_revoke_does_not_replay_or_complete_the_next_read() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), OWNER).await;
        client.account().get_sessions().await.unwrap();
        let bots = client.bots();
        let late = tokio::select! {
            reply = expect(&mut calls, REVOKE_BOT_SESSION) => reply,
            result = bots.revoke_bot_session(BOT, ID) => panic!("early reply: {result:?}"),
        };
        let (read, ()) = tokio::join!(bots.load_bot_sessions(BOT), async {
            let pending = expect(&mut calls, GET_BOT_SESSIONS).await;
            let _ = late.send(confirmed());
            pending.send(list(vec![session(OTHER)])).unwrap();
        });
        let sessions = read.unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, OTHER);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}
