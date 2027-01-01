use super::*;
use crate::{session_review_tests::support, Client, Enrollment, Storage, TrustSource};
use prost::Message;
use std::sync::{Arc, Mutex};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcResult},
    secure_channel as sc,
};
use tinkle_sdk_schema::methods::accountservice;

fn at(seconds: i64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp { seconds, nanos: 0 })
}

fn terminal() -> State {
    State::Ended(p::CallEnded {
        ended_at: at(4),
        ..Default::default()
    })
}

struct Keys;
impl sc::KeyStore for Keys {
    fn lookup(&self, _: &sc::Context) -> Result<sc::Secret32, sc::Error> {
        Ok(sc::Secret32::new([9; 32]))
    }
}

async fn connected(
    row: Arc<Mutex<p::Call>>,
) -> (Client, syntra_net::tcp::HostHandle, Commands, Lane) {
    let original = *row.lock().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let client = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        Arc::new(Storage::open_in_memory().unwrap()),
    );
    client.set_principal_user_id(42).await;
    let accept = async {
        let mut security = support::server_security();
        security.mode = sc::Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let (stream, _) = listener.accept().await.unwrap();
        support::accept_with_security(stream, security, move |req, _| {
            let mut row = row.lock().unwrap();
            let bytes = match req.method.as_str() {
                accountservice::GET_SESSIONS => vec![],
                callsservice::GET_CALL => p::GetCallResponse { call: Some(*row) }.encode_to_vec(),
                callsservice::GET_CALL_CONFIGURATION => p::GetCallConfigurationResponse {
                    max_signal_bytes: 1024,
                    profiles: vec![1],
                    media_kinds: vec![1],
                    max_pending_signals: 256,
                    max_active_calls: 1,
                    signal_ttl_seconds: 120,
                    ringing_timeout_seconds: 60,
                    connecting_timeout_seconds: 60,
                }
                .encode_to_vec(),
                callsservice::GET_CALL_CONNECTION => p::GetCallConnectionResponse {
                    connection: Some(p::CallConnection {
                        session: Some(p::CallSession {
                            call_id: 7,
                            generation: 1,
                            session_id: "fixture".into(),
                        }),
                        relay_only: true,
                        ice_servers: vec![p::call_connection::IceServer {
                            urls: vec!["turn:relay.invalid".into()],
                            username: "fixture".into(),
                            credential: "fixture".into(),
                            expires_at: Some(prost_types::Timestamp {
                                seconds: 4_000_000_000,
                                nanos: 0,
                            }),
                        }],
                    }),
                }
                .encode_to_vec(),
                callsservice::DECLINE_CALL | callsservice::END_CALL => {
                    assert!(!matches!(row.state, Some(State::Ended(_))));
                    row.revision += 1;
                    row.state = Some(terminal());
                    vec![]
                }
                other => panic!("unexpected RPC: {other}"),
            };
            std::future::ready(Frame {
                version: 1,
                request_id: 1,
                body: Some(frame::Body::Result(RpcResult {
                    outcome: Some(Outcome::Payload(bytes)),
                })),
            })
        })
        .await
        .unwrap()
    };
    let (result, host) = tokio::join!(client.connect(), accept);
    result.unwrap();
    let cmd = client.direct_commands(42).await.unwrap();
    cmd.select(7).await.unwrap();
    cmd.mark_fresh(
        7,
        cmd.row().await.unwrap().revision,
        crate::direct_calls::EndpointState::Answer(
            original,
            p::CallSession {
                call_id: 7,
                session_id: "fixture".into(),
                generation: 1,
            },
        ),
    )
    .unwrap();
    let lane = client
        .direct_commands(42)
        .await
        .unwrap()
        .prepare_lane(7, None, false)
        .await
        .unwrap()
        .unwrap();
    (client, host, cmd, lane)
}

#[tokio::test]
async fn finish_closes_only_the_matching_lane_on_both_terminal_paths() {
    let active = p::Call {
        call_id: 7,
        caller_id: 73,
        callee_id: 42,
        revision: 1,
        requested_media: 1,
        profile: 1,
        created_at: at(1),
        state: Some(State::Active(p::CallActive { started_at: at(3) })),
        ..Default::default()
    };
    let row = Arc::new(Mutex::new(active));
    let (client, host, cmd, lane) = connected(row.clone()).await;
    let sample = crate::call_history::CallQuality {
        round_trip_ms: Some(60_000),
        jitter_ms: Some(0),
        packet_loss_per_mille: Some(1_000),
    };
    lane.record_quality(sample).unwrap();
    assert!(lane.record_quality(sample).is_err());
    assert!(lane.report_media(1, true, true).await.is_err());
    *row.lock().unwrap() = p::Call {
        state: Some(terminal()),
        caller_media: Some(Default::default()),
        ..active
    };
    assert!(cmd.finish(7, Terminal::End, Some(&lane)).await.is_err());
    lane.check().unwrap();
    let (other, peer, foreign_cmd, foreign) = connected(Arc::new(Mutex::new(active))).await;
    let mut ringing = p::CallRinging::default();
    ringing.expires_at.get_or_insert_default().seconds = 4_000_000_000;
    *row.lock().unwrap() = p::Call {
        call_id: 8,
        state: Some(State::Ringing(ringing)),
        ..active
    };
    // A different invitation on this socket, first by readback and then already ended.
    for _ in 0..2 {
        cmd.finish(8, Terminal::Decline, Some(&lane)).await.unwrap();
        lane.check().unwrap();
        assert_eq!(cmd.selected().await.unwrap(), Some(7));
    }
    let ended = p::Call {
        revision: 2,
        state: Some(terminal()),
        ..active
    };
    // Same call ID but a different peer, and a different socket with identical IDs.
    for (candidate, caller_id) in [(&lane, 74), (&foreign, 73)] {
        *row.lock().unwrap() = p::Call {
            caller_id,
            state: Some(State::Ringing(ringing)),
            ..active
        };
        for _ in 0..2 {
            assert_eq!(
                cmd.finish(7, Terminal::Decline, Some(candidate))
                    .await
                    .is_ok(),
                caller_id == 73
            );
            candidate.check().unwrap();
        }
    }
    cmd.select(7).await.unwrap();
    *row.lock().unwrap() = ended;
    cmd.finish(7, Terminal::End, Some(&lane)).await.unwrap();
    assert!(lane.check().is_err());
    assert_eq!(cmd.selected().await.unwrap(), None);
    foreign_cmd
        .finish(7, Terminal::End, Some(&foreign))
        .await
        .unwrap();
    assert!(foreign.check().is_err());
    assert!(foreign.record_quality(sample).is_err());
    client.close().await;
    other.close().await;
    host.close().await;
    peer.close().await;
}
