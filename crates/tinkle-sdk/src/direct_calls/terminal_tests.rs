use super::*;
use crate::{session_review_tests::support, Client, Enrollment, Storage, TrustSource};
use prost::Message;
use std::sync::{Arc, Mutex};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcResult},
    secure_channel as sc,
};
use tinkle_sdk_schema::methods::accountservice;

struct Keys;
impl sc::KeyStore for Keys {
    fn lookup(&self, _: &sc::Context) -> Result<sc::Secret32, sc::Error> {
        Ok(sc::Secret32::new([9; 32]))
    }
}

async fn connected(
    row: Arc<Mutex<p::Call>>,
) -> (Client, syntra_net::tcp::HostHandle, Commands, Lane) {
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
                    ..Default::default()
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
                        ..Default::default()
                    }),
                }
                .encode_to_vec(),
                callsservice::DECLINE_CALL | callsservice::END_CALL => {
                    assert!(!matches!(row.state, Some(State::Ended(_))));
                    row.revision += 1;
                    row.state = Some(State::Ended(Default::default()));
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
    cmd.mark_fresh(7).unwrap();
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
        state: Some(State::Active(Default::default())),
        ..Default::default()
    };
    let row = Arc::new(Mutex::new(active));
    let (client, host, cmd, lane) = connected(row.clone()).await;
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
        state: Some(State::Ended(Default::default())),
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
            cmd.finish(7, Terminal::Decline, Some(candidate))
                .await
                .unwrap();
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
    client.close().await;
    other.close().await;
    host.close().await;
    peer.close().await;
}
