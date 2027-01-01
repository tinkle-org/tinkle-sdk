//! The host only exchanges application messages. No signaling, TURN or capture.
use super::*;
use crate::direct_calls::{self, control::Terminal};
use p::call::State;
use tinkle_sdk_schema::methods::callsservice as c;

const METHODS: [&str; 8] = [
    c::START_CALL,
    c::ACCEPT_CALL,
    c::DECLINE_CALL,
    c::CANCEL_CALL,
    c::END_CALL,
    c::RESTART_CALL_CONNECTION,
    c::REPORT_CALL_CONNECTION_STATE,
    c::SET_CALL_MEDIA_STATE,
];

fn dial() -> p::StartCallRequest {
    p::StartCallRequest {
        callee_id: 73,
        requested_media: 2,
        profile: 1,
        idempotency_key: direct_calls::new_key(direct_calls::millis().unwrap()),
    }
}

fn session(generation: u64) -> p::CallSession {
    p::CallSession {
        call_id: 17,
        session_id: "opaque endpoint".into(),
        generation,
    }
}

fn connection(generation: u64) -> p::CallConnection {
    p::CallConnection {
        session: Some(session(generation)),
        relay_only: true,
        ice_servers: vec![p::call_connection::IceServer {
            urls: vec!["turns:fixture.invalid".into()],
            username: "fixture".into(),
            credential: "private fixture".into(),
            expires_at: Some(prost_types::Timestamp {
                seconds: 4_102_444_800,
                nanos: 0,
            }),
        }],
    }
}

fn command(method: &str) -> (Vec<u8>, Vec<u8>, u32) {
    match method {
        c::START_CALL => (dial().encode_to_vec(), wire::scalar(1, 17), 2),
        c::ACCEPT_CALL => (
            p::AcceptCallRequest {
                call_id: 17,
                profile: 1,
            }
            .encode_to_vec(),
            wire::message(1, session(3).encode_to_vec()),
            2,
        ),
        c::RESTART_CALL_CONNECTION => (
            wire::message(1, session(3).encode_to_vec()),
            wire::message(1, connection(6).encode_to_vec()),
            2,
        ),
        c::REPORT_CALL_CONNECTION_STATE => (
            p::ReportCallConnectionStateRequest {
                session: Some(session(3)),
                state: 2,
                sequence: u64::MAX,
            }
            .encode_to_vec(),
            vec![],
            1,
        ),
        c::SET_CALL_MEDIA_STATE => (
            p::SetCallMediaStateRequest {
                session: Some(session(3)),
                state: Some(Default::default()),
                sequence: 1,
            }
            .encode_to_vec(),
            vec![],
            1,
        ),
        c::DECLINE_CALL | c::CANCEL_CALL | c::END_CALL => (wire::scalar(1, 17), vec![], 1),
        _ => unreachable!(),
    }
}

async fn typed(client: &Client, method: &str, bytes: &[u8]) -> Result<Vec<u8>, TinkleError> {
    let api = client.calls();
    macro_rules! invoke {
        ($name:ident, $ty:ident) => {
            api.$name(p::$ty::decode(bytes).unwrap())
                .await?
                .encode_to_vec()
        };
    }
    Ok(match method {
        c::START_CALL => invoke!(start_call, StartCallRequest),
        c::ACCEPT_CALL => invoke!(accept_call, AcceptCallRequest),
        c::DECLINE_CALL => invoke!(decline_call, DeclineCallRequest),
        c::CANCEL_CALL => invoke!(cancel_call, CancelCallRequest),
        c::END_CALL => invoke!(end_call, EndCallRequest),
        c::RESTART_CALL_CONNECTION => {
            invoke!(restart_call_connection, RestartCallConnectionRequest)
        }
        c::REPORT_CALL_CONNECTION_STATE => invoke!(
            report_call_connection_state,
            ReportCallConnectionStateRequest
        ),
        c::SET_CALL_MEDIA_STATE => invoke!(set_call_media_state, SetCallMediaStateRequest),
        _ => unreachable!(),
    })
}

async fn take(
    calls: &mut Calls,
    work: &mut (impl std::future::Future + Unpin),
    method: &str,
) -> (Vec<u8>, oneshot::Sender<Outcome>) {
    let (sent, reply) = tokio::select! {
        _ = work => panic!("missing {method}"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, method);
    (sent.payload, reply)
}

fn refusal(code: crate::ErrorCode) -> Outcome {
    Outcome::Error(syntra_core::proto::RpcError {
        code: code as i32,
        message: "private".into(),
    })
}

#[tokio::test]
async fn typed_and_raw_consume_only_the_method_result_and_preserve_original_requests() {
    let (client, host, mut calls) = connected(None).await;
    for method in METHODS {
        let (request, receipt, tag) = command(method);
        let wake = sibling(
            tag,
            Change::CallSignalsAvailable(p::CallSignalsAvailable {
                call_id: 23,
                generation: 8,
            }),
        );
        let mixed = wire::joined([
            wake.clone(),
            wire::message(tag, [255]),
            receipt.clone(),
            wire::message(tag, wire::message(999, [])),
            wake,
        ]);
        let actual = exchange(
            &mut calls,
            method,
            &request,
            mixed,
            typed(&client, method, &request),
        )
        .await
        .unwrap();
        assert_eq!(actual, receipt);
        // The raw route must not canonicalize legal non-default field order.
        let raw = if method == c::ACCEPT_CALL {
            vec![16, 1, 8, 17]
        } else {
            request.clone()
        };
        let actual = exchange(
            &mut calls,
            method,
            &raw,
            receipt.clone(),
            client.call_raw(method, raw.clone(), 3000),
        )
        .await
        .unwrap();
        assert_eq!(actual, receipt);
        for bad in [
            wire::scalar(tag, 1),
            wire::joined([receipt, wire::scalar(99, 1)]),
        ] {
            let error = exchange(
                &mut calls,
                method,
                &request,
                bad,
                client.call_raw(method, request.clone(), 3000),
            )
            .await
            .unwrap_err();
            assert!(matches!(error, TinkleError::Codec(_)));
        }
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn malformed_selectors_and_self_dials_never_reach_the_host() {
    let (client, host, calls) = connected(None).await;
    for method in METHODS {
        for bytes in [vec![], command(method).0.repeat(2)] {
            assert!(matches!(
                client.call_raw(method, bytes, 300).await,
                Err(TinkleError::Codec(_))
            ));
        }
    }
    for request in [
        p::StartCallRequest {
            callee_id: 42,
            ..dial()
        },
        p::StartCallRequest {
            requested_media: 0,
            ..dial()
        },
        p::StartCallRequest {
            profile: 0,
            ..dial()
        },
        p::StartCallRequest {
            idempotency_key: "77777777-7777-4777-8777-777777777777".into(),
            ..dial()
        },
        p::StartCallRequest {
            idempotency_key: direct_calls::new_key(1),
            ..dial()
        },
        p::StartCallRequest {
            idempotency_key: direct_calls::new_key(direct_calls::millis().unwrap() + 86_400_000),
            ..dial()
        },
    ] {
        assert!(matches!(
            client.calls().start_call(request).await,
            Err(TinkleError::Codec(_))
        ));
    }
    for bad in [
        p::CallSession {
            call_id: -1,
            ..session(1)
        },
        p::CallSession {
            session_id: String::new(),
            ..session(1)
        },
        session(0),
    ] {
        for method in [
            c::RESTART_CALL_CONNECTION,
            c::REPORT_CALL_CONNECTION_STATE,
            c::SET_CALL_MEDIA_STATE,
        ] {
            let bytes = match method {
                c::REPORT_CALL_CONNECTION_STATE => p::ReportCallConnectionStateRequest {
                    session: Some(bad.clone()),
                    sequence: 1,
                    state: 1,
                }
                .encode_to_vec(),
                c::SET_CALL_MEDIA_STATE => p::SetCallMediaStateRequest {
                    session: Some(bad.clone()),
                    sequence: 1,
                    state: Some(Default::default()),
                }
                .encode_to_vec(),
                _ => wire::message(1, bad.encode_to_vec()),
            };
            assert!(matches!(
                typed(&client, method, &bytes).await,
                Err(TinkleError::Codec(_))
            ));
        }
    }
    let api = client.calls();
    for (sequence, state) in [(0, 1), (1, 0), (1, 5)] {
        assert!(matches!(
            api.report_call_connection_state(p::ReportCallConnectionStateRequest {
                session: Some(session(1)),
                sequence,
                state,
            })
            .await,
            Err(TinkleError::Codec(_))
        ));
    }
    for (sequence, state) in [(0, Some(Default::default())), (1, None)] {
        assert!(matches!(
            api.set_call_media_state(p::SetCallMediaStateRequest {
                session: Some(session(1)),
                sequence,
                state,
            })
            .await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn a_private_receipt_requires_one_matching_endpoint_and_a_fresh_relay_generation() {
    let (client, host, mut calls) = connected(None).await;
    let mut bad = vec![];
    for method in [c::START_CALL, c::ACCEPT_CALL, c::RESTART_CALL_CONNECTION] {
        let receipt = command(method).1;
        bad.extend([(method, vec![]), (method, receipt.repeat(2))]);
    }
    for endpoint in [
        session(0),
        p::CallSession {
            call_id: 18,
            ..session(4)
        },
        p::CallSession {
            session_id: String::new(),
            ..session(4)
        },
    ] {
        bad.push((c::ACCEPT_CALL, wire::message(1, endpoint.encode_to_vec())));
        bad.push((
            c::RESTART_CALL_CONNECTION,
            wire::message(
                1,
                p::CallConnection {
                    session: Some(endpoint),
                    ..connection(4)
                }
                .encode_to_vec(),
            ),
        ));
    }
    bad.push((
        c::ACCEPT_CALL,
        wire::message(
            1,
            wire::joined([wire::scalar(1, 18), session(3).encode_to_vec()]),
        ),
    ));
    let mut expired = connection(4);
    expired.ice_servers[0].expires_at.as_mut().unwrap().seconds = 1;
    let mut wrong_scheme = connection(4);
    wrong_scheme.ice_servers[0]
        .urls
        .push("stun:fixture.invalid".into());
    for connection in [
        connection(3),
        connection(2),
        expired,
        wrong_scheme,
        p::CallConnection {
            relay_only: false,
            ..connection(4)
        },
        p::CallConnection {
            ice_servers: vec![],
            ..connection(4)
        },
    ] {
        bad.push((
            c::RESTART_CALL_CONNECTION,
            wire::message(1, connection.encode_to_vec()),
        ));
    }
    for method in [c::ACCEPT_CALL, c::RESTART_CALL_CONNECTION] {
        let newer = sibling(
            2,
            Change::CallConnectionRefreshRequired(p::CallConnectionRefreshRequired {
                call_id: 17,
                generation: 9,
            }),
        );
        bad.push((method, wire::joined([newer, command(method).1])));
        let ended = sibling(
            2,
            Change::CallChanged(p::CallChanged {
                call: Some(ended()),
            }),
        );
        bad.push((method, wire::joined([command(method).1, ended])));
    }
    for (method, reply) in bad {
        let request = command(method).0;
        let error = exchange(
            &mut calls,
            method,
            &request,
            reply,
            typed(&client, method, &request),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, TinkleError::Codec(_)));
        assert!(!error.to_string().contains("private"));
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn refusal_cancellation_and_lost_replies_never_repeat_a_command() {
    for method in METHODS {
        let (client, host, mut calls) = connected(None).await;
        let (request, _, _) = command(method);
        let before = crate::CancelToken::new();
        before.cancel();
        let work = client.call_raw_cancellable(method, request.clone(), 3000, &before);
        assert_eq!(work.await.unwrap_err().code(), crate::ErrorCode::Cancelled);
        assert!(calls.is_empty());
        let mut denied = Box::pin(typed(&client, method, &request));
        let (bytes, reply) = take(&mut calls, &mut denied, method).await;
        assert_eq!(bytes, request);
        reply.send(refusal(crate::ErrorCode::Aborted)).unwrap();
        let error = tokio::time::timeout(WAIT, denied)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), crate::ErrorCode::Aborted);
        assert!(!error.to_string().contains("private"));
        let after = crate::CancelToken::new();
        let mut cancelled =
            Box::pin(client.call_raw_cancellable(method, request.clone(), 3000, &after));
        let (_, held) = take(&mut calls, &mut cancelled, method).await;
        after.cancel();
        let error = tokio::time::timeout(WAIT, cancelled)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), crate::ErrorCode::Cancelled);
        let _ = held.send(Outcome::Payload(command(method).1));
        let mut lost = Box::pin(client.call_raw(method, request.clone(), 3000));
        let (bytes, _held) = take(&mut calls, &mut lost, method).await;
        assert_eq!(bytes, request);
        host.suspend();
        let error = tokio::time::timeout(WAIT, lost).await.unwrap().unwrap_err();
        assert!(error.is_unknown_outcome());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn held_private_replies_cannot_cross_sign_out_or_same_owner_replacement() {
    for method in [c::ACCEPT_CALL, c::RESTART_CALL_CONNECTION] {
        for logout in [false, true] {
            let db = Arc::new(crate::Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(Some(db.clone())).await;
            let (request, receipt, _) = command(method);
            let mut work = Box::pin(typed(&client, method, &request));
            let (_, reply) = take(&mut calls, &mut work, method).await;
            if logout {
                client.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
            } else {
                db.clear_principal(OWNER).unwrap();
            }
            let _ = reply.send(Outcome::Payload(receipt));
            assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    }
    // Malformed receipt and independent withdrawals, cancelled during
    // settlement. The original worker owns retries across a failed write.
    for method in [c::START_CALL, c::ACCEPT_CALL, c::RESTART_CALL_CONNECTION] {
        tokio::time::timeout(
            WAIT,
            sticker_command_tests::interrupted(method, command(method).0),
        )
        .await
        .unwrap();
    }
}

fn row(state: State, revision: u64) -> p::Call {
    p::Call {
        call_id: 17,
        caller_id: 73,
        callee_id: 42,
        revision,
        requested_media: 2,
        profile: 1,
        created_at: Some(prost_types::Timestamp {
            seconds: 1,
            nanos: 0,
        }),
        state: Some(state),
        ..Default::default()
    }
}

fn configuration() -> Vec<u8> {
    p::GetCallConfigurationResponse {
        profiles: vec![1],
        media_kinds: vec![1, 2],
        max_signal_bytes: 1024,
        max_pending_signals: 256,
        max_active_calls: 1,
        signal_ttl_seconds: 120,
        ringing_timeout_seconds: 60,
        connecting_timeout_seconds: 60,
    }
    .encode_to_vec()
}

fn ringing() -> p::Call {
    row(
        State::Ringing(p::CallRinging {
            expires_at: Some(prost_types::Timestamp {
                seconds: 4_102_444_800,
                nanos: 0,
            }),
            received_at: None,
        }),
        1,
    )
}

fn active() -> p::Call {
    row(
        State::Active(p::CallActive {
            started_at: Some(prost_types::Timestamp {
                seconds: 3,
                nanos: 0,
            }),
        }),
        2,
    )
}

fn ended() -> p::Call {
    row(
        State::Ended(p::CallEnded {
            ended_at: Some(prost_types::Timestamp {
                seconds: 4,
                nanos: 0,
            }),
            ..Default::default()
        }),
        3,
    )
}

#[tokio::test]
async fn same_call_hints_can_veto_but_never_supply_a_missing_receipt() {
    let (client, host, mut calls) = connected(None).await;
    let changed = |tag, call| {
        sibling(
            tag,
            Change::CallChanged(p::CallChanged { call: Some(call) }),
        )
    };
    let outgoing = p::Call {
        caller_id: 42,
        callee_id: 73,
        ..ended()
    };
    let (request, receipt, tag) = command(c::START_CALL);
    for (reply, valid) in [
        (changed(tag, outgoing), false),
        (
            wire::joined([receipt.clone(), changed(tag, ended())]),
            false,
        ),
        (
            wire::joined([changed(tag, outgoing), receipt.clone()]),
            true,
        ),
    ] {
        let result = exchange(
            &mut calls,
            c::START_CALL,
            &request,
            reply,
            typed(&client, c::START_CALL, &request),
        )
        .await;
        if valid {
            assert_eq!(result.unwrap(), receipt);
        } else {
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
    }
    for (method, terminal, previous) in [
        (c::DECLINE_CALL, ended(), ringing()),
        (
            c::CANCEL_CALL,
            outgoing,
            p::Call {
                state: ringing().state,
                revision: 1,
                ..outgoing
            },
        ),
        (c::END_CALL, ended(), active()),
    ] {
        let (request, _, tag) = command(method);
        let old = changed(tag, previous);
        let last = changed(tag, terminal);
        let reply = wire::joined([last.clone(), old.clone(), last]);
        assert!(exchange(
            &mut calls,
            method,
            &request,
            reply,
            typed(&client, method, &request)
        )
        .await
        .unwrap()
        .is_empty());
        for bad in [
            old,
            changed(
                tag,
                p::Call {
                    callee_media: Some(Default::default()),
                    ..terminal
                },
            ),
            wire::joined([
                changed(tag, terminal),
                changed(
                    tag,
                    p::Call {
                        revision: 4,
                        ..previous
                    },
                ),
            ]),
        ] {
            assert!(matches!(
                exchange(
                    &mut calls,
                    method,
                    &request,
                    bad,
                    typed(&client, method, &request)
                )
                .await,
                Err(TinkleError::Codec(_))
            ));
        }
    }
    client.close().await;
    host.close().await;
}

async fn step(
    calls: &mut Calls,
    work: &mut (impl std::future::Future + Unpin),
    method: &str,
    expected: &[u8],
    response: Vec<u8>,
) {
    let (request, reply) = take(calls, work, method).await;
    assert_eq!(request, expected);
    reply.send(Outcome::Payload(response)).unwrap();
}

async fn snapshot(calls: &mut Calls, work: &mut (impl std::future::Future + Unpin), call: p::Call) {
    step(
        calls,
        work,
        c::GET_CALL,
        &[8, 17],
        p::GetCallResponse { call: Some(call) }.encode_to_vec(),
    )
    .await;
}

#[tokio::test]
async fn interrupted_answer_never_accepts_after_drop_or_claims_a_sibling_win() {
    for phase in 0..4 {
        let (client, host, mut calls) =
            connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
        let cmd = client.direct_commands(42).await.unwrap();
        let mut work = Box::pin(cmd.answer(17));
        snapshot(&mut calls, &mut work, ringing()).await;
        let (_, config) = take(&mut calls, &mut work, c::GET_CALL_CONFIGURATION).await;
        if phase == 0 {
            drop(work);
            let _ = config.send(Outcome::Payload(configuration()));
            assert_eq!(cmd.selected().await.unwrap(), None);
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
            continue;
        }
        config.send(Outcome::Payload(configuration())).unwrap();
        let (_, ack) = take(&mut calls, &mut work, c::ACKNOWLEDGE_INCOMING_CALL).await;
        if phase == 1 {
            drop(work);
            let _ = ack.send(Outcome::Payload(vec![]));
            assert_eq!(cmd.selected().await.unwrap(), None);
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
            continue;
        }
        assert_eq!(cmd.selected().await.unwrap(), None);
        ack.send(Outcome::Payload(vec![])).unwrap();
        let (_, accept) = take(&mut calls, &mut work, c::ACCEPT_CALL).await;
        assert_eq!(cmd.selected().await.unwrap(), Some(17));
        if phase == 2 {
            accept.send(refusal(crate::ErrorCode::Aborted)).unwrap();
            snapshot(&mut calls, &mut work, active()).await;
            assert!(work.await.is_err());
            assert_eq!(cmd.selected().await.unwrap(), None);
        } else {
            accept.send(Outcome::Payload(vec![255])).unwrap();
            snapshot(&mut calls, &mut work, active()).await;
            endpoint_read(&mut calls, &mut work, connection(4)).await;
            work.await.unwrap();
            assert_eq!(cmd.selected().await.unwrap(), Some(17));
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn interrupted_decline_survives_socket_and_store_replacement_without_redispatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("selection.sqlite");
    let open = || Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    {
        let (client, host, mut calls) = connected(Some(open())).await;
        let cmd = client.direct_commands(42).await.unwrap();
        cmd.select(17).await.unwrap();
        let mut work = Box::pin(cmd.finish(17, Terminal::Decline, None));
        snapshot(&mut calls, &mut work, ringing()).await;
        let (_, held) = take(&mut calls, &mut work, c::DECLINE_CALL).await;
        host.suspend();
        drop(work);
        drop(held);
        client.close().await;
        host.close().await;
    }
    let (client, host, mut calls) = connected(Some(open())).await;
    let cmd = client.direct_commands(42).await.unwrap();
    for row in [
        ringing(),
        p::Call {
            revision: 1,
            ..ended()
        },
        p::Call {
            caller_id: 74,
            ..ended()
        },
    ] {
        let mut work = Box::pin(cmd.finish(17, Terminal::Decline, None));
        snapshot(&mut calls, &mut work, row).await;
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert!(calls.is_empty());
        assert_eq!(cmd.selected().await.unwrap(), Some(17));
    }
    let mut work = Box::pin(cmd.finish(17, Terminal::Decline, None));
    snapshot(&mut calls, &mut work, ended()).await;
    assert_eq!(work.await.unwrap(), ended());
    assert_eq!(cmd.selected().await.unwrap(), None);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn interrupted_dial_reopens_with_exact_bytes_and_only_looks_up_the_original_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dial.sqlite");
    let open = || Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let deployment = support::trust().outbox_namespace();
    let bytes = {
        let db = open();
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let cmd = client.direct_commands(42).await.unwrap();
        let mut work = Box::pin(cmd.start(73, true));
        step(
            &mut calls,
            &mut work,
            c::GET_CALL_CONFIGURATION,
            &[],
            configuration(),
        )
        .await;
        let (bytes, _held) = take(&mut calls, &mut work, c::START_CALL).await;
        assert_eq!(
            db.direct_intent(OWNER, &deployment).unwrap().dial.as_ref(),
            Some(&bytes)
        );
        host.suspend();
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
        bytes
    };
    let db = open();
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let cmd = client.direct_commands(42).await.unwrap();
    let dial = p::StartCallRequest::decode(bytes.as_slice()).unwrap();
    let selector = p::GetCallRequest {
        selector: Some(p::get_call_request::Selector::IdempotencyKey(
            dial.idempotency_key,
        )),
    }
    .encode_to_vec();
    let mut retry = Box::pin(cmd.start(73, true));
    let (request, reply) = take(&mut calls, &mut retry, c::GET_CALL).await;
    assert_eq!(request, selector);
    reply.send(refusal(crate::ErrorCode::NotFound)).unwrap();
    assert!(tokio::time::timeout(WAIT, retry).await.unwrap().is_err());
    assert!(calls.is_empty());
    let final_row = p::Call {
        caller_id: 42,
        callee_id: 73,
        ..ended()
    };
    for bad in [
        ended(),
        p::Call {
            revision: 0,
            ..final_row
        },
        p::Call {
            requested_media: 1,
            ..final_row
        },
        p::Call {
            caller_media: Some(Default::default()),
            ..final_row
        },
    ] {
        let mut work = Box::pin(cmd.recover());
        step(
            &mut calls,
            &mut work,
            c::GET_CALL,
            &selector,
            p::GetCallResponse { call: Some(bad) }.encode_to_vec(),
        )
        .await;
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert_eq!(
            db.direct_intent(OWNER, &deployment).unwrap().dial.as_ref(),
            Some(&bytes)
        );
    }
    let mut recover = Box::pin(cmd.recover());
    step(
        &mut calls,
        &mut recover,
        c::GET_CALL,
        &selector,
        p::GetCallResponse {
            call: Some(final_row),
        }
        .encode_to_vec(),
    )
    .await;
    assert_eq!(
        tokio::time::timeout(WAIT, recover).await.unwrap().unwrap(),
        Some(17)
    );
    assert_eq!(cmd.selected().await.unwrap(), Some(17));
    assert!(db.direct_intent(OWNER, &deployment).unwrap().dial.is_none());
    assert!(client
        .session_generation()
        .unwrap()
        .fresh_direct_call
        .lock()
        .unwrap()
        .is_none());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn managed_accept_does_not_grant_a_new_selection_or_trust_a_shared_snapshot_alone() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let cmd = client.direct_commands(42).await.unwrap();
    for call in [
        ended(),
        p::Call {
            caller_id: 42,
            ..ringing()
        },
        p::Call {
            revision: 0,
            ..ringing()
        },
    ] {
        let mut work = Box::pin(cmd.answer(17));
        snapshot(&mut calls, &mut work, call).await;
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
    }
    for replaced in [true, false] {
        let mut work = Box::pin(cmd.answer(17));
        snapshot(&mut calls, &mut work, ringing()).await;
        step(
            &mut calls,
            &mut work,
            c::GET_CALL_CONFIGURATION,
            &[],
            configuration(),
        )
        .await;
        step(
            &mut calls,
            &mut work,
            c::ACKNOWLEDGE_INCOMING_CALL,
            &[8, 17],
            vec![],
        )
        .await;
        let (bytes, reply) = take(&mut calls, &mut work, c::ACCEPT_CALL).await;
        assert_eq!(bytes, command(c::ACCEPT_CALL).0);
        assert_eq!(cmd.selected().await.unwrap(), Some(17));
        if replaced {
            cmd.release(17).await.unwrap();
            cmd.select(17).await.unwrap();
            reply
                .send(Outcome::Payload(command(c::ACCEPT_CALL).1))
                .unwrap();
        } else {
            reply.send(Outcome::Payload(vec![255])).unwrap();
            snapshot(&mut calls, &mut work, active()).await;
            let mut wrong = connection(4);
            wrong.session.as_mut().unwrap().session_id.clear();
            step(
                &mut calls,
                &mut work,
                c::GET_CALL_CONNECTION,
                &[8, 17],
                wire::message(1, wrong.encode_to_vec()),
            )
            .await;
        }
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert!(client
            .session_generation()
            .unwrap()
            .fresh_direct_call
            .lock()
            .unwrap()
            .is_none());
        assert!(calls.is_empty());
        cmd.release(17).await.unwrap();
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn managed_restart_reads_once_and_observations_use_independent_endpoint_sequences() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let cmd = client.direct_commands(42).await.unwrap();
    cmd.select(17).await.unwrap();
    let mut prepare = Box::pin(cmd.prepare_lane(17, Some(session(3)), true));
    snapshot(&mut calls, &mut prepare, active()).await;
    step(
        &mut calls,
        &mut prepare,
        c::GET_CALL_CONNECTION,
        &[8, 17],
        wire::message(1, connection(3).encode_to_vec()),
    )
    .await;
    // The CAS reply is not decodable. A private read proves only the current generation.
    step(
        &mut calls,
        &mut prepare,
        c::RESTART_CALL_CONNECTION,
        &command(c::RESTART_CALL_CONNECTION).0,
        vec![255],
    )
    .await;
    step(
        &mut calls,
        &mut prepare,
        c::GET_CALL_CONNECTION,
        &[8, 17],
        wire::message(1, connection(6).encode_to_vec()),
    )
    .await;
    step(
        &mut calls,
        &mut prepare,
        c::GET_CALL_CONFIGURATION,
        &[],
        configuration(),
    )
    .await;
    let lane = tokio::time::timeout(WAIT, prepare)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(lane.previous(42, 17).unwrap(), session(6));
    assert!(lane.observe_connection(0).await.is_err());
    for (sequence, state) in [(1, 1), (2, 2)] {
        let mut report = Box::pin(lane.observe_connection(state));
        let (bytes, reply) = take(&mut calls, &mut report, c::REPORT_CALL_CONNECTION_STATE).await;
        assert_eq!(
            p::ReportCallConnectionStateRequest::decode(bytes.as_slice()).unwrap(),
            p::ReportCallConnectionStateRequest {
                session: Some(session(6)),
                sequence,
                state
            }
        );
        reply.send(Outcome::Payload(vec![])).unwrap();
        tokio::time::timeout(WAIT, report).await.unwrap().unwrap();
    }
    let mut report = Box::pin(lane.report_media(1, false, false));
    let (bytes, held) = take(&mut calls, &mut report, c::SET_CALL_MEDIA_STATE).await;
    assert_eq!(
        p::SetCallMediaStateRequest::decode(bytes.as_slice()).unwrap(),
        p::SetCallMediaStateRequest {
            session: Some(session(6)),
            sequence: 1,
            state: Some(Default::default())
        }
    );
    let cmd = client.direct_commands(42).await.unwrap();
    let mut finish = Box::pin(cmd.finish(17, Terminal::End, Some(&lane)));
    snapshot(&mut calls, &mut finish, active()).await;
    step(
        &mut calls,
        &mut finish,
        c::GET_CALL_CONNECTION,
        &[8, 17],
        wire::message(1, connection(6).encode_to_vec()),
    )
    .await;
    step(&mut calls, &mut finish, c::END_CALL, &[8, 17], vec![]).await;
    snapshot(&mut calls, &mut finish, ended()).await;
    assert_eq!(
        tokio::time::timeout(WAIT, finish).await.unwrap().unwrap(),
        ended()
    );
    held.send(Outcome::Payload(vec![])).unwrap();
    assert!(tokio::time::timeout(WAIT, report).await.unwrap().is_err());
    assert_eq!(cmd.selected().await.unwrap(), None);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn ambiguous_invitation_action_never_escalates_or_repeats_before_terminal_readback() {
    for (method, intent) in [
        (c::DECLINE_CALL, Terminal::Decline),
        (c::CANCEL_CALL, Terminal::Cancel),
    ] {
        let (client, host, mut calls) =
            connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
        let cmd = client.direct_commands(42).await.unwrap();
        cmd.select(17).await.unwrap();
        let invitation = if method == c::DECLINE_CALL {
            ringing()
        } else {
            p::Call {
                caller_id: 42,
                callee_id: 73,
                ..ringing()
            }
        };
        let mut finish = Box::pin(cmd.finish(17, intent, None));
        snapshot(&mut calls, &mut finish, invitation).await;
        step(&mut calls, &mut finish, method, &[8, 17], vec![255]).await;
        snapshot(
            &mut calls,
            &mut finish,
            p::Call {
                revision: 1,
                state: ended().state,
                ..invitation
            },
        )
        .await;
        assert!(tokio::time::timeout(WAIT, finish).await.unwrap().is_err());
        let mut stale = Box::pin(cmd.finish(17, intent, None));
        snapshot(
            &mut calls,
            &mut stale,
            p::Call {
                state: ended().state,
                ..invitation
            },
        )
        .await;
        assert!(tokio::time::timeout(WAIT, stale).await.unwrap().is_err());
        assert_eq!(cmd.selected().await.unwrap(), Some(17));
        let mut again = Box::pin(cmd.finish(17, intent, None));
        snapshot(&mut calls, &mut again, invitation).await;
        assert!(tokio::time::timeout(WAIT, again).await.unwrap().is_err());
        assert_eq!(cmd.selected().await.unwrap(), Some(17));
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn terminal_success_cannot_release_a_reselected_call() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let cmd = client.direct_commands(42).await.unwrap();
    cmd.select(17).await.unwrap();
    let mut finish = Box::pin(cmd.finish(17, Terminal::Decline, None));
    snapshot(&mut calls, &mut finish, ringing()).await;
    step(&mut calls, &mut finish, c::DECLINE_CALL, &[8, 17], vec![]).await;
    let (_, reply) = take(&mut calls, &mut finish, c::GET_CALL).await;
    cmd.release(17).await.unwrap();
    cmd.select(17).await.unwrap();
    reply
        .send(Outcome::Payload(
            p::GetCallResponse {
                call: Some(ended()),
            }
            .encode_to_vec(),
        ))
        .unwrap();
    assert!(finish.await.is_err());
    assert_eq!(cmd.selected().await.unwrap(), Some(17));
    let mut recovery = Box::pin(cmd.finish(17, Terminal::Decline, None));
    snapshot(&mut calls, &mut recovery, ended()).await;
    assert_eq!(recovery.await.unwrap(), ended());
    assert_eq!(cmd.selected().await.unwrap(), None);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

async fn endpoint_read(
    calls: &mut Calls,
    work: &mut (impl std::future::Future + Unpin),
    endpoint: p::CallConnection,
) {
    step(
        calls,
        work,
        c::GET_CALL_CONNECTION,
        &[8, 17],
        wire::message(1, endpoint.encode_to_vec()),
    )
    .await;
}

async fn install_lane(
    client: &Client,
    calls: &mut Calls,
    generation: u64,
) -> direct_calls::signals::Lane {
    install_connection(client, calls, connection(generation)).await
}

async fn install_connection(
    client: &Client,
    calls: &mut Calls,
    current: p::CallConnection,
) -> direct_calls::signals::Lane {
    let generation = current.session.as_ref().unwrap().generation;
    let cmd = client.direct_commands(42).await.unwrap();
    cmd.select(17).await.unwrap();
    let mut work = Box::pin(cmd.prepare_lane(17, Some(session(generation - 1)), true));
    snapshot(calls, &mut work, active()).await;
    endpoint_read(calls, &mut work, connection(generation - 1)).await;
    step(
        calls,
        &mut work,
        c::RESTART_CALL_CONNECTION,
        &wire::message(1, session(generation - 1).encode_to_vec()),
        wire::message(1, current.encode_to_vec()),
    )
    .await;
    endpoint_read(calls, &mut work, current).await;
    step(
        calls,
        &mut work,
        c::GET_CALL_CONFIGURATION,
        &[],
        configuration(),
    )
    .await;
    tokio::time::timeout(WAIT, work)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn native_peer_claim_deadline_and_live_relay_expiry_are_independent() {
    use crate::call_media::MediaCall;
    use std::time::{SystemTime, UNIX_EPOCH};
    let call = MediaCall::Direct { id: 17 };
    for claimed in [false, true] {
        let (client, host, mut calls) =
            connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
        let mut granted = connection(3);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        granted.ice_servers[0].expires_at.as_mut().unwrap().seconds = now.as_secs() as i64 + 120;
        let lane = install_connection(&client, &mut calls, granted).await;
        let ticket = lane.media_ticket();
        tokio::time::pause();
        if claimed {
            ticket.claim(&client, 42, call).unwrap();
        }
        tokio::time::advance(Duration::from_secs(61)).await;
        assert!(lane.check().is_ok());
        assert_eq!(ticket.current(), claimed);
        assert!(ticket.claim(&client, 42, call).is_err());
        if claimed {
            let mut stop = Box::pin(ticket.revoked());
            assert!(futures_util::poll!(&mut stop).is_pending());
            tokio::time::advance(Duration::from_secs(60)).await;
            tokio::time::timeout(WAIT, stop).await.unwrap();
            assert!(!ticket.current());
        }
        tokio::time::resume();
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn endpoint_notices_are_private_coalesced_and_never_replayed() {
    use crate::call_media::MediaCall;
    use p::update::Change;
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let direct = MediaCall::Direct { id: 17 };
    assert!(client.subscribe_call_effects(42, direct).await.is_err());
    let lane = install_lane(&client, &mut calls, 3).await.attach().unwrap();
    assert!(client.subscribe_call_effects(43, direct).await.is_err());
    assert!(client
        .subscribe_call_effects(42, MediaCall::Group { id: 17 })
        .await
        .is_err());
    let first = client.subscribe_call_effects(42, direct).await.unwrap();
    let second = client.subscribe_call_effects(42, direct).await.unwrap();
    let socket = client.session_generation().unwrap();
    let mgr = client.live_mgr().await.unwrap();
    let inbox = mgr.calls.as_ref().unwrap();
    let signal = |call_id, generation| p::Update {
        change: Some(Change::CallSignalsAvailable(p::CallSignalsAvailable {
            call_id,
            generation,
        })),
    };
    let receive =
        |items: &[p::Update]| inbox.apply(items, client.reconcile_epoch(), socket.source_revision);
    let mut waiting = Box::pin(first.next());
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert!(first.next().await.is_err());
    socket.call_visibility.observe(&[signal(17, 3)]);
    receive(&[signal(18, 3), signal(17, 2), signal(17, 9)]);
    assert!(futures_util::poll!(&mut waiting).is_pending());
    receive(&[signal(17, 3), signal(17, 3)]);
    let change = tokio::time::timeout(WAIT, waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(change.signals && !change.status && !change.roster && !change.presentations);
    first.stop();
    assert!(first.next().await.unwrap().is_none());
    assert!(second.next().await.unwrap().unwrap().signals);
    let mut more = Box::pin(second.next());
    assert!(futures_util::poll!(&mut more).is_pending());
    let refresh = |generation| p::Update {
        change: Some(Change::CallConnectionRefreshRequired(
            p::CallConnectionRefreshRequired {
                call_id: 17,
                generation,
            },
        )),
    };
    receive(&[refresh(2), refresh(3)]);
    assert!(futures_util::poll!(&mut more).is_pending());
    assert!(lane.check().is_ok());
    receive(&[refresh(4)]);
    let change = tokio::time::timeout(WAIT, more)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(change.status && !change.signals && !change.roster && !change.presentations);
    assert!(lane.check().is_err());
    let mut more = Box::pin(second.next());
    lane.close();
    receive(&[signal(17, 3), refresh(5)]);
    assert!(futures_util::poll!(&mut more).is_pending());
    second.stop();
    assert!(more.await.unwrap().is_none());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn native_peer_tickets_bind_one_engine_to_the_issuing_client_and_endpoint() {
    use crate::call_media::MediaCall;
    let direct = MediaCall::Direct { id: 17 };
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let (other, different, _) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let lane = install_lane(&client, &mut calls, 3).await;
    let ticket = lane.media_ticket();
    assert!(!ticket.current());
    assert!(ticket.claim(&other, 42, direct).is_err());
    assert!(ticket.claim(&client, 43, direct).is_err());
    assert!(ticket
        .claim(&client, 42, MediaCall::Group { id: 17 })
        .is_err());
    assert!(ticket
        .claim(&client, 42, MediaCall::Direct { id: 18 })
        .is_err());
    let grant = ticket.claim(&client, 42, direct).unwrap();
    assert_eq!((grant.generation, grant.relays.len()), (3, 1));
    assert!(ticket.current() && lane.media_ticket().claim(&client, 42, direct).is_err());
    let mut revoked = Box::pin(ticket.revoked());
    assert!(futures_util::poll!(&mut revoked).is_pending());
    let g = client.session_generation().unwrap();
    g.call_visibility
        .revoke(p::call_reference::Kind::GroupCallId(17));
    assert!(ticket.current());
    client
        .direct_commands(42)
        .await
        .unwrap()
        .release(17)
        .await
        .unwrap();
    tokio::time::timeout(WAIT, revoked).await.unwrap();
    assert!(!ticket.current());
    let replacement = install_lane(&client, &mut calls, 6).await;
    let next = replacement.media_ticket();
    next.claim(&client, 42, direct).unwrap();
    lane.close();
    assert!(next.current());
    g.call_visibility.observe(&[p::Update {
        change: Some(p::update::Change::CallChanged(p::CallChanged {
            call: Some(ended()),
        })),
    }]);
    tokio::time::timeout(WAIT, next.revoked()).await.unwrap();
    assert!(!next.current() && calls.is_empty());
    client.close().await;
    host.close().await;
    other.close().await;
    different.close().await;
}

#[tokio::test]
async fn restored_selection_cannot_reset_cursors_or_escape_failed_terminal_storage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restored.sqlite");
    let db = Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let (client, host, mut calls) = connected(Some(db)).await;
    let lane = install_lane(&client, &mut calls, 3).await;
    let cmd = client.direct_commands(42).await.unwrap();
    cmd.release(17).await.unwrap();
    assert!(lane.check().is_err());
    cmd.select(17).await.unwrap();
    let mut prepare = Box::pin(client.direct_commands(42).await.unwrap().prepare_lane(
        17,
        Some(session(2)),
        false,
    ));
    snapshot(&mut calls, &mut prepare, active()).await;
    endpoint_read(&mut calls, &mut prepare, connection(3)).await;
    let (request, receipt, _) = command(c::RESTART_CALL_CONNECTION);
    step(
        &mut calls,
        &mut prepare,
        c::RESTART_CALL_CONNECTION,
        &request,
        receipt,
    )
    .await;
    endpoint_read(&mut calls, &mut prepare, connection(6)).await;
    let (_, held) = take(&mut calls, &mut prepare, c::GET_CALL_CONFIGURATION).await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER refuse BEFORE UPDATE ON direct_intent_v1
        BEGIN SELECT RAISE(ABORT,'held'); END;",
    )
    .unwrap();
    let mut finish = Box::pin(cmd.finish(17, Terminal::End, None));
    snapshot(&mut calls, &mut finish, ended()).await;
    assert!(finish.await.is_err());
    held.send(Outcome::Payload(configuration())).unwrap();
    assert!(prepare.await.is_err());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn fresh_dial_cannot_install_a_changed_peer_role_or_media() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let cmd = client.direct_commands(42).await.unwrap();
    let mut start = Box::pin(cmd.start(73, false));
    step(
        &mut calls,
        &mut start,
        c::GET_CALL_CONFIGURATION,
        &[],
        configuration(),
    )
    .await;
    let (_, reply) = take(&mut calls, &mut start, c::START_CALL).await;
    reply.send(Outcome::Payload(wire::scalar(1, 17))).unwrap();
    assert_eq!(start.await.unwrap(), 17);
    let expected = p::Call {
        caller_id: 42,
        callee_id: 73,
        requested_media: 1,
        ..active()
    };
    for wrong in [
        p::Call {
            callee_id: 74,
            ..expected
        },
        p::Call {
            requested_media: 2,
            ..expected
        },
        p::Call {
            caller_id: 73,
            callee_id: 42,
            ..expected
        },
    ] {
        let mut work = Box::pin(
            client
                .direct_commands(42)
                .await
                .unwrap()
                .prepare_lane(17, None, false),
        );
        snapshot(&mut calls, &mut work, wrong).await;
        endpoint_read(&mut calls, &mut work, connection(3)).await;
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn failed_terminal_storage_still_revokes_the_installed_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("selection.sqlite");
    let db = Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let (client, host, mut calls) = connected(Some(db)).await;
    let lane = install_lane(&client, &mut calls, 3).await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER refuse BEFORE UPDATE ON direct_intent_v1
        BEGIN SELECT RAISE(ABORT,'held'); END;",
    )
    .unwrap();
    let cmd = client.direct_commands(42).await.unwrap();
    let mut finish = Box::pin(cmd.finish(17, Terminal::End, Some(&lane)));
    snapshot(&mut calls, &mut finish, active()).await;
    endpoint_read(&mut calls, &mut finish, connection(3)).await;
    step(&mut calls, &mut finish, c::END_CALL, &[8, 17], vec![]).await;
    snapshot(&mut calls, &mut finish, ended()).await;
    assert!(finish.await.is_err());
    assert_eq!(cmd.selected().await.unwrap(), Some(17));
    assert!(lane.connection().is_err());
    assert!(lane.observe_connection(2).await.is_err());
    sql.execute_batch("DROP TRIGGER refuse").unwrap();
    let mut recover = Box::pin(cmd.finish(17, Terminal::End, None));
    snapshot(&mut calls, &mut recover, ended()).await;
    assert_eq!(recover.await.unwrap(), ended());
    assert_eq!(cmd.selected().await.unwrap(), None);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_preparation_loses_to_reselection_or_newer_lane_publication() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let cmd = client.direct_commands(42).await.unwrap();
    cmd.select(17).await.unwrap();
    let mut stale = Box::pin(
        client
            .direct_commands(42)
            .await
            .unwrap()
            .prepare_lane(17, None, false),
    );
    snapshot(&mut calls, &mut stale, active()).await;
    let (_, held) = take(&mut calls, &mut stale, c::GET_CALL_CONNECTION).await;
    cmd.release(17).await.unwrap();
    cmd.select(17).await.unwrap();
    held.send(Outcome::Payload(wire::message(
        1,
        connection(3).encode_to_vec(),
    )))
    .unwrap();
    assert!(tokio::time::timeout(WAIT, stale).await.unwrap().is_err());
    assert!(calls.is_empty()); // In particular, no CAS against the new selection.

    let old_lane = install_lane(&client, &mut calls, 3).await;
    let mut reused = Box::pin(client.direct_commands(42).await.unwrap().prepare_lane(
        17,
        Some(session(2)),
        false,
    ));
    snapshot(&mut calls, &mut reused, active()).await;
    endpoint_read(&mut calls, &mut reused, connection(3)).await;
    assert!(tokio::time::timeout(WAIT, reused).await.unwrap().is_err());
    assert!(calls.is_empty());
    let previous = old_lane.previous(42, 17).unwrap();
    let mut older = Box::pin(client.direct_commands(42).await.unwrap().prepare_lane(
        17,
        Some(previous),
        false,
    ));
    snapshot(&mut calls, &mut older, active()).await;
    endpoint_read(&mut calls, &mut older, connection(4)).await;
    let (_, held) = take(&mut calls, &mut older, c::GET_CALL_CONFIGURATION).await;
    let newer = install_lane(&client, &mut calls, 5).await;
    held.send(Outcome::Payload(configuration())).unwrap();
    assert!(tokio::time::timeout(WAIT, older).await.unwrap().is_err());
    assert!(old_lane.previous(42, 17).is_err());
    old_lane.close();
    assert_eq!(newer.previous(42, 17).unwrap(), session(5));
    cmd.release(17).await.unwrap();
    assert!(newer.check().is_err());
    assert!(newer.connection().is_err());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn successful_restart_requires_the_issued_endpoint_on_private_readback() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let mut wrong_session = connection(6);
    wrong_session.session.as_mut().unwrap().session_id = "another endpoint".into();
    for current in [connection(4), wrong_session, connection(7), connection(6)] {
        let cmd = client.direct_commands(42).await.unwrap();
        // Each readback is an independent restart, not a retry of a prior CAS.
        cmd.release(17).await.unwrap();
        cmd.select(17).await.unwrap();
        let mut work = Box::pin(cmd.prepare_lane(17, Some(session(3)), true));
        snapshot(&mut calls, &mut work, active()).await;
        endpoint_read(&mut calls, &mut work, connection(3)).await;
        let (request, receipt, _) = command(c::RESTART_CALL_CONNECTION);
        step(
            &mut calls,
            &mut work,
            c::RESTART_CALL_CONNECTION,
            &request,
            receipt,
        )
        .await;
        let matches = current.session == Some(session(6));
        endpoint_read(&mut calls, &mut work, current).await;
        if matches {
            step(
                &mut calls,
                &mut work,
                c::GET_CALL_CONFIGURATION,
                &[],
                configuration(),
            )
            .await;
            let lane = tokio::time::timeout(WAIT, work)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(lane.previous(42, 17).unwrap(), session(6));
        } else {
            assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        }
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn accepted_session_cannot_authorize_a_different_private_endpoint() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let cmd = client.direct_commands(42).await.unwrap();
    let mut answer = Box::pin(cmd.answer(17));
    snapshot(&mut calls, &mut answer, ringing()).await;
    step(
        &mut calls,
        &mut answer,
        c::GET_CALL_CONFIGURATION,
        &[],
        configuration(),
    )
    .await;
    step(
        &mut calls,
        &mut answer,
        c::ACKNOWLEDGE_INCOMING_CALL,
        &[8, 17],
        vec![],
    )
    .await;
    let (request, receipt, _) = command(c::ACCEPT_CALL);
    step(&mut calls, &mut answer, c::ACCEPT_CALL, &request, receipt).await;
    tokio::time::timeout(WAIT, answer).await.unwrap().unwrap();
    let mut work = Box::pin(cmd.prepare_lane(17, None, false));
    snapshot(&mut calls, &mut work, active()).await;
    let mut wrong = connection(3);
    wrong.session.as_mut().unwrap().session_id = "another endpoint".into();
    endpoint_read(&mut calls, &mut work, wrong).await;
    assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn reports_belong_to_one_lane_and_share_sequences_with_explicit_observations() {
    use direct_calls::signals::MediaChange;
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let (other, peer, mut other_calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let lane = install_lane(&client, &mut calls, 3).await;
    let foreign = install_lane(&other, &mut other_calls, 3).await;
    let reserve = |lane: &direct_calls::signals::Lane| {
        lane.media_observed(MediaChange::Camera, false, true)
            .unwrap()
            .unwrap()
    };
    let report = reserve(&lane);
    let foreign_report = reserve(&foreign);
    assert!(!lane.stop_required(&foreign_report));
    assert!(lane.deliver(&foreign_report).await.is_err());
    assert!(lane.report_media(1, false, false).await.is_err());
    let mut submit = Box::pin(lane.deliver(&report));
    let (bytes, held) = take(&mut calls, &mut submit, c::SET_CALL_MEDIA_STATE).await;
    assert_eq!(
        p::SetCallMediaStateRequest::decode(bytes.as_slice())
            .unwrap()
            .sequence,
        1
    );
    drop(submit);
    let _ = held.send(Outcome::Payload(vec![]));
    assert!(lane.deliver(&report).await.is_err());
    let superseded = reserve(&lane);
    let mut explicit = Box::pin(lane.report_media(8, false, false));
    let (_, reply) = take(&mut calls, &mut explicit, c::SET_CALL_MEDIA_STATE).await;
    reply.send(Outcome::Payload(vec![])).unwrap();
    tokio::time::timeout(WAIT, explicit).await.unwrap().unwrap();
    assert!(lane.deliver(&superseded).await.is_err());
    assert!(!lane.stop_required(&superseded));
    assert!(lane.report_media(8, true, false).await.is_err());
    let next = reserve(&lane);
    let mut submit = Box::pin(lane.deliver(&next));
    let (bytes, reply) = take(&mut calls, &mut submit, c::SET_CALL_MEDIA_STATE).await;
    assert_eq!(
        p::SetCallMediaStateRequest::decode(bytes.as_slice())
            .unwrap()
            .sequence,
        9
    );
    reply.send(Outcome::Payload(vec![])).unwrap();
    tokio::time::timeout(WAIT, submit).await.unwrap().unwrap();
    assert!(lane.deliver(&next).await.is_err());

    assert!(lane.report_connection(4, 0).await.is_err());
    let mut report = Box::pin(lane.report_connection(4, 1));
    let (_, reply) = take(&mut calls, &mut report, c::REPORT_CALL_CONNECTION_STATE).await;
    reply.send(Outcome::Payload(vec![])).unwrap();
    tokio::time::timeout(WAIT, report).await.unwrap().unwrap();
    assert!(lane.report_connection(4, 2).await.is_err());
    let mut report = Box::pin(lane.observe_connection(2));
    let (bytes, held) = take(&mut calls, &mut report, c::REPORT_CALL_CONNECTION_STATE).await;
    assert_eq!(
        p::ReportCallConnectionStateRequest::decode(bytes.as_slice())
            .unwrap()
            .sequence,
        5
    );
    client
        .session_state
        .denial(client.session_generation().unwrap());
    let _ = held.send(Outcome::Payload(vec![]));
    assert!(tokio::time::timeout(WAIT, report).await.unwrap().is_err());
    assert!(lane.check().is_err());
    assert!(lane.observe_connection(3).await.is_err());
    assert!(lane
        .media_observed(MediaChange::Stopped, false, false)
        .is_err());
    assert!(calls.is_empty() && other_calls.is_empty());
    client.close().await;
    other.close().await;
    host.close().await;
    peer.close().await;
}

#[tokio::test]
async fn dropping_a_dispatched_restart_does_not_rearm_the_old_lane() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(crate::Storage::open_in_memory().unwrap()))).await;
    let lane = install_lane(&client, &mut calls, 3).await;
    let previous = lane.previous(42, 17).unwrap();
    let cmd = client.direct_commands(42).await.unwrap();
    let mut work = Box::pin(cmd.prepare_lane(17, Some(previous), true));
    snapshot(&mut calls, &mut work, active()).await;
    endpoint_read(&mut calls, &mut work, connection(3)).await;
    let (bytes, held) = take(&mut calls, &mut work, c::RESTART_CALL_CONNECTION).await;
    let (request, receipt, _) = command(c::RESTART_CALL_CONNECTION);
    assert_eq!(bytes, request);
    drop(work);
    let _ = held.send(Outcome::Payload(receipt));
    assert!(lane.check().is_err());
    assert!(lane.report_media(1, false, false).await.is_err());
    assert!(lane.report_connection(1, 1).await.is_err());
    let mut stale = Box::pin(
        client
            .direct_commands(42)
            .await
            .unwrap()
            .prepare_lane(17, None, false),
    );
    snapshot(&mut calls, &mut stale, active()).await;
    endpoint_read(&mut calls, &mut stale, connection(3)).await;
    assert!(tokio::time::timeout(WAIT, stale).await.unwrap().is_err());
    assert!(calls.is_empty());
    let mut recovery = Box::pin(
        client
            .direct_commands(42)
            .await
            .unwrap()
            .prepare_lane(17, None, false),
    );
    snapshot(&mut calls, &mut recovery, active()).await;
    endpoint_read(&mut calls, &mut recovery, connection(6)).await;
    step(
        &mut calls,
        &mut recovery,
        c::GET_CALL_CONFIGURATION,
        &[],
        configuration(),
    )
    .await;
    let winner = recovery.await.unwrap().unwrap();
    assert_eq!(winner.previous(42, 17).unwrap(), session(6));
    let visibility = &client.session_generation().unwrap().call_visibility;
    let refresh = |generation| p::Update {
        change: Some(p::update::Change::CallConnectionRefreshRequired(
            p::CallConnectionRefreshRequired {
                call_id: 17,
                generation,
            },
        )),
    };
    visibility.observe(&[refresh(5), refresh(6)]);
    assert!(winner.check().is_ok());
    visibility.observe(&[refresh(7)]);
    assert!(winner.check().is_err());
    assert!(winner.observe_connection(2).await.is_err());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn reconnect_pulls_the_new_private_prefix_without_a_wake() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("selection.sqlite");
    let open = || Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let (client, host, mut calls) = connected(Some(open())).await;
    let lane = install_lane(&client, &mut calls, 3).await;
    host.suspend();
    client.close().await;
    host.close().await;
    assert!(lane.next().await.is_err());
    let (client, host, mut calls) = connected(Some(open())).await;
    let cmd = client.direct_commands(42).await.unwrap();
    assert_eq!(cmd.selected().await.unwrap(), Some(17));
    let mut prepare = Box::pin(cmd.prepare_lane(17, None, false));
    snapshot(&mut calls, &mut prepare, active()).await;
    endpoint_read(&mut calls, &mut prepare, connection(3)).await;
    let (request, receipt, _) = command(c::RESTART_CALL_CONNECTION);
    step(
        &mut calls,
        &mut prepare,
        c::RESTART_CALL_CONNECTION,
        &request,
        receipt,
    )
    .await;
    endpoint_read(&mut calls, &mut prepare, connection(6)).await;
    step(
        &mut calls,
        &mut prepare,
        c::GET_CALL_CONFIGURATION,
        &[],
        configuration(),
    )
    .await;
    let winner = prepare.await.unwrap().unwrap();
    let mut next = Box::pin(winner.next());
    let (bytes, reply) = take(&mut calls, &mut next, c::LIST_CALL_SIGNALS).await;
    assert_eq!(
        p::ListCallSignalsRequest::decode(bytes.as_slice())
            .unwrap()
            .session,
        Some(session(6))
    );
    reply
        .send(Outcome::Payload(
            p::ListCallSignalsResponse {
                acknowledged_through: 0,
                signals: vec![p::CallSignal {
                    position: 1,
                    session: Some(session(6)),
                    expires_at: Some(prost_types::Timestamp {
                        seconds: 4_102_444_800,
                        nanos: 0,
                    }),
                    payload: Some(p::CallSignalPayload {
                        kind: Some(p::call_signal_payload::Kind::Offer("fixture".into())),
                    }),
                }],
            }
            .encode_to_vec(),
        ))
        .unwrap();
    assert!(matches!(
        next.await.unwrap(),
        direct_calls::signals::Effect::Apply { position: 1, .. }
    ));
    assert!(calls.is_empty());
    winner.close();
    assert!(winner.accepted(1).await.is_err());
    client.close().await;
    host.close().await;
}
