use super::*;
use p::call::State;

fn call(state: State) -> p::Call {
    p::Call {
        call_id: i64::MAX,
        caller_id: 42,
        callee_id: 73,
        revision: u64::MAX,
        requested_media: p::CallMediaKind::Video as i32,
        profile: p::CallProfile::WebrtcRelayV1 as i32,
        caller_media: Some(p::CallMediaState {
            camera_enabled: true,
            microphone_enabled: false,
        }),
        state: Some(state),
        ..Default::default()
    }
}

#[test]
fn summary_round_trips_identity_media_and_deadlines() {
    let mut ringing = p::CallRinging::default();
    let expiry = ringing.expires_at.get_or_insert_default();
    expiry.seconds = 4_000_000_000;
    expiry.nanos = 123_999_999;
    let row = call(State::Ringing(ringing));
    let summary = DirectCallSummary::project(row).unwrap();
    type Tag = crate::UniFfiTag;
    let bytes = <DirectCallSummary as uniffi::Lower<Tag>>::lower(summary);
    let value = <DirectCallSummary as uniffi::Lift<Tag>>::try_lift(bytes).unwrap();
    assert_eq!((value.call_id, value.revision), (i64::MAX, u64::MAX));
    assert_eq!((value.caller_id, value.callee_id), (42, 73));
    assert_eq!(value.requested_media, DirectCallMedia::Video);
    let media = value.caller_media.unwrap();
    assert!(media.camera_enabled && !media.microphone_enabled);
    assert!(value.callee_media.is_none());
    assert_eq!(
        value.state,
        DirectCallState::Ringing {
            expires_at_ms: 4_000_000_000_123,
            received_at_ms: None,
        }
    );
    let connecting = p::CallConnecting {
        expires_at: ringing.expires_at,
        accepted_at: None,
    };
    let value = DirectCallSummary::project(call(State::Connecting(connecting))).unwrap();
    assert_eq!(
        value.state,
        DirectCallState::Connecting {
            expires_at_ms: 4_000_000_000_123,
            accepted_at_ms: None,
        }
    );
    let mut row = call(State::Active(p::CallActive {
        started_at: ringing.expires_at,
    }));
    row.requested_media = p::CallMediaKind::Voice as i32;
    let value = DirectCallSummary::project(row).unwrap();
    assert_eq!(value.requested_media, DirectCallMedia::Voice);
    assert_eq!(
        value.state,
        DirectCallState::Active {
            started_at_ms: Some(4_000_000_000_123),
        }
    );
}

#[test]
fn terminal_summary_uses_server_outcome_not_intent() {
    use DirectCallEndReason::*;
    for (reason, expected) in [
        (0, Undisclosed),
        (1, Completed),
        (2, Declined),
        (3, Cancelled),
        (4, NoAnswer),
        (5, Busy),
        (6, Failed),
        (99, Unknown),
    ] {
        let row = call(State::Ended(p::CallEnded {
            reason,
            ended_at: None,
            duration_seconds: Some(0),
        }));
        let value = DirectCallSummary::project(row).unwrap();
        assert!(value.caller_media.is_none() && value.callee_media.is_none());
        assert_eq!(
            value.state,
            DirectCallState::Ended {
                reason: expected,
                ended_at_ms: None,
                duration_seconds: Some(0),
            }
        );
    }
    assert!(Terminal::from(DirectFinish::Cancel) == Terminal::Cancel);
    assert!(Terminal::from(DirectFinish::Decline) == Terminal::Decline);
    assert!(Terminal::from(DirectFinish::End) == Terminal::End);
}

#[test]
fn malformed_summaries_fail_closed() {
    let row = call(State::Active(Default::default()));
    let mut bad_time = row;
    bad_time.created_at.get_or_insert_default().seconds = i64::MAX;
    let mut ringing = p::CallRinging::default();
    let expiry = ringing.expires_at.get_or_insert_default();
    expiry.seconds = 4_000_000_000;
    expiry.nanos = 1_000_000_000;
    for bad in [
        bad_time,
        p::Call { state: None, ..row },
        p::Call {
            requested_media: 99,
            ..row
        },
        call(State::Ringing(ringing)),
        call(State::Ringing(Default::default())),
        call(State::Connecting(Default::default())),
    ] {
        assert!(matches!(
            DirectCallSummary::project(bad),
            Err(FfiError::Codec(_))
        ));
    }
}

#[tokio::test]
async fn typed_methods_reject_invalid_ids_and_missing_sessions() {
    let client = crate::client::disconnected_test_client();
    for (owner, exact, known) in [
        (0, None, None),
        (42, Some(-1), None),
        (42, Some(7), Some(0)),
    ] {
        assert!(matches!(
            client
                .discover_direct_call_summary(owner, exact, known)
                .await,
            Err(FfiError::Codec(_))
        ));
    }
    assert!(matches!(
        client.discover_direct_call_summary(42, None, None).await,
        Err(FfiError::NotConnected)
    ));
    for (owner, call) in [(0, 7), (42, -1)] {
        assert!(matches!(
            client
                .finish_direct_call(owner, call, DirectFinish::Decline, None)
                .await,
            Err(FfiError::Codec(_))
        ));
    }
    for intent in [
        DirectFinish::Cancel,
        DirectFinish::Decline,
        DirectFinish::End,
    ] {
        assert!(matches!(
            client.finish_direct_call(42, 7, intent, None).await,
            Err(FfiError::NotConnected)
        ));
    }
}
