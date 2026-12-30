//! Public SDK enrollment and session lifecycle over encrypted loopback TCP.
#![cfg(all(unix, not(target_arch = "wasm32")))]

#[path = "support/session_peer.rs"]
mod session_peer;
#[path = "support/session_store.rs"]
mod session_store;
mod support;

use prost::Message;
use session_peer::{Peer, OTHER_PHONE, PHONE};
use session_store::DiskStore;
use std::{
    future::Future,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use syntra_core::ErrorCode;
use syntra_net::tcp::HostHandle;
use tinkle_sdk::{
    Client, EnrollmentObservation, SecureEnrollmentStore, SecureWrite, SessionAuthorization,
    SessionCleanup, SessionSignOutReason, SessionState, SessionStateSubscription, SignInDetails,
    TinkleError,
};
use tinkle_sdk_schema::{methods::accountservice as account, proto as p};

async fn bounded<T>(flow: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), Box::pin(flow))
        .await
        .expect("bounded encrypted fixture flow")
}

struct Device {
    client: Client,
    store: Arc<DiskStore>,
    active: p::DeviceEnrollmentStatus,
    host: HostHandle,
}

impl Device {
    fn id(&self) -> &str {
        &self.active.session_id
    }

    async fn close(self) {
        self.client.close().await;
        self.host.close().await;
    }

    async fn hint(&self, id: &str) {
        self.host
            .host
            .notify(
                prost_types::Any {
                    type_url: "type.googleapis.com/tinkle.v1.SessionChanged".into(),
                    value: p::SessionChanged {
                        session_id: id.into(),
                    }
                    .encode_to_vec(),
                }
                .encode_to_vec(),
            )
            .await
            .unwrap();
    }
}

async fn enroll(peer: &Peer, phone: &str, new_user: bool) -> Device {
    let client = peer.client();
    let store = DiskStore::new();
    let (connected, challenge) = tokio::join!(client.connect(), peer.bootstrap());
    connected.unwrap();
    let response = client
        .auth()
        .send_code(p::SendCodeRequest {
            phone_number: phone.into(),
            lang_code: "en".into(),
        })
        .await
        .unwrap();
    let input =
        SignInDetails::new(phone.into(), "123456".into(), response.verification_id).unwrap();
    let operation = client.prepare_enrollment(store.clone()).await.unwrap();
    store.gate.store(true, Ordering::SeqCst);
    let sign_in = async {
        let auth = client.auth();
        let signing = auth.sign_in(input, &operation);
        tokio::pin!(signing);
        tokio::select! {
            _ = &mut signing => panic!("SignIn returned before durable candidate acknowledgement"),
            _ = store.entered.notified() => {}
        }
        let pending = store.snapshot().await;
        assert!(pending.has_pending && pending.active.is_none());
        assert_eq!(*store.events.lock().unwrap(), [SecureWrite::Operation]);
        store.gate.store(false, Ordering::SeqCst);
        store.release.notify_one();
        signing.await.unwrap()
    };
    let (signed, delivery) = tokio::join!(sign_in, peer.bootstrap());
    challenge.close().await;
    delivery.close().await;
    assert_eq!(signed.is_new_user, new_user);
    assert_eq!(
        signed.enrollment.status().state(),
        p::DeviceEnrollmentState::Staged
    );
    assert_eq!(client.principal().await, "unknown");
    assert!(store.snapshot().await.active.is_none());
    // A fresh ordinary socket after delivery must still be Bootstrap. A
    // disconnected provisioning socket would not exercise admission at all.
    let (connected, bootstrap) = tokio::join!(client.reconnect(), peer.bootstrap());
    connected.unwrap();
    assert_eq!(
        client.account().get_sessions().await.unwrap_err().code(),
        ErrorCode::Unauthenticated
    );

    let (active, host) = peer
        .install(client.auth().activate_enrollment(&signed.enrollment))
        .await;
    bootstrap.close().await;
    let active = active.unwrap();
    assert_eq!(active.state(), p::DeviceEnrollmentState::Active);
    assert_eq!(client.principal().await, format!("user:{}", active.user_id));
    assert_eq!(
        client.session_status().await.authorization,
        SessionAuthorization::Active
    );
    assert_eq!(
        *store.events.lock().unwrap(),
        [
            SecureWrite::Operation,
            SecureWrite::Candidate,
            SecureWrite::Active
        ]
    );
    Device {
        client,
        store,
        active,
        host,
    }
}

/// Only retained state can satisfy an automatic review or cleanup expectation.
async fn until(
    stream: &SessionStateSubscription,
    accept: impl Fn(&SessionState) -> bool,
) -> SessionState {
    let mut previous = None;
    loop {
        let state = stream
            .next()
            .await
            .expect("session-state owner remains live");
        if let Some(revision) = previous {
            assert!(state.revision > revision);
        }
        previous = Some(state.revision);
        if accept(&state) {
            return state;
        }
    }
}

async fn review(stream: &SessionStateSubscription, current: &str, expected: &[(&str, bool)]) {
    let state = until(stream, |state| {
        state.sessions.as_ref().is_some_and(|rows| {
            rows.len() == expected.len()
                && rows.iter().filter(|s| s.current).count() == 1
                && rows.iter().all(|s| s.current == (s.id == current))
                && expected.iter().all(|(id, unconfirmed)| {
                    rows.iter()
                        .any(|s| s.id == *id && s.unconfirmed == *unconfirmed)
                })
        })
    })
    .await;
    assert_eq!(state.status.authorization, SessionAuthorization::Active);
    assert_eq!(state.reason, None);
}

async fn signed_out(
    stream: &SessionStateSubscription,
    reason: SessionSignOutReason,
    cleanup: SessionCleanup,
) -> SessionState {
    let state = until(stream, |s| {
        if s.status.authorization != SessionAuthorization::SignedOut {
            assert_eq!(s.reason, None);
            assert_eq!(s.status.cleanup, SessionCleanup::NotStarted);
            return false;
        }
        assert_eq!(s.reason, Some(reason));
        assert!(s.sessions.is_none());
        if reason == SessionSignOutReason::SessionRetired {
            assert_eq!(
                s.status.enrollment_observation,
                EnrollmentObservation::Retired
            );
        }
        s.status.cleanup == cleanup
    })
    .await;
    assert!(state.status.restart_safe_store);
    state
}

#[tokio::test]
async fn durable_activation_cold_restore_and_confirmed_logout() {
    bounded(async {
        let peer = Peer::new().await;
        let anonymous = peer.client();
        let (connected, host) = tokio::join!(anonymous.connect(), peer.bootstrap());
        connected.unwrap();
        assert_eq!(
            anonymous.account().get_sessions().await.unwrap_err().code(),
            ErrorCode::Unauthenticated
        );
        anonymous.close().await;
        host.close().await;

        let first = enroll(&peer, PHONE, true).await;
        let rows = first.client.account().get_sessions().await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert!(row.current && !row.unconfirmed);
        assert_eq!(row.id, first.id());
        assert_eq!(row.device_model, "fixture-device");
        assert_eq!(row.platform, "test");
        assert_eq!(row.system_version, "18.2");
        assert_eq!(row.app_version, "6.0");
        assert_eq!(row.app_build, "00142");
        let expected = first.active.clone();
        let store = first.store.reopen();
        first.close().await;

        let client = peer.client();
        let states = client.subscribe_session_state().await.unwrap();
        let (restored, host) = peer
            .install(client.restore_active_enrollment(store.clone()))
            .await;
        assert_eq!(restored.unwrap(), expected);
        assert_eq!(peer.probes(), 1);
        assert_eq!(
            client.session_status().await.enrollment_observation,
            EnrollmentObservation::Unknown
        );
        assert_eq!(client.principal().await, "user:42");
        let id = expected.session_id.as_str();
        review(&states, id, &[(id, false)]).await;
        let old = store.load_active().await.unwrap().unwrap();
        let confirmed = tokio::time::timeout(Duration::from_secs(3), client.logout())
            .await
            .expect("healthy Logout includes local acknowledgement")
            .unwrap();
        assert!(confirmed);
        let reason = SessionSignOutReason::SelfLogout;
        signed_out(&states, reason, SessionCleanup::Complete).await;
        states.stop();
        let late = client.subscribe_session_state().await.unwrap();
        signed_out(&late, reason, SessionCleanup::Complete).await;
        late.stop();
        store.assert_cleared().await;
        assert!(matches!(
            client.connect().await,
            Err(TinkleError::SignedOut)
        ));
        host.close().await;
        peer.reject_stale(old, &expected).await;
        assert_eq!(peer.logouts(), 1);
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn first_wrapped_logout_receipt_and_verified_retirement_are_distinct() {
    bounded(async {
        let peer = Peer::new().await;
        let device = enroll(&peer, PHONE, true).await;
        let states = device.client.subscribe_session_state().await.unwrap();
        review(&states, device.id(), &[(device.id(), false)]).await;
        let old = device.store.load_active().await.unwrap().unwrap();
        // Dispatch immediately on the fresh generation before startup review
        // can acquire initialization. Keep the ordinary request deadline.
        let logout = tokio::task::coop::unconstrained(async {
            device.client.reconnect().await.unwrap();
            let started = tokio::time::Instant::now();
            let reply = device
                .client
                .call_raw(account::LOGOUT, vec![], 3000)
                .await
                .unwrap();
            assert!(
                p::LogoutResponse::decode(reply.as_slice())
                    .unwrap()
                    .logged_out
            );
            assert!(started.elapsed() < Duration::from_secs(3));
        });
        let ((), fresh) = tokio::join!(logout, peer.returning());
        peer.assert_first_logout();
        fresh.unwrap().close().await;
        let retirement = signed_out(
            &states,
            SessionSignOutReason::SessionRetired,
            SessionCleanup::Complete,
        );
        let (_, probe) = tokio::join!(retirement, peer.bootstrap());
        probe.close().await;
        device.store.assert_cleared().await;
        peer.reject_stale(old, &device.active).await;
        assert_eq!(peer.logouts(), 1);
        device.close().await;
    })
    .await;
}

#[tokio::test]
async fn revocation_requires_exact_retirement_and_retries_only_unfinished_local_cleanup() {
    bounded(async {
        let peer = Peer::new().await;
        let first = enroll(&peer, PHONE, true).await;
        for bulk in [false, true] {
            let target = enroll(&peer, PHONE, false).await;
            let states = target.client.subscribe_session_state().await.unwrap();
            let both = [(first.id(), false), (target.id(), true)];
            review(&states, target.id(), &both).await;
            let old = target.store.load_active().await.unwrap().unwrap();
            target.store.fail_finish.store(bulk, Ordering::SeqCst);
            let account = first.client.account();
            let revoked = if bulk {
                account.revoke_other_sessions().await
            } else {
                account.revoke_session(target.id()).await
            };
            assert!(revoked.unwrap());
            let cleanup = if bulk {
                SessionCleanup::Failed
            } else {
                SessionCleanup::Complete
            };
            // Peer loss triggers observation. No foreground call or SDK close
            // can substitute for receiving the exact reference on Bootstrap.
            target.host.close().await;
            let reason = SessionSignOutReason::SessionRetired;
            let (terminal, probe) =
                tokio::join!(signed_out(&states, reason, cleanup), peer.bootstrap());
            probe.close().await;
            states.stop();
            let late = target.client.subscribe_session_state().await.unwrap();
            assert_eq!(late.next().await.unwrap(), terminal);
            assert!(matches!(
                target.client.connect().await,
                Err(TinkleError::SignedOut)
            ));
            if bulk {
                let reopened = target.store.reopen();
                let marked = reopened.snapshot().await;
                assert!(marked.cleanup_pending && marked.active.is_some());
                assert!(reopened.load_active().await.is_err());
                assert!(reopened
                    .commit_current(&marked.revision, SecureWrite::Operation, "late", &old)
                    .await
                    .unwrap()
                    .is_none());
                target.store.fail_finish.store(false, Ordering::SeqCst);
            }
            assert!(!target.client.logout().await.unwrap());
            if bulk {
                let done = signed_out(&late, reason, SessionCleanup::Complete).await;
                assert!(done.revision > terminal.revision);
            }
            late.stop();
            target.store.assert_cleared().await;
            peer.reject_stale(old, &target.active).await;
            let remaining = account.get_sessions().await.unwrap();
            assert_eq!(remaining.len(), 1);
            assert!(remaining[0].current && remaining[0].id == first.id());
            assert!(first.store.load_active().await.unwrap().is_some());
            target.client.close().await;
        }
        assert_eq!(peer.logouts(), 0);
        first.close().await;
    })
    .await;
}

#[tokio::test]
async fn offline_clear_does_not_claim_remote_revocation_or_erase_another_device() {
    bounded(async {
        let peer = Peer::new().await;
        let first = enroll(&peer, PHONE, true).await;
        let offline = enroll(&peer, PHONE, false).await;
        let states = offline.client.subscribe_session_state().await.unwrap();
        let both = [(first.id(), false), (offline.id(), true)];
        review(&states, offline.id(), &both).await;
        offline.client.close().await;
        offline.host.close().await;
        let old = offline.store.load_active().await.unwrap().unwrap();
        assert!(!offline.client.logout().await.unwrap());
        assert!(matches!(
            offline.client.connect().await,
            Err(TinkleError::SignedOut)
        ));
        offline.store.assert_cleared().await;
        assert_eq!(peer.logouts(), 0);
        assert_eq!(
            first.client.account().get_sessions().await.unwrap().len(),
            2
        );
        assert!(first.store.load_active().await.unwrap().is_some());
        assert!(first
            .client
            .account()
            .revoke_session(&offline.active.session_id)
            .await
            .unwrap());
        peer.reject_stale(old, &offline.active).await;
        first.close().await;
    })
    .await;
}

async fn confirm_error(client: &Client, id: &str, code: ErrorCode) {
    let error = client.account().confirm_session(id).await.unwrap_err();
    assert_eq!(error.code(), code);
}

#[tokio::test]
async fn review_hints_confirmation_and_rotation_stay_on_the_right_account() {
    bounded(async {
        let peer = Peer::new().await;
        let first = enroll(&peer, PHONE, true).await;
        let states = first.client.subscribe_session_state().await.unwrap();
        review(&states, first.id(), &[(first.id(), false)]).await;
        let connection = first.client.connection_id().await.unwrap();
        let second = enroll(&peer, PHONE, false).await;
        let other = second.client.subscribe_session_state().await.unwrap();
        let both = [(first.id(), false), (second.id(), true)];
        review(&other, second.id(), &both).await;
        first.hint(second.id()).await;
        review(&states, first.id(), &both).await;

        let foreign = enroll(&peer, OTHER_PHONE, true).await;
        assert_ne!(foreign.active.user_id, first.active.user_id);
        let isolated = foreign.client.subscribe_session_state().await.unwrap();
        review(&isolated, foreign.id(), &[(foreign.id(), false)]).await;
        confirm_error(&second.client, first.id(), ErrorCode::FailedPrecondition).await;
        confirm_error(&second.client, second.id(), ErrorCode::FailedPrecondition).await;
        confirm_error(&first.client, first.id(), ErrorCode::FailedPrecondition).await;
        confirm_error(&first.client, foreign.id(), ErrorCode::NotFound).await;
        confirm_error(&foreign.client, second.id(), ErrorCode::NotFound).await;
        let unknown = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
        confirm_error(&first.client, unknown, ErrorCode::NotFound).await;
        for malformed in ["", "not-a-session", "00000000-0000-0000-0000-000000000000"] {
            assert!(matches!(
                first.client.account().confirm_session(malformed).await,
                Err(TinkleError::Codec(_))
            ));
            let request = p::ConfirmSessionRequest {
                session_id: malformed.into(),
            };
            let error = first
                .client
                .call_raw(account::CONFIRM_SESSION, request.encode_to_vec(), 3000)
                .await
                .unwrap_err();
            assert_eq!(error.code(), ErrorCode::InvalidArgument);
        }
        let confirmed = [(first.id(), false), (second.id(), false)];
        for _ in 0..2 {
            let row = first
                .client
                .account()
                .confirm_session(second.id())
                .await
                .unwrap();
            assert_eq!(row.id, second.id());
            assert!(!row.current && !row.unconfirmed);
        }
        review(&states, first.id(), &confirmed).await;
        second.hint(second.id()).await;
        review(&other, second.id(), &confirmed).await;
        assert_eq!(first.client.connection_id().await.unwrap(), connection);
        let rows = foreign.client.account().get_sessions().await.unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].current && rows[0].id == foreign.id());

        let old = second.store.load_active().await.unwrap().unwrap();
        let operation = second
            .client
            .prepare_enrollment(second.store.clone())
            .await
            .unwrap();
        let auth = second.client.auth();
        let candidate = auth.rotate_enrollment(&operation).await.unwrap();
        let (rotated, host) = peer.install(auth.activate_enrollment(&candidate)).await;
        let rotated = rotated.unwrap();
        assert_eq!(rotated.session_id, second.id());
        assert!(rotated.enrollment_epoch > second.active.enrollment_epoch);
        review(&other, second.id(), &confirmed).await;
        peer.reject_stale(old, &second.active).await;
        first.close().await;
        second.close().await;
        host.close().await;
        foreign.close().await;
    })
    .await;
}

#[tokio::test]
async fn missed_hint_and_reconnect_refetch_and_revocation_blocks_a_pending_successor() {
    bounded(async {
        let peer = Peer::new().await;
        let mut first = enroll(&peer, PHONE, true).await;
        first.client.start(vec![]).await.unwrap();
        let states = first.client.subscribe_session_state().await.unwrap();
        review(&states, first.id(), &[(first.id(), false)]).await;
        first.client.suspend().await;
        first.host.close().await;
        let second = enroll(&peer, PHONE, false).await;
        let ((), host) = peer.install(first.client.resume()).await;
        first.host = host;
        let two = [
            (first.active.session_id.as_str(), false),
            (second.id(), true),
        ];
        review(&states, first.id(), &two).await;

        let third = enroll(&peer, PHONE, false).await;
        let (reconnected, host) = tokio::join!(first.client.reconnect(), peer.returning());
        reconnected.unwrap();
        first.host.close().await;
        first.host = host.unwrap();
        let three = [two[0], two[1], (third.id(), true)];
        review(&states, first.id(), &three).await;
        let target = third.client.subscribe_session_state().await.unwrap();
        review(&target, third.id(), &three).await;
        let old = third.store.load_active().await.unwrap().unwrap();
        let operation = third
            .client
            .prepare_enrollment(third.store.clone())
            .await
            .unwrap();
        let auth = third.client.auth();
        let pending = auth.rotate_enrollment(&operation).await.unwrap();
        assert!(third.client.is_connected().await);
        // Either commit order is legal. A later review must never resurrect
        // the revoked session from an earlier confirmation receipt.
        let reviewer = first.client.account();
        let rejecting = second.client.account();
        let (confirmation, revoked) = tokio::join!(
            reviewer.confirm_session(third.id()),
            rejecting.revoke_session(third.id())
        );
        assert!(revoked.unwrap());
        match confirmation {
            Ok(row) => assert!(row.id == third.id() && !row.unconfirmed && !row.current),
            Err(error) => assert_eq!(error.code(), ErrorCode::NotFound),
        }
        confirm_error(&first.client, third.id(), ErrorCode::NotFound).await;
        review(&states, first.id(), &two).await;
        third.host.close().await;
        until(&target, |s| {
            s.status.authorization == SessionAuthorization::Unknown
        })
        .await;
        let snapshot = third.store.snapshot().await;
        assert!(snapshot.has_pending && snapshot.active.is_some() && !snapshot.cleanup_pending);
        let (activation, bootstrap) =
            tokio::join!(auth.activate_enrollment(&pending), peer.bootstrap());
        assert_eq!(activation.unwrap_err().code(), ErrorCode::Unauthenticated);
        bootstrap.close().await;
        peer.reject_stale(old, &third.active).await;
        assert!(!third.client.logout().await.unwrap());
        third.store.assert_cleared().await;
        first.close().await;
        second.close().await;
        third.client.close().await;
    })
    .await;
}
