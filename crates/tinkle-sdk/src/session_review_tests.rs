//! Real encrypted TCP review reads, typed Any hints, and uncertain confirmation ordering.
#[path = "../tests/support/mutation_response.rs"]
pub(crate) mod mutation_response;
#[path = "../tests/support/mod.rs"]
#[allow(dead_code)] // Shared Bootstrap helpers are unused by this Returning-only fixture.
pub(crate) mod support;
use crate::{Client, InMemoryCursorStore, TrustSource};
use prost::Message;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use syntra_core::secure_channel::{self, Mode};
use syntra_runtime::{FnHandler, HandlerOutcome};
use tinkle_sdk_schema::methods::accountservice as rpc;
use tinkle_sdk_schema::proto::*;
use tokio::{net::TcpListener, sync::Notify};

const CURRENT: &str = "96007910-fd5b-4ef2-bf0c-2e4ae1d44b1b";
const OTHER: &str = "78e5c289-656b-4428-a091-2dddf6828465";

/// Synthetic fixture key only; the published SDK still owns channel cryptography.
struct Keys;
impl secure_channel::KeyStore for Keys {
    /// Return the fixed synthetic key for the Returning fixture.
    fn lookup(
        &self,
        _: &secure_channel::Context,
    ) -> Result<secure_channel::Secret32, secure_channel::Error> {
        Ok(secure_channel::Secret32::new([9; 32]))
    }
}

/// Response gates are outside the client and can hold a committed stale snapshot or mutation reply.
#[derive(Default)]
struct State {
    owner: AtomicBool,
    alternate: Mutex<Option<String>>,
    sessions: Mutex<Vec<Session>>,
    reads: AtomicUsize,
    active_reads: AtomicUsize,
    max_reads: AtomicUsize,
    hold_read: AtomicBool,
    fail_read: AtomicBool,
    read_entered: Notify,
    read_release: Notify,
    commands: Mutex<Vec<String>>,
    command_entered: Notify,
    command_release: Notify,
    reply: Mutex<Option<HandlerOutcome>>,
}

/// Count in-flight read handlers even when the SDK cancels a request future.
struct ReadGuard(Arc<State>);
impl Drop for ReadGuard {
    /// Decrement the in-flight read count when the handler exits.
    fn drop(&mut self) {
        self.0.active_reads.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Session data, including current/confirmed eligibility and an unconfirmed other login.
fn sessions() -> Vec<Session> {
    vec![
        Session {
            id: CURRENT.into(),
            current: true,
            ..Default::default()
        },
        Session {
            id: OTHER.into(),
            unconfirmed: true,
            app_build: "00042".into(),
            ..Default::default()
        },
    ]
}

fn confirmation() -> ConfirmSessionResponse {
    ConfirmSessionResponse {
        session: Some(Session {
            id: OTHER.into(),
            ..Default::default()
        }),
        updates: vec![],
    }
}

// A sibling with independently observable demand proves the updates reached
// the domain router rather than just the unconditional session reread.
fn mixed_updates() -> Vec<Update> {
    let session = |id: &str| Update {
        change: Some(update::Change::SessionChanged(SessionChanged {
            session_id: id.into(),
        })),
    };
    vec![
        session("invalid"),
        session(CURRENT),
        session(CURRENT),
        Update {
            change: Some(update::Change::SendStatusChanged(SendStatusChanged {
                target: Some(Target {
                    kind: Some(target::Kind::ChatId(42)),
                }),
                idempotency_key: 1,
                revision: 1,
            })),
        },
    ]
}

pub(crate) async fn accept_returning(listener: &TcpListener) -> syntra_net::tcp::HostHandle {
    accept(listener, Arc::default()).await
}

/// Accept one encrypted Returning generation using actual published transport/runtime APIs.
async fn accept(listener: &TcpListener, state: Arc<State>) -> syntra_net::tcp::HostHandle {
    let (stream, _) = listener.accept().await.unwrap();
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let handler = Arc::new(FnHandler(move |method: String, bytes: Vec<u8>, _| {
        let state = state.clone();
        async move {
            let wrapped = method == tinkle_sdk_schema::methods::connectionservice::INIT_CONNECT;
            let (method, bytes) = if wrapped {
                let init = InitConnectRequest::decode(bytes.as_slice()).unwrap();
                (init.method, init.payload.to_vec())
            } else {
                (method, bytes)
            };
            let payload = match method.as_str() {
                rpc::GET_CONTENT_SETTINGS => GetContentSettingsResponse {
                    settings: Some(ContentSettings::default()),
                }
                .encode_to_vec(),
                _ if state.alternate.lock().unwrap().as_deref() == Some(method.as_str()) => {
                    state.commands.lock().unwrap().push(method.clone());
                    state.command_entered.notify_one();
                    state.command_release.notified().await;
                    match state.reply.lock().unwrap().take().unwrap() {
                        HandlerOutcome::Payload(payload) => payload,
                        error => return error,
                    }
                }
                tinkle_sdk_schema::methods::accountservice::GET_SESSIONS => {
                    let inflight = state.active_reads.fetch_add(1, Ordering::SeqCst) + 1;
                    state.max_reads.fetch_max(inflight, Ordering::SeqCst);
                    let _guard = ReadGuard(state.clone());
                    let snapshot = state.sessions.lock().unwrap().clone();
                    state.reads.fetch_add(1, Ordering::SeqCst);
                    state.read_entered.notify_one();
                    if state.hold_read.swap(false, Ordering::SeqCst) {
                        state.read_release.notified().await;
                    }
                    if state.fail_read.swap(false, Ordering::SeqCst) {
                        return HandlerOutcome::error(
                            syntra_core::ErrorCode::Unavailable,
                            "fixture retry",
                        );
                    }
                    GetSessionsResponse { sessions: snapshot }.encode_to_vec()
                }
                rpc::CONFIRM_SESSION | rpc::REVOKE_SESSION | rpc::REVOKE_SESSIONS => {
                    match method.as_str() {
                        rpc::CONFIRM_SESSION => assert_eq!(
                            ConfirmSessionRequest::decode(bytes.as_slice())
                                .unwrap()
                                .session_id,
                            OTHER
                        ),
                        rpc::REVOKE_SESSION => assert_eq!(
                            RevokeSessionRequest::decode(bytes.as_slice())
                                .unwrap()
                                .session_id,
                            OTHER
                        ),
                        _ => assert!(bytes.is_empty()),
                    }
                    state.commands.lock().unwrap().push(method.clone());
                    state.command_entered.notify_one();
                    state.command_release.notified().await;
                    match state.reply.lock().unwrap().take() {
                        Some(HandlerOutcome::Payload(payload)) => payload,
                        Some(error) => return error,
                        None => {
                            assert_eq!(method, rpc::CONFIRM_SESSION);
                            confirmation().encode_to_vec()
                        }
                    }
                }
                tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE => {
                    let req = KeepAliveRequest::decode(bytes.as_slice()).unwrap();
                    KeepAliveResponse {
                        sequence: req.sequence,
                    }
                    .encode_to_vec()
                }
                _ => {
                    return HandlerOutcome::error(
                        syntra_core::ErrorCode::Unimplemented,
                        "fixture method",
                    )
                }
            };
            HandlerOutcome::Payload(if wrapped {
                InitConnectResponse {
                    payload: payload.into(),
                }
                .encode_to_vec()
            } else {
                payload
            })
        }
    }));
    syntra_net::tcp::accept_stream(
        stream,
        &security,
        support::factory(),
        handler,
        Default::default(),
        Default::default(),
    )
    .await
    .unwrap()
}

/// Connect without attaching a consumer, proving the Client owns review work.
async fn fixture(state: Arc<State>) -> (Client, syntra_net::tcp::HostHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let owner = state.owner.load(Ordering::SeqCst);
    let enrollment = if owner {
        crate::Enrollment::from_active_status(
            [9; 32],
            &DeviceEnrollmentStatus {
                operation_id: "11111111-1111-4111-8111-111111111111".into(),
                session_id: CURRENT.into(),
                handle: vec![8; 8].into(),
                enrollment_epoch: 1,
                scope: 1,
                state: DeviceEnrollmentState::Active as i32,
                user_id: 42,
                account_auth_epoch: 1,
                expires_at: Some(prost_types::Timestamp {
                    seconds: 4_102_444_800,
                    nanos: 0,
                }),
            },
        )
        .unwrap()
    } else {
        crate::Enrollment::new([9; 32], [8; 8], 1).unwrap()
    };
    let client = Client::new(
        support::config(listener.local_addr().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        InMemoryCursorStore::new(),
    );
    if owner {
        client.set_principal_user_id(42).await;
    }
    let server = tokio::spawn(async move { accept(&listener, state).await });
    // Production reconnect/restore paths may connect through a temporary
    // background clone. Its release must not terminate the Client's review owner.
    let connecting = client.background_clone();
    connecting.connect().await.unwrap();
    drop(connecting);
    (client, server.await.unwrap())
}

/// Wait on notifications/snapshots with a finite fixture budget, without polling GetSessions.
pub(crate) async fn review(
    stream: &tinkle_sdk::SessionStateSubscription,
) -> tinkle_sdk::SessionState {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = stream.next().await.unwrap();
            if state.sessions.is_some() {
                return state;
            }
        }
    })
    .await
    .unwrap()
}

/// Emit the exact agreed google.protobuf.Any binding, with no local public protobuf envelope.
async fn hint(host: &syntra_runtime::Host) {
    host.notify(
        prost_types::Any {
            type_url: "type.googleapis.com/tinkle.v1.SessionChanged".into(),
            value: SessionChanged {
                session_id: OTHER.into(),
            }
            .encode_to_vec(),
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
}

#[tokio::test]
/// A session hint during the first read requires another read.
async fn startup_read_dirty_race() {
    let state = Arc::new(State::default());
    state.hold_read.store(true, Ordering::SeqCst);
    let (client, server) = fixture(state.clone()).await;
    state.read_entered.notified().await;
    *state.sessions.lock().unwrap() = sessions();
    hint(&server.host).await;
    state.read_release.notify_one();
    let stream = client.subscribe_session_state().await.unwrap();
    let snapshot = review(&stream).await;
    assert_eq!(snapshot.sessions, Some(sessions()));
    assert_eq!(state.reads.load(Ordering::SeqCst), 2);
    assert_eq!(state.max_reads.load(Ordering::SeqCst), 1);
    stream.stop();
    let late = client.subscribe_session_state().await.unwrap();
    assert_eq!(late.next().await.unwrap(), snapshot);
    client.stop().await;
    assert!(late.next().await.is_none());
    server.close().await;
}

#[tokio::test]
/// A retryable read failure keeps None until success, even without listeners, and does not clear keys.
async fn failed_review_read_retries_while_live_without_listener() {
    let state = Arc::new(State::default());
    state.fail_read.store(true, Ordering::SeqCst);
    *state.sessions.lock().unwrap() = sessions();
    let (client, server) = fixture(state.clone()).await;
    state.read_entered.notified().await;
    assert!(!client.is_signed_out());
    let stream = client.subscribe_session_state().await.unwrap();
    assert!(stream.next().await.unwrap().sessions.is_none());
    assert_eq!(review(&stream).await.sessions, Some(sessions()));
    assert_eq!(state.reads.load(Ordering::SeqCst), 2);
    assert_eq!(state.max_reads.load(Ordering::SeqCst), 1);
    assert!(client.is_connected().await);
    client.stop().await;
    server.close().await;
}

#[tokio::test]
/// Closing admission after dispatch cannot discard a valid confirmation result or repopulate the list.
async fn confirmation_success_survives_generation_closure() {
    let state = Arc::new(State::default());
    *state.sessions.lock().unwrap() = sessions();
    let (client, server) = fixture(state.clone()).await;
    let stream = client.subscribe_session_state().await.unwrap();
    review(&stream).await;
    let generation = client.session_generation().unwrap();
    let account = client.account();
    let confirming = account.confirm_session(OTHER);
    tokio::pin!(confirming);
    assert!(futures_util::poll!(&mut confirming).is_pending());
    tokio::time::timeout(Duration::from_secs(1), state.command_entered.notified())
        .await
        .unwrap();

    // Fence new admission while leaving the accepted RPC's response path intact.
    generation.retiring.store(true, Ordering::SeqCst);
    generation.open.store(false, Ordering::SeqCst);
    generation.closed.cancel();
    client.session_state.network(generation, false);
    *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(
        ConfirmSessionResponse {
            updates: mixed_updates(),
            ..confirmation()
        }
        .encode_to_vec(),
    ));
    state.command_release.notify_one();
    let confirmed = tokio::time::timeout(Duration::from_secs(1), confirming)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(confirmed.id, OTHER);
    assert!(!confirmed.current && !confirmed.unconfirmed);
    assert_eq!(client.live_mgr().await.unwrap().action_hint_revision(), 0);
    let snapshot = stream.next().await.unwrap();
    assert!(snapshot.sessions.is_none());
    assert_eq!(
        snapshot.status.authorization,
        crate::SessionAuthorization::Unknown
    );
    assert!(!client.is_signed_out());
    client.stop().await;
    server.close().await;
}

#[tokio::test]
/// A late successful confirmation cannot resurrect a session removed by a newer full snapshot.
async fn late_confirmation_reply_never_overwrites_fresher_snapshot() {
    let state = Arc::new(State::default());
    *state.sessions.lock().unwrap() = sessions();
    let (client, server) = fixture(state.clone()).await;
    let stream = client.subscribe_session_state().await.unwrap();
    review(&stream).await;
    let confirming = client.clone();
    let task = tokio::spawn(async move { confirming.account().confirm_session(OTHER).await });
    state.command_entered.notified().await;
    state.sessions.lock().unwrap().clear();
    hint(&server.host).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if stream.next().await.unwrap().sessions == Some(vec![]) {
                break;
            }
        }
    })
    .await
    .unwrap();
    state.command_release.notify_one();
    let committed = task.await.unwrap().unwrap();
    assert!(!committed.current && !committed.unconfirmed);
    stream.stop();
    let late = client.subscribe_session_state().await.unwrap();
    assert_eq!(late.next().await.unwrap().sessions, Some(vec![]));
    client.stop().await;
    server.close().await;
}

/// Wait until startup has settled, so only the command can trigger a second review.
async fn ready() -> (
    Arc<State>,
    Client,
    syntra_net::tcp::HostHandle,
    crate::SessionStateSubscription,
) {
    let state = Arc::new(State::default());
    *state.sessions.lock().unwrap() = sessions();
    let (client, server) = fixture(state.clone()).await;
    let stream = client.subscribe_session_state().await.unwrap();
    assert_eq!(review(&stream).await.sessions, Some(sessions()));
    state.read_entered.notified().await;
    (state, client, server, stream)
}

async fn entered(gate: &Notify) {
    tokio::time::timeout(Duration::from_secs(2), gate.notified())
        .await
        .unwrap();
}

#[tokio::test]
async fn alternate_saved_reset_routes_general_managers_without_changing_confirmation() {
    use crate::publications::Kind;
    use tinkle_sdk_schema::methods::contactsservice as contacts;
    let state = Arc::new(State::default());
    state.owner.store(true, Ordering::SeqCst);
    *state.sessions.lock().unwrap() = sessions();
    let (client, server) = fixture(state.clone()).await;
    let stream = client.subscribe_session_state().await.unwrap();
    assert_eq!(review(&stream).await.sessions, Some(sessions()));
    entered(&state.read_entered).await;
    state.hold_read.store(true, Ordering::SeqCst);
    let mut refreshed = sessions();
    refreshed[0].active_date += 1;
    *state.sessions.lock().unwrap() = refreshed.clone();
    let manager = client.live_mgr().await.unwrap();
    let generation = client.session_generation().unwrap();
    let before = generation.dialogs.revision();
    let calls = manager.calls.as_ref().unwrap();
    // Consume the connection-install wake before testing a reply wake.
    let _ = futures_util::poll!(Box::pin(calls.changed.notified()));
    let daily = client
        .watch_publication_invalidation(42, Kind::Daily, 8)
        .unwrap();
    let mut other = Box::pin(
        client
            .watch_publication_invalidation(42, Kind::Daily, 9)
            .unwrap(),
    );
    *state.alternate.lock().unwrap() = Some(contacts::RESET_SAVED.into());
    *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(
        ResetSavedResponse {
            success: true,
            updates: vec![
                mixed_updates()[1].clone(),
                mixed_updates()[1].clone(),
                mixed_updates().pop().unwrap(),
                Update {
                    change: Some(update::Change::DialogChanged(DialogChanged {
                        target: Some(Target {
                            kind: Some(target::Kind::ChatId(42)),
                        }),
                    })),
                },
                Update {
                    change: Some(update::Change::CallHistoryChanged(
                        CallHistoryChanged::default(),
                    )),
                },
                Update {
                    change: Some(update::Change::DailyRemoved(DailyRemoved {
                        daily_id: 8,
                        revision: 1,
                    })),
                },
            ],
        }
        .encode_to_vec(),
    ));
    state.command_release.notify_one();
    assert_eq!(
        client.clear_saved_contacts(42).await.unwrap(),
        crate::contact_reads::SavedContactsOutcome::Confirmed
    );
    assert_eq!(manager.action_hint_revision(), 1);
    entered(&state.read_entered).await;
    assert_eq!(state.reads.load(Ordering::SeqCst), 2);
    state.read_release.notify_one();
    assert_eq!(review(&stream).await.sessions, Some(refreshed));
    assert_eq!(generation.dialogs.revision(), before + 1);
    entered(&calls.changed).await;
    assert!(futures_util::poll!(Box::pin(daily)).is_ready());
    assert!(futures_util::poll!(&mut other).is_pending());
    assert_eq!(*state.commands.lock().unwrap(), [contacts::RESET_SAVED]);
    let captured = client.for_session_generation(generation.clone());
    client.retirement.invalidate();
    assert!(
        crate::service_catalog::route_domain_hints(&captured, &generation, &mixed_updates())
            .await
            .is_err()
    );
    assert_eq!(manager.action_hint_revision(), 1);
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn alternate_general_hints_never_promote_bad_wire_or_cross_replacement() {
    use tinkle_sdk_schema::methods::contactsservice as contacts;
    for (replaced, malformed) in [(false, true), (true, false), (true, true)] {
        let state = Arc::new(State::default());
        state.owner.store(true, Ordering::SeqCst);
        *state.sessions.lock().unwrap() = sessions();
        let (client, server) = fixture(state.clone()).await;
        let manager = client.live_mgr().await.unwrap();
        let generation = client.session_generation().unwrap();
        let captured = client.for_session_generation(generation.clone());
        let before = generation.dialogs.revision();
        *state.alternate.lock().unwrap() = Some(contacts::RESET_SAVED.into());
        let mut bytes = ResetSavedResponse {
            success: true,
            updates: vec![mixed_updates().pop().unwrap()],
        }
        .encode_to_vec();
        if malformed {
            bytes.extend_from_slice(&[8, 1]);
        }
        *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(bytes));
        let mut command = Box::pin(client.clear_saved_contacts(42));
        tokio::select! {
            _ = &mut command => panic!("command completed before reply"),
            () = entered(&state.command_entered) => (),
        }
        let replacement = crate::liveness::LiveGeneration::new(true, generation.source_revision);
        if replaced {
            client.session_state.network(replacement.clone(), true);
        }
        state.command_release.notify_one();
        assert_eq!(
            command.await.unwrap(),
            crate::contact_reads::SavedContactsOutcome::Unconfirmed
        );
        assert_eq!(manager.action_hint_revision(), 0);
        if replaced {
            assert!(crate::service_catalog::route_domain_hints(
                &captured,
                &generation,
                &mixed_updates()
            )
            .await
            .is_err());
            assert_eq!(generation.dialogs.revision(), before);
            assert_eq!(replacement.dialogs.revision(), 0);
        }
        assert_eq!(*state.commands.lock().unwrap(), [contacts::RESET_SAVED]);
        client.stop().await;
        server.close().await;
    }
}

#[tokio::test]
async fn session_commands_route_mixed_updates_and_refresh_from_full_reads_only() {
    let (state, client, server, stream) = ready().await;
    let mgr = client.live_mgr().await.unwrap();
    let account = client.account();
    let mut expected = sessions();
    let replies = [
        (
            rpc::CONFIRM_SESSION,
            ConfirmSessionResponse {
                updates: mixed_updates(),
                ..confirmation()
            }
            .encode_to_vec(),
        ),
        (
            rpc::REVOKE_SESSION,
            RevokeSessionResponse {
                revoked: false,
                updates: mixed_updates(),
            }
            .encode_to_vec(),
        ),
        (
            rpc::REVOKE_SESSIONS,
            RevokeSessionsResponse {
                revoked: true,
                updates: mixed_updates(),
            }
            .encode_to_vec(),
        ),
    ];
    for (index, (method, payload)) in replies.into_iter().enumerate() {
        expected[0].active_date += 1;
        *state.sessions.lock().unwrap() = expected.clone();
        state.hold_read.store(true, Ordering::SeqCst);
        *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(payload));
        state.command_release.notify_one();
        match method {
            rpc::CONFIRM_SESSION => assert_eq!(
                account.confirm_session(OTHER).await.unwrap(),
                confirmation().session.unwrap()
            ),
            rpc::REVOKE_SESSION => assert!(!account.revoke_session(OTHER).await.unwrap()),
            _ => assert!(account.revoke_other_sessions().await.unwrap()),
        }
        entered(&state.read_entered).await;
        assert_eq!(mgr.action_hint_revision(), index as u64 + 1);
        assert!(futures_util::poll!(Box::pin(stream.next())).is_pending());
        state.read_release.notify_one();
        let snapshot = review(&stream).await;
        assert_eq!(snapshot.sessions.as_ref(), Some(&expected));
        assert_eq!(
            snapshot.status.authorization,
            crate::SessionAuthorization::Active
        );
        assert_eq!(state.reads.load(Ordering::SeqCst), index + 2);
    }
    assert_eq!(
        *state.commands.lock().unwrap(),
        [
            rpc::CONFIRM_SESSION,
            rpc::REVOKE_SESSION,
            rpc::REVOKE_SESSIONS
        ]
    );
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn dropped_command_fences_older_read_and_leaves_review_due_without_replay() {
    for method in [
        rpc::CONFIRM_SESSION,
        rpc::REVOKE_SESSION,
        rpc::REVOKE_SESSIONS,
    ] {
        dropped_command(method).await;
    }
}

async fn dropped_command(method: &str) {
    let (state, client, server, stream) = ready().await;
    state.hold_read.store(true, Ordering::SeqCst);
    state.sessions.lock().unwrap().clear();
    hint(&server.host).await;
    entered(&state.read_entered).await;
    let account = client.account();
    let generation = client.session_generation().unwrap();
    let (_, demand) = client.session_state.preference_epoch(&generation).unwrap();
    assert!(client.session_state.review_current(&generation, demand));
    let mut command = Box::pin(async {
        match method {
            rpc::CONFIRM_SESSION => account.confirm_session(OTHER).await.map(drop),
            rpc::REVOKE_SESSION => account.revoke_session(OTHER).await.map(drop),
            _ => account.revoke_other_sessions().await.map(drop),
        }
    });
    tokio::select! {
        _ = &mut command => panic!("{method} completed before reply"),
        () = entered(&state.command_entered) => (),
    }
    assert!(!client.session_state.review_current(&generation, demand));
    let mut remaining = sessions();
    if method == rpc::CONFIRM_SESSION {
        remaining[1].unconfirmed = false;
    } else {
        remaining.truncate(1);
    }
    remaining[0].active_date += 1;
    *state.sessions.lock().unwrap() = remaining.clone();
    *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(match method {
        rpc::CONFIRM_SESSION => ConfirmSessionResponse {
            updates: mixed_updates(),
            ..confirmation()
        }
        .encode_to_vec(),
        rpc::REVOKE_SESSION => RevokeSessionResponse {
            revoked: true,
            updates: mixed_updates(),
        }
        .encode_to_vec(),
        _ => RevokeSessionsResponse {
            revoked: true,
            updates: mixed_updates(),
        }
        .encode_to_vec(),
    }));
    drop(command);
    state.command_release.notify_one();
    state.read_release.notify_one();
    assert_eq!(review(&stream).await.sessions, Some(remaining));
    assert_eq!(client.live_mgr().await.unwrap().action_hint_revision(), 0);
    assert_eq!(state.max_reads.load(Ordering::SeqCst), 1);
    assert_eq!(state.reads.load(Ordering::SeqCst), 3);
    assert_eq!(*state.commands.lock().unwrap(), [method]);
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn ambiguous_and_malformed_commands_refresh_without_replaying_or_signing_out() {
    let (state, client, server, stream) = ready().await;
    let account = client.account();
    state.sessions.lock().unwrap().clear();
    *state.reply.lock().unwrap() =
        Some(HandlerOutcome::error(crate::ErrorCode::Unavailable, OTHER));
    state.command_release.notify_one();
    let error = account.revoke_other_sessions().await.unwrap_err();
    assert!(error.is_unknown_outcome());
    assert!(!error.to_string().contains(OTHER));
    assert_eq!(review(&stream).await.sessions, Some(vec![]));

    *state.sessions.lock().unwrap() = sessions();
    *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(vec![0xff]));
    state.command_release.notify_one();
    assert!(matches!(
        account.revoke_session(OTHER).await,
        Err(crate::TinkleError::Codec(_))
    ));
    assert_eq!(review(&stream).await.sessions, Some(sessions()));

    state.sessions.lock().unwrap().clear();
    *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(
        ConfirmSessionResponse {
            session: Some(sessions()[1].clone()),
            updates: mixed_updates(),
        }
        .encode_to_vec(),
    ));
    state.command_release.notify_one();
    assert!(matches!(
        account.confirm_session(OTHER).await,
        Err(crate::TinkleError::Codec(_))
    ));
    assert_eq!(review(&stream).await.sessions, Some(vec![]));
    assert_eq!(client.live_mgr().await.unwrap().action_hint_revision(), 1);
    assert_eq!(
        *state.commands.lock().unwrap(),
        [
            rpc::REVOKE_SESSIONS,
            rpc::REVOKE_SESSION,
            rpc::CONFIRM_SESSION
        ]
    );
    assert!(!client.is_signed_out());
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn replacement_fences_late_reply_and_inherited_caller() {
    for method in [
        rpc::CONFIRM_SESSION,
        rpc::REVOKE_SESSION,
        rpc::REVOKE_SESSIONS,
    ] {
        replaced_command(method).await;
    }
}

async fn replaced_command(method: &str) {
    let (state, client, server, _stream) = ready().await;
    let mgr = client.live_mgr().await.unwrap();
    let first = client.session_generation().unwrap();
    let caller = client.for_session_generation(first.clone());
    let account = caller.account();
    let mut command = Box::pin(async {
        match method {
            rpc::CONFIRM_SESSION => account.confirm_session(OTHER).await.map(drop),
            rpc::REVOKE_SESSION => account.revoke_session(OTHER).await.map(drop),
            _ => account.revoke_other_sessions().await.map(drop),
        }
    });
    tokio::select! {
        _ = &mut command => panic!("{method} completed before reply"),
        () = entered(&state.command_entered) => (),
    }
    // Keep the original transport open to deliver the response after a same-source swap.
    let next = crate::liveness::LiveGeneration::new(true, first.source_revision);
    client.session_state.network(next.clone(), true);
    *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(match method {
        rpc::CONFIRM_SESSION => ConfirmSessionResponse {
            updates: mixed_updates(),
            ..confirmation()
        }
        .encode_to_vec(),
        rpc::REVOKE_SESSION => RevokeSessionResponse {
            revoked: true,
            updates: mixed_updates(),
        }
        .encode_to_vec(),
        _ => RevokeSessionsResponse {
            revoked: true,
            updates: mixed_updates(),
        }
        .encode_to_vec(),
    }));
    state.command_release.notify_one();
    assert!(matches!(
        command.await,
        Err(crate::TinkleError::NotConnected(_))
    ));
    // The synthetic successor has no transport. Only activate it for the
    // synchronous inherited-caller admission check, not the review worker.
    client.session_state.authentication(true);
    let epoch = client.session_state.preference_epoch(&next).unwrap();
    assert!(account.confirm_session(OTHER).await.is_err());
    assert_eq!(client.session_state.preference_epoch(&next), Some(epoch));
    assert_eq!(mgr.action_hint_revision(), 0);
    assert_eq!(*state.commands.lock().unwrap(), [method]);
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn source_withdrawal_replaces_unread_review_before_socket_teardown() {
    let (state, client, server, initial) = ready().await;
    initial.stop();
    let unread = client.subscribe_session_state().await.unwrap();
    client.invalidate_retirement_binding().await;
    assert!(client.is_connected().await);
    let withdrawn = unread.next().await.unwrap();
    assert!(withdrawn.sessions.is_none());
    assert_eq!(withdrawn.reason, None);
    unread.stop();
    let late = client.subscribe_session_state().await.unwrap();
    assert_eq!(late.next().await.unwrap(), withdrawn);
    assert_eq!(state.reads.load(Ordering::SeqCst), 1);
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn source_withdrawal_fences_reply_even_before_socket_teardown() {
    let (state, client, server, _stream) = ready().await;
    let mgr = client.live_mgr().await.unwrap();
    let account = client.account();
    let mut command = Box::pin(account.confirm_session(OTHER));
    assert!(futures_util::poll!(&mut command).is_pending());
    entered(&state.command_entered).await;
    client.retirement.invalidate();
    *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(
        ConfirmSessionResponse {
            updates: mixed_updates(),
            ..confirmation()
        }
        .encode_to_vec(),
    ));
    state.command_release.notify_one();
    assert!(matches!(command.await, Err(crate::TinkleError::Sync(_))));
    assert_eq!(mgr.action_hint_revision(), 0);
    assert!(account.revoke_other_sessions().await.is_err());
    assert_eq!(*state.commands.lock().unwrap(), [rpc::CONFIRM_SESSION]);
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn empty_revocation_reply_still_refreshes_and_denial_withdraws_review() {
    let (state, client, server, stream) = ready().await;
    let account = client.account();
    state.sessions.lock().unwrap().truncate(1);
    *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(
        RevokeSessionResponse {
            revoked: true,
            updates: vec![],
        }
        .encode_to_vec(),
    ));
    state.command_release.notify_one();
    assert!(account.revoke_session(OTHER).await.unwrap());
    assert_eq!(review(&stream).await.sessions.unwrap(), sessions()[..1]);
    *state.reply.lock().unwrap() = Some(HandlerOutcome::error(
        crate::ErrorCode::PermissionDenied,
        OTHER,
    ));
    state.command_release.notify_one();
    let error = account.confirm_session(OTHER).await.unwrap_err();
    assert_eq!(error.code(), crate::ErrorCode::PermissionDenied);
    assert!(!error.to_string().contains(OTHER));
    let denied = stream.next().await.unwrap();
    assert_eq!(
        denied.status.authorization,
        crate::SessionAuthorization::Unknown
    );
    assert!(denied.sessions.is_none());
    assert!(!client.is_signed_out());
    assert!(account.revoke_other_sessions().await.is_err());
    assert_eq!(
        *state.commands.lock().unwrap(),
        [rpc::REVOKE_SESSION, rpc::CONFIRM_SESSION]
    );
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn sign_out_during_confirm_withholds_the_result_and_review() {
    let (state, client, server, stream) = ready().await;
    let account = client.account();
    let mut command = Box::pin(account.confirm_session(OTHER));
    assert!(futures_util::poll!(&mut command).is_pending());
    entered(&state.command_entered).await;
    client.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
    state.command_release.notify_one();
    assert!(matches!(command.await, Err(crate::TinkleError::SignedOut)));
    let terminal = stream.next().await.unwrap();
    assert_eq!(
        terminal.reason,
        Some(crate::SessionSignOutReason::SelfLogout)
    );
    assert!(terminal.sessions.is_none());
    assert_eq!(state.reads.load(Ordering::SeqCst), 1);
    client.stop().await;
    server.close().await;
}

#[tokio::test]
async fn session_mutations_reject_merged_fields_and_keep_full_review_due() {
    use mutation_response::{joined, message, scalar};
    let (state, client, server, stream) = ready().await;
    let session = confirmation().session.unwrap().encode_to_vec();
    let cases = [
        (
            rpc::CONFIRM_SESSION,
            joined([message(1, &session), message(1, &session)]),
        ),
        (
            rpc::CONFIRM_SESSION,
            message(1, joined([message(1, CURRENT), session.clone()])),
        ),
        (
            rpc::CONFIRM_SESSION,
            message(1, joined([session, scalar(11, 1), scalar(11, 0)])),
        ),
        (rpc::REVOKE_SESSION, joined([scalar(1, 0), scalar(1, 1)])),
        (rpc::REVOKE_SESSIONS, joined([scalar(1, 1), scalar(1, 1)])),
        (rpc::REVOKE_SESSIONS, scalar(1, 2)),
    ];
    for (index, (method, wire)) in cases.into_iter().enumerate() {
        let mut expected = sessions();
        expected[0].active_date = index as i64 + 1;
        *state.sessions.lock().unwrap() = expected.clone();
        *state.reply.lock().unwrap() = Some(HandlerOutcome::Payload(wire));
        state.command_release.notify_one();
        let result = match method {
            rpc::CONFIRM_SESSION => client.account().confirm_session(OTHER).await.map(|_| ()),
            rpc::REVOKE_SESSION => client.account().revoke_session(OTHER).await.map(|_| ()),
            _ => client.account().revoke_other_sessions().await.map(|_| ()),
        };
        assert!(
            matches!(result, Err(crate::TinkleError::Codec(_))),
            "{method}"
        );
        assert_eq!(review(&stream).await.sessions, Some(expected));
        assert_eq!(state.commands.lock().unwrap().len(), index + 1);
    }
    client.stop().await;
    server.close().await;
}
