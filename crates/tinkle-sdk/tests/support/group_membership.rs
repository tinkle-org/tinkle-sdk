use super::group_management::time;
use super::*;
use std::time::Duration;
use syntra_core::ErrorCode;
use syntra_net::tcp::HostHandle;
use tinkle_sdk::group_membership::JoinIntent;
use tinkle_sdk_schema::methods::callsservice as m;
use tokio::sync::Notify;

#[derive(Default)]
struct Room {
    methods: Vec<String>,
    joins: Vec<p::JoinGroupCallRequest>,
    participant: i64,
    generation: u64,
    leaves: usize,
    ends: usize,
    joined: bool,
    drift: bool,
    latest_revision: u64,
    wrong_last: bool,
    reject_join: Option<ErrorCode>,
    substitute_session: bool,
    lose_restart: bool,
    replace_on_restart: bool,
    hold: Option<&'static str>,
}
impl Room {
    fn revision(&self) -> u64 {
        self.latest_revision
            .max(1 + self.participant as u64 + self.leaves as u64)
    }
    fn session(&self) -> p::GroupCallSession {
        assert!(self.joined);
        p::GroupCallSession {
            group_call_id: 17,
            participant_id: self.participant,
            generation: self.generation,
            session_id: if self.substitute_session {
                "successor".into()
            } else {
                format!("fixture-{}", self.participant)
            },
        }
    }
    fn connection(&self) -> p::GroupCallConnection {
        p::GroupCallConnection {
            session: Some(self.session()),
            relay_only: true,
            ice_servers: vec![p::call_connection::IceServer {
                urls: vec!["turn:fixture.invalid".into()],
                username: "fixture".into(),
                credential: "fixture".into(),
                expires_at: Some(prost_types::Timestamp {
                    seconds: 4_102_444_800,
                    nanos: 0,
                }),
            }],
        }
    }
    fn reply(&mut self, path: &str, b: &[u8]) -> Vec<u8> {
        if path != methods::accountservice::GET_SESSIONS {
            self.methods.push(path.into());
        }
        match path {
            m::GET_GROUP_CALL => p::GetGroupCallResponse {
                last_participant_id: self.participant + i64::from(self.wrong_last),
                group_call: Some(p::GroupCall {
                    group_call_id: 17,
                    revision: self.revision(),
                    target: Some(p::RoomQueryTarget {
                        room: Some(p::room_query_target::Room::ChatId(19)),
                    }),
                    creator_user_id: 42,
                    created_at: Some(time(100)),
                    settings: Some(Default::default()),
                    participant_count: u32::from(self.joined),
                    participants_revision: self.revision(),
                    media_kind: 2,
                    state: Some(p::group_call::State::StartedAt(time(101))),
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec(),
            m::JOIN_GROUP_CALL => {
                assert!(!self.joined);
                let j = p::JoinGroupCallRequest::decode(b).unwrap();
                assert_eq!(j.previous_participant_id, self.participant);
                assert_eq!(j.group_call_id, 17);
                self.joins.push(j);
                if self.reject_join.is_some() {
                    return vec![];
                }
                self.joined = true;
                self.participant += 1;
                self.generation = 1;
                p::JoinGroupCallResponse {
                    session: Some(self.session()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::GET_GROUP_CALL_CONNECTION => p::GetGroupCallConnectionResponse {
                connection: Some(self.connection()),
            }
            .encode_to_vec(),
            m::RESTART_GROUP_CALL_CONNECTION => {
                assert_eq!(
                    p::RestartGroupCallConnectionRequest::decode(b)
                        .unwrap()
                        .session,
                    Some(self.session())
                );
                self.generation += 1;
                if self.replace_on_restart {
                    self.participant += 1;
                }
                p::RestartGroupCallConnectionResponse {
                    connection: Some(self.connection()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::LIST_GROUP_CALL_PARTICIPANTS => p::ListGroupCallParticipantsResponse {
                participants_revision: self.revision() + u64::from(self.drift),
                participants: vec![p::GroupCallParticipant {
                    group_call_id: 17,
                    participant_id: self.participant,
                    user_id: 42,
                    joined_at: Some(time(102)),
                    restrictions: Some(Default::default()),
                    revision: 1,
                    role: 4,
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_to_vec(),
            m::LEAVE_GROUP_CALL => {
                assert_eq!(
                    p::LeaveGroupCallRequest::decode(b).unwrap().session,
                    Some(self.session())
                );
                self.leaves += 1;
                self.joined = false;
                vec![]
            }
            m::END_GROUP_CALL => {
                assert_eq!(p::EndGroupCallRequest::decode(b).unwrap().group_call_id, 17);
                self.ends += 1;
                self.joined = false;
                vec![]
            }
            methods::accountservice::GET_SESSIONS => vec![],
            _ => panic!("unexpected fixture method: {path}"),
        }
    }
}

#[derive(Default)]
struct Harness {
    room: Arc<Mutex<Room>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Harness {
    async fn connect(&self, dir: &tempfile::TempDir) -> (Client, HostHandle) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = dir.path().join("membership.sqlite");
        let client = Client::new_sqlite(
            support::config(listener.local_addr().unwrap()),
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        );
        client.set_principal_user_id(42).await;
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let room = self.room.clone();
        let entered = self.entered.clone();
        let release = self.release.clone();
        let accept = async {
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |req, _| {
                    let room = room.clone();
                    let entered = entered.clone();
                    let release = release.clone();
                    async move {
                        let (outcome, held) = {
                            let mut room = room.lock().unwrap();
                            let method = req.method.as_str();
                            let held = room.hold == Some(method)
                                && (method != m::GET_GROUP_CALL || room.joined);
                            let error = |code: ErrorCode| {
                                rpc_result::Outcome::Error(syntra_core::proto::RpcError {
                                    code: code as i32,
                                    message: String::new(),
                                })
                            };
                            let outcome = if method == m::GET_GROUP_CALL_CONNECTION && !room.joined
                            {
                                room.methods.push(method.into());
                                error(ErrorCode::NotFound)
                            } else {
                                let payload = room.reply(method, &req.payload);
                                match method {
                                    m::JOIN_GROUP_CALL => room
                                        .reject_join
                                        .map(error)
                                        .unwrap_or(rpc_result::Outcome::Payload(payload)),
                                    m::RESTART_GROUP_CALL_CONNECTION if room.lose_restart => {
                                        error(ErrorCode::Aborted)
                                    }
                                    _ => rpc_result::Outcome::Payload(payload),
                                }
                            };
                            (outcome, held)
                        };
                        if held {
                            entered.notify_one();
                            release.notified().await;
                        }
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
        };
        let (host, connected) = tokio::join!(accept, client.connect());
        connected.unwrap();
        (client, host)
    }

    async fn wait(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.entered.notified())
            .await
            .unwrap();
    }
}

pub(super) async fn withdraw(client: &Client, host: &HostHandle, call: i64) {
    notify(
        client,
        host,
        p::update::Change::GroupCallAccessChanged(p::GroupCallAccessChanged {
            group_call_id: call,
        }),
    )
    .await;
}

async fn notify(client: &Client, host: &HostHandle, change: p::update::Change) {
    let update = p::Update {
        change: Some(change),
    };
    host.host
        .notify(
            prost_types::Any {
                type_url: tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),
                value: update.encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), client.next_event())
            .await
            .unwrap(),
        Some(tinkle_sdk::SyncEvent::CallsChanged)
    ));
}

#[tokio::test]
async fn group_join_withdrawal_during_private_read_prevents_install_and_preserves_key() {
    let h = Harness::default();
    let dir = tempfile::tempdir().unwrap();
    let (client, host) = h.connect(&dir).await;
    let group = client.group_membership(42).await.unwrap();
    h.room.lock().unwrap().hold = Some(m::GET_GROUP_CALL_CONNECTION);
    let writer = group.clone();
    let join = tokio::spawn(async move { writer.join(17).await });
    h.wait().await;
    withdraw(&client, &host, 17).await;
    h.release.notify_one();
    assert!(join.await.unwrap().is_err());
    assert_eq!(group.selected().await.unwrap(), Some(17));
    let key: String = rusqlite::Connection::open(dir.path().join("membership.sqlite"))
        .unwrap()
        .query_row("SELECT key FROM group_join_v1 WHERE call=17", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(h.room.lock().unwrap().joins[0].idempotency_key, key);
    h.room.lock().unwrap().hold = None;
    let (endpoint, _) = group.recover(17).await.unwrap();
    assert_eq!(h.room.lock().unwrap().joins.len(), 1);
    withdraw(&client, &host, 18).await;
    assert!(endpoint.current());
    withdraw(&client, &host, 17).await;
    assert!(!endpoint.current());
    assert!(endpoint.restart().await.is_err());
    endpoint.leave().await.unwrap();
    assert_eq!(h.room.lock().unwrap().leaves, 1);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn old_exact_join_retry_keeps_key_and_predecessor_even_on_refusal() {
    let h = Harness::default();
    let dir = tempfile::tempdir().unwrap();
    let (client, host) = h.connect(&dir).await;
    let group = client.group_membership(42).await.unwrap();
    let pending = JoinIntent {
        call: 17,
        previous: 3,
        key: "00000000-0001-7000-8000-000000000001".into(),
    };
    group
        .import(
            "12345678-1234-4123-8123-123456789abc".into(),
            None,
            vec![pending.clone()],
        )
        .await
        .unwrap();
    {
        let mut room = h.room.lock().unwrap();
        room.reject_join = Some(ErrorCode::FailedPrecondition);
        room.participant = 3;
    }
    assert!(group.join(17).await.is_err());
    assert_eq!(group.selected().await.unwrap(), None);
    h.room.lock().unwrap().reject_join = None;
    let (_, facts) = group.join(17).await.unwrap();
    assert_eq!(facts.session.generation, 2);
    {
        let room = h.room.lock().unwrap();
        assert_eq!(room.joins.len(), 2);
        assert_eq!(room.joins[0], room.joins[1]);
        assert_eq!(room.joins[0].idempotency_key, pending.key);
        assert_eq!(room.joins[0].previous_participant_id, pending.previous);
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn ambiguous_join_keeps_the_exact_first_dispatch_protected() {
    for code in [
        ErrorCode::DataLoss,
        ErrorCode::Cancelled,
        ErrorCode::ResourceExhausted,
    ] {
        let h = Harness::default();
        let dir = tempfile::tempdir().unwrap();
        let (client, host) = h.connect(&dir).await;
        let group = client.group_membership(42).await.unwrap();
        h.room.lock().unwrap().reject_join = Some(code);
        assert!(group.join(17).await.is_err());
        assert_eq!(group.selected().await.unwrap(), Some(17));
        let key: String = rusqlite::Connection::open(dir.path().join("membership.sqlite"))
            .unwrap()
            .query_row("SELECT key FROM group_join_v1 WHERE call=17", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(h.room.lock().unwrap().joins[0].idempotency_key, key);
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn held_install_rejects_newer_policy_or_roster_without_retiring_a_published_peer() {
    use p::update::Change;
    for (roster, held) in [
        (true, m::GET_GROUP_CALL_CONNECTION),
        (false, m::GET_GROUP_CALL_CONNECTION),
        (true, m::GET_GROUP_CALL),
        (false, m::GET_GROUP_CALL),
    ] {
        let h = Harness::default();
        let dir = tempfile::tempdir().unwrap();
        let (client, host) = h.connect(&dir).await;
        let group = client.group_membership(42).await.unwrap();
        h.room.lock().unwrap().hold = Some(held);
        let writer = group.clone();
        let pending = tokio::spawn(async move { writer.join(17).await });
        h.wait().await;
        let hint = |revision| {
            if roster {
                Change::GroupCallParticipantsChanged(p::GroupCallParticipantsChanged {
                    group_call_id: 17,
                    participants_revision: revision,
                })
            } else {
                Change::GroupCallChanged(p::GroupCallChanged {
                    group_call: Some(p::GroupCall {
                        group_call_id: 17,
                        target: Some(p::RoomQueryTarget {
                            room: Some(p::room_query_target::Room::ChatId(19)),
                        }),
                        revision,
                        participants_revision: 2,
                        participant_count: 1,
                        creator_user_id: 42,
                        media_kind: 2,
                        created_at: Some(time(100)),
                        settings: Some(Default::default()),
                        state: Some(p::group_call::State::StartedAt(time(101))),
                        ..Default::default()
                    }),
                })
            }
        };
        notify(&client, &host, hint(3)).await;
        h.release.notify_one();
        assert!(pending.await.unwrap().is_err());
        h.room.lock().unwrap().hold = None;
        h.room.lock().unwrap().latest_revision = 3;
        let (endpoint, _) = group.recover(17).await.unwrap();
        notify(&client, &host, hint(4)).await;
        assert!(endpoint.current());
        h.room.lock().unwrap().hold = Some(m::GET_GROUP_CALL);
        let refresh = endpoint.refresh();
        let (result, ()) = tokio::join!(refresh, async {
            h.wait().await;
            notify(&client, &host, hint(5)).await;
            h.release.notify_one();
        });
        assert!(result.is_err());
        assert!(!endpoint.current());
        assert_eq!(h.room.lock().unwrap().joins.len(), 1);
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn overlapping_exact_restart_retires_the_installed_endpoint_before_reply() {
    let h = Harness::default();
    let dir = tempfile::tempdir().unwrap();
    let (client, host) = h.connect(&dir).await;
    let group = client.group_membership(42).await.unwrap();
    let (endpoint, facts) = group.join(17).await.unwrap();
    h.room.lock().unwrap().hold = Some(m::RESTART_GROUP_CALL_CONNECTION);
    let other = client.clone();
    let command = tokio::spawn(async move {
        other
            .calls()
            .restart_group_call_connection(p::RestartGroupCallConnectionRequest {
                session: Some(facts.session),
            })
            .await
    });
    h.wait().await;
    assert!(!endpoint.current());
    assert!(endpoint.restart().await.is_err());
    h.release.notify_one();
    command.await.unwrap().unwrap();
    assert!(!endpoint.current());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn definitive_private_miss_after_lost_restart_releases_only_the_original_selection() {
    let h = Harness::default();
    let dir = tempfile::tempdir().unwrap();
    let (client, host) = h.connect(&dir).await;
    let group = client.group_membership(42).await.unwrap();
    let (endpoint, _) = group.join(17).await.unwrap();
    h.room.lock().unwrap().hold = Some(m::RESTART_GROUP_CALL_CONNECTION);
    let restart = tokio::spawn(async move { endpoint.restart().await });
    h.wait().await;
    restart.abort();
    assert!(restart.await.is_err());
    h.release.notify_one();
    {
        let mut room = h.room.lock().unwrap();
        room.hold = None;
        room.joined = false;
    }
    assert!(group.recover(17).await.is_err());
    assert_eq!(group.selected().await.unwrap(), None);
    assert_eq!(
        h.room
            .lock()
            .unwrap()
            .methods
            .iter()
            .filter(|v| *v == m::RESTART_GROUP_CALL_CONNECTION)
            .count(),
        1
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn interrupted_explicit_restart_reopens_only_the_unpublished_matching_winner() {
    let h = Harness::default();
    let dir = tempfile::tempdir().unwrap();
    {
        let (client, host) = h.connect(&dir).await;
        let group = client.group_membership(42).await.unwrap();
        let (endpoint, _) = group.join(17).await.unwrap();
        h.room.lock().unwrap().hold = Some(m::RESTART_GROUP_CALL_CONNECTION);
        let restart = tokio::spawn(async move { endpoint.restart().await });
        h.wait().await;
        host.close().await;
        assert!(tokio::time::timeout(Duration::from_secs(5), restart)
            .await
            .unwrap()
            .unwrap()
            .is_err());
        client.close().await;
    }
    let (client, host) = h.connect(&dir).await;
    let group = client.group_membership(42).await.unwrap();
    {
        let mut room = h.room.lock().unwrap();
        room.hold = None;
        room.generation = 1;
    }
    // A delayed read of the predecessor cannot restore its unknown cursors.
    assert!(group.recover(17).await.is_err());
    {
        let mut room = h.room.lock().unwrap();
        room.generation = 2;
        room.substitute_session = true;
    }
    assert!(group.recover(17).await.is_err());
    h.room.lock().unwrap().substitute_session = false;
    let (endpoint, facts) = group.recover(17).await.unwrap();
    assert_eq!(facts.session.generation, 2);
    assert_eq!(
        h.room
            .lock()
            .unwrap()
            .methods
            .iter()
            .filter(|s| *s == m::RESTART_GROUP_CALL_CONNECTION)
            .count(),
        1
    );
    // Once installed its cursors are no longer known fresh. A new peer needs
    // a distinct generation even if the selection itself hasn't changed.
    endpoint.retire();
    let (_, fresh) = group.recover(17).await.unwrap();
    assert_eq!(fresh.session.generation, 3);
    assert_eq!(h.room.lock().unwrap().joins.len(), 1);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn group_restart_requires_current_session_and_only_reads_back_the_winner() {
    let h = Harness::default();
    let dir = tempfile::tempdir().unwrap();
    let (client, host) = h.connect(&dir).await;
    let group = client.group_membership(42).await.unwrap();
    let (endpoint, _) = group.join(17).await.unwrap();
    h.room.lock().unwrap().lose_restart = true;
    let (next, facts) = endpoint.restart().await.unwrap();
    assert_eq!(facts.session.generation, 2);
    assert!(!endpoint.current());
    h.room.lock().unwrap().generation += 1;
    assert!(next.restart().await.is_err());
    assert!(!next.current());
    assert!(next.leave().await.is_err());
    assert_eq!(
        h.room
            .lock()
            .unwrap()
            .methods
            .iter()
            .filter(|s| *s == m::RESTART_GROUP_CALL_CONNECTION)
            .count(),
        1
    );
    h.room.lock().unwrap().replace_on_restart = true;
    assert!(group.recover(17).await.is_err());
    assert_eq!(group.selected().await.unwrap(), Some(17));
    assert_eq!(h.room.lock().unwrap().joins.len(), 1);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_restart_cannot_publish_after_local_retirement_or_access_loss() {
    for local in [false, true] {
        let h = Harness::default();
        let dir = tempfile::tempdir().unwrap();
        let (client, host) = h.connect(&dir).await;
        let group = client.group_membership(42).await.unwrap();
        let (endpoint, _) = group.join(17).await.unwrap();
        let endpoint = Arc::new(endpoint);
        let writer = endpoint.clone();
        h.room.lock().unwrap().hold = Some(m::RESTART_GROUP_CALL_CONNECTION);
        let restart = tokio::spawn(async move { writer.restart().await });
        h.wait().await;
        assert!(!endpoint.current());
        if local {
            endpoint.retire();
        } else {
            withdraw(&client, &host, 17).await;
        }
        h.release.notify_one();
        assert!(restart.await.unwrap().is_err());
        assert_eq!(group.selected().await.unwrap(), Some(17));
        assert_eq!(
            h.room.lock().unwrap().methods.last().unwrap(),
            m::RESTART_GROUP_CALL_CONNECTION
        );
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn group_roster_drift_and_foreign_last_join_fence_recovery() {
    let h = Harness::default();
    let dir = tempfile::tempdir().unwrap();
    let (client, host) = h.connect(&dir).await;
    let group = client.group_membership(42).await.unwrap();
    h.room.lock().unwrap().drift = true;
    assert!(group.join(17).await.is_err());
    h.room.lock().unwrap().wrong_last = true;
    assert!(group.recover(17).await.is_err());
    assert!(!h
        .room
        .lock()
        .unwrap()
        .methods
        .iter()
        .any(|s| s == m::RESTART_GROUP_CALL_CONNECTION));
    assert_eq!(h.room.lock().unwrap().joins.len(), 1);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn lost_leave_reopens_with_private_lookup_without_rejoin_leave_or_restart() {
    let h = Harness::default();
    let dir = tempfile::tempdir().unwrap();
    let (client, host) = h.connect(&dir).await;
    let group = client.group_membership(42).await.unwrap();
    let (endpoint, _) = group.join(17).await.unwrap();
    let endpoint = Arc::new(endpoint);
    h.room.lock().unwrap().hold = Some(m::LEAVE_GROUP_CALL);
    let leaving = endpoint.clone();
    let sent = tokio::spawn(async move { leaving.leave().await });
    h.wait().await;
    assert!(!endpoint.current());
    host.close().await;
    assert!(tokio::time::timeout(Duration::from_secs(5), sent)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    client.close().await;
    let before = h.room.lock().unwrap().methods.len();
    let (client, host) = h.connect(&dir).await;
    assert!(endpoint.leave().await.is_err());
    let group = client.group_membership(42).await.unwrap();
    assert_eq!(group.selected().await.unwrap(), Some(17));
    assert!(group.recover(17).await.is_err());
    assert_eq!(group.selected().await.unwrap(), None);
    assert_eq!(
        &h.room.lock().unwrap().methods[before..],
        [m::GET_GROUP_CALL, m::GET_GROUP_CALL_CONNECTION]
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn group_membership_disconnect_between_join_and_reply() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let peer = Arc::new(Mutex::new(Room::default()));
    let remote = peer.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let barrier = entered.clone();
    let server = tokio::spawn(async move {
        let mut hosts = vec![];
        for first in [true, false] {
            let peer = remote.clone();
            let barrier = barrier.clone();
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            hosts.push(
                support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |req, _| {
                        let peer = peer.clone();
                        let barrier = barrier.clone();
                        async move {
                            let b = peer.lock().unwrap().reply(&req.method, &req.payload);
                            if first && req.method == m::JOIN_GROUP_CALL {
                                barrier.notify_one();
                                std::future::pending::<()>().await;
                            }
                            Frame {
                                version: 1,
                                request_id: 1,
                                body: Some(frame::Body::Result(RpcResult {
                                    outcome: Some(rpc_result::Outcome::Payload(b)),
                                })),
                            }
                        }
                    },
                )
                .await
                .unwrap(),
            );
        }
        hosts
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("membership.sqlite");
    let db = Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap());
    let c = Client::new_sqlite(cfg, returning(), db);
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    assert!(c.group_membership(43).await.is_err());
    let old = c.group_membership(42).await.unwrap();
    let token = "12345678-1234-4123-8123-123456789abc".to_owned();
    let job = JoinIntent {
        call: 31,
        previous: 2,
        key: "018bcfe5-6800-7000-8000-000000000001".into(),
    };
    assert_eq!(
        old.import(token.clone(), None, vec![job.clone()])
            .await
            .unwrap(),
        token
    );
    assert!(old
        .import(token.clone(), Some(17), vec![job.clone()])
        .await
        .is_err());
    assert!(old.selected().await.unwrap().is_none());
    assert!(!peer.lock().unwrap().joined);
    let cmd = old.clone();
    let start = tokio::spawn(async move { cmd.join(17).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    // The server has committed but withheld the reply. The exact job must already be on disk.
    let held: String = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row("SELECT key FROM group_join_v1 WHERE call=17", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(held, peer.lock().unwrap().joins[0].idempotency_key);
    assert!(old.recover(17).await.is_err());
    c.stop().await;
    assert!(start.await.unwrap().is_err());
    c.connect().await.unwrap();
    let _hosts = server.await.unwrap();
    assert!(old.recover(17).await.is_err());
    let cmd = c.group_membership(42).await.unwrap();
    assert_eq!(cmd.selected().await.unwrap(), Some(17));
    let (e, facts) = cmd.recover(17).await.unwrap();
    assert_eq!(facts.session.generation, 2);
    assert_eq!(cmd.selected().await.unwrap(), Some(17));
    assert_eq!(
        cmd.import(token.clone(), None, vec![job]).await.unwrap(),
        token
    );
    assert_eq!(peer.lock().unwrap().joins.len(), 1);
    assert_eq!(e.refresh().await.unwrap().session, facts.session);
    let (restarted, next_facts) = e.restart().await.unwrap();
    assert_eq!(next_facts.session.generation, 3);
    assert!(e.leave().await.is_err());
    assert!(e.end().await.is_err());
    let e = restarted;
    e.leave().await.unwrap();
    assert!(e.end().await.is_err());
    assert_eq!(cmd.selected().await.unwrap(), None);
    let (next, _) = cmd.join(17).await.unwrap();
    assert!(!e.current());
    assert!(e.leave().await.is_err());
    let before = peer.lock().unwrap().methods.clone();
    let revision = || {
        rusqlite::Connection::open(&path)
            .unwrap()
            .query_row("SELECT revision FROM group_membership_v1", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    let before_revision = revision();
    assert!(matches!(
        next.end().await,
        Err(tinkle_sdk::TinkleError::Codec(_))
    ));
    assert!(next.end().await.is_err());
    assert!(next.current());
    assert_eq!(cmd.selected().await.unwrap(), Some(17));
    assert_eq!(revision(), before_revision);
    assert_eq!(peer.lock().unwrap().methods, before);
    next.leave().await.unwrap();
    let (last, _) = cmd.join(17).await.unwrap();
    c.set_principal_user_id(71).await;
    assert!(last.leave().await.is_err());
    assert!(last.end().await.is_err());
    assert!(cmd.selected().await.is_err());
    let r = peer.lock().unwrap();
    assert_eq!((r.joins.len(), r.leaves, r.ends), (3, 2, 0));
    assert_ne!(r.joins[0].idempotency_key, r.joins[1].idempotency_key);
}
