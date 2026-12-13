use super::*;
use tinkle_sdk::group_membership::JoinIntent;
use tinkle_sdk_schema::methods::callsservice as m;

#[derive(Default)]
struct Room {
    methods: Vec<String>,
    joins: Vec<p::JoinGroupCallRequest>,
    participant: i64,
    generation: u64,
    leaves: usize,
    ends: usize,
    joined: bool,
}
impl Room {
    fn session(&self) -> p::GroupCallSession {
        assert!(self.joined);
        p::GroupCallSession {
            group_call_id: 17,
            participant_id: self.participant,
            generation: self.generation,
            session_id: format!("fixture-{}", self.participant),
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
                last_participant_id: self.participant,
                group_call: Some(p::GroupCall {
                    group_call_id: 17,
                    media_kind: 2,
                    state: Some(p::group_call::State::StartedAt(Default::default())),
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
                p::RestartGroupCallConnectionResponse {
                    connection: Some(self.connection()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::LIST_GROUP_CALL_PARTICIPANTS => p::ListGroupCallParticipantsResponse {
                participants_revision: 1,
                participants: vec![p::GroupCallParticipant {
                    group_call_id: 17,
                    participant_id: self.participant,
                    user_id: 42,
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
        key: "10000000-0000-7000-8000-000000000001".into(),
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
