use super::*;
use rusqlite::Connection;
use std::{collections::HashMap, path::Path, time::Duration};
use tinkle_sdk::chats::{BoostChange, BoostRoom};

struct OtherInstallation;

impl OtherInstallation {
    const HANDLE: [u8; 8] = [10; 8];
    const EPOCH: u64 = 2;
    const KEY: [u8; 32] = [11; 32];

    fn returning() -> TrustSource {
        let status = p::DeviceEnrollmentStatus {
            operation_id: "33333333-3333-4333-8333-333333333333".into(),
            session_id: "44444444-4444-4444-8444-444444444444".into(),
            handle: Self::HANDLE.to_vec().into(),
            enrollment_epoch: Self::EPOCH,
            scope: p::DeviceKeyScope::Account as i32,
            state: p::DeviceEnrollmentState::Active as i32,
            user_id: 42,
            account_auth_epoch: 1,
            expires_at: Some(prost_types::Timestamp {
                seconds: 4_102_444_800,
                nanos: 0,
            }),
        };
        TrustSource::Returning {
            trust: support::trust(),
            enrollment: Enrollment::from_active_status(Self::KEY, &status).unwrap(),
        }
    }
}

impl secure_channel::KeyStore for OtherInstallation {
    fn lookup(&self, ctx: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        if ctx.epoch == Self::EPOCH && ctx.handle == Self::HANDLE {
            Ok(Secret32::new(Self::KEY))
        } else {
            Err(secure_channel::Error::Authentication)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Decision {
    Accepted(u64),
    Stale,
}

// One synthetic owner across two encrypted sessions. Only the decision is
// immutable; a duplicate acceptance samples inventory again at reply time.
struct Peer {
    current: p::MyBoosts,
    decisions: HashMap<String, (Vec<u8>, Decision)>,
    group_revision: u64,
    channel_revision: u64,
    hidden: Option<p::RoomQueryTarget>,
}

impl Peer {
    fn new() -> Self {
        Self {
            current: assigned(8, GROUP),
            decisions: HashMap::new(),
            group_revision: 51,
            channel_revision: 2,
            hidden: None,
        }
    }

    fn update(&mut self, slot: Option<p::BoostSlot>) {
        let before = self.current.slot.and_then(|s| s.target);
        let after = slot.and_then(|s| s.target);
        if before != after {
            for room in before.into_iter().chain(after) {
                if room == GROUP {
                    self.group_revision += 1;
                } else {
                    assert_eq!(room, CHANNEL);
                    self.channel_revision += 1;
                }
            }
        }
        if slot != self.current.slot {
            self.current.slot = slot;
            self.current.revision += 1;
        }
    }

    fn apply(&mut self, sent: &RpcRequest) -> Outcome {
        assert_eq!(sent.method, boostsservice::APPLY_BOOSTS);
        let req = p::ApplyBoostsRequest::decode(sent.payload.as_slice()).unwrap();
        assert!(tinkle_sdk_schema::sync::session_id(&req.request_id));
        let decision = if let Some((body, decision)) = self.decisions.get(&req.request_id) {
            if body != &sent.payload {
                return refusal(ErrorCode::AlreadyExists);
            }
            *decision
        } else {
            let first = if req.expected_revision != self.current.revision {
                Decision::Stale
            } else {
                let mut slot = self.current.slot.expect("eligible coverage");
                slot.target = match req.assignment.unwrap() {
                    Assignment::Target(room) => Some(room),
                    Assignment::Release(()) => None,
                };
                self.update(Some(slot));
                Decision::Accepted(self.current.revision)
            };
            self.decisions
                .insert(req.request_id.clone(), (sent.payload.clone(), first));
            first
        };
        match decision {
            Decision::Accepted(accepted_revision) => Outcome::Payload(
                p::ApplyBoostsResponse {
                    accepted_revision,
                    my_boosts: Some(self.current),
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            #[cfg(tinkle_boost_rejection)]
            Decision::Stale => Outcome::Payload(
                p::ApplyBoostsResponse {
                    stale_first_execution: Some(p::ApplyBoostsStaleFirstExecution {
                        request_id: req.request_id,
                        expected_revision: req.expected_revision,
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            #[cfg(not(tinkle_boost_rejection))]
            Decision::Stale => refusal(ErrorCode::Aborted),
        }
    }

    async fn before(&self, calls: &mut Calls) {
        let response = p::GetMyBoostsResponse {
            my_boosts: Some(self.current),
        };
        respond(
            calls,
            boostsservice::GET_MY_BOOSTS,
            &[],
            Outcome::Payload(response.encode_to_vec()),
        )
        .await;
    }

    async fn status(
        &self,
        client: &Client,
        calls: &mut Calls,
        room: p::RoomQueryTarget,
    ) -> Result<p::GetBoostStatusResponse, ErrorCode> {
        let request = p::GetBoostStatusRequest { target: Some(room) };
        let bytes = request.encode_to_vec();
        let outcome = if self.hidden == Some(room) {
            refusal(ErrorCode::NotFound)
        } else {
            let active = self.current.slot.and_then(|s| s.target) == Some(room);
            Outcome::Payload(
                p::GetBoostStatusResponse {
                    revision: if room == GROUP {
                        self.group_revision
                    } else {
                        self.channel_revision
                    },
                    active_boost_count: if active { 1 } else { 0 },
                    shared_pin_limit: if active { 7 } else { 5 },
                }
                .encode_to_vec(),
            )
        };
        let boosts = client.boosts();
        let (result, ()) = tokio::join!(
            boosts.get_boost_status(request),
            respond(calls, boostsservice::GET_BOOST_STATUS, &bytes, outcome)
        );
        result.map_err(|e| e.code())
    }

    async fn move_to(
        &mut self,
        client: &Client,
        calls: &mut Calls,
        room: p::RoomQueryTarget,
    ) -> String {
        let revision = self.current.revision;
        let (result, id) = tokio::join!(
            client.change_boost_assignment(42, revision, Assignment::Target(room)),
            async {
                self.before(calls).await;
                let (sent, reply) = calls.recv().await.unwrap();
                let req = p::ApplyBoostsRequest::decode(sent.payload.as_slice()).unwrap();
                assert_eq!(req.expected_revision, revision);
                assert_eq!(req.assignment, Some(Assignment::Target(room)));
                reply.send(self.apply(&sent)).unwrap();
                req.request_id
            }
        );
        result.unwrap();
        assert!(calls.is_empty());
        id
    }
}

fn pending(path: &Path, original: &RpcRequest) -> String {
    let (id, body, channel, room): (String, Vec<u8>, bool, i64) = Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT uuid,body,channel,room FROM community_intent_v1 JOIN boost_origin_v1
            USING(principal,source,slot) WHERE principal='user:42' AND slot='boost'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!((channel, room), (false, 17));
    assert!(body == original.payload);
    assert!(
        body == p::ApplyBoostsRequest {
            request_id: id.clone(),
            expected_revision: 8,
            assignment: Some(Assignment::Target(CHANNEL)),
        }
        .encode_to_vec()
    );
    id
}

fn journal(path: &Path, id: &str, intents: i64, repairs: i64) {
    let counts: (i64, i64, i64, i64) = Connection::open(path).unwrap().query_row(
        "SELECT (SELECT count(*) FROM community_intent_v1), (SELECT count(*) FROM boost_origin_v1),
         count(*), count(DISTINCT CASE WHEN principal='user:42' AND uuid=? AND room=17 THEN channel END)
         FROM boost_repair_v1", [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
    ).unwrap();
    assert_eq!(counts, (intents, intents, repairs, repairs));
}

async fn attempt(client: &Client) -> Result<(), SendError> {
    client
        .submit_boost_assignment(42, 8, Some(BoostRoom::Channel(17)), false)
        .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Race {
    OtherWins,
    MovedBack,
    Expired,
}

async fn race(order: Race) {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first.sqlite");
    let other = dir.path().join("other.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (a, host, mut calls) = connect(&listener, &first).await;
    let (b, other_host, mut other_calls) = connect_with_enrollment(
        &listener,
        &other,
        OtherInstallation::returning(),
        Arc::new(OtherInstallation),
    )
    .await;
    let mut peer = Peer::new();
    let initial = a.local_boost_change().await.unwrap();
    assert!(initial.pending.is_none());
    let source = peer.status(&a, &mut calls, GROUP).await.unwrap();
    let destination = peer.status(&a, &mut calls, CHANNEL).await.unwrap();
    assert_eq!((source.revision, source.active_boost_count), (51, 1));
    assert_eq!(
        (destination.revision, destination.active_boost_count),
        (2, 0)
    );
    let (lost, (sent, id)) = tokio::join!(attempt(&a), async {
        peer.before(&mut calls).await;
        let (sent, _withheld) = calls.recv().await.unwrap();
        let id = pending(&first, &sent);
        // In the stale case both installations saw revision 8. Decide B
        // first, with exactly the same desired assignment.
        if order == Race::OtherWins {
            let winner = peer.move_to(&b, &mut other_calls, CHANNEL).await;
            assert!(winner != id);
            journal(&other, &winner, 0, 2);
        }
        let _lost_reply = peer.apply(&sent);
        host.close().await;
        (sent, id)
    });
    assert!(matches!(lost, Err(SendError::Rpc(e)) if e.is_unknown_outcome()));
    a.close().await;
    drop(a);
    assert!(calls.is_empty());
    let decision = if order == Race::OtherWins {
        Decision::Stale
    } else {
        Decision::Accepted(9)
    };
    assert_eq!(peer.decisions[&id].1, decision);
    assert_eq!(peer.current, assigned(9, CHANNEL));

    let (a, host, mut calls) = connect(&listener, &first).await;
    a.account().get_sessions().await.unwrap();
    let original = a.local_boost_change().await.unwrap();
    assert!(original.revision > initial.revision);
    let change = BoostChange {
        owner_revision: 8,
        destination: Some(BoostRoom::Channel(17)),
    };
    assert_eq!(original.pending, Some(change));
    assert!(b.local_boost_change().await.unwrap().pending.is_none());
    assert!(matches!(attempt(&a).await, Err(SendError::Conflict)));
    assert!(matches!(
        a.submit_boost_assignment(42, 8, Some(BoostRoom::Group(17)), true)
            .await,
        Err(SendError::Conflict)
    ));
    assert!(calls.is_empty());
    assert_eq!(
        inventory(&a, &mut calls, peer.current).await,
        assigned(9, CHANNEL)
    );
    let old = peer.status(&a, &mut calls, GROUP).await.unwrap();
    assert_eq!(
        (old.revision, old.active_boost_count, old.shared_pin_limit),
        (52, 0, 5)
    );
    peer.hidden = Some(GROUP);
    assert_eq!(
        peer.status(&a, &mut calls, GROUP).await,
        Err(ErrorCode::NotFound)
    );
    let new = peer.status(&a, &mut calls, CHANNEL).await.unwrap();
    assert_eq!(
        (new.revision, new.active_boost_count, new.shared_pin_limit),
        (3, 1, 7)
    );
    peer.hidden = None;
    assert!(pending(&first, &sent) == id);
    journal(&first, &id, 1, 0);
    assert!(matches!(
        a.change_boost_assignment(42, 9, Assignment::Release(()))
            .await,
        Err(SendError::Conflict)
    ));
    assert!(calls.is_empty());

    if order == Race::Expired {
        peer.update(None);
        assert_eq!(
            inventory(&b, &mut other_calls, peer.current).await,
            p::MyBoosts {
                revision: 10,
                slot: None
            }
        );
    } else {
        let moved = peer.move_to(&b, &mut other_calls, GROUP).await;
        journal(&other, &moved, 0, 2);
        assert_eq!(peer.current, assigned(10, GROUP));
    }
    let later = inventory(&a, &mut calls, peer.current).await;
    let withdrawn = peer.status(&a, &mut calls, CHANNEL).await.unwrap();
    assert_eq!((withdrawn.revision, withdrawn.active_boost_count), (4, 0));
    let group = peer.status(&a, &mut calls, GROUP).await.unwrap();
    assert_eq!(
        (group.revision, group.active_boost_count),
        if order == Race::Expired {
            (52, 0)
        } else {
            (53, 1)
        }
    );
    assert!(pending(&first, &sent) == id);
    journal(&first, &id, 1, 0);

    assert_eq!(a.local_boost_change().await.unwrap().pending, Some(change));
    let retry_original =
        || a.submit_boost_assignment(42, change.owner_revision, change.destination, true);
    let (retry, ()) = tokio::join!(retry_original(), async {
        let (repeat, reply) = calls.recv().await.unwrap();
        assert!(repeat.payload == sent.payload);
        reply.send(peer.apply(&repeat)).unwrap();
    });
    match decision {
        Decision::Accepted(_) => {
            retry.unwrap();
            journal(&first, &id, 0, 2);
            let settled = a.local_boost_change().await.unwrap();
            assert!(settled.pending.is_none() && settled.revision > original.revision);
            assert!(matches!(retry_original().await, Err(SendError::Conflict)));
        }
        #[cfg(tinkle_boost_rejection)]
        Decision::Stale => {
            assert!(matches!(retry, Err(SendError::Conflict)));
            journal(&first, &id, 0, 0);
        }
        #[cfg(not(tinkle_boost_rejection))]
        Decision::Stale => {
            assert!(matches!(retry, Err(SendError::Rpc(e)) if e.code() == ErrorCode::Aborted));
            assert_eq!(a.local_boost_change().await.unwrap().pending, Some(change));
            assert!(pending(&first, &sent) == id);
            journal(&first, &id, 1, 0);
        }
    }
    assert_eq!(peer.decisions[&id].1, decision);
    assert_eq!(inventory(&a, &mut calls, peer.current).await, later);
    assert!(calls.is_empty() && other_calls.is_empty());
    a.close().await;
    b.close().await;
    host.close().await;
    other_host.close().await;
}

#[tokio::test]
async fn dropping_a_boost_waiter_cannot_start_or_settle_a_move_from_a_late_reply() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cancel.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, host, mut calls) = connect(&listener, &path).await;
    let mut peer = Peer::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut preparing = Box::pin(attempt(&client));
        let (read, late) = tokio::select! {
            request = calls.recv() => request.unwrap(),
            _ = &mut preparing => panic!("preflight completed before reply"),
        };
        assert_eq!(read.method, boostsservice::GET_MY_BOOSTS);
        drop(preparing);
        let _ = late.send(Outcome::Payload(
            p::GetMyBoostsResponse { my_boosts: Some(peer.current) }.encode_to_vec(),
        ));
        assert!(client.local_boost_change().await.unwrap().pending.is_none());
        let mut sending = Box::pin(attempt(&client));
        let (sent, late) = tokio::select! {
            request = async { peer.before(&mut calls).await; calls.recv().await.unwrap() } => request,
            _ = &mut sending => panic!("assignment completed before reply"),
        };
        let original = pending(&path, &sent);
        drop(sending);
        let _ = late.send(peer.apply(&sent));
        client.account().get_sessions().await.unwrap();
        assert!(client.local_boost_change().await.unwrap().pending.is_some());
        journal(&path, &original, 1, 0);
        assert!(calls.is_empty());
    }).await.unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn explicit_release_and_reassignment_preserve_the_owner_slot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("slot.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, host, mut calls) = connect(&listener, &path).await;
    let mut peer = Peer::new();
    for (revision, destination, expected) in [
        (8, None, None),
        (9, Some(BoostRoom::Group(17)), Some(GROUP)),
    ] {
        let (result, ()) = tokio::join!(
            client.submit_boost_assignment(42, revision, destination, false),
            async {
                peer.before(&mut calls).await;
                let (request, reply) = tokio::time::timeout(Duration::from_secs(5), calls.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let pending = client.local_boost_change().await.unwrap();
                assert_eq!(
                    pending.pending,
                    Some(BoostChange {
                        owner_revision: revision,
                        destination
                    })
                );
                reply.send(peer.apply(&request)).unwrap();
            }
        );
        result.unwrap();
        assert_eq!(peer.current.revision, revision + 1);
        assert_eq!(peer.current.slot.unwrap().target, expected);
        assert!(client.local_boost_change().await.unwrap().pending.is_none());
        assert!(calls.is_empty());
    }
    assert_eq!(peer.decisions.len(), 2);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn matching_move_by_another_installation_never_confirms_a_lost_stale_command() {
    tokio::time::timeout(Duration::from_secs(15), race(Race::OtherWins))
        .await
        .unwrap();
}

#[tokio::test]
async fn exact_retry_after_competing_move_repairs_both_rooms_without_moving_again() {
    tokio::time::timeout(Duration::from_secs(15), race(Race::MovedBack))
        .await
        .unwrap();
}

#[tokio::test]
async fn exact_retry_after_expiry_confirms_original_move_without_restoring_slot() {
    tokio::time::timeout(Duration::from_secs(15), race(Race::Expired))
        .await
        .unwrap();
}
