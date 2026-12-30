//! Pre-existing room data lives only on the gateway. Synchronization needs no reader.
use crate::client::cloud::empty_inventory_reply;
use crate::session_review_tests::support;
use prost::Message;
use std::{sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result, Frame, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk::{Client, CloudSyncStatus, Enrollment, Storage, TrustSource};
use tinkle_sdk_schema::{methods, proto as p};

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
        scope: 1,
        state: 2,
        user_id: 42,
        account_auth_epoch: 1,
        expires_at: Some(prost_types::Timestamp {
            seconds: 4102444800,
            nanos: 0,
        }),
    };
    TrustSource::Returning {
        trust: support::trust(),
        enrollment: Enrollment::from_active_status([9; 32], &status).unwrap(),
    }
}
fn room(id: i64) -> p::Target {
    p::Target {
        kind: Some(p::target::Kind::ChatId(id)),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn encrypted_manual_admission_resume_and_hintless_reconnect() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = log.clone();
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let unknown = fail.clone();
    let (hosts, mut connected) = tokio::sync::mpsc::channel(3);
    let server = tokio::spawn(async move {
        for g in 1..=3 {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let log = recorded.clone();
            let unknown = unknown.clone();
            hosts
                .send(
                    support::accept_with_security(
                        listener.accept().await.unwrap().0,
                        security,
                        move |r, _| {
                            let log = log.clone();
                            let unknown = unknown.clone();
                            async move {
                                let payload = match r.method.as_str() {
                                    methods::paymentsservice::GET_MY_ENTITLEMENTS
                                    | methods::boostsservice::GET_MY_BOOSTS => {
                                        empty_inventory_reply(&r.method, &r.payload).unwrap()
                                    }
                                    methods::accountservice::GET_SESSIONS
                                    | methods::helpservice::GET_CONFIG
                                    | methods::helpservice::GET_APP_CONFIG => vec![],
                                    methods::updatesservice::GET_UPDATE_STATE => {
                                        assert_eq!(g, 1, "resume must never request a fresh cut");
                                        log.lock().unwrap().push((g, "cut", 0, None));
                                        p::GetUpdateStateResponse {
                                            state: Some(state(1)),
                                        }
                                        .encode_to_vec()
                                    }
                                    methods::updatesservice::LIST_UPDATES => {
                                        use p::list_updates_response::Result::*;
                                        let req =
                                            p::ListUpdatesRequest::decode(&*r.payload).unwrap();
                                        assert!((1..=500).contains(&req.limit));
                                        let mut log = log.lock().unwrap();
                                        assert_ne!(g, 1, "pending history cannot complete a build");
                                        let after = req.after_checkpoint[1];
                                        assert_eq!(req.after_checkpoint, state(after).checkpoint);
                                        log.push((g, "updates", i64::from(after), None));
                                        let result = match (g, after) {
                                            (2, 1) => Partial(p::UpdateBatch {
                                                updates: vec![],
                                                next_state: Some(state(2)),
                                            }),
                                            (2, 2) => Complete(p::UpdateBatch {
                                                updates: overlapping_changes(),
                                                next_state: Some(state(3)),
                                            }),
                                            (2, 3) => CaughtUp(state(3)),
                                            (3, 3) => ResetRequired(p::UpdateResetRequired {
                                                baseline: Some(state(4)),
                                            }),
                                            (3, 4) => {
                                                let reset = log
                                                    .iter()
                                                    .position(|x| {
                                                        x.1 == "updates" && x.2 == 3 && x.0 == 3
                                                    })
                                                    .unwrap();
                                                assert!(log[reset..].contains(&(
                                                    3,
                                                    "h",
                                                    8,
                                                    Some(4567)
                                                )));
                                                CaughtUp(state(5))
                                            }
                                            (3, 5) => CaughtUp(state(5)),
                                            _ => panic!("wrong resume"),
                                        };
                                        p::ListUpdatesResponse {
                                            result: Some(result),
                                        }
                                        .encode_to_vec()
                                    }
                                    methods::connectionservice::KEEP_ALIVE => {
                                        p::KeepAliveResponse {
                                            sequence: p::KeepAliveRequest::decode(&*r.payload)
                                                .unwrap()
                                                .sequence,
                                        }
                                        .encode_to_vec()
                                    }
                                    methods::messagesservice::GET_DIALOGS => {
                                        assert!(log.lock().unwrap().contains(&(1, "cut", 0, None)));
                                        let r = p::GetDialogsRequest::decode(&*r.payload).unwrap();
                                        assert_eq!(
                                            (r.hash, r.offset_peer_id, r.offset_date, r.space_id),
                                            (0, None, None, None)
                                        );
                                        let (targets, next) = match r.cursor.as_deref() {
                                            None => (vec![7], Some("filtered")),
                                            Some("filtered") => (vec![], Some("next")),
                                            Some("next") => (vec![8], None),
                                            _ => panic!("unexpected cursor"),
                                        };
                                        p::GetDialogsResponse {
                                            dialogs: targets
                                                .into_iter()
                                                .map(|id| p::Dialog {
                                                    target: Some(room(id)),
                                                    top_message: 100,
                                                    ..Default::default()
                                                })
                                                .collect(),
                                            next_cursor: next.map(str::to_owned),
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    }
                                    methods::messagesservice::LIST_MESSAGE_CHANGES => {
                                        let r = p::ListMessageChangesRequest::decode(&*r.payload)
                                            .unwrap();
                                        let id = if r.target == Some(room(7)) {
                                            7
                                        } else {
                                            assert_eq!(r.target, Some(room(8)));
                                            8
                                        };
                                        let after = r.after_accept_seq;
                                        let first = g == 1 && after == 0;
                                        let seq = if first {
                                            1
                                        } else {
                                            id * 10 + if g == 3 { 1 } else { 0 }
                                        };
                                        log.lock().unwrap().push((g, "j", id, Some(after)));
                                        let changes = if after < seq {
                                            vec![p::TargetChange {
                                                accept_seq: seq,
                                                message_id: 7,
                                                kind: p::TargetChangeKind::Revoked as i32,
                                                ..Default::default()
                                            }]
                                        } else {
                                            vec![]
                                        };
                                        p::ListMessageChangesResponse {
                                            changes,
                                            last_accept_seq: seq,
                                            more_available: Some(first),
                                        }
                                        .encode_to_vec()
                                    }
                                    methods::messagesservice::GET_HISTORY => {
                                        let r = p::GetHistoryRequest::decode(&*r.payload).unwrap();
                                        assert_eq!(r.limit, 100);
                                        let id = if r.target == Some(room(7)) {
                                            7
                                        } else {
                                            assert_eq!(r.target, Some(room(8)));
                                            8
                                        };
                                        log.lock().unwrap().push((g, "h", id, r.offset_id));
                                        if g == 1 && id == 7 && r.offset_id == Some(4567) {
                                            return Frame {
                                                version: 1,
                                                request_id: 1,
                                                body: Some(frame::Body::Result(RpcResult {
                                                    outcome: Some(rpc_result::Outcome::Error(
                                                        syntra_core::proto::RpcError {
                                                            code: 14,
                                                            message: "busy".into(),
                                                        },
                                                    )),
                                                })),
                                            };
                                        }
                                        let (range, next) = match r.offset_id {
                                            None => (201..=300, Some(3456)),
                                            Some(3456) => (101..=200, Some(4567)),
                                            Some(4567) => (1..=100, None),
                                            _ => panic!("offset must be exact server continuation"),
                                        };
                                        let more = if g == 3
                                            && id == 8
                                            && next.is_none()
                                            && unknown.load(std::sync::atomic::Ordering::SeqCst)
                                        {
                                            return Frame {
                                                version: 1,
                                                request_id: 1,
                                                body: Some(frame::Body::Result(RpcResult {
                                                    outcome: Some(rpc_result::Outcome::Payload(
                                                        vec![],
                                                    )),
                                                })),
                                            };
                                        } else {
                                            Some(next.is_some())
                                        };
                                        p::GetHistoryResponse {
                                            messages: range
                                                .map(|n| p::Message {
                                                    message_id: if g == 3 && n == 300 {
                                                        301
                                                    } else {
                                                        n
                                                    },
                                                    from_id: 3,
                                                    target: r.target,
                                                    accept_seq: Some(301 - n),
                                                    message: format!("room {id}/{n}"),
                                                    media: (n == 42).then_some(p::Media {
                                                        media: Some(p::media::Media::Photo(
                                                            p::Photo {
                                                                file_id: 1000 + id,
                                                                ..Default::default()
                                                            },
                                                        )),
                                                    }),
                                                    ..Default::default()
                                                })
                                                .collect(),
                                            offset_id_offset: next,
                                            more_available: more,
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    }
                                    _ => panic!("unexpected RPC: {}", r.method),
                                };
                                Frame {
                                    version: 1,
                                    request_id: 1,
                                    body: Some(frame::Body::Result(RpcResult {
                                        outcome: Some(rpc_result::Outcome::Payload(payload)),
                                    })),
                                }
                            }
                        },
                    )
                    .await
                    .unwrap(),
                )
                .await
                .unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cloud.sqlite");
    let open = || {
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        (Client::new_sqlite(cfg.clone(), returning(), db.clone()), db)
    };
    let (c, db) = open();
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    assert_eq!(c.cloud_sync_status().await, CloudSyncStatus::Unknown);
    assert!(c.tracked_targets().await.is_empty());
    let (a, b) = tokio::join!(c.start_committed_sync(), c.start_committed_sync());
    a.unwrap();
    b.unwrap();
    wait(&c, CloudSyncStatus::Failed).await;
    tokio::time::timeout(Duration::from_secs(4), async {
        while db
            .cached_message_ids("user:42", "target:room:8")
            .unwrap()
            .len()
            != 299
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(db.file_refcount("user:42", "", 1008).unwrap(), 1);
    c.close().await;
    drop(c);
    drop(db);
    let (c, db) = open();
    c.set_principal_user_id(42).await;
    c.start_committed_sync().await.unwrap();
    wait(&c, CloudSyncStatus::CaughtUp).await;
    let rows = c
        .local_history(42, "target:room:8".into(), 16)
        .await
        .unwrap();
    assert_eq!((rows[0].message_id, rows[0].body_revision), (501, Some(3)));
    assert!(c
        .local_dialogs(42, 10)
        .await
        .unwrap()
        .iter()
        .any(|d| d.target_key == "target:room:8"));
    let late = c.subscribe_chat_revisions(42).await.unwrap();
    let revision = late.next().await.unwrap().unwrap();
    let snapshot = c
        .chat(crate::ChatId::Room(8))
        .unwrap()
        .local_messages(16)
        .await
        .unwrap();
    assert_eq!(snapshot.revision, revision.revision);
    assert!(snapshot.messages.iter().any(|m| m.message_id == 501));
    late.stop();
    assert_eq!(
        log.lock()
            .unwrap()
            .iter()
            .find(|(g, k, id, _)| (*g, *k, *id) == (2, "h", 7))
            .unwrap()
            .3,
        Some(4567)
    );
    for (id, seq) in [(7, 70), (8, 80)] {
        let t = format!("target:room:{id}");
        let bodies = db.cached_message_ids("user:42", &t).unwrap();
        assert_eq!(bodies.len(), 299);
        assert_eq!(bodies.contains(&42), id != 8);
        assert_eq!(
            db.file_refcount("user:42", "", 1000 + id).unwrap(),
            i64::from(id != 8)
        );
        assert!(!bodies.contains(&7));
        assert_eq!(c.target_cursor(&t).await, Some(seq));
    }
    connected.recv().await.unwrap().close().await;
    connected.recv().await.unwrap().close().await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while !log.lock().unwrap().contains(&(3, "h", 8, Some(4567))) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    wait(&c, CloudSyncStatus::Unknown).await;
    fail.store(false, std::sync::atomic::Ordering::SeqCst);
    wait(&c, CloudSyncStatus::CaughtUp).await;
    assert!(log.lock().unwrap().contains(&(3, "updates", 4, None)));
    assert!(!db
        .cached_message_ids("user:42", "target:room:8")
        .unwrap()
        .contains(&501));
    for (id, seq) in [(7, 70), (8, 80)] {
        // The rebuilt history still contains ID 42 in both rooms. Only room
        // 8 has a recipient tombstone; neither its body nor its file may return.
        let ids = db
            .cached_message_ids("user:42", &format!("target:room:{id}"))
            .unwrap();
        assert!(ids.contains(&301));
        assert_eq!(ids.contains(&42), id != 8);
        assert_eq!(
            db.file_refcount("user:42", "", 1000 + id).unwrap(),
            i64::from(id != 8)
        );
        assert!(log.lock().unwrap().contains(&(3, "j", id, Some(seq))));
        assert_eq!(
            c.target_cursor(&format!("target:room:{id}")).await,
            Some(seq + 1)
        );
    }
    c.close().await;
    server.await.unwrap();
    connected.recv().await.unwrap().close().await;
}

fn state(n: u8) -> p::UpdateState {
    p::UpdateState {
        checkpoint: vec![0xff, n, 0].into(),
    }
}

fn overlapping_changes() -> Vec<p::Update> {
    use p::update::Change;
    let target = Some(room(8));
    let update = |change| p::Update {
        change: Some(change),
    };
    vec![
        added(501, 3),
        added(501, 1),
        added(501, 3),
        added(7, 9),
        update(Change::HistoryChanged(p::HistoryChanged { target })),
        update(Change::DialogRemoved(p::DialogRemoved { target })),
        update(Change::MessagesRemoved(p::MessagesRemoved {
            target,
            removals: vec![p::MessageRemoval {
                message_id: 42,
                scope: 1,
                message_revision: Some(4),
            }],
        })),
        added(42, 5),
    ]
}

fn added(id: i64, revision: i64) -> p::Update {
    p::Update {
        change: Some(p::update::Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                target: Some(room(8)),
                message_id: id,
                from_id: 3,
                message: format!("revision {revision}"),
                body_revision: Some(revision),
                accept_seq: Some(if id == 501 { 502 } else { 301 - id }),
                ..Default::default()
            }),
        })),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_target_does_not_starve_polling_or_mixed_page_quarantine() {
    use p::list_updates_response::Result::Complete;
    use tokio::sync::{mpsc, oneshot};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(),
        db.clone(),
    );
    let (tx, mut requests) = mpsc::channel(4);
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = failed.clone();
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                let failed = failed.clone();
                async move {
                    let payload = match req.method.as_str() {
                        methods::paymentsservice::GET_MY_ENTITLEMENTS
                        | methods::boostsservice::GET_MY_BOOSTS => {
                            empty_inventory_reply(&req.method, &req.payload).unwrap()
                        }
                        methods::updatesservice::GET_UPDATE_STATE => {
                            tx.send((None, None)).await.unwrap();
                            p::GetUpdateStateResponse {
                                state: Some(state(1)),
                            }
                            .encode_to_vec()
                        }
                        methods::updatesservice::LIST_UPDATES => {
                            let (reply, rx) = oneshot::channel::<Vec<p::Update>>();
                            let request = p::ListUpdatesRequest::decode(&*req.payload).unwrap();
                            let next = state(request.after_checkpoint[1] + 1);
                            tx.send((Some(request.after_checkpoint), Some(reply)))
                                .await
                                .unwrap();
                            p::ListUpdatesResponse {
                                result: Some(Complete(p::UpdateBatch {
                                    updates: rx.await.unwrap_or_default(),
                                    next_state: Some(next),
                                })),
                            }
                            .encode_to_vec()
                        }
                        methods::messagesservice::LIST_MESSAGE_CHANGES => {
                            let request =
                                p::ListMessageChangesRequest::decode(&*req.payload).unwrap();
                            assert_eq!(request.target, Some(room(7)));
                            failed.store(true, std::sync::atomic::Ordering::SeqCst);
                            // An invalid journal page must never satisfy the retained target work.
                            p::ListMessageChangesResponse {
                                last_accept_seq: -1,
                                ..Default::default()
                            }
                            .encode_to_vec()
                        }
                        methods::messagesservice::GET_HISTORY => p::GetHistoryResponse {
                            more_available: Some(false),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                        methods::messagesservice::GET_DIALOGS
                        | methods::accountservice::GET_SESSIONS
                        | methods::helpservice::GET_CONFIG
                        | methods::helpservice::GET_APP_CONFIG => vec![],
                        methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(&*req.payload).unwrap().sequence,
                        }
                        .encode_to_vec(),
                        _ => panic!("unexpected method"),
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(rpc_result::Outcome::Payload(payload)),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    });
    c.set_principal_user_id(42).await;
    c.start_foreground_sync().await.unwrap();
    let host = server.await.unwrap();
    wait(&c, CloudSyncStatus::CaughtUp).await;
    assert!(requests.try_recv().is_err());
    c.start_committed_sync().await.unwrap();
    tokio::time::timeout(Duration::from_secs(25), async {
        assert!(requests.recv().await.unwrap().0.is_none());
        let (after, reply) = requests.recv().await.unwrap();
        assert_eq!(after, Some(state(1).checkpoint));
        reply
            .unwrap()
            .send(vec![p::Update {
                change: Some(p::update::Change::HistoryChanged(p::HistoryChanged {
                    target: Some(room(7)),
                })),
            }])
            .unwrap();
        let (after, reply) = requests.recv().await.unwrap();
        assert!(observed.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(after, Some(state(2).checkpoint));
        assert_ne!(c.cloud_sync_status().await, CloudSyncStatus::CaughtUp);
        // Hydration overlaps ListUpdates. The revocation must win despite the
        // changed projection revision, unknown oneof and unsupported sibling.
        let key = "target:room:8";
        let Some(p::update::Change::MessageAdded(body)) = added(9, 1).change else {
            panic!()
        };
        let ops =
            crate::cache_projector::project_message_to_ops(key, &body.message.unwrap()).unwrap();
        let proof = db.capture_message_scope("user:42", key).unwrap();
        db.hydrate_messages_fenced("user:42", key, &ops, &proof)
            .unwrap();
        assert_eq!(c.local_history(42, key.into(), 16).await.unwrap().len(), 1);
        reply
            .unwrap()
            .send(vec![
                added(1, 1),
                p::Update {
                    change: Some(p::update::Change::PaymentChanged(Default::default())),
                },
                p::Update::default(),
                p::Update {
                    change: Some(p::update::Change::ConversationAccessChanged(
                        p::ConversationAccessChanged {
                            target: Some(room(8)),
                        },
                    )),
                },
            ])
            .unwrap();
        while db.stream_state("user:42", key).unwrap().valid {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        wait(&c, CloudSyncStatus::Failed).await;
        assert!(c
            .local_history(42, "target:room:8".into(), 16)
            .await
            .unwrap()
            .is_empty());
        assert!(c.local_dialogs(42, 10).await.unwrap().is_empty());
        assert!(db
            .hydrate_messages_fenced("user:42", key, &ops, &proof)
            .is_err());
        let reopened = Storage::open(path.to_str().unwrap()).unwrap();
        assert!(!reopened.stream_state("user:42", key).unwrap().valid);
        assert!(reopened.save_journal("user:42", key, 0).is_err());
        let (after, reply) = requests.recv().await.unwrap();
        assert_eq!(after, Some(state(2).checkpoint));
        Storage::open(path.to_str().unwrap())
            .unwrap()
            .clear_principal("user:42")
            .unwrap();
        reply.unwrap().send(vec![added(2, 1)]).unwrap();
        // A new pass after the wipe must take a cut, not resume the held page.
        assert!(requests.recv().await.unwrap().0.is_none());
        assert!(db
            .cached_message_ids("user:42", "target:room:8")
            .unwrap()
            .is_empty());
    })
    .await
    .unwrap();
    c.close().await;
    host.close().await;
}

async fn wait(c: &Client, status: CloudSyncStatus) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while c.cloud_sync_status().await != status {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("did not reach {status:?}"));
}
