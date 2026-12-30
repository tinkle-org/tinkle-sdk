use super::*;
use crate::session_review_tests::support;
use p::update::Change;
use std::sync::atomic::AtomicUsize;
use syntra_core::{
    proto::{frame, rpc_result, Frame, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods::{accountservice, messagesservice as rpc};

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";

fn target() -> Option<p::Target> {
    Some(parse_target_key(ROOM).unwrap())
}

fn body(id: i64, revision: i64) -> p::Message {
    p::Message {
        target: target(),
        message_id: id,
        from_id: 3,
        message: format!("body {revision}"),
        body_revision: Some(revision),
        accept_seq: Some(100 - id),
        ..Default::default()
    }
}

fn mixed() -> Vec<p::Update> {
    let edit = |rev| {
        Change::MessageEdited(p::MessageEdited {
            message: Some(body(8, rev)),
        })
    };
    let add = |id| {
        Change::MessageAdded(p::MessageAdded {
            message: Some(body(id, 1)),
        })
    };
    let history = Change::HistoryChanged(p::HistoryChanged { target: target() });
    [
        edit(7),
        add(8),
        edit(7),
        edit(3),
        add(5),
        history.clone(),
        Change::MessagesRemoved(p::MessagesRemoved {
            target: target(),
            removals: [5, 6]
                .map(|message_id| p::MessageRemoval {
                    message_id,
                    scope: if message_id == 5 { 1 } else { 2 },
                    message_revision: None,
                })
                .into(),
        }),
        add(6),
        add(5),
        history,
        Change::MessageChanged(p::MessageChanged {
            target: target(),
            message_id: 8,
            change_kind: p::TargetChangeKind::Deleted as i32,
            body_revision: 500,
            ..Default::default()
        }),
        add(9),
    ]
    .into_iter()
    .map(|change| p::Update {
        change: Some(change),
    })
    .collect()
}

fn verify(db: &Storage) {
    let snap = db.capture_search_snapshot(OWNER).unwrap();
    for id in [5, 6] {
        assert!(db.search_reference(&snap, ROOM, id).unwrap().is_none());
    }
    for (id, rev) in [(8, 7), (9, 1)] {
        let bytes = db
            .search_reference(&snap, ROOM, id)
            .unwrap()
            .expect("missing committed message");
        assert_eq!(p::Message::decode(&*bytes).unwrap(), body(id, rev));
    }
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    assert!(db.cached_message_ids("user:43", ROOM).unwrap().is_empty());
}

#[test]
fn recipient_rejects_missing_body_clock() {
    let mut message = body(8, 1);
    message.body_revision = None;
    let change = Change::MessageAdded(p::MessageAdded {
        message: Some(message),
    });
    assert!(Page::new(OWNER.into()).project(change, "unused").is_err());
}

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

async fn connected(db: Arc<Storage>) -> (Client, syntra_net::tcp::HostHandle, Arc<AtomicUsize>) {
    fixture(db, mixed(), Arc::default()).await
}

async fn fixture(
    db: Arc<Storage>,
    reply: Vec<p::Update>,
    edits: Arc<AtomicUsize>,
) -> (Client, syntra_net::tcp::HostHandle, Arc<AtomicUsize>) {
    delivery_fixture(db, reply, edits, None).await
}

async fn delivery_fixture(
    db: Arc<Storage>,
    reply: Vec<p::Update>,
    edits: Arc<AtomicUsize>,
    pass: Option<&Pass>,
) -> (Client, syntra_net::tcp::HostHandle, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = support::config(listener.local_addr().unwrap());
    cfg.connection.notification_capacity = 32;
    let reads = Arc::new(AtomicUsize::new(0));
    let attempts = reads.clone();
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let attempts = attempts.clone();
            let edits = edits.clone();
            let reply = reply.clone();
            async move {
                let payload = match r.method.as_str() {
                    accountservice::GET_SESSIONS | rpc::GET_DIALOGS => vec![],
                    rpc::LIST_MESSAGE_CHANGES => {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(
                            p::ListMessageChangesRequest::decode(&*r.payload)
                                .unwrap()
                                .target,
                            target()
                        );
                        p::ListMessageChangesResponse {
                            more_available: Some(false),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                    rpc::GET_HISTORY => {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        let request = p::GetHistoryRequest::decode(&*r.payload).unwrap();
                        assert_eq!(request.target, target());
                        p::GetHistoryResponse {
                            messages: if request.limit == 1 {
                                vec![body(8, 8)]
                            } else {
                                vec![body(8, 8), body(5, 20), body(6, 21)]
                            },
                            more_available: Some(false),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                    rpc::EDIT_MESSAGE => {
                        edits.fetch_add(1, Ordering::SeqCst);
                        p::EditMessageResponse {
                            updates: reply,
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                    LIST_UPDATES => {
                        let request = p::ListUpdatesRequest::decode(&*r.payload).unwrap();
                        assert_eq!(request.after_checkpoint.as_ref(), b"cut");
                        let batch = p::UpdateBatch {
                            updates: reply,
                            next_state: Some(p::UpdateState {
                                checkpoint: b"next".as_slice().into(),
                            }),
                        };
                        p::ListUpdatesResponse {
                            result: Some(p::list_updates_response::Result::Complete(batch)),
                        }
                        .encode_to_vec()
                    }
                    _ => {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        vec![]
                    }
                };
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(rpc_result::Outcome::Payload(payload)),
                    })),
                }
            }
        })
        .await
        .unwrap()
    });
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let c = Client::new_sqlite(
        cfg,
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db.clone(),
    );
    c.set_principal_user_id(42).await;
    // A cut retires the previous projection. Admit the live socket only afterwards.
    if let Some(pass) = pass {
        let deployment = c.recipient_deployment().await.unwrap();
        pass.begin(&db).unwrap();
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            pass.position(&db, &deployment)
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
    }
    c.connect().await.unwrap();
    (c, server.await.unwrap(), reads)
}

#[path = "message_access_tests.rs"]
mod access;

#[path = "message_delivery_tests.rs"]
mod delivery;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn response_held_across_reauthorization_can_only_request_fresh_bodies() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, reads) = connected(db.clone()).await;
    let g = c.session_generation().unwrap();
    let caller = c
        .for_application_scope(c.reconcile_epoch(), g.source_revision)
        .for_session_generation(g);
    let mgr = caller.live_mgr().await.unwrap();
    let proof = caller.message_update_scope().await.unwrap();
    let deployment = caller.recipient_deployment().await.unwrap();
    db.mark_rebuild(OWNER, ROOM).unwrap();
    db.save_journal(OWNER, ROOM, 40).unwrap();
    caller.apply_message_updates(proof, &mixed(), &mgr).await;
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    let mut ops = crate::cache_projector::project_message_to_ops(ROOM, &body(8, 2)).unwrap();
    ops.dialogs.clear();
    let scope = db.capture_message_scope(OWNER, ROOM).unwrap();
    db.hydrate_messages_fenced(OWNER, ROOM, &ops, &scope)
        .unwrap();
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [8]);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(40));
    let proof = caller.message_update_scope().await.unwrap();
    c.close().await;
    host.close().await;
    caller.apply_message_updates(proof, &mixed(), &mgr).await;
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [8]);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recipient_page_rolls_back_all_siblings_then_reopens_at_its_own_cut() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, host, reads) = connected(db.clone()).await;
    let g = c.session_generation().unwrap();
    let reader = c
        .for_application_scope(c.reconcile_epoch(), g.source_revision)
        .for_session_generation(g);
    let pass = Pass {
        id: 5,
        principal: OWNER.into(),
        incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
    };
    pass.begin(&db).unwrap();
    let deployment = reader.recipient_deployment().await.unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(&db, change, || true)
            .unwrap();
    }
    db.upsert_chat(
        OWNER,
        &tinkle_sdk_storage::ChatRow {
            chat_id: 7,
            proto: p::Chat {
                chat_id: 7,
                chat_type: p::ChatType::Channel as i32,
                ..Default::default()
            }
            .encode_to_vec(),
        },
    )
    .unwrap();
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let before = observer.next().await.unwrap().unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_page BEFORE UPDATE ON recipient_updates_v1
        BEGIN SELECT RAISE(ABORT,'reject'); END;",
    )
    .unwrap();
    assert!(reader.update_step(&pass, true).await.is_err());
    let prior = reader.position(&pass).await.unwrap();
    assert_eq!(prior.checkpoint(), Some(b"cut".as_slice()));
    assert!(prior.targets(&db).unwrap().is_empty());
    assert!(db
        .next_channel_repair(OWNER, &deployment, 0)
        .unwrap()
        .is_none());
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(
        before.revision,
        c.chat_history_snapshot(42, ROOM.into(), 10)
            .await
            .unwrap()
            .revision
    );
    sql.execute_batch("DROP TRIGGER reject_page").unwrap();
    assert!(matches!(
        reader.update_step(&pass, true).await,
        Ok(Step::Rescan)
    ));
    verify(&db);
    let last = timeout(PAGE_TIME, observer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(last.revision > before.revision);
    assert_eq!(
        last.revision,
        c.chat_history_snapshot(42, ROOM.into(), 10)
            .await
            .unwrap()
            .revision
    );
    c.close().await;
    host.close().await;
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    drop((sql, observer, reader, c, db));

    let db = open();
    let position = pass.position(&db, &deployment).unwrap();
    assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
    assert_eq!(position.targets(&db).unwrap(), [ROOM]);
    let exact = db
        .next_channel_repair(OWNER, &deployment, 0)
        .unwrap()
        .unwrap();
    assert_eq!(exact.ids(), [8]);
    assert!(position.commit(&db, Transition::Scanned, || true).is_err());
    verify(&db);
    let (c, host, reads) = connected(db.clone()).await;
    let late = c.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(late.next().await.unwrap(), Some(last));
    c.set_principal_user_id(43).await;
    c.set_principal_user_id(42).await;
    assert_eq!(
        timeout(PAGE_TIME, late.next()).await.unwrap().unwrap(),
        None
    );
    c.close().await;
    host.close().await;
    assert_eq!(reads.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_edit_projects_without_observers_or_retrieval() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, reads) = connected(db.clone()).await;
    c.messages()
        .edit_message(p::EditMessageRequest {
            target: target(),
            message_id: 8,
            message: Some("body 7".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    c.close().await;
    host.close().await;
    verify(&db);
    assert_eq!(reads.load(Ordering::SeqCst), 0);

    let (c, host, reads) = connected(db.clone()).await;
    let g = c.session_generation().unwrap();
    let reader = c
        .for_application_scope(c.reconcile_epoch(), g.source_revision)
        .for_session_generation(g);
    let deployment = reader.recipient_deployment().await.unwrap();
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert!(!db.message_repairs_pending("user:43", &deployment).unwrap());
    assert!(!db.message_repairs_pending(OWNER, "other").unwrap());
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let snapshot = db.capture_search_snapshot(OWNER).unwrap();
    let bytes = db.search_reference(&snapshot, ROOM, 8).unwrap().unwrap();
    assert_eq!(p::Message::decode(&*bytes).unwrap(), body(8, 8));
    for id in [5, 6] {
        assert!(db.search_reference(&snapshot, ROOM, id).unwrap().is_none());
    }
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    OBSERVED_CALLS
        .scope(std::cell::Cell::new(0), async {
            let late = c.subscribe_chat_revisions(42).await.unwrap();
            let current = c.chat_history_snapshot(42, ROOM.into(), 10).await.unwrap();
            assert_eq!(
                late.next().await.unwrap().unwrap().revision,
                current.revision
            );
            assert_eq!(OBSERVED_CALLS.with(std::cell::Cell::get), 0);
        })
        .await;
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_reordered_entries_reach_independent_observers() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, reads) = connected(db.clone()).await;
    let first = c.subscribe_chat_revisions(42).await.unwrap();
    let second = c.subscribe_chat_revisions(42).await.unwrap();
    for sub in [&first, &second] {
        assert_eq!(sub.next().await.unwrap().unwrap().revision, 0);
    }
    for entry in mixed() {
        let (name, value) = match entry.change.unwrap() {
            Change::MessageChanged(x) => ("MessageChanged", x.encode_to_vec()),
            Change::HistoryChanged(x) => ("HistoryChanged", x.encode_to_vec()),
            Change::MessagesRemoved(x) => ("MessagesRemoved", x.encode_to_vec()),
            Change::MessageEdited(x) => ("MessageEdited", x.encode_to_vec()),
            Change::MessageAdded(x) => ("MessageAdded", x.encode_to_vec()),
            _ => unreachable!(),
        };
        host.host
            .notify(
                prost_types::Any {
                    type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
                    value,
                }
                .encode_to_vec(),
            )
            .await
            .unwrap();
    }
    timeout(PAGE_TIME, async {
        loop {
            first.next().await.unwrap().unwrap();
            if db.cached_message_ids(OWNER, ROOM).unwrap().contains(&9) {
                break;
            }
        }
    })
    .await
    .unwrap();
    first.stop();
    let mgr = c.live_mgr().await.unwrap();
    let expected = mixed().len() as u64;
    timeout(PAGE_TIME, async {
        while mgr.cloud_hints.load(Ordering::SeqCst) < expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    verify(&db);
    let late = c.subscribe_chat_revisions(42).await.unwrap();
    let revision = c
        .chat_history_snapshot(42, ROOM.into(), 10)
        .await
        .unwrap()
        .revision;
    for sub in [&second, &late] {
        assert_eq!(
            timeout(PAGE_TIME, sub.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .revision,
            revision
        );
    }
    assert!(c.tracked_targets().await.is_empty());
    db.clear_principal(OWNER).unwrap();
    assert_eq!(
        timeout(PAGE_TIME, late.next()).await.unwrap().unwrap(),
        None
    );
    c.close().await;
    host.close().await;
    assert_eq!(reads.load(Ordering::SeqCst), 0);
}
