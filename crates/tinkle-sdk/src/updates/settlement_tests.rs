//! Exercise the recipient reducer against real SQLite intents, not a second queue.
use super::*;
use crate::{session_review_tests::support, OutgoingRequest, SendRetry};
use p::update::Change;
use syntra_core::proto::{rpc_result::Outcome, RpcRequest};
use tinkle_sdk_schema::methods::messagesservice::{
    GET_SCHEDULED_MESSAGES, GET_SEND_STATUS, SEND_ALBUM, SEND_MEDIA, SEND_MESSAGE,
};
use tinkle_sdk_storage::{OutgoingJob, OutgoingState as S};
use tokio::sync::{mpsc, oneshot};

#[path = "settlement/delivery_tests.rs"]
mod delivery;

#[path = "settlement/sender_tests.rs"]
mod sender;

const USER: &str = "user:42";
const ROOM: &str = "target:room:7";
const KEY: i64 = i64::MIN;
const ID: i64 = 9_007_199_254_740_993;

fn target() -> p::Target {
    parse_target_key(ROOM).unwrap()
}

fn accepted(key: i64, id: i64) -> Change {
    Change::MessageAccepted(p::MessageAccepted {
        target: Some(target()),
        idempotency_key: key,
        message_id: id,
    })
}

fn request(key: i64) -> p::SendMessageRequest {
    p::SendMessageRequest {
        target: Some(target()),
        idempotency_key: key,
        message: "original".into(),
        ..Default::default()
    }
}

fn begin(db: &Storage) -> Pass {
    let pass = Pass {
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
        id: 1,
    };
    pass.begin(db).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        position(db, &pass).commit(db, change, || true).unwrap();
    }
    pass
}

fn position(db: &Storage, pass: &Pass) -> Position {
    pass.position(db, "installation").unwrap()
}

fn job(db: &Storage, id: &str, key: i64) -> OutgoingJob {
    let scope = db.capture_message_scope(USER, ROOM).unwrap();
    OutgoingJob {
        job_id: id.into(),
        source: support::trust().outbox_namespace(),
        target_key: ROOM.into(),
        method: SEND_MESSAGE.into(),
        payload: request(key).encode_to_vec(),
        state: S::Prepared,
        response: vec![],
        last_outcome: None,
        revision: 0,
        cache_generation: scope.generation(),
        cache_incarnation: scope.incarnation(),
    }
}

fn read(db: &Storage, user: &str, job: &OutgoingJob) -> OutgoingJob {
    db.outgoing(user, &job.source, &job.job_id)
        .unwrap()
        .unwrap()
}

fn dispatch(db: &Storage, user: &str, job: OutgoingJob) -> OutgoingJob {
    db.insert_outgoing(user, &job).unwrap();
    assert!(db
        .transition_outgoing(user, &job, S::Dispatching, &[])
        .unwrap());
    read(db, user, &job)
}

fn page(changes: impl IntoIterator<Item = Change>) -> Applied {
    let mut page = Page::new(USER.into());
    for change in changes {
        page.project(change, &support::trust().outbox_namespace())
            .unwrap();
    }
    page.applied
}

fn commit(
    db: &Storage,
    pos: &Position,
    applied: &Applied,
    current: bool,
) -> Result<(), StorageError> {
    // Replayed intent evidence arrives on a distinct recipient page.
    let next = match pos.checkpoint() {
        Some(b"cut") => b"next".to_vec(),
        _ => pos.config_revision().1.to_be_bytes().to_vec(),
    };
    pos.commit(
        db,
        Transition::Page {
            next: &next,
            partial: false,
            applied,
        },
        || current,
    )
}

fn body(revision: i64) -> Change {
    Change::MessageEdited(p::MessageEdited {
        message: Some(p::Message {
            message_id: ID,
            target: Some(target()),
            from_id: 42,
            accept_seq: Some(4),
            message: format!("edit {revision}"),
            body_revision: Some(revision),
            ..Default::default()
        }),
    })
}

#[test]
fn late_owner_loss_rolls_back_body_receipt_and_checkpoint_then_replay_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let pending = dispatch(&db, USER, job(&db, "opaque", KEY));
    let pass = begin(&db);
    let saved = position(&db, &pass);
    let applied = page([body(9), accepted(KEY, ID), accepted(KEY, ID)]);
    assert!(commit(&db, &saved, &applied, false).is_err());
    assert_eq!(read(&db, USER, &pending), pending);
    assert_eq!(position(&db, &pass).checkpoint(), Some(&b"cut"[..]));
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    commit(&db, &saved, &applied, true).unwrap();
    assert!(commit(&db, &saved, &applied, true).is_err());
    assert!(!db
        .transition_outgoing(USER, &pending, S::Unconfirmed, &[])
        .unwrap());
    drop(db);

    let db = open();
    assert_eq!(position(&db, &pass).checkpoint(), Some(&b"next"[..]));
    let settled = read(&db, USER, &pending);
    assert_eq!(
        (settled.state, settled.revision),
        (S::Accepted, pending.revision + 1)
    );
    assert_eq!(settled.payload, pending.payload);
    assert_eq!(settled.cache_generation, pending.cache_generation);
    let reply = p::SendMessageResponse::decode(&*settled.response).unwrap();
    assert_eq!(
        reply,
        p::SendMessageResponse {
            updates: vec![p::Update {
                change: Some(accepted(KEY, ID))
            }],
            ..Default::default()
        }
    );
    let pos = position(&db, &pass);
    assert!(commit(&db, &pos, &page([accepted(KEY, ID + 1)]), true).is_err());
    commit(&db, &pos, &page([accepted(KEY, ID), body(2)]), true).unwrap();
    assert_eq!(read(&db, USER, &pending), settled);
    let snapshot = db.capture_search_snapshot(USER).unwrap();
    let bytes = db.search_reference(&snapshot, ROOM, ID).unwrap().unwrap();
    assert_eq!(p::Message::decode(&*bytes).unwrap().message, "edit 9");
}

#[test]
fn only_the_dispatched_original_target_key_owner_and_trust_match() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let wanted = dispatch(&db, USER, job(&db, "opaque", KEY));
    let other_user = dispatch(&db, "user:2", job(&db, "opaque", KEY));
    let mut other = support::trust();
    other.server_key_id += 1;
    let other_source = dispatch(
        &db,
        USER,
        OutgoingJob {
            source: other.outbox_namespace(),
            ..job(&db, "opaque", KEY)
        },
    );
    let other_key = dispatch(&db, USER, job(&db, &format!("text:{}", KEY as u64), -1));
    let other_target = dispatch(
        &db,
        USER,
        OutgoingJob {
            target_key: "target:user:7".into(),
            payload: p::SendMessageRequest {
                target: Some(parse_target_key("target:user:7").unwrap()),
                ..request(KEY)
            }
            .encode_to_vec(),
            ..job(&db, "dm", KEY)
        },
    );
    let scheduled = dispatch(
        &db,
        USER,
        OutgoingJob {
            payload: p::SendMessageRequest {
                schedule_date: Some(123),
                ..request(6)
            }
            .encode_to_vec(),
            ..job(&db, "scheduled", 6)
        },
    );
    let prepared = job(&db, "unsent", 5);
    db.insert_outgoing(USER, &prepared).unwrap();
    let pos = position(&db, &pass);
    let changes = page([
        accepted(KEY, ID),
        accepted(5, 55),
        accepted(6, 66),
        accepted(10, 100),
    ]);
    commit(&db, &pos, &changes, true).unwrap();
    assert_eq!(read(&db, USER, &wanted).state, S::Accepted);
    assert_eq!(read(&db, "user:2", &other_user), other_user);
    for unchanged in [other_key, other_source, other_target, scheduled, prepared] {
        assert_eq!(read(&db, USER, &unchanged), unchanged);
    }
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
}

#[test]
fn stale_intent_and_ambiguous_retained_keys_block_the_whole_page() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let old = dispatch(&db, USER, job(&db, "one", KEY));
    let pos = position(&db, &pass);
    let changes = page([accepted(KEY, ID), body(4)]);
    assert!(db
        .transition_outgoing(USER, &old, S::Unconfirmed, &[])
        .unwrap());
    assert!(commit(&db, &pos, &changes, true).is_err());
    let duplicate = dispatch(&db, USER, job(&db, "two", KEY));
    assert!(commit(&db, &position(&db, &pass), &changes, true).is_err());
    assert_eq!(read(&db, USER, &old).state, S::Unconfirmed);
    assert_eq!(read(&db, USER, &duplicate), duplicate);
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    assert_eq!(position(&db, &pass).checkpoint(), Some(&b"cut"[..]));
}

#[test]
fn newer_cached_edit_survives_first_settlement_and_stale_overlap() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let pending = dispatch(&db, USER, job(&db, "edit", KEY));
    let newer = page([body(9)]);
    let scope = db.capture_message_scope(USER, ROOM).unwrap();
    db.apply_journal_page_with_scope(USER, ROOM, &newer.messages[0].1, 33, &scope)
        .unwrap();
    let cached = || {
        let snapshot = db.capture_search_snapshot(USER).unwrap();
        db.search_reference(&snapshot, ROOM, ID).unwrap().unwrap()
    };
    let before = cached();
    assert_eq!(read(&db, USER, &pending), pending);
    let changes = page([body(2), accepted(KEY, ID)]);
    commit(&db, &position(&db, &pass), &changes, true).unwrap();
    assert_eq!(read(&db, USER, &pending).state, S::Accepted);
    assert_eq!(cached(), before);
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(33));
}

#[test]
fn inconsistent_payload_target_cannot_claim_the_row_or_advance_progress() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let mut wrong = job(&db, "corrupt", KEY);
    let mut req = request(KEY);
    req.target = Some(parse_target_key("target:user:7").unwrap());
    wrong.payload = req.encode_to_vec();
    let pending = dispatch(&db, USER, wrong);
    let changes = page([accepted(KEY, ID)]);
    assert!(commit(&db, &position(&db, &pass), &changes, true).is_err());
    assert_eq!(read(&db, USER, &pending), pending);
    assert_eq!(position(&db, &pass).checkpoint(), Some(&b"cut"[..]));
}

#[test]
fn replay_preserves_a_richer_reply_and_does_not_override_rejection_or_async_status() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let rich = dispatch(&db, USER, job(&db, "rich", KEY));
    let Change::MessageEdited(edit) = body(7) else {
        unreachable!()
    };
    let reply = p::SendMessageResponse {
        message: edit.message,
        ..Default::default()
    };
    assert!(db
        .transition_outgoing(USER, &rich, S::Accepted, &reply.encode_to_vec())
        .unwrap());
    let rejected = dispatch(&db, USER, job(&db, "rejected", 2));
    assert!(db
        .transition_outgoing(USER, &rejected, S::Rejected, &[])
        .unwrap());
    let action = OutgoingJob {
        state: S::ActionPrepared,
        method: SEND_MEDIA.into(),
        payload: p::SendMediaRequest {
            target: Some(target()),
            idempotency_key: 3,
            media: Some(p::MediaSource {
                media: Some(p::media_source::Media::Photo(p::PhotoSource {
                    file_id: 8,
                    ..Default::default()
                })),
            }),
            ..Default::default()
        }
        .encode_to_vec(),
        ..job(&db, "file", 3)
    };
    db.insert_outgoing(USER, &action).unwrap();
    assert!(db
        .transition_outgoing_action(USER, &action, S::ActionDispatching, &[], None)
        .unwrap());
    let before = db.list_outgoing(USER, &rich.source).unwrap();
    let pos = position(&db, &pass);
    assert!(commit(&db, &pos, &page([accepted(KEY, ID + 1)]), true).is_err());
    let replay = page([accepted(KEY, ID), accepted(2, 20), accepted(3, 30)]);
    commit(&db, &pos, &replay, true).unwrap();
    assert_eq!(db.list_outgoing(USER, &rich.source).unwrap(), before);
    assert_eq!(read(&db, USER, &rich).response, reply.encode_to_vec());
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
}

#[test]
fn invalid_or_contradictory_receipts_reject_projection() {
    let source = support::trust().outbox_namespace();
    let mut page = Page::new(USER.into());
    page.project(accepted(KEY, ID), &source).unwrap();
    for invalid in [
        accepted(KEY, ID + 1),
        accepted(-1, ID),
        accepted(0, ID),
        accepted(KEY, 0),
        Change::MessageAccepted(p::MessageAccepted {
            target: None,
            idempotency_key: KEY,
            message_id: ID,
        }),
    ] {
        assert!(page.project(invalid, &source).is_err());
    }
}

#[test]
fn immediate_non_file_media_retains_a_media_receipt_not_a_send_status() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let media = dispatch(
        &db,
        USER,
        OutgoingJob {
            method: SEND_MEDIA.into(),
            payload: p::SendMediaRequest {
                target: Some(target()),
                idempotency_key: KEY,
                media: Some(p::MediaSource {
                    media: Some(p::media_source::Media::Geo(Default::default())),
                }),
                ..Default::default()
            }
            .encode_to_vec(),
            ..job(&db, "media", KEY)
        },
    );
    commit(&db, &position(&db, &pass), &page([accepted(KEY, ID)]), true).unwrap();
    let settled = read(&db, USER, &media);
    assert_eq!(settled.state, S::Accepted);
    let response = p::SendMediaResponse::decode(&*settled.response).unwrap();
    assert_eq!(
        response,
        p::SendMediaResponse {
            updates: vec![p::Update {
                change: Some(accepted(KEY, ID))
            }],
            ..Default::default()
        }
    );
}

#[tokio::test]
async fn list_updates_settles_lost_text_reply_without_another_send() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use syntra_core::{
        proto::{frame, rpc_result, Frame, RpcResult},
        secure_channel::{self, Mode, Secret32},
    };
    struct Keys;
    impl secure_channel::KeyStore for Keys {
        fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
            Ok(Secret32::new([9; 32]))
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let sends = Arc::new(AtomicUsize::new(0));
    let count = sends.clone();
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let count = count.clone();
            async move {
                let payload = match r.method.as_str() {
                    SEND_MESSAGE => {
                        count.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(r.payload, request(KEY).encode_to_vec());
                        vec![0xff] // No usable command reply.
                    }
                    LIST_UPDATES => {
                        let r = p::ListUpdatesRequest::decode(&*r.payload).unwrap();
                        assert_eq!(&*r.after_checkpoint, b"cut");
                        p::ListUpdatesResponse {
                            result: Some(p::list_updates_response::Result::Complete(
                                p::UpdateBatch {
                                    updates: vec![p::Update {
                                        change: Some(accepted(KEY, ID)),
                                    }],
                                    next_state: Some(p::UpdateState {
                                        checkpoint: b"settled".as_slice().into(),
                                    }),
                                },
                            )),
                        }
                        .encode_to_vec()
                    }
                    tinkle_sdk_schema::methods::accountservice::GET_SESSIONS => vec![],
                    _ => panic!("unexpected method {}", r.method),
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
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let client = Client::new_sqlite(
        cfg,
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db.clone(),
    );
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    let host = server.await.unwrap();
    let sending = client.sending();
    let id = format!("text:{}", KEY as u64);
    sending
        .enqueue(id.clone(), OutgoingRequest::Text(request(KEY)))
        .await
        .unwrap();
    assert!(sending
        .resume(id.clone(), SendRetry::Never, None)
        .await
        .is_err());
    let pending = sending.get(id.clone()).await.unwrap();
    assert_eq!(pending.state, S::Unconfirmed);
    assert!(pending.last_outcome.is_some());
    let g = client.session_generation().unwrap();
    let reader = client
        .for_application_scope(client.reconcile_epoch(), g.source_revision)
        .for_session_generation(g);
    let pass = Pass {
        principal: USER.into(),
        incarnation: pending.cache_incarnation,
        id: 42,
    };
    pass.begin(&db).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(&db, change, || true)
            .unwrap();
    }
    assert!(reader.update_step(&pass, true).await.is_ok());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"settled"[..])
    );
    let done = sending.get(id.clone()).await.unwrap();
    assert_eq!(done.state, S::Accepted);
    assert!(done.last_outcome.is_none());
    assert!(sending.pending_text(target()).await.unwrap().is_empty());
    assert!(sending.resume_text(target(), id.clone()).await.is_err());
    assert_eq!(
        sending
            .resume(id, SendRetry::ExactKeyedRequest, None)
            .await
            .unwrap(),
        done
    );
    assert_eq!(sends.load(Ordering::SeqCst), 1);
    client.close().await;
    host.close().await;
}

struct Calls(
    mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>,
    syntra_net::tcp::HostHandle,
);

impl Calls {
    async fn expect(&mut self, path: &str, request: impl Message) -> oneshot::Sender<Outcome> {
        let (r, reply) = timeout(PAGE_TIME, self.0.recv()).await.unwrap().unwrap();
        assert_eq!(r.method, path);
        assert_eq!(r.payload, request.encode_to_vec());
        reply
    }

    async fn page(&mut self, changes: Vec<Change>) {
        self.advance(b"cut", b"next", changes).await;
    }

    async fn advance(&mut self, after: &'static [u8], next: &'static [u8], changes: Vec<Change>) {
        let reply = self
            .expect(
                LIST_UPDATES,
                p::ListUpdatesRequest {
                    after_checkpoint: after.into(),
                    limit: LIMIT,
                },
            )
            .await;
        reply
            .send(Outcome::Payload(
                p::ListUpdatesResponse {
                    result: Some(p::list_updates_response::Result::Complete(p::UpdateBatch {
                        updates: changes
                            .into_iter()
                            .map(|change| p::Update {
                                change: Some(change),
                            })
                            .collect(),
                        next_state: Some(p::UpdateState {
                            checkpoint: next.into(),
                        }),
                    })),
                }
                .encode_to_vec(),
            ))
            .unwrap();
    }

    async fn status(&mut self, key: i64) -> oneshot::Sender<Outcome> {
        self.expect(
            GET_SEND_STATUS,
            p::GetSendStatusRequest {
                target: Some(target()),
                idempotency_key: key,
            },
        )
        .await
    }

    async fn scheduled(
        &mut self,
        message_ids: Vec<i64>,
        idempotency_keys: Vec<i64>,
    ) -> oneshot::Sender<Outcome> {
        self.expect(
            GET_SCHEDULED_MESSAGES,
            p::GetScheduledMessagesRequest {
                target: Some(target()),
                message_ids,
                idempotency_keys,
            },
        )
        .await
    }
}

async fn run(db: Arc<Storage>, check: impl AsyncFnOnce(&Client, &Pass, &mut Calls)) {
    use syntra_core::{
        proto::{frame, Frame, RpcResult},
        secure_channel::{self, Mode, Secret32},
    };
    struct Keys;
    impl secure_channel::KeyStore for Keys {
        fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
            Ok(Secret32::new([9; 32]))
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel(2);
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            async move {
                let outcome =
                    if r.method == tinkle_sdk_schema::methods::accountservice::GET_SESSIONS {
                        Outcome::Payload(vec![])
                    } else {
                        let (reply, wait) = oneshot::channel();
                        tx.send((r, reply)).await.unwrap();
                        wait.await.unwrap()
                    };
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                }
            }
        })
        .await
        .unwrap()
    });
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let client = Client::new_sqlite(
        cfg,
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db.clone(),
    );
    client.set_principal_user_id(42).await;
    // A cut retires pre-cut live body admission. Bind the socket afterwards.
    let deployment = client.recipient_deployment().await.unwrap();
    let pass = Pass {
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
        id: 42,
    };
    pass.begin(&db).unwrap();
    if pass
        .position(&db, &deployment)
        .unwrap()
        .checkpoint()
        .is_none()
    {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            pass.position(&db, &deployment)
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
    }
    client.connect().await.unwrap();
    let host = server.await.unwrap();
    let g = client.session_generation().unwrap();
    let reader = client
        .for_application_scope(client.reconcile_epoch(), g.source_revision)
        .for_session_generation(g);
    let mut calls = Calls(rx, host);
    timeout(Duration::from_secs(15), check(&reader, &pass, &mut calls))
        .await
        .unwrap();
    assert!(calls.0.try_recv().is_err());
    client.close().await;
    calls.1.close().await;
}

fn status_hint(k: i64, revision: u64) -> Change {
    Change::SendStatusChanged(p::SendStatusChanged {
        target: Some(target()),
        idempotency_key: k,
        revision,
    })
}

fn action(db: &Storage, name: &str, keys: &[i64]) -> OutgoingJob {
    let mut send = job(db, name, keys[0]);
    send.state = S::ActionPrepared;
    let photo = Some(p::MediaSource {
        media: Some(p::media_source::Media::Photo(p::PhotoSource {
            file_id: 77,
            ..Default::default()
        })),
    });
    if keys.len() == 1 {
        send.method = SEND_MEDIA.into();
        send.payload = p::SendMediaRequest {
            target: Some(target()),
            media: photo,
            idempotency_key: keys[0],
            ..Default::default()
        }
        .encode_to_vec();
    } else {
        send.method = SEND_ALBUM.into();
        send.payload = p::SendAlbumRequest {
            target: Some(target()),
            items: keys
                .iter()
                .map(|&k| p::AlbumItem {
                    idempotency_key: k,
                    media: photo.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
        .encode_to_vec();
    }
    db.insert_outgoing(USER, &send).unwrap();
    assert!(db
        .transition_outgoing_action(USER, &send, S::ActionDispatching, &[], None)
        .unwrap());
    read(db, USER, &send)
}

fn success(slots: &[(i64, Option<i64>)]) -> p::SendStatus {
    p::SendStatus {
        target: Some(target()),
        idempotency_key: slots[0].0,
        revision: 3,
        state: 3,
        retain_until: Some(prost_types::Timestamp {
            seconds: 2_000_000_000,
            nanos: 0,
        }),
        accepted: slots
            .iter()
            .map(|&(k, id)| p::SendReceipt {
                idempotency_key: k,
                message_id: id,
                album_id: id.filter(|_| slots.len() > 1).map(|_| 77),
                reference_withheld: Some(id.is_none()),
            })
            .collect(),
        ..Default::default()
    }
}

fn answer(status: p::SendStatus) -> Outcome {
    Outcome::Payload(
        p::GetSendStatusResponse {
            send_status: Some(status),
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

#[tokio::test]
async fn recipient_album_member_and_status_hints_query_original_order_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let album = action(&db, "album", &[KEY, -1, 7]);
    let file = action(&db, "file", &[8]);
    let changes = || {
        vec![
            accepted(7, ID),
            status_hint(KEY, 3),
            status_hint(KEY, 1),
            accepted(8, ID + 1),
        ]
    };
    let ordered = success(&[(KEY, None), (-1, Some(30)), (7, Some(ID))]);
    run(db.clone(), async |reader, pass, calls| {
        let mut reorder = ordered.clone();
        reorder.accepted.swap(1, 2);
        let mut stale = ordered.clone();
        stale.revision = 2;
        let mut ambiguous = ordered.clone();
        ambiguous.accepted[0].reference_withheld = None;
        for wrong in [
            reorder,
            stale,
            ambiguous,
            success(&[(KEY, None), (-1, Some(30)), (7, Some(ID + 2))]),
        ] {
            let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.page(changes()).await;
                calls.status(KEY).await.send(answer(wrong)).unwrap();
            });
            assert!(result.is_err());
        }
        let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(changes()).await;
            calls
                .status(KEY)
                .await
                .send(answer(ordered.clone()))
                .unwrap();
            let held = calls.status(8).await;
            assert_eq!(read(&db, USER, &album), album);
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
            reader.live_mgr().await.unwrap().mark_action_hint();
            held.send(answer(success(&[(8, Some(ID + 1))]))).unwrap();
        });
        assert!(result.is_err());
        assert_eq!(read(&db, USER, &file), file);
    })
    .await;
    drop(db);
    let db = open();
    assert_eq!(read(&db, USER, &album), album);
    run(db.clone(), async |reader, pass, calls| {
        let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(changes()).await;
            calls
                .status(KEY)
                .await
                .send(answer(ordered.clone()))
                .unwrap();
            calls
                .status(8)
                .await
                .send(answer(success(&[(8, None)])))
                .unwrap();
        });
        assert!(matches!(result, Ok(Step::Done)));
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
    })
    .await;
    drop(db);
    let db = open();
    let saved_file = read(&db, USER, &file);
    run(db.clone(), async |reader, pass, calls| {
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(b"next", b"conflict", vec![status_hint(8, 3)])
                .await;
            calls
                .status(8)
                .await
                .send(answer(success(&[(8, Some(ID + 2))])))
                .unwrap();
        });
        assert!(step.is_err());
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
        assert_eq!(read(&db, USER, &file), saved_file);
    })
    .await;
    for (before, expected) in [(album, ordered), (file, success(&[(8, None)]))] {
        let after = read(&db, USER, &before);
        assert_eq!(after.state, S::ActionSucceeded);
        assert_eq!(after.payload, before.payload);
        assert_eq!(after.revision, before.revision + 1);
        let status = if after.method == SEND_MEDIA {
            p::SendMediaResponse::decode(&*after.response)
                .unwrap()
                .send_status
        } else {
            p::SendAlbumResponse::decode(&*after.response)
                .unwrap()
                .send_status
        };
        assert_eq!(status, Some(expected));
    }
    assert_eq!(
        db.cached_message_ids(USER, ROOM).unwrap(),
        Vec::<i64>::new()
    );
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
}

fn scheduled(ids: Vec<i64>) -> Change {
    Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
        target: Some(target()),
        message_ids: ids,
    })
}

fn descriptor(id: i64, key: i64, state: i32) -> p::ScheduledMessage {
    p::ScheduledMessage {
        target: Some(target()),
        message_id: id,
        idempotency_key: key,
        scheduled_at: Some(prost_types::Timestamp {
            seconds: 123,
            nanos: 0,
        }),
        state,
        ..Default::default()
    }
}

fn jobs(messages: Vec<p::ScheduledMessage>) -> Outcome {
    Outcome::Payload(p::GetScheduledMessagesResponse { messages }.encode_to_vec())
}

fn authored_schedule(db: &Storage) -> OutgoingJob {
    dispatch(
        db,
        USER,
        OutgoingJob {
            payload: p::SendMessageRequest {
                schedule_date: Some(123),
                ..request(KEY)
            }
            .encode_to_vec(),
            ..job(db, "authored:schedule:later", KEY)
        },
    )
}

#[tokio::test]
async fn recovered_authored_schedule_confirms_submission_without_history_or_retry_after_reopen() {
    use crate::sending::{ScheduleJobState::*, SendError};
    for (initial, state, expected) in [
        (S::Dispatching, 1, Pending),
        (S::Transient, 2, Processing),
        (S::Unconfirmed, 3, Delivered),
        (S::Unconfirmed, 4, Canceled),
        (S::Unconfirmed, 5, Failed),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let sent = authored_schedule(&db);
        if initial != S::Dispatching {
            assert!(db.transition_outgoing(USER, &sent, initial, &[]).unwrap());
        }
        let before = read(&db, USER, &sent);
        run(db.clone(), async |reader, pass, calls| {
            let mut malformed = descriptor(ID, KEY, state);
            malformed.scheduled_at.as_mut().unwrap().nanos = 1;
            for rows in [vec![], vec![descriptor(ID, 7, state)], vec![malformed]] {
                let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                    calls.page(vec![scheduled(vec![])]).await;
                    calls
                        .scheduled(vec![], vec![KEY])
                        .await
                        .send(jobs(rows))
                        .unwrap();
                });
                assert!(step.is_err());
                assert_eq!(read(&db, USER, &sent), before);
            }
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.page(vec![scheduled(vec![])]).await;
                calls
                    .scheduled(vec![], vec![KEY])
                    .await
                    .send(jobs(vec![descriptor(ID, KEY, state)]))
                    .unwrap();
            });
            assert!(matches!(step, Ok(Step::Done)));
        })
        .await;
        drop(db);

        let db = open();
        run(db.clone(), async |reader, _, _| {
            let sending = reader.sending();
            let id = sent.job_id.clone();
            let current = sending
                .schedule_inspect(42, target(), id.clone())
                .await
                .unwrap();
            assert_eq!(current.state, expected);
            assert_eq!(current.revision, before.revision + 1);
            assert!(!current.can_change && !current.can_dismiss);
            let authored = sending.authored_sends(42, target()).await.unwrap();
            assert_eq!(authored.len(), 1);
            assert!(!authored[0].can_retry && !authored[0].can_dismiss);
            assert!(matches!(
                Box::pin(sending.retry_authored_send(
                    42,
                    target(),
                    id.clone(),
                    current.revision,
                    None
                ))
                .await,
                Err(SendError::Conflict)
            ));
            assert!(matches!(
                sending
                    .schedule_dismiss(42, target(), id, current.revision)
                    .await,
                Err(SendError::Conflict)
            ));
            let stored = read(&db, USER, &sent);
            assert_eq!(stored.payload, sent.payload);
            assert!(stored.response.is_empty());
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        })
        .await;
    }
}

#[tokio::test]
async fn nonpending_recovery_supersedes_lost_schedule_changes_without_granting_dismissal() {
    use crate::sending::ScheduleJobState::{Canceled, Delivered, Processing};
    use tinkle_sdk_schema::methods::messagesservice::{CANCEL_SCHEDULED_MESSAGES, EDIT_MESSAGE};
    for (state, expected) in [(2, Processing), (3, Delivered), (4, Canceled)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let sent = authored_schedule(&db);
        let reply = p::SendMessageResponse {
            message: Some(p::Message {
                message_id: ID,
                target: Some(target()),
                from_id: 42,
                message: "original".into(),
                scheduled_state: p::MessageScheduledState::Pending as i32,
                schedule_date: Some(123),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec();
        assert!(db
            .transition_outgoing(USER, &sent, S::AcceptedPending, &reply)
            .unwrap());
        let id = sent.job_id.clone();
        run(db.clone(), async |reader, pass, calls| {
            let sending = reader.sending();
            let revision = read(&db, USER, &sent).revision;
            let (pending, ()) = tokio::join!(
                Box::pin(sending.schedule_lookup(42, target(), id.clone(), revision)),
                async {
                    calls
                        .scheduled(vec![], vec![KEY])
                        .await
                        .send(jobs(vec![descriptor(ID, KEY, 1)]))
                        .unwrap();
                }
            );
            let pending = pending.unwrap();
            assert!(pending.can_change);
            let edit = state == 2;
            {
                let mut change = Box::pin(async {
                    if edit {
                        sending
                            .schedule_reschedule(
                                42,
                                target(),
                                id.clone(),
                                pending.revision,
                                i32::MAX,
                            )
                            .await
                    } else {
                        sending
                            .schedule_cancel(42, target(), id.clone(), pending.revision)
                            .await
                    }
                });
                let transmitted = async {
                    if edit {
                        calls
                            .expect(
                                EDIT_MESSAGE,
                                p::EditMessageRequest {
                                    target: Some(target()),
                                    message_id: ID,
                                    schedule_date: Some(i32::MAX),
                                    ..Default::default()
                                },
                            )
                            .await
                    } else {
                        calls
                            .expect(
                                CANCEL_SCHEDULED_MESSAGES,
                                p::CancelScheduledMessagesRequest {
                                    target: Some(target()),
                                    message_ids: vec![ID],
                                },
                            )
                            .await
                    }
                };
                let held = tokio::select! {
                    _ = &mut change => panic!("change completed before transmission"),
                    reply = transmitted => reply,
                };
                // Stop polling the caller after the peer saw the exact change.
                held.send(Outcome::Payload(vec![])).unwrap();
                drop(change);
            }
            let lost = sending
                .schedule_inspect(42, target(), id.clone())
                .await
                .unwrap();
            assert_eq!(lost.cancel_requested, !edit);
            assert_eq!(lost.requested_due, edit.then_some(i32::MAX));
            assert!(!lost.can_change);
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.page(vec![scheduled(vec![ID])]).await;
                calls
                    .scheduled(vec![ID], vec![])
                    .await
                    .send(jobs(vec![descriptor(ID, KEY, state)]))
                    .unwrap();
            });
            assert!(matches!(step, Ok(Step::Done)));
        })
        .await;
        drop(db);
        let db = open();
        run(db.clone(), async |reader, pass, calls| {
            let sending = reader.sending();
            let current = sending
                .schedule_inspect(42, target(), id.clone())
                .await
                .unwrap();
            assert_eq!(current.state, expected);
            assert_eq!(current.requested_due, None);
            assert!(!current.cancel_requested && !current.can_change && !current.can_dismiss);
            let stored = read(&db, USER, &sent);
            assert_eq!(stored.response, reply);
            assert_eq!(stored.payload, sent.payload);
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls
                    .advance(b"next", b"bad", vec![scheduled(vec![ID])])
                    .await;
                calls
                    .scheduled(vec![ID], vec![])
                    .await
                    .send(jobs(vec![descriptor(ID, KEY, 1)]))
                    .unwrap();
            });
            assert!(step.is_err());
            assert_eq!(read(&db, USER, &sent), stored);
            assert_eq!(
                sending
                    .schedule_inspect(42, target(), id.clone())
                    .await
                    .unwrap(),
                current
            );
        })
        .await;
    }
}

#[tokio::test]
async fn recipient_schedules_read_exact_owned_ids_and_retained_keys_without_history() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let mut original = job(&db, "scheduled", KEY);
    original.payload = p::SendMessageRequest {
        schedule_date: Some(123),
        ..request(KEY)
    }
    .encode_to_vec();
    let original = dispatch(&db, USER, original);
    let unsent = OutgoingJob {
        job_id: "unsent".into(),
        state: S::Prepared,
        revision: 0,
        ..original.clone()
    };
    db.insert_outgoing(USER, &unsent).unwrap();
    run(db.clone(), async |reader, pass, calls| {
        let changes = || {
            vec![
                scheduled((1..=100).collect()),
                scheduled(vec![100, ID]),
                scheduled(vec![]),
                scheduled(vec![]),
            ]
        };
        for wrong in [
            vec![descriptor(2, 2, 1), descriptor(1, 1, 1)],
            vec![descriptor(3, 3, 0)],
            vec![descriptor(101, 4, 1)],
            vec![descriptor(5, 5, 3), descriptor(6, 5, 3)],
            vec![p::ScheduledMessage {
                message: Some(Default::default()),
                ..descriptor(5, 5, 2)
            }],
            vec![p::ScheduledMessage {
                target: Some(parse_target_key("target:user:7").unwrap()),
                ..descriptor(5, 5, 3)
            }],
        ] {
            let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.page(changes()).await;
                calls
                    .scheduled((1..=100).collect(), vec![])
                    .await
                    .send(jobs(wrong))
                    .unwrap();
            });
            assert!(result.is_err());
        }
        let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(changes()).await;
            calls
                .scheduled((1..=100).collect(), vec![])
                .await
                .send(jobs(vec![
                    descriptor(1, 1, 1),
                    descriptor(3, 3, 3),
                    descriptor(4, 4, 4),
                    descriptor(5, 5, 5),
                ]))
                .unwrap();
            // Omitted selectors include expired jobs. There is no separate expiry signal.
            calls
                .scheduled(vec![ID], vec![])
                .await
                .send(jobs(vec![]))
                .unwrap();
            let held = calls.scheduled(vec![], vec![KEY]).await;
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
            held.send(jobs(vec![descriptor(111, KEY, 2)])).unwrap();
        });
        assert!(matches!(result, Ok(Step::Done)));
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
    })
    .await;
    let observed = read(&db, USER, &original);
    assert_eq!(observed.state, original.state);
    assert_eq!(observed.revision, original.revision + 1);
    assert!(observed.response.is_empty());
    assert_eq!(read(&db, USER, &unsent), unsent);
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
}

#[test]
fn invalid_sender_and_schedule_hints_fail_before_reads() {
    for change in [
        status_hint(0, 1),
        status_hint(KEY, 0),
        scheduled(vec![1, 1]),
        scheduled(vec![-1]),
        scheduled(vec![0]),
        scheduled((1..=101).collect()),
    ] {
        assert!(Page::new(USER.into())
            .project(change, &support::trust().outbox_namespace())
            .is_err());
    }
}

#[tokio::test]
async fn recipient_status_requires_retained_selector_and_current_intent_at_commit() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let file = action(&db, "uncertain", &[KEY]);
    let text = dispatch(&db, USER, job(&db, "other", -3));
    run(db.clone(), async |reader, pass, calls| {
        let (result, ()) = tokio::join!(
            reader.update_step(pass, true),
            calls.page(vec![status_hint(33, 1)])
        );
        assert!(result.is_err());
        let changes = || vec![accepted(-3, 33), status_hint(KEY, 2)];
        let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(changes()).await;
            let held = calls.status(KEY).await;
            assert!(db
                .transition_outgoing_action(USER, &file, S::ActionUnconfirmed, &[], None)
                .unwrap());
            held.send(answer(success(&[(KEY, Some(ID))]))).unwrap();
        });
        assert!(result.is_err());
        assert_eq!(read(&db, USER, &text), text);
        assert_eq!(read(&db, USER, &file).state, S::ActionUnconfirmed);
        let processing = p::SendStatus {
            target: Some(target()),
            idempotency_key: KEY,
            revision: 2,
            state: 2,
            ..Default::default()
        };
        let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(changes()).await;
            calls
                .status(KEY)
                .await
                .send(answer(processing.clone()))
                .unwrap();
        });
        result.unwrap();
        assert_eq!(read(&db, USER, &text).state, S::Accepted);
        assert_eq!(read(&db, USER, &file).state, S::ActionProcessing);
        assert_eq!(
            reader
                .sending()
                .retained_send_status(file.job_id.clone())
                .await
                .unwrap(),
            Some(processing)
        );
    })
    .await;
}

#[tokio::test]
async fn recipient_keyed_text_and_non_file_reads_do_not_publish_original_bodies() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let text = dispatch(&db, USER, job(&db, "a", KEY));
    let geo = dispatch(
        &db,
        USER,
        OutgoingJob {
            method: SEND_MEDIA.into(),
            payload: p::SendMediaRequest {
                target: Some(target()),
                idempotency_key: -2,
                media: Some(p::MediaSource {
                    media: Some(p::media_source::Media::Geo(Default::default())),
                }),
                ..Default::default()
            }
            .encode_to_vec(),
            ..job(&db, "b", -2)
        },
    );
    run(db.clone(), async |reader, pass, calls| {
        let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .page(vec![
                    status_hint(-2, 1),
                    status_hint(KEY, 2),
                    status_hint(KEY, 3),
                ])
                .await;
            calls
                .status(KEY)
                .await
                .send(answer(success(&[(KEY, None)])))
                .unwrap();
            let Change::MessageEdited(edit) = body(1) else {
                unreachable!()
            };
            calls
                .status(-2)
                .await
                .send(Outcome::Payload(
                    p::GetSendStatusResponse {
                        send_status: Some(success(&[(-2, Some(ID))])),
                        messages: vec![edit.message.unwrap()],
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
        });
        result.unwrap();
        let done = read(&db, USER, &text);
        assert_eq!(done.state, S::Accepted);
        assert!(done.response.is_empty());
        let done = read(&db, USER, &geo);
        assert_eq!(done.state, S::Accepted);
        let reply = p::SendMediaResponse::decode(&*done.response).unwrap();
        assert_eq!(reply.updates[0].change, Some(accepted(-2, ID)));
        assert!(reply.message.is_none());
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    })
    .await;
}

#[tokio::test]
async fn recipient_schedule_read_failure_and_wipe_fence_the_entire_page() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let pending = dispatch(&db, USER, job(&db, "other", KEY));
    run(db.clone(), async |reader, pass, calls| {
        for wipe in [false, true] {
            let (result, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls
                    .page(vec![accepted(KEY, ID), scheduled(vec![22])])
                    .await;
                let held = calls.scheduled(vec![22], vec![]).await;
                if wipe {
                    db.clear_principal(USER).unwrap();
                    held.send(jobs(vec![descriptor(22, 7, 3)])).unwrap();
                } else {
                    held.send(Outcome::Error(syntra_core::proto::RpcError {
                        code: 14,
                        message: String::new(),
                    }))
                    .unwrap();
                }
            });
            assert!(result.is_err());
            if !wipe {
                assert_eq!(read(&db, USER, &pending), pending);
                assert_eq!(
                    reader.position(pass).await.unwrap().checkpoint(),
                    Some(&b"cut"[..])
                );
            }
        }
        assert!(db
            .outgoing(USER, &pending.source, &pending.job_id)
            .unwrap()
            .is_none());
        assert!(reader.position(pass).await.is_err());
    })
    .await;
}

#[test]
fn unkeyed_action_wake_cannot_complete_a_recipient_scan() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let mut applied = Applied::default();
    applied.demand.actions = true;
    commit(&db, &position(&db, &pass), &applied, true).unwrap();
    assert!(position(&db, &pass)
        .commit(&db, Transition::Scanned, || true)
        .is_err());
    assert!(position(&db, &pass).demand().actions);
}

async fn immediate_status_page(
    reader: &Client,
    pass: &Pass,
    calls: &mut Calls,
    after: &'static [u8],
    next: &'static [u8],
    status: p::SendStatus,
) -> Result<Step, TinkleError> {
    let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
        // Even a stale answer clears this hint; the retained snapshot must reject it.
        calls.advance(after, next, vec![status_hint(KEY, 1)]).await;
        calls.status(KEY).await.send(answer(status)).unwrap();
    });
    step
}

#[tokio::test]
async fn immediate_disclosed_first_fences_terminal_replays_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let send = dispatch(&db, USER, job(&db, "disclosed", KEY));
    let first = success(&[(KEY, Some(ID))]);
    run(db.clone(), async |reader, pass, calls| {
        immediate_status_page(reader, pass, calls, b"cut", b"next", first.clone())
            .await
            .unwrap();
    })
    .await;
    drop(db);

    let db = open();
    let done = read(&db, USER, &send);
    assert_eq!(
        (done.state, done.revision),
        (S::Accepted, send.revision + 1)
    );
    let reply = p::SendMessageResponse {
        updates: vec![p::Update {
            change: Some(accepted(KEY, ID)),
        }],
        ..Default::default()
    };
    assert_eq!(done.response, reply.encode_to_vec());
    let evidence = || {
        db.outgoing_action_evidence(USER, &send.source, &send.job_id)
            .unwrap()
            .unwrap()
    };
    let saved = evidence();
    let (id, snapshot) = Acceptances::immediate_evidence(&saved).unwrap();
    assert_eq!(id, Some(ID));
    assert_eq!(snapshot, first.encode_to_vec());
    run(db.clone(), async |reader, pass, calls| {
        immediate_status_page(reader, pass, calls, b"next", b"replay", first.clone())
            .await
            .unwrap();
        let hidden = success(&[(KEY, None)]);
        immediate_status_page(reader, pass, calls, b"replay", b"hidden", hidden.clone())
            .await
            .unwrap();
        let mut changed = first.clone();
        changed.retain_until.as_mut().unwrap().seconds += 1;
        for wrong in [
            p::SendStatus {
                revision: 2,
                ..first.clone()
            },
            p::SendStatus {
                revision: 4,
                ..hidden
            },
            changed,
            success(&[(KEY, Some(ID + 1))]),
        ] {
            assert!(
                immediate_status_page(reader, pass, calls, b"hidden", b"bad", wrong)
                    .await
                    .is_err()
            );
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(&b"hidden"[..])
            );
        }
    })
    .await;
    assert_eq!(read(&db, USER, &send), done);
    assert_eq!(evidence(), saved);
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
}

#[tokio::test]
async fn immediate_withheld_status_after_accepted_preserves_private_id_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let send = dispatch(&db, USER, job(&db, "accepted", KEY));
    assert!(db
        .transition_outgoing(USER, &send, S::Accepted, &[])
        .unwrap());
    let done = read(&db, USER, &send);
    let hidden = success(&[(KEY, None)]);
    run(db.clone(), async |reader, pass, calls| {
        let (step, ()) = tokio::join!(
            reader.update_step(pass, true),
            calls.page(vec![accepted(KEY, ID)])
        );
        step.unwrap();
        immediate_status_page(reader, pass, calls, b"next", b"hidden", hidden.clone())
            .await
            .unwrap();
    })
    .await;
    drop(db);
    let db = open();
    run(db.clone(), async |reader, pass, calls| {
        let stale = p::SendStatus {
            revision: 2,
            ..hidden.clone()
        };
        for wrong in [stale, success(&[(KEY, Some(ID + 1))])] {
            assert!(
                immediate_status_page(reader, pass, calls, b"hidden", b"bad", wrong)
                    .await
                    .is_err()
            );
        }
        immediate_status_page(reader, pass, calls, b"hidden", b"replay", hidden)
            .await
            .unwrap();
    })
    .await;
    assert_eq!(read(&db, USER, &send), done);
}

#[tokio::test]
async fn withheld_success_remembers_disclosure_privately_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let send = dispatch(&db, USER, job(&db, "late", KEY));
    run(db.clone(), async |reader, pass, calls| {
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(vec![status_hint(KEY, 3)]).await;
            calls
                .status(KEY)
                .await
                .send(answer(success(&[(KEY, None)])))
                .unwrap();
        });
        step.unwrap();
        let withheld = read(&db, USER, &send);
        assert_eq!(withheld.state, S::Accepted);
        assert!(withheld.response.is_empty());
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(b"next", b"disclosed", vec![status_hint(KEY, 3)])
                .await;
            calls
                .status(KEY)
                .await
                .send(answer(success(&[(KEY, Some(ID))])))
                .unwrap();
        });
        step.unwrap();
        assert_eq!(read(&db, USER, &send), withheld);
    })
    .await;
    drop(db);
    let db = open();
    run(db.clone(), async |reader, pass, calls| {
        let withheld = read(&db, USER, &send);
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(b"disclosed", b"hidden", vec![status_hint(KEY, 3)])
                .await;
            calls
                .status(KEY)
                .await
                .send(answer(success(&[(KEY, None)])))
                .unwrap();
        });
        step.unwrap();
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(b"hidden", b"bad", vec![status_hint(KEY, 3)])
                .await;
            calls
                .status(KEY)
                .await
                .send(answer(success(&[(KEY, Some(ID + 1))])))
                .unwrap();
        });
        assert!(step.is_err());
        let (step, ()) = tokio::join!(
            reader.update_step(pass, true),
            calls.advance(b"hidden", b"bad", vec![accepted(KEY, ID + 1), body(2)])
        );
        assert!(step.is_err());
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"hidden"[..])
        );
        assert_eq!(read(&db, USER, &send), withheld);
        assert!(withheld.response.is_empty());
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    })
    .await;
}

#[test]
fn immediate_status_rechecks_accepted_evidence_at_page_commit() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let send = dispatch(&db, USER, job(&db, "race", KEY));
    assert!(db
        .transition_outgoing(USER, &send, S::Accepted, &[])
        .unwrap());
    let done = read(&db, USER, &send);
    let stage = |revision| {
        let mut applied = page([body(2)]);
        let mut writes = Acceptances::new(done.source.clone(), settlement::receipt);
        let mut status = success(&[(KEY, None)]);
        status.revision = revision;
        writes
            .stage_send(done.clone(), S::Accepted, vec![], status.encode_to_vec())
            .unwrap();
        applied.accepted = Some(writes);
        applied
    };
    let stale = stage(2);
    let mut valid = stage(3);
    valid.messages.clear();
    let pos = position(&db, &pass);
    assert!(commit(&db, &pos, &stale, false).is_err());
    commit(&db, &pos, &valid, true).unwrap();
    assert!(matches!(
        commit(&db, &position(&db, &pass), &stale, true),
        Err(StorageError::IntentConflict)
    ));
    assert_eq!(read(&db, USER, &send), done);
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
}

#[test]
fn accepted_receipt_remembers_only_committed_identity_after_withholding() {
    let db = Storage::open_in_memory().unwrap();
    let pass = begin(&db);
    let send = dispatch(&db, USER, job(&db, "late", KEY));
    assert!(db
        .transition_outgoing(USER, &send, S::Accepted, &[])
        .unwrap());
    let withheld = read(&db, USER, &send);
    let pos = position(&db, &pass);
    let conflict = page([accepted(KEY, ID + 1)]);
    assert!(commit(&db, &pos, &conflict, false).is_err());
    let valid = page([accepted(KEY, ID)]);
    commit(&db, &pos, &valid, true).unwrap();
    commit(&db, &position(&db, &pass), &valid, true).unwrap();
    assert!(commit(&db, &position(&db, &pass), &conflict, true).is_err());
    assert_eq!(read(&db, USER, &send), withheld);
}

#[tokio::test]
async fn broad_reconciliation_distinguishes_confirmed_schedule_from_uncertain_submission() {
    use tinkle_sdk_storage::cloud_config::ConfigRow;
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let mut scheduled_job = job(&db, "schedule", KEY);
    scheduled_job.payload = p::SendMessageRequest {
        schedule_date: Some(123),
        ..request(KEY)
    }
    .encode_to_vec();
    let send = dispatch(&db, USER, scheduled_job);
    let reply = p::SendMessageResponse {
        message: Some(p::Message {
            message_id: ID,
            target: Some(target()),
            from_id: 42,
            scheduled_state: p::MessageScheduledState::Pending as i32,
            schedule_date: Some(123),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(db
        .transition_outgoing(USER, &send, S::AcceptedPending, &reply.encode_to_vec())
        .unwrap());
    let confirmed = read(&db, USER, &send);
    run(db.clone(), async |reader, pass, calls| {
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(vec![scheduled(vec![ID])]).await;
            calls
                .scheduled(vec![ID], vec![])
                .await
                .send(jobs(vec![descriptor(ID, KEY, 4)]))
                .unwrap();
        });
        step.unwrap();
        let mut broad = Applied::default();
        broad.demand.actions = true;
        broad.demand.config = true;
        let deployment = reader.recipient_deployment().await.unwrap();
        for revision in [1, 2] {
            if revision == 2 {
                let mut uncertain = job(&db, "lost", -1);
                uncertain.payload = p::SendMessageRequest {
                    schedule_date: Some(123),
                    ..request(-1)
                }
                .encode_to_vec();
                let uncertain = dispatch(&db, USER, uncertain);
                assert!(db
                    .transition_outgoing(USER, &uncertain, S::Unconfirmed, &[])
                    .unwrap());
            }
            let pos = || pass.position(&db, &deployment).unwrap();
            commit(&db, &pos(), &broad, true).unwrap();
            pass.discover_dialogs(&db, &send.source, &[], true, false, 0)
                .unwrap();
            let slot = db
                .config_read(USER, &send.source, Some(&deployment))
                .unwrap();
            let proof = db
                .commit_config_fenced(
                    slot,
                    ConfigRow {
                        revision,
                        service: vec![16, 60],
                        app_response: vec![18, 0],
                    },
                    || true,
                )
                .unwrap();
            let result = pos().commit(
                &db,
                Transition::ConfigScanned {
                    proof: &proof,
                    session: None,
                },
                || true,
            );
            assert_eq!(result.is_ok(), revision == 1);
            assert_eq!(pos().demand().actions, revision == 2);
        }
        let observed = read(&db, USER, &send);
        assert_eq!(observed.state, confirmed.state);
        assert_eq!(observed.response, confirmed.response);
        assert_eq!(observed.revision, confirmed.revision + 1);
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    })
    .await;
}
