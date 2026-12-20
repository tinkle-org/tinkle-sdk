//! Exercise the recipient reducer against real SQLite intents, not a second queue.
use super::*;
use crate::{session_review_tests::support, OutgoingRequest, SendRetry};
use p::update::Change;
use tinkle_sdk_schema::methods::messagesservice::{SEND_MEDIA, SEND_MESSAGE};
use tinkle_sdk_storage::{OutgoingJob, OutgoingState as S};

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
    pos.commit(
        db,
        Transition::Page {
            next: b"next",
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
