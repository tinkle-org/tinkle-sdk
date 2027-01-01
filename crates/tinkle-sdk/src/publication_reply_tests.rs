use super::{tests::*, *};
use crate::session_review_tests::{mutation_response as wire, support};
use p::update::Change;
use std::{sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::Mode,
};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

const WAIT: Duration = Duration::from_secs(5);
const ROOM: &str = "target:room:7";

fn addition(id: i64) -> p::Update {
    p::Update {
        change: Some(Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                target: Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(7)),
                }),
                message_id: id,
                from_id: 3,
                accept_seq: Some(id),
                body_revision: Some(1),
                message: "live sibling".into(),
                ..Default::default()
            }),
        })),
    }
}

fn siblings(kind: Kind) -> Vec<p::Update> {
    let removal = match kind {
        Kind::Daily => Change::DailyRemoved(p::DailyRemoved {
            daily_id: 31,
            revision: 2,
        }),
        Kind::Post => Change::PostRemoved(p::PostRemoved {
            post_id: 31,
            revision: 2,
        }),
    };
    vec![
        addition(52),
        p::Update {
            change: Some(removal),
        },
        p::Update {
            change: Some(Change::MessagesRemoved(p::MessagesRemoved {
                target: Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(7)),
                }),
                removals: vec![p::MessageRemoval {
                    message_id: 51,
                    scope: 1,
                    message_revision: None,
                }],
            })),
        },
        addition(52),
    ]
}

fn visible(db: &crate::Storage, id: i64) -> bool {
    let snapshot = db.capture_search_snapshot("user:42").unwrap();
    db.search_reference(&snapshot, ROOM, id).unwrap().is_some()
}

async fn seed(client: &Client) {
    let caller = client.own_dialog_scope(42).await.unwrap();
    let manager = caller.live_mgr().await.unwrap();
    let proof = caller.message_update_scope().await.unwrap();
    Box::pin(caller.apply_message_updates(proof, &[addition(51)], &manager)).await;
    assert!(visible(&client.sqlite_storage().unwrap(), 51));
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Commit,
    ExplicitRetry,
    Duplicate,
    Incomplete,
    Conflict,
    Substituted,
    WriteFailed,
    Denied,
    RetryDenied,
    Dropped,
    Replaced,
}

async fn scripted(
    dir: &tempfile::TempDir,
) -> (
    Client,
    syntra_net::tcp::HostHandle,
    tokio::sync::mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = open(&listener, dir).await;
    let (tx, calls) = tokio::sync::mpsc::channel(2);
    let accept = async {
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
                        let (reply, rx) = oneshot::channel();
                        tx.send((r, reply)).await.unwrap();
                        rx.await.unwrap_or(Outcome::Payload(vec![]))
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
    };
    let (connected, host) = tokio::join!(client.connect(), accept);
    connected.unwrap();
    client.account().get_sessions().await.unwrap();
    (client, host, calls)
}

async fn exercise(kind: Kind, case: Case) {
    let dir = tempfile::tempdir().unwrap();
    let (client, host, mut calls) = scripted(&dir).await;
    Box::pin(seed(&client)).await;
    let db = client.sqlite_storage().unwrap();
    let namespace = support::trust().outbox_namespace();
    let read = || {
        db.publication_slot("user:42", &namespace, kind as i32)
            .unwrap()
            .unwrap()
    };
    let watch = || client.watch_publication_invalidation(42, kind, 31).unwrap();
    let viewer = watch();
    client
        .stage_prepared_publication(42, kind, uploads())
        .await
        .unwrap();
    let mut submit: std::pin::Pin<Box<dyn Future<Output = Result<Receipt, E>> + Send + '_>> =
        Box::pin(client.submit_prepared_publication(
            42,
            kind,
            uploads(),
            None,
            p::SocialAudience {
                mode: 1,
                user_ids: vec![],
            },
            kind == Kind::Daily,
        ));
    let original = if matches!(case, Case::ExplicitRetry | Case::RetryDenied) {
        let (result, original) = tokio::join!(submit, async {
            let (r, tx) = calls.recv().await.unwrap();
            tx.send(Outcome::Payload(vec![0xff])).unwrap();
            r.payload
        });
        assert!(matches!(result, Err(E::InvalidRequest)));
        assert!(calls.is_empty());
        submit = Box::pin(async {
            let snapshot = client.publication(42, kind, Command::Retry).await?;
            snapshot.receipt.ok_or(E::InvalidRequest)
        });
        Some(original)
    } else {
        None
    };
    let (request, reply) = tokio::select! {
        r = calls.recv() => r.unwrap(),
        r = &mut submit => panic!("premature receipt: {r:?}"),
    };
    let (rev, frozen) = read();
    let slot = Slot::decode(&*frozen).unwrap();
    assert_eq!(slot.original.as_ref(), Some(&request.payload));
    if let Some(original) = original {
        assert_eq!(request.payload, original);
    }
    let (id, dual) = slot.binding(42, kind).unwrap();
    assert_eq!(dual, kind == Kind::Daily);
    let (tag, mut bytes) = match kind {
        Kind::Daily => {
            assert_eq!(request.method, socialservice::PUBLISH_DAILY);
            (
                3,
                p::PublishDailyResponse {
                    daily_id: 101,
                    post_id: (case != Case::Incomplete).then_some(102),
                    updates: siblings(kind),
                }
                .encode_to_vec(),
            )
        }
        Kind::Post => {
            assert_eq!(request.method, socialservice::PUBLISH_POST);
            (
                2,
                p::PublishPostResponse {
                    post_id: if case == Case::Incomplete { 0 } else { 102 },
                    updates: siblings(kind),
                }
                .encode_to_vec(),
            )
        }
    };
    if case == Case::Duplicate {
        bytes.extend(wire::scalar(1, 99));
    } else if case == Case::Commit {
        bytes.extend(wire::message(tag, [0xff]));
    }
    if case == Case::Conflict {
        assert!(matches!(
            client.publication(42, kind, Command::Retry).await,
            Err(E::Busy)
        ));
        db.write_publication_slot("user:42", &namespace, kind as i32, rev, &frozen)
            .unwrap();
    }
    if case == Case::Substituted {
        // Simulate a different locally valid row at the same revision. The held
        // receipt must not erase another command even if its media is identical.
        let mut other = slot.clone();
        let original = other.original.as_mut().unwrap();
        original[2] = if original[2] == b'a' { b'b' } else { b'a' };
        other.binding(42, kind).unwrap();
        rusqlite::Connection::open(dir.path().join("db"))
            .unwrap()
            .execute(
                "UPDATE publication_slots_v1 SET body=? WHERE kind=?",
                rusqlite::params![other.encode_to_vec(), kind as i32],
            )
            .unwrap();
    }
    let before_reply = read();
    if case == Case::WriteFailed {
        rusqlite::Connection::open(dir.path().join("db"))
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_receipt BEFORE UPDATE ON publication_slots_v1
                 BEGIN SELECT RAISE(ABORT,'blocked'); END;",
            )
            .unwrap();
    }
    if case == Case::Replaced {
        let old = client.session_generation().unwrap();
        let replacement = crate::liveness::LiveGeneration::new(true, old.source_revision);
        client.session_state.network(replacement, true);
    }
    if case == Case::Dropped {
        drop(submit);
        let _ = reply.send(Outcome::Payload(bytes));
        assert!(
            client
                .publication(42, kind, Command::Inspect)
                .await
                .unwrap()
                .pending
        );
        assert_eq!(read(), (rev, frozen));
    } else {
        let outcome = if matches!(case, Case::Denied | Case::RetryDenied) {
            Outcome::Error(RpcError {
                code: crate::ErrorCode::PermissionDenied as i32,
                message: "private diagnostic".into(),
            })
        } else {
            Outcome::Payload(bytes)
        };
        reply.send(outcome).unwrap();
        let result = submit.await;
        match case {
            Case::Commit | Case::ExplicitRetry => {
                let receipt = result.unwrap();
                assert_eq!(receipt.request_id, id);
                assert_eq!(receipt.daily_id, dual.then_some(101));
                assert_eq!(receipt.post_id, Some(102));
                let saved = Slot::decode(&*read().1).unwrap();
                assert!(saved.original.is_none() && saved.items.is_empty());
                assert_eq!(saved.receipt.as_ref(), Some(&receipt));
                let mut fresh = Box::pin(watch());
                for command in [Command::Inspect, Command::Retry] {
                    let snapshot = client.publication(42, kind, command).await.unwrap();
                    assert_eq!(snapshot.receipt.as_ref(), Some(&receipt));
                    assert!(futures_util::poll!(&mut fresh).is_pending());
                }
            }
            Case::Duplicate | Case::Incomplete => {
                assert!(matches!(result, Err(E::InvalidRequest)));
                assert_eq!(read(), (rev, frozen));
            }
            Case::Conflict => {
                assert!(matches!(result, Err(E::Conflict)));
                assert_eq!(read(), (rev + 1, frozen));
            }
            Case::Substituted => {
                assert!(matches!(result, Err(E::Conflict)));
                assert_eq!(read(), before_reply);
                assert_ne!(read().1, frozen);
            }
            Case::WriteFailed => {
                assert!(matches!(result, Err(E::Storage)));
                assert_eq!(read(), (rev, frozen));
            }
            Case::Denied | Case::RetryDenied => {
                assert!(matches!(result,
                    Err(E::Rpc(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                        code: crate::ErrorCode::PermissionDenied, message, ..
                    }))) if message == "publication request failed"
                ));
                if case == Case::RetryDenied {
                    assert_eq!(read(), (rev, frozen));
                } else {
                    let saved = Slot::decode(&*read().1).unwrap();
                    assert!(saved.original.is_none() && saved.receipt.is_none());
                }
            }
            Case::Replaced => {
                assert!(matches!(result, Err(E::ScopeChanged)));
                assert_eq!(read(), (rev, frozen));
            }
            Case::Dropped => unreachable!(),
        }
    }
    let delivered = !matches!(
        case,
        Case::Denied | Case::RetryDenied | Case::Dropped | Case::Replaced
    );
    if delivered {
        viewer.await;
    }
    assert_eq!(visible(&db, 51), !delivered, "{case:?}");
    assert_eq!(
        visible(&db, 52),
        matches!(case, Case::Commit | Case::ExplicitRetry),
        "{case:?}"
    );
    assert_eq!(db.load_journal("user:42", ROOM).unwrap(), None);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    if case == Case::WriteFailed {
        drop(db);
        drop(client);
        let (client, host, calls) = scripted(&dir).await;
        let draft = client.local_publication_draft(42, kind).await.unwrap();
        assert!(draft.snapshot.pending && draft.snapshot.receipt.is_none());
        assert_eq!(draft.snapshot.items, slot.items);
        assert_eq!(
            client
                .sqlite_storage()
                .unwrap()
                .publication_slot("user:42", &namespace, kind as i32)
                .unwrap()
                .unwrap(),
            before_reply
        );
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn retained_daily_and_post_gate_live_siblings_on_exact_slot_commit() {
    for kind in [Kind::Daily, Kind::Post] {
        for case in [
            Case::Commit,
            Case::ExplicitRetry,
            Case::Duplicate,
            Case::Incomplete,
            Case::Conflict,
            Case::Substituted,
            Case::WriteFailed,
            Case::Denied,
            Case::RetryDenied,
            Case::Dropped,
            Case::Replaced,
        ] {
            timeout(WAIT, Box::pin(exercise(kind, case))).await.unwrap();
        }
    }
}

fn staged_media(kind: Kind) -> Vec<p::MediaSource> {
    let mut items = uploads();
    if kind == Kind::Post {
        items.push(p::MediaSource {
            media: Some(p::media_source::Media::Video(p::VideoSource {
                file_id: i64::MAX,
                ..Default::default()
            })),
        });
        items.extend(uploads());
    }
    items
}

async fn lost_publication(kind: Kind) {
    let dir = tempfile::tempdir().unwrap();
    let (client, host, mut calls) = scripted(&dir).await;
    let mut order = staged_media(kind);
    client
        .stage_prepared_publication(42, kind, order.clone())
        .await
        .unwrap();
    order.rotate_left(1);
    let audience = p::SocialAudience {
        mode: 2,
        user_ids: vec![i64::MAX, 11],
    };
    let request = {
        let mut work = Box::pin(client.submit_prepared_publication(
            42,
            kind,
            order.clone(),
            Some("caption".into()),
            audience.clone(),
            kind == Kind::Daily,
        ));
        let (sent, _held) = tokio::select! {
            r = calls.recv() => r.unwrap(),
            r = &mut work => panic!("missing dispatch: {r:?}"),
        };
        assert_eq!(sent.method, kind.method());
        host.suspend();
        let error = work.await.unwrap_err();
        assert!(
            matches!(&error, E::Rpc(e) if e.is_unknown_outcome()),
            "{error}"
        );
        sent.payload
    };
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    drop(client);

    let (client, host, mut calls) = scripted(&dir).await;
    let pending = client
        .publication(42, kind, Command::Inspect)
        .await
        .unwrap();
    assert!(pending.pending && pending.receipt.is_none());
    let expected = prepared_media(kind, order.clone()).unwrap();
    let request_id = match kind {
        Kind::Daily => {
            let r = p::PublishDailyRequest::decode(&*request).unwrap();
            assert!(r.also_publish_post);
            assert_eq!(r.media.as_slice(), expected);
            r.request_id
        }
        Kind::Post => {
            let r = p::PublishPostRequest::decode(&*request).unwrap();
            assert_eq!(r.media, expected);
            r.request_id
        }
    };
    assert!(matches!(
        client
            .submit_prepared_publication(42, kind, order, None, audience, false)
            .await,
        Err(E::Conflict)
    ));
    assert!(calls.is_empty());
    let viewer = client.watch_publication_invalidation(42, kind, 31).unwrap();
    let (snapshot, ()) = tokio::join!(client.publication(42, kind, Command::Retry), async {
        let (sent, tx) = calls.recv().await.unwrap();
        assert_eq!(sent.method, kind.method());
        assert_eq!(sent.payload, request);
        let bytes = match kind {
            Kind::Daily => p::PublishDailyResponse {
                daily_id: 111,
                post_id: Some(112),
                updates: siblings(kind),
            }
            .encode_to_vec(),
            Kind::Post => p::PublishPostResponse {
                post_id: 112,
                updates: siblings(kind),
            }
            .encode_to_vec(),
        };
        tx.send(Outcome::Payload(bytes)).unwrap();
    });
    let receipt = snapshot.unwrap().receipt.unwrap();
    assert_eq!(receipt.request_id, request_id);
    assert_eq!(receipt.daily_id, (kind == Kind::Daily).then_some(111));
    assert_eq!(receipt.post_id, Some(112));
    viewer.await;
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    drop(client);

    let (client, host, calls) = scripted(&dir).await;
    let mut fresh = Box::pin(client.watch_publication_invalidation(42, kind, 31).unwrap());
    for command in [Command::Inspect, Command::Retry] {
        let stored = client.publication(42, kind, command).await.unwrap();
        assert_eq!(stored.receipt.as_ref(), Some(&receipt));
        assert!(stored.items.is_empty() && !stored.pending);
        assert!(futures_util::poll!(&mut fresh).is_pending());
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn prepared_transport_loss_reopens_exact_order_and_only_explicit_retry_dispatches() {
    for kind in [Kind::Daily, Kind::Post] {
        timeout(WAIT, Box::pin(lost_publication(kind)))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn failed_freeze_keeps_the_draft_without_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let (client, host, calls) = scripted(&dir).await;
    rusqlite::Connection::open(dir.path().join("db"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_freeze BEFORE UPDATE ON publication_slots_v1
             BEGIN SELECT RAISE(ABORT,'blocked'); END;",
        )
        .unwrap();
    for kind in [Kind::Daily, Kind::Post] {
        let media = staged_media(kind);
        client
            .stage_prepared_publication(42, kind, media.clone())
            .await
            .unwrap();
        let result = client.submit_prepared_publication(
            42,
            kind,
            media.clone(),
            None,
            p::SocialAudience {
                mode: 1,
                user_ids: vec![],
            },
            false,
        );
        assert!(matches!(timeout(WAIT, result).await, Ok(Err(E::Storage))));
        let draft = client
            .publication(42, kind, Command::Inspect)
            .await
            .unwrap();
        assert!(!draft.pending && draft.receipt.is_none());
        assert!(draft
            .items
            .into_iter()
            .map(|i| i.source.unwrap())
            .eq(prepared_media(kind, media).unwrap()));
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    drop(client);
    let (client, host, calls) = scripted(&dir).await;
    for kind in [Kind::Daily, Kind::Post] {
        let draft = client.local_publication_draft(42, kind).await.unwrap();
        assert!(!draft.snapshot.pending && draft.snapshot.receipt.is_none());
        assert!(matches!(
            client
                .change_publication_draft(42, kind, draft.basis, DraftChange::Retry)
                .await,
            Err(E::NotFound)
        ));
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn corrupt_receipts_cannot_hide_pending_work_or_cross_publication_kinds() {
    let dir = tempfile::tempdir().unwrap();
    let (client, host, calls) = scripted(&dir).await;
    let db = client.sqlite_storage().unwrap();
    let namespace = support::trust().outbox_namespace();
    for kind in [Kind::Daily, Kind::Post] {
        let receipt = Receipt {
            request_id: key().unwrap(),
            daily_id: (kind == Kind::Daily).then_some(71),
            post_id: Some(72),
        };
        for (rev, broken) in (0_i64..).zip([
            Slot {
                receipt: Some(receipt.clone()),
                original: Some(vec![1]),
                ..Default::default()
            },
            Slot {
                receipt: Some(Receipt {
                    daily_id: (kind == Kind::Post).then_some(71),
                    ..receipt.clone()
                }),
                ..Default::default()
            },
            Slot {
                receipt: Some(Receipt {
                    post_id: Some(0),
                    ..receipt.clone()
                }),
                ..Default::default()
            },
            Slot {
                receipt: Some(Receipt {
                    request_id: String::new(),
                    ..receipt
                }),
                ..Default::default()
            },
        ]) {
            let wire = broken.encode_to_vec();
            db.write_publication_slot("user:42", &namespace, kind as i32, rev, &wire)
                .unwrap();
            for command in [Command::Inspect, Command::Retry] {
                assert!(matches!(
                    client.publication(42, kind, command).await,
                    Err(E::Storage)
                ));
            }
            assert_eq!(
                db.publication_slot("user:42", &namespace, kind as i32)
                    .unwrap(),
                Some((rev + 1, wire))
            );
        }
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn dropping_settlement_preserves_withdrawals_without_authorizing_additions() {
    let (client, host, _dir) = connected().await;
    Box::pin(seed(&client)).await;
    let caller = client.own_dialog_scope(42).await.unwrap();
    let proof = caller
        .capture_profile_reply_scope(42)
        .await
        .unwrap()
        .unwrap();
    let budget = caller.call_budget(30_000).unwrap();
    let gate = caller.checkpoint_save.lock().await;
    let mut work = Box::pin(finish_reply(
        &caller,
        proof,
        siblings(Kind::Post),
        DELIVERIES.try_acquire().unwrap(),
        caller.account_producer().unwrap(),
        &budget,
        std::future::pending(),
    ));
    assert!(futures_util::poll!(&mut work).is_pending());
    assert!(caller
        .cache_read_admission(
            tinkle_sdk_schema::methods::messagesservice::SEARCH,
            "user:42"
        )
        .is_err());
    drop(work);
    caller
        .session_state
        .denial(caller.session_generation().unwrap());
    drop(gate);
    let db = client.sqlite_storage().unwrap();
    timeout(WAIT, async {
        while visible(&db, 51) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!visible(&db, 52));
    client.close().await;
    host.close().await;
}
