use super::*;
use tinkle_sdk_schema::methods::messagesservice::{EDIT_MESSAGE, SET_DIALOG_PIN};

async fn notify(c: &Client, calls: &Calls, name: &str, value: impl Message) {
    let generation = c.session_generation().unwrap();
    let before = generation.dialogs.revision();
    calls
        .1
        .host
        .notify(
            prost_types::Any {
                type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
                value: value.encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    timeout(PAGE_TIME, generation.dialogs.changed_since(before))
        .await
        .unwrap();
}

async fn accept(c: &Client, calls: &Calls, key: i64, id: i64) {
    let Change::MessageAccepted(a) = accepted(key, id) else {
        unreachable!()
    };
    notify(c, calls, "MessageAccepted", a).await;
}

fn seed_head(db: &Storage) {
    let dialog = p::Dialog {
        target: Some(target()),
        top_message: ID,
        unread_count: 4,
        unread_mention_count: Some(2),
        ..Default::default()
    };
    db.upsert_dialog(
        USER,
        &tinkle_sdk_storage::DialogRow {
            peer_kind: "room".into(),
            peer_id: 7,
            top_message: ID,
            unread_count: 4,
            read_inbox_max_id: 0,
            read_outbox_max_id: 0,
            pinned: false,
            proto: dialog.encode_to_vec(),
            origin_stream: String::new(),
            read_state_pending: true,
        },
    )
    .unwrap();
}

async fn projection(c: &Client, state: S, text: Option<&str>) -> i64 {
    let list = c.local_chats(10).await.unwrap();
    let history = c.chat_history_snapshot(42, ROOM.into(), 10).await.unwrap();
    assert_eq!(history.revision, list.revision);
    for summaries in [&list.outbox, &history.outbox] {
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].state, state);
    }
    assert_eq!(history.messages.len(), usize::from(text.is_some()));
    assert_eq!(history.messages.first().map(|m| m.text.as_str()), text);
    let head = &list.chats[0];
    assert_eq!(head.top_message, ID);
    assert_eq!(head.unread_count, 4);
    assert_eq!(head.unread_mention_count, Some(2));
    assert_eq!(head.unread_reaction_count, None);
    assert_eq!(head.preview.as_ref().map(|m| m.text.as_str()), text);
    list.revision
}

fn reply(id: i64) -> Outcome {
    Outcome::Payload(
        p::SendMessageResponse {
            message: Some(p::Message {
                target: Some(target()),
                from_id: 42,
                message_id: id,
                accept_seq: Some(4),
                body_revision: Some(1),
                message: "original".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_acceptance_before_or_after_reply_preserves_counters_and_exact_preview() {
    for first in [true, false] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        run(db.clone(), async |c, pass, calls| {
            let scope = db.capture_message_scope(USER, ROOM).unwrap();
            db.apply_journal_page_with_scope(USER, ROOM, &Default::default(), 33, &scope)
                .unwrap();
            seed_head(&db);
            let sending = c.sending();
            let id = format!("text:{}", KEY as u64);
            sending
                .enqueue(id.clone(), OutgoingRequest::Text(request(KEY)))
                .await
                .unwrap();
            let (result, ()) = tokio::join!(
                Box::pin(sending.resume(id.clone(), SendRetry::Never, None)),
                async {
                    let held = calls.expect(SEND_MESSAGE, request(KEY)).await;
                    projection(c, S::Dispatching, None).await;
                    let dispatching = sending.get(id.clone()).await.unwrap();
                    if first {
                        accept(c, calls, KEY, ID).await;
                        projection(c, S::Accepted, None).await;
                        let settled = sending.get(id.clone()).await.unwrap();
                        assert_eq!(settled.revision, dispatching.revision + 1);
                        assert_eq!(settled.payload, dispatching.payload);
                        assert_eq!(
                            p::SendMessageResponse::decode(settled.response.as_slice()).unwrap(),
                            p::SendMessageResponse {
                                updates: vec![p::Update {
                                    change: Some(accepted(KEY, ID)),
                                }],
                                ..Default::default()
                            }
                        );
                        assert!(sending.pending_text(target()).await.unwrap().is_empty());
                    }
                    held.send(reply(ID)).unwrap();
                }
            );
            let settled = result.unwrap();
            assert_eq!((settled.state, settled.revision), (S::Accepted, 2));
            let revision = projection(c, S::Accepted, Some("original")).await;
            for message_id in [ID, ID, ID + 1] {
                accept(c, calls, KEY, message_id).await;
                assert_eq!(projection(c, S::Accepted, Some("original")).await, revision);
                assert_eq!(sending.get(id.clone()).await.unwrap(), settled);
            }
            for n in [7, 3, 7] {
                let Change::MessageEdited(edit) = body(n) else {
                    unreachable!()
                };
                notify(c, calls, "MessageEdited", edit).await;
                projection(c, S::Accepted, Some("edit 7")).await;
            }
            assert_eq!(
                c.position(pass).await.unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
            assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(33));
        })
        .await;
    }
}

#[tokio::test]
async fn catalog_reply_settles_sender_before_publishing_sibling_repair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(&path).unwrap();
    // Record the outbox state at the first manager-dependent write, without
    // relying on scheduling or delays between the two transactions.
    sql.execute_batch(
        "CREATE TABLE observed_sender_state(state INTEGER NOT NULL);
         CREATE TRIGGER observe_sender_before_repair BEFORE INSERT ON message_repairs_v1
         WHEN NEW.principal='user:42' AND NEW.target='target:room:7'
         BEGIN
             INSERT INTO observed_sender_state
             SELECT state FROM outgoing_jobs WHERE principal=NEW.principal AND job_id='original';
         END;",
    )
    .unwrap();
    run(db.clone(), async |c, pass, calls| {
        let original = dispatch(&db, USER, job(&db, "original", KEY));
        let req = p::SetDialogPinRequest {
            target: Some(target()),
            pinned: true,
        };
        let response = p::SetDialogPinResponse {
            updates: [
                accepted(KEY, ID),
                Change::HistoryChanged(p::HistoryChanged { target: req.target }),
            ]
            .map(|change| p::Update {
                change: Some(change),
            })
            .into(),
        };
        let messages = c.messages();
        let (result, ()) = tokio::join!(Box::pin(messages.set_dialog_pin(req)), async {
            calls
                .expect(SET_DIALOG_PIN, req)
                .await
                .send(Outcome::Payload(response.encode_to_vec()))
                .unwrap();
        });
        assert_eq!(result.unwrap(), response);
        assert_eq!(read(&db, USER, &original).state, S::Accepted);
        assert_eq!(
            c.position(pass).await.unwrap().checkpoint(),
            Some(&b"cut"[..])
        );
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
    })
    .await;
    assert_eq!(
        sql.query_row(
            "SELECT state FROM observed_sender_state ORDER BY rowid LIMIT 1",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        S::Accepted as i64
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn command_receipt_after_uncertainty_survives_restart_and_recipient_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let id = format!("text:{}", KEY as u64);
    run(db.clone(), async |c, pass, calls| {
        seed_head(&db);
        let sending = c.sending();
        sending
            .enqueue(id.clone(), OutgoingRequest::Text(request(KEY)))
            .await
            .unwrap();
        let (result, ()) = tokio::join!(
            Box::pin(sending.resume(id.clone(), SendRetry::Never, None)),
            async {
                calls
                    .expect(SEND_MESSAGE, request(KEY))
                    .await
                    .send(Outcome::Payload(vec![0xff]))
                    .unwrap();
            }
        );
        assert!(result.is_err());
        projection(c, S::Unconfirmed, None).await;
        assert_eq!(
            sending.pending_text(target()).await.unwrap(),
            std::slice::from_ref(&id)
        );
        for (second, expected) in [(ID + 1, S::Unconfirmed), (ID, S::Accepted)] {
            let edit = p::EditMessageRequest {
                target: Some(target()),
                message_id: 9,
                message: Some("edited".into()),
                ..Default::default()
            };
            let messages = c.messages();
            let (result, ()) = tokio::join!(Box::pin(messages.edit_message(edit.clone())), async {
                calls
                    .expect(EDIT_MESSAGE, edit)
                    .await
                    .send(Outcome::Payload(
                        p::EditMessageResponse {
                            updates: [ID, second]
                                .map(|id| p::Update {
                                    change: Some(accepted(KEY, id)),
                                })
                                .into(),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    ))
                    .unwrap();
            });
            result.unwrap();
            projection(c, expected, None).await;
        }
        assert_eq!(
            c.position(pass).await.unwrap().checkpoint(),
            Some(&b"cut"[..])
        );
    })
    .await;
    drop(db);
    let db = open();
    run(db.clone(), async |c, pass, calls| {
        let sending = c.sending();
        let revision = projection(c, S::Accepted, None).await;
        assert!(sending.pending_text(target()).await.unwrap().is_empty());
        assert!(sending.resume_text(target(), id.clone()).await.is_err());
        let done = sending.get(id.clone()).await.unwrap();
        assert_eq!(done.revision, 3);
        assert_eq!(done.payload, request(KEY).encode_to_vec());
        assert!(done.last_outcome.is_none());
        let (result, ()) = tokio::join!(
            c.update_step(pass, true),
            calls.page(vec![accepted(KEY, ID)])
        );
        result.unwrap();
        assert_eq!(
            c.position(pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
        assert_eq!(projection(c, S::Accepted, None).await, revision);
        assert_eq!(sending.get(id.clone()).await.unwrap(), done);
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_receipt_after_waiter_loss_is_scoped_and_removal_beats_late_disclosure() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    run(db.clone(), async |c, pass, calls| {
        let mut other = support::trust();
        other.server_key_id += 1;
        let foreign = dispatch(
            &db,
            USER,
            OutgoingJob {
                source: other.outbox_namespace(),
                ..job(&db, "other", KEY)
            },
        );
        let other_user = dispatch(&db, "user:43", job(&db, "same", KEY));
        let sending = c.sending();
        let id = format!("text:{}", KEY as u64);
        let prepared = sending
            .enqueue(id.clone(), OutgoingRequest::Text(request(KEY)))
            .await
            .unwrap();
        accept(c, calls, KEY, ID).await;
        assert_eq!(sending.get(id.clone()).await.unwrap(), prepared);
        let mut pending = Box::pin(sending.resume(id.clone(), SendRetry::Never, None));
        let held = tokio::select! {
            result = &mut pending => panic!("unexpected result {result:?}"),
            reply = calls.expect(SEND_MESSAGE, request(KEY)) => reply,
        };
        drop(pending);
        accept(c, calls, KEY + 1, ID).await;
        assert_eq!(sending.get(id.clone()).await.unwrap().state, S::Dispatching);
        accept(c, calls, KEY, ID).await;
        let done = sending.get(id.clone()).await.unwrap();
        assert_eq!(done.state, S::Accepted);
        assert_eq!(read(&db, USER, &foreign), foreign);
        assert_eq!(read(&db, "user:43", &other_user), other_user);
        assert!(sending.pending_text(target()).await.unwrap().is_empty());
        notify(
            c,
            calls,
            "MessagesRemoved",
            p::MessagesRemoved {
                target: Some(target()),
                removals: vec![p::MessageRemoval {
                    message_id: ID,
                    scope: 1,
                    message_revision: Some(1),
                }],
            },
        )
        .await;
        held.send(reply(ID)).unwrap();
        let Change::MessageEdited(edit) = body(7) else {
            unreachable!()
        };
        notify(c, calls, "MessageEdited", edit).await;
        accept(c, calls, KEY, ID).await;
        assert_eq!(sending.get(id.clone()).await.unwrap(), done);
        assert!(c.local_chats(10).await.unwrap().chats.is_empty());
        let history = c.chat_history_snapshot(42, ROOM.into(), 10).await.unwrap();
        assert!(history.messages.is_empty());
        assert_eq!(history.outbox[0].state, S::Accepted);
        assert_eq!(
            c.position(pass).await.unwrap().checkpoint(),
            Some(&b"cut"[..])
        );
    })
    .await;
}
