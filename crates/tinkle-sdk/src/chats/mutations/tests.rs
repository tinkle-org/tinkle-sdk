//! The same encrypted Returning fixture used for precise chat reads.
use super::*;
use crate::{
    chats::{MessageEdit, MessagePinScope, MessagePins, RemovalMode},
    CancelToken,
};
use p::update::Change;

#[path = "content_tests.rs"]
mod content;
#[path = "command_reply_tests.rs"]
mod replies;

const ID: i64 = 9_007_199_254_740_993;

fn seed(db: &Storage, messages: &[p::Message]) {
    let mut ops = project::project_messages_to_ops(KEY, messages, &HashSet::new()).unwrap();
    ops.dialogs.clear();
    let proof = db.capture_message_scope(OWNER, KEY).unwrap();
    db.apply_journal_page_with_scope(OWNER, KEY, &ops, 71, &proof)
        .unwrap();
}

fn sent() -> p::Message {
    p::Message {
        from_id: 42,
        personal_pin: Some(true),
        pinned: true,
        ..body(ID, 4)
    }
}

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

#[tokio::test]
async fn edit_preserves_presence_and_applies_exact_disclosure_only() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, &[sent()]);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    assert!(chat
        .edit_message(ID, MessageEdit::default(), None)
        .await
        .is_err());
    let patch = MessageEdit {
        text: None,
        suppress_link_preview: Some(false),
    };
    assert!(chat.edit_message(3, patch.clone(), None).await.is_err());
    let request = p::EditMessageRequest {
        target: sent().target,
        message_id: ID,
        suppress_link_preview: Some(false),
        ..Default::default()
    };
    for bad in [
        p::Message {
            message_id: 3,
            ..sent()
        },
        p::Message {
            target: Some(canonical("target:room:7").unwrap()),
            ..sent()
        },
        p::Message {
            accept_seq: None,
            ..sent()
        },
        p::Message {
            scheduled_state: p::MessageScheduledState::Pending as i32,
            ..sent()
        },
        p::Message {
            body_revision: None,
            ..sent()
        },
        p::Message {
            body_revision: Some(1),
            ..sent()
        },
    ] {
        let mut work = Box::pin(chat.edit_message(ID, patch.clone(), None));
        let reply = held(&mut calls, &mut work, rpc::EDIT_MESSAGE, request.clone()).await;
        reply
            .send(Outcome::Payload(
                p::EditMessageResponse {
                    message: Some(bad),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        assert!(matches!(work.await, Err(TinkleError::Codec(_))));
    }
    let mut current = sent();
    for (text, suppress, revision) in [(None, Some(false), 3), (Some(""), None, 4)] {
        let patch = MessageEdit {
            text: text.map(String::from),
            suppress_link_preview: suppress,
        };
        let mut work = Box::pin(chat.edit_message(ID, patch, None));
        let reply = held(
            &mut calls,
            &mut work,
            rpc::EDIT_MESSAGE,
            p::EditMessageRequest {
                message: text.map(String::from),
                suppress_link_preview: suppress,
                ..request.clone()
            },
        )
        .await;
        current.body_revision = Some(revision);
        current.suppress_link_preview = Some(false);
        if let Some(text) = text {
            current.message = text.into();
        }
        reply
            .send(Outcome::Payload(
                p::EditMessageResponse {
                    message: Some(current.clone()),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        assert_eq!(work.await.unwrap(), revision);
        let snapshot = db.capture_search_snapshot(OWNER).unwrap();
        let bytes = db.search_reference(&snapshot, KEY, ID).unwrap().unwrap();
        assert_eq!(p::Message::decode(&*bytes).unwrap(), current);
    }
    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
    assert!(db.cached_message_ids("user:43", KEY).unwrap().is_empty());
    assert!(calls.try_recv().is_err());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn preview_only_edit_requires_the_requested_flag_even_on_a_new_revision() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, &[sent()]);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    for requested in [true, false] {
        for (reported, revision) in [(None, 2), (None, 3), (Some(!requested), 3)] {
            let patch = MessageEdit {
                text: None,
                suppress_link_preview: Some(requested),
            };
            let request = p::EditMessageRequest {
                target: sent().target,
                message_id: ID,
                suppress_link_preview: Some(requested),
                ..Default::default()
            };
            let mut work = Box::pin(chat.edit_message(ID, patch, None));
            let tx = held(&mut calls, &mut work, rpc::EDIT_MESSAGE, request).await;
            reply(
                tx,
                p::EditMessageResponse {
                    message: Some(p::Message {
                        suppress_link_preview: reported,
                        body_revision: Some(revision),
                        ..sent()
                    }),
                    ..Default::default()
                },
            );
            assert!(matches!(work.await, Err(TinkleError::Codec(_))));
            let pins = chat.local_message_pins(ID).await.unwrap().unwrap();
            assert_eq!(pins.body_revision, Some(2));
        }
    }
    assert!(db
        .message_repairs_pending(OWNER, &c.recipient_deployment().await.unwrap())
        .unwrap());
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn mixed_selectors_cannot_remove_or_quarantine_the_wrong_chat() {
    use crate::session_review_tests::mutation_response::{joined, message, scalar};
    for scoped in [false, true] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db, &[sent(), body(7, 5)]);
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::User(7)).unwrap();
        let request = p::DeleteMessagesRequest {
            target: sent().target,
            message_ids: vec![ID, 7],
            revoke: Some(false),
        };
        let mut work = Box::pin(async {
            if scoped {
                chat.delete_messages(vec![ID, 7], RemovalMode::ForMe, None)
                    .await
            } else {
                c.messages()
                    .delete_messages(request.clone())
                    .await
                    .map(|r| r.deleted_count)
            }
        });
        let tx = held(&mut calls, &mut work, rpc::DELETE_MESSAGES, request.clone()).await;
        let ambiguous = message(1, joined([scalar(2, 8), scalar(1, 7)]));
        let removal = |target, id| {
            let item = message(2, joined([scalar(1, id), scalar(2, 1)]));
            message(2, message(3, joined([target, item])))
        };
        tx.send(Outcome::Payload(joined([
            scalar(1, 1),
            removal(ambiguous.clone(), ID as u64),
            removal(message(1, scalar(1, 7)), 7),
            message(2, message(27, ambiguous)),
            message(2, message(27, message(1, scalar(2, 8)))),
        ])))
        .unwrap();
        assert!(matches!(work.await, Err(TinkleError::Codec(_))));
        assert!(db.stream_state(OWNER, KEY).unwrap().valid);
        assert!(!db.stream_state(OWNER, "target:room:8").unwrap().valid);
        assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [ID]);
        assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn selected_counts_never_identify_removals() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, &[sent(), body(7, 5), body(8, 6)]);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    for ids in [vec![], vec![0], vec![1, 1], (1..=101).collect()] {
        assert!(chat
            .delete_messages(ids, RemovalMode::ForMe, None)
            .await
            .is_err());
    }
    for count in [-1, 4, 0, 1, 3, 2] {
        let revoke = count == 2;
        let mode = if revoke {
            RemovalMode::RevokeOwn
        } else {
            RemovalMode::ForMe
        };
        let ids = vec![ID, 7, 8];
        let mut work = Box::pin(chat.delete_messages(ids.clone(), mode, None));
        let reply = held(
            &mut calls,
            &mut work,
            rpc::DELETE_MESSAGES,
            p::DeleteMessagesRequest {
                target: sent().target,
                message_ids: ids,
                revoke: Some(revoke),
            },
        )
        .await;
        let updates = if revoke {
            vec![update(Change::MessagesRemoved(p::MessagesRemoved {
                target: sent().target,
                removals: [(ID, 2), (7, 1)]
                    .map(|(message_id, scope)| p::MessageRemoval {
                        message_id,
                        scope,
                        message_revision: None,
                    })
                    .into(),
            }))]
        } else {
            vec![]
        };
        reply
            .send(Outcome::Payload(
                p::DeleteMessagesResponse {
                    deleted_count: count,
                    updates,
                }
                .encode_to_vec(),
            ))
            .unwrap();
        if (0..=3).contains(&count) {
            assert_eq!(work.await.unwrap(), count);
        } else {
            assert!(work.await.is_err());
        }
        assert_eq!(
            db.cached_message_ids(OWNER, KEY).unwrap(),
            if revoke { vec![8] } else { vec![7, 8, ID] }
        );
    }
    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn pins_are_independent_and_clear_uses_exact_chat_or_root() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, &[sent()]);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let thread = chat.thread(ID).unwrap();
    let mut current = sent();
    for (scope, pinned, wire, silent) in [
        (
            MessagePinScope::Personal,
            false,
            p::PinScope::Personal,
            None,
        ),
        (
            MessagePinScope::Shared,
            false,
            p::PinScope::Shared,
            Some(false),
        ),
        (MessagePinScope::Personal, true, p::PinScope::Personal, None),
    ] {
        let mut work = Box::pin(chat.set_message_pin(ID, scope, pinned, Some(false), None));
        let reply = held(
            &mut calls,
            &mut work,
            rpc::SET_MESSAGE_PIN,
            p::SetMessagePinRequest {
                target: current.target,
                message_id: ID,
                pin_scope: Some(wire as i32),
                unpin: Some(!pinned),
                silent,
            },
        )
        .await;
        current.body_revision = current.body_revision.map(|v| v + 1);
        if scope == MessagePinScope::Shared {
            current.pinned = pinned;
        } else {
            current.personal_pin = Some(pinned);
        }
        let updates = vec![update(Change::MessageEdited(p::MessageEdited {
            message: Some(current.clone()),
        }))];
        reply
            .send(Outcome::Payload(
                p::SetMessagePinResponse {
                    success: true,
                    updates,
                }
                .encode_to_vec(),
            ))
            .unwrap();
        work.await.unwrap();
        assert_eq!(
            chat.local_message_pins(ID).await.unwrap(),
            Some(MessagePins {
                shared: current.pinned,
                personal: current.personal_pin,
                body_revision: current.body_revision,
            })
        );
    }
    for root in [None, Some(ID)] {
        let mut work = Box::pin(async {
            if root.is_some() {
                thread.clear_shared_pins(None).await
            } else {
                chat.clear_shared_pins(None).await
            }
        });
        let reply = held(
            &mut calls,
            &mut work,
            rpc::UNPIN_ALL_MESSAGES,
            p::UnpinAllMessagesRequest {
                target: current.target,
                thread_root_id: root,
            },
        )
        .await;
        let updates = vec![update(Change::MessagePinsChanged(p::MessagePinsChanged {
            target: current.target,
            thread_root_id: root,
            message_ids: vec![],
        }))];
        reply
            .send(Outcome::Payload(
                p::UnpinAllMessagesResponse {
                    unpinned_count: 4,
                    updates,
                }
                .encode_to_vec(),
            ))
            .unwrap();
        assert_eq!(work.await.unwrap(), 4);
        assert_eq!(
            chat.local_message_pins(ID).await.unwrap().unwrap().personal,
            Some(true)
        );
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn live_empty_pins_survive_restart_and_supervisor_repairs_only_by_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pins.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    seed(&db, &[sent()]);
    let (c, host, mut calls) = connect(db.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    host.host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.MessagePinsChanged".into(),
                value: p::MessagePinsChanged {
                    target: sent().target,
                    ..Default::default()
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    timeout(WAIT, async {
        while !db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(calls.try_recv().is_err());
    c.close().await;
    host.close().await;
    drop((c, db));
    let db = open();
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    assert_eq!(
        chat.local_message_pins(ID).await.unwrap(),
        Some(MessagePins {
            body_revision: Some(2),
            shared: true,
            personal: Some(true),
        })
    );
    assert!(calls.try_recv().is_err());
    c.start(vec![]).await.unwrap();
    timeout(WAIT, async {
        let mut seen = HashSet::new();
        while seen.len() < 2 {
            let (request, reply) = calls.recv().await.unwrap();
            if request.method == rpc::BATCH_GET_MESSAGE_REACTIONS {
                // Independent supervisor branch may inspect the same seeded body.
                reply.send(Outcome::Payload(vec![])).unwrap();
                continue;
            }
            assert!(seen.insert(request.method.clone()));
            let payload = match request.method.as_str() {
                rpc::LIST_MESSAGE_CHANGES => {
                    let r = p::ListMessageChangesRequest::decode(&*request.payload).unwrap();
                    assert_eq!(r.target, sent().target);
                    p::ListMessageChangesResponse {
                        last_accept_seq: 71,
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                rpc::GET_HISTORY => {
                    let r = p::GetHistoryRequest::decode(&*request.payload).unwrap();
                    assert_eq!(r.target, sent().target);
                    p::GetHistoryResponse {
                        messages: vec![p::Message {
                            pinned: false,
                            body_revision: Some(3),
                            ..sent()
                        }],
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                other => panic!("unexpected method {other}"),
            };
            reply.send(Outcome::Payload(payload)).unwrap();
        }
        while db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        chat.local_message_pins(ID).await.unwrap(),
        Some(MessagePins {
            body_revision: Some(3),
            shared: false,
            personal: Some(true),
        })
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn retired_commands_rearm_consumed_repair_without_replaying_or_accepting_late_results() {
    for method in [
        rpc::DELETE_HISTORY,
        rpc::SET_MESSAGE_PIN,
        rpc::EDIT_MESSAGE,
        rpc::DELETE_MESSAGES,
        rpc::UNPIN_ALL_MESSAGES,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("commands.sqlite");
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let sql = rusqlite::Connection::open(&path).unwrap();
        seed(&db, &[sent()]);
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::User(7)).unwrap();
        let deployment = c.recipient_deployment().await.unwrap();
        let mut work = Box::pin(async {
            match method {
                rpc::DELETE_HISTORY => chat
                    .start_history_deletion(Default::default())
                    .await
                    .is_ok(),
                rpc::SET_MESSAGE_PIN => chat
                    .set_message_pin(ID, MessagePinScope::Shared, false, None, None)
                    .await
                    .is_ok(),
                rpc::EDIT_MESSAGE => chat
                    .edit_message(
                        ID,
                        MessageEdit {
                            text: Some("late".into()),
                            ..Default::default()
                        },
                        None,
                    )
                    .await
                    .is_ok(),
                rpc::DELETE_MESSAGES => chat
                    .delete_messages(vec![ID], RemovalMode::ForMe, None)
                    .await
                    .is_ok(),
                rpc::UNPIN_ALL_MESSAGES => chat.clear_shared_pins(None).await.is_ok(),
                _ => unreachable!(),
            }
        });
        let (request, reply) = tokio::select! {
            _ = &mut work => panic!("no dispatch: {method}"),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(request.method, method);
        let retained = chat.local_history_deletion().await.unwrap();
        assert_eq!(retained.is_some(), method == rpc::DELETE_HISTORY);
        assert_eq!(
            sql.execute(
                "DELETE FROM message_repairs_v1 WHERE principal=? AND deployment=? AND target=?",
                (OWNER, &deployment, KEY)
            )
            .unwrap(),
            1
        );
        // The socket retires while the caller is parked. No further poll or
        // explicit cancellation by that caller should be needed for repair.
        assert!(c.teardown_connection().await);
        timeout(WAIT, async {
            while !db.message_repairs_pending(OWNER, &deployment).unwrap() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("lost repair: {method}"));
        let _ = reply.send(Outcome::Payload(vec![]));
        if method == rpc::UNPIN_ALL_MESSAGES {
            drop(work);
        } else {
            assert!(!timeout(WAIT, work).await.unwrap());
        }
        assert_eq!(sql.query_row("SELECT target FROM message_repairs_v1 WHERE principal=? AND deployment=? AND pass IS NULL", (OWNER, &deployment), |r| r.get::<_, String>(0)).unwrap(), KEY);
        assert_eq!(chat.local_history_deletion().await.unwrap(), retained);
        assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
        assert_eq!(
            chat.local_message_pins(ID)
                .await
                .unwrap()
                .unwrap()
                .body_revision,
            Some(2)
        );
        assert!(calls.try_recv().is_err());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn retired_repair_cannot_cross_wipe_or_same_owner_replacement() {
    for action in ["wipe", "replacement", "principal ABA"] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::User(7)).unwrap();
        let deployment = c.recipient_deployment().await.unwrap();
        let proof = db.capture_dialog_scope(OWNER).unwrap();
        let repair = chat.message_repair(deployment.clone(), proof);
        assert!(c.teardown_connection().await);
        match action {
            "wipe" => db.clear_principal(OWNER).unwrap(),
            "replacement" => {
                c.replace_trust_source(source()).await.unwrap();
                c.set_principal_user_id(42).await;
            }
            _ => {
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
            }
        }
        seed(&db, &[sent()]);
        assert!(repair.rearm().await.is_err(), "{action}");
        assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
        assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [ID]);
        assert!(calls.try_recv().is_err());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn failed_repair_reservation_blocks_dispatch_and_drop_rearms_a_racing_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(path).unwrap();
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let deployment = c.recipient_deployment().await.unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_repair BEFORE INSERT ON message_repairs_v1
        BEGIN SELECT RAISE(ABORT,'reject'); END;",
    )
    .unwrap();
    assert!(matches!(
        chat.clear_shared_pins(None).await,
        Err(TinkleError::CursorStore(_))
    ));
    assert!(calls.try_recv().is_err());
    sql.execute_batch("DROP TRIGGER reject_repair").unwrap();
    let mut work = Box::pin(chat.clear_shared_pins(None));
    let late = held(
        &mut calls,
        &mut work,
        rpc::UNPIN_ALL_MESSAGES,
        p::UnpinAllMessagesRequest {
            target: sent().target,
            thread_root_id: None,
        },
    )
    .await;
    // Model a scan which finished before the command reached the server.
    assert_eq!(
        sql.execute("DELETE FROM message_repairs_v1", []).unwrap(),
        1
    );
    drop(work);
    let _ = late.send(Outcome::Payload(vec![]));
    timeout(WAIT, async {
        while !db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(calls.try_recv().is_err());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn cancelled_dropped_denied_and_uncertain_commands_repair_without_replay() {
    for action in ["cancel", "drop", "deny", "uncertain", "wipe"] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::User(7)).unwrap();
        let deployment = c.recipient_deployment().await.unwrap();
        let pending = || db.message_repairs_pending(OWNER, &deployment).unwrap();
        let early = CancelToken::new();
        early.cancel();
        assert!(chat.clear_shared_pins(Some(early)).await.is_err());
        assert!(!pending());
        let token = CancelToken::new();
        let mut work = Box::pin(chat.clear_shared_pins(Some(token.clone())));
        let reply = held(
            &mut calls,
            &mut work,
            rpc::UNPIN_ALL_MESSAGES,
            p::UnpinAllMessagesRequest {
                target: sent().target,
                thread_root_id: None,
            },
        )
        .await;
        assert!(pending());
        match action {
            "cancel" => {
                token.cancel();
                assert!(matches!(
                    work.await,
                    Err(TinkleError::Syntra(syntra_core::SyntraError::Cancelled(_)))
                ));
            }
            "drop" => drop(work),
            "wipe" => {
                db.clear_principal(OWNER).unwrap();
                reply.send(Outcome::Payload(vec![])).unwrap();
                assert!(work.await.is_err());
            }
            _ => {
                let code = if action == "deny" {
                    ErrorCode::PermissionDenied
                } else {
                    ErrorCode::Unavailable
                };
                reply
                    .send(Outcome::Error(RpcError {
                        code: code as i32,
                        message: "private diagnostic".into(),
                    }))
                    .unwrap();
                let err = work.await.unwrap_err();
                assert!(!err.to_string().contains("private diagnostic"));
                assert!(
                    matches!(err, TinkleError::Syntra(syntra_core::SyntraError::Rpc { code: actual, .. }) if actual == code)
                );
            }
        }
        assert_eq!(pending(), action != "wipe");
        assert!(calls.try_recv().is_err());
        c.close().await;
        host.close().await;
    }
}
