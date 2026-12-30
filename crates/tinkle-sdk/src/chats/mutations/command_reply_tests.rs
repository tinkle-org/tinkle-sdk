use super::*;
use crate::own_dialog::{Command, Outcome as DialogOutcome};
use crate::session_review_tests::mutation_response::{joined, message as field, scalar};

#[path = "content_reply_tests.rs"]
mod content_replies;

const ROOM: &str = "target:room:7";

// Leave the receipt and sibling boundaries intact. A merged selector would
// incorrectly withdraw the DM, while the last sibling withdraws only the room.
fn siblings(tag: u32, malformed: bool) -> Vec<u8> {
    let removal = |id| {
        let item = field(2, joined([scalar(1, id), scalar(2, 1)]));
        field(3, joined([field(1, scalar(1, 7)), item]))
    };
    let mut wire = field(tag, removal(7));
    wire.extend(field(tag, field(999, removal(ID as u64))));
    if malformed {
        let mixed = joined([scalar(2, 8), scalar(1, 7)]);
        wire.extend(field(tag, field(27, field(1, mixed))));
        let positive = update(Change::MessageEdited(p::MessageEdited {
            message: Some(p::Message {
                body_revision: Some(10),
                pinned: false,
                ..sent()
            }),
        }));
        wire.extend(field(tag, positive.encode_to_vec()));
    }
    wire.extend(field(tag, field(27, field(1, scalar(2, 7)))));
    wire
}

fn seeded(db: &Storage) {
    seed(db, &[sent(), body(7, 5)]);
    db.save_journal(OWNER, ROOM, 23).unwrap();
    db.save_journal("user:43", ROOM, 19).unwrap();
}

fn withdrawals(db: &Storage) {
    assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [ID]);
    assert!(db.stream_state(OWNER, KEY).unwrap().valid);
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.stream_state("user:43", ROOM).unwrap().valid);
    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
    assert_eq!(db.load_journal("user:43", ROOM).unwrap(), Some(19));
}

#[tokio::test]
async fn reaction_sidecars_and_bodies_wait_for_slot_commit() {
    use crate::{LocalUser, SendError};
    for case in ["wrong choice", "rollback", "commit"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reaction.sqlite");
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let sql = rusqlite::Connection::open(path).unwrap();
        let (c, host, mut calls) = connect_with_store(db.clone(), Some(4_102_444_800)).await;
        if case == "rollback" {
            sql.execute_batch(
                "CREATE TRIGGER refuse_settlement BEFORE DELETE ON community_intent_v1
                 BEGIN SELECT RAISE(ABORT,'blocked'); END;",
            )
            .unwrap();
        }
        let target = canonical(KEY).unwrap();
        let mut work = Box::pin(c.set_message_reaction(42, target, ID, None, false));
        let (r, tx) = tokio::select! {
            _ = &mut work => panic!("missing reaction dispatch"),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(r.method, rpc::SEND_REACTION);
        let summary = p::MessageReactions {
            message_id: ID,
            results: vec![p::ReactionCount {
                reaction: Some(p::Reaction {
                    emoticon: "⭐".into(),
                    ..Default::default()
                }),
                count: 1,
                chosen: case == "wrong choice",
            }],
            ..Default::default()
        };
        let user = p::User {
            user_type: Some(p::user::UserType::Data(p::user::UserData {
                id: 7,
                name: Some("peer".into()),
                ..Default::default()
            })),
        };
        let addition = update(Change::MessageAdded(p::MessageAdded {
            message: Some(body(8, 5)),
        }));
        reply(
            tx,
            p::SendReactionResponse {
                message: Some(p::Message {
                    reactions: Some(summary),
                    ..sent()
                }),
                users: vec![user],
                updates: vec![addition],
                ..Default::default()
            },
        );
        let result = timeout(WAIT, work).await.unwrap();
        match case {
            "wrong choice" => assert!(matches!(result, Err(SendError::Conflict))),
            "rollback" => assert!(matches!(result, Err(SendError::Storage))),
            _ => result.unwrap(),
        }
        let committed = case == "commit";
        let slots = c.local_users(42, vec![7]).await.unwrap();
        assert_eq!(matches!(slots[0], LocalUser::Visible { .. }), committed);
        let expected = if committed { vec![8] } else { vec![] };
        assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), expected);
        let pending: i64 = sql
            .query_row("SELECT count(*) FROM community_intent_v1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(pending, i64::from(!committed));
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn malformed_or_future_siblings_do_not_identify_edited_deleted_or_pinned_rows() {
    for method in [
        rpc::EDIT_MESSAGE,
        rpc::DELETE_MESSAGES,
        rpc::SET_MESSAGE_PIN,
        rpc::UNPIN_ALL_MESSAGES,
    ] {
        for case in ["invalid sibling", "invalid receipt", "future sibling"] {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            seeded(&db);
            let (c, host, mut calls) = connect(db.clone()).await;
            let chat = c.chat(ChatId::User(7)).unwrap();
            let thread = chat.thread(ID).unwrap();
            let mut work = Box::pin(async {
                match method {
                    rpc::EDIT_MESSAGE => {
                        let patch = MessageEdit {
                            text: Some("edited".into()),
                            ..Default::default()
                        };
                        chat.edit_message(ID, patch, None).await
                    }
                    rpc::DELETE_MESSAGES => chat
                        .delete_messages(vec![ID, 7], RemovalMode::ForMe, None)
                        .await
                        .map(i64::from),
                    rpc::SET_MESSAGE_PIN => chat
                        .set_message_pin(ID, MessagePinScope::Personal, false, Some(true), None)
                        .await
                        .map(|_| 1),
                    _ => thread.clear_shared_pins(None).await.map(i64::from),
                }
            });
            let target = sent().target;
            let (tx, mut wire) = match method {
                rpc::EDIT_MESSAGE => {
                    let req = p::EditMessageRequest {
                        target,
                        message_id: ID,
                        message: Some("edited".into()),
                        ..Default::default()
                    };
                    let edited = p::Message {
                        message: "edited".into(),
                        body_revision: Some(3),
                        ..sent()
                    };
                    let tx = held(&mut calls, &mut work, method, req).await;
                    (tx, field(1, edited.encode_to_vec()))
                }
                rpc::DELETE_MESSAGES => {
                    let req = p::DeleteMessagesRequest {
                        target,
                        message_ids: vec![ID, 7],
                        revoke: Some(false),
                    };
                    (held(&mut calls, &mut work, method, req).await, scalar(1, 1))
                }
                rpc::SET_MESSAGE_PIN => {
                    let req = p::SetMessagePinRequest {
                        target,
                        message_id: ID,
                        unpin: Some(true),
                        pin_scope: Some(p::PinScope::Personal as i32),
                        silent: None,
                    };
                    (held(&mut calls, &mut work, method, req).await, scalar(1, 1))
                }
                _ => {
                    let req = p::UnpinAllMessagesRequest {
                        target,
                        thread_root_id: Some(ID),
                    };
                    (held(&mut calls, &mut work, method, req).await, scalar(1, 1))
                }
            };
            let edit = method == rpc::EDIT_MESSAGE;
            if case == "invalid receipt" {
                // The final value alone would confirm the command. Edit has no
                // scalar success field; a top-level scalar is never its receipt.
                wire = joined([scalar(if edit { 5 } else { 1 }, 0), wire]);
            }
            let tag = if edit { 4 } else { 2 };
            wire.extend(siblings(tag, case == "invalid sibling"));
            tx.send(Outcome::Payload(wire)).unwrap();
            let result = timeout(WAIT, work).await.unwrap();
            let valid = case == "future sibling";
            if valid {
                assert_eq!(result.unwrap(), if edit { 3 } else { 1 });
            } else {
                assert!(
                    matches!(result, Err(TinkleError::Codec(_))),
                    "{method}: {case}"
                );
            }
            withdrawals(&db);
            let pins = chat.local_message_pins(ID).await.unwrap().unwrap();
            assert!(pins.shared && pins.personal == Some(true));
            assert_eq!(pins.body_revision, Some(if edit && valid { 3 } else { 2 }));
            assert!(calls.is_empty());
            c.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn ambiguous_deletion_response_keeps_exact_history_progress_pending() {
    check_pending_history(siblings(6, true)).await;
}

#[tokio::test]
async fn duplicate_completion_cannot_finish_history_deletion() {
    check_pending_history(joined([scalar(4, 0), siblings(6, false)])).await;
}

async fn check_pending_history(prefix: Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    seeded(&db);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let mut work = Box::pin(c.delete_own_history(42, sent().target.unwrap()));
    let (req, tx) = tokio::select! {
        _ = &mut work => panic!("no dispatch"),
        call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(req.method, rpc::DELETE_HISTORY);
    let pending = chat.local_history_deletion().await.unwrap().unwrap();
    assert_eq!(pending.state, crate::chats::HistoryDeletionState::Pending);
    assert_eq!(pending.processed_count, None);
    let expected = p::DeleteHistoryRequest {
        target: sent().target,
        operation_id: pending.operation_id.clone(),
        revoke: Some(false),
        ..Default::default()
    };
    assert!(req.payload == expected.encode_to_vec());
    let complete = p::DeleteHistoryResponse {
        operation_id: pending.operation_id.clone(),
        success: true,
        processed_count: 2,
        completed: Some(true),
        ..Default::default()
    };
    let wire = joined([prefix, complete.encode_to_vec()]);
    tx.send(Outcome::Payload(wire)).unwrap();
    assert!(matches!(
        timeout(WAIT, work).await.unwrap(),
        Err(crate::SendError::Rpc(TinkleError::Codec(_)))
    ));
    withdrawals(&db);
    assert_eq!(
        chat.local_history_deletion().await.unwrap().unwrap(),
        pending
    );
    let mut retry = Box::pin(chat.resume_history_deletion(pending.operation_id));
    let tx = held(&mut calls, &mut retry, rpc::DELETE_HISTORY, expected).await;
    reply(tx, complete);
    let result = timeout(WAIT, retry).await.unwrap().unwrap();
    assert_eq!(result.state, crate::chats::HistoryDeletionState::Completed);
    assert_eq!(result.processed_count, Some(2));
    withdrawals(&db);
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn mark_history_read_rejects_duplicate_success() {
    check_read_receipt(rpc::MARK_HISTORY_READ).await;
}

#[tokio::test]
async fn read_thread_rejects_duplicate_success() {
    check_read_receipt(rpc::READ_THREAD).await;
}

#[tokio::test]
async fn read_mentions_rejects_duplicate_success() {
    check_read_receipt(rpc::READ_MENTIONS).await;
}

#[tokio::test]
async fn read_reactions_rejects_duplicate_success() {
    check_read_receipt(rpc::READ_REACTIONS).await;
}

async fn check_read_receipt(method: &str) {
    for duplicate in [true, false] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seeded(&db);
        let target = sent().target;
        let child = p::Message {
            reply_to: Some(p::MessageReplyHeader {
                thread_root_id: ID,
                reply_to_message_id: ID,
                ..Default::default()
            }),
            ..body(8, 6)
        };
        seed(&db, &[child]);
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::User(7)).unwrap();
        let thread = chat.thread(ID).unwrap();
        let mut work = Box::pin(async {
            match method {
                rpc::MARK_HISTORY_READ => chat.read_through(ID).await,
                rpc::READ_THREAD => thread.read_through(8).await,
                rpc::READ_MENTIONS => thread.acknowledge_mentions().await,
                _ => chat.acknowledge_reactions().await,
            }
        });
        let tx = match method {
            rpc::MARK_HISTORY_READ => {
                let req = p::MarkHistoryReadRequest { target, max_id: ID };
                held(&mut calls, &mut work, method, req).await
            }
            rpc::READ_THREAD => {
                let req = p::ReadThreadRequest {
                    target,
                    thread_root_id: ID,
                    read_max_id: 8,
                };
                held(&mut calls, &mut work, method, req).await
            }
            rpc::READ_MENTIONS => {
                let req = p::ReadMentionsRequest {
                    target,
                    thread_root_id: Some(ID),
                };
                held(&mut calls, &mut work, method, req).await
            }
            _ => {
                let req = p::ReadReactionsRequest {
                    target,
                    thread_root_id: None,
                };
                held(&mut calls, &mut work, method, req).await
            }
        };
        let deployment = c.recipient_deployment().await.unwrap();
        let job = db
            .next_unread_repair(OWNER, &deployment, 0)
            .unwrap()
            .unwrap();
        assert_eq!(job.request().target, KEY);
        let rooted = matches!(method, rpc::READ_THREAD | rpc::READ_MENTIONS);
        assert_eq!(job.request().root, rooted.then_some(ID));
        use tinkle_sdk_storage::unread::Kind;
        let kind = match method {
            rpc::READ_MENTIONS => Kind::Mentions,
            rpc::READ_REACTIONS => Kind::Reactions,
            _ => Kind::Markers,
        };
        assert_eq!(job.request().kind, kind);
        let wire = if duplicate {
            joined([scalar(1, 0), siblings(2, false), scalar(1, 1)])
        } else {
            joined([scalar(1, 1), siblings(2, true)])
        };
        tx.send(Outcome::Payload(wire)).unwrap();
        assert!(matches!(
            timeout(WAIT, work).await.unwrap(),
            Err(TinkleError::Codec(_))
        ));
        assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [8, ID]);
        assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
        assert!(db.stream_state("user:43", ROOM).unwrap().valid);
        assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
        let state = chat.local_read_state().await.unwrap();
        assert!(state.read_inbox_max_id.is_none() && state.unread_count.is_none());
        assert!(state.unread_reaction_count.is_none());
        let state = thread.local_read_state().await.unwrap();
        assert!(state.read_inbox_max_id.is_none() && state.unread_mention_count.is_none());
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn duplicate_success_cannot_confirm_owner_reads_even_after_readback() {
    for (method, command) in [
        (rpc::MARK_HISTORY_READ, Command::History { message_id: ID }),
        (
            rpc::READ_THREAD,
            Command::Thread {
                root: ID,
                message_id: 8,
            },
        ),
        (rpc::READ_MENTIONS, Command::Mentions),
        (rpc::READ_REACTIONS, Command::Reactions),
    ] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seeded(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let target = sent().target;
        let mut work = Box::pin(c.own_dialog_command(42, target.unwrap(), command));
        let (r, tx) = tokio::select! {
            _ = &mut work => panic!("no dispatch"),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(r.method, method);
        let wire = joined([scalar(1, 0), scalar(1, 1), siblings(2, false)]);
        tx.send(Outcome::Payload(wire)).unwrap();
        let scan = p::GetDialogsRequest {
            limit: Some(100),
            ..Default::default()
        };
        let tx = held(&mut calls, &mut work, rpc::GET_DIALOGS, scan).await;
        withdrawals(&db);
        let dialog = p::Dialog {
            target,
            read_inbox_max_id: ID,
            unread_mention_count: Some(0),
            unread_reaction_count: Some(0),
            ..Default::default()
        };
        reply(
            tx,
            p::GetDialogsResponse {
                dialogs: vec![dialog.clone()],
                ..Default::default()
            },
        );
        let receipt = timeout(WAIT, work).await.unwrap().unwrap();
        assert!(matches!(receipt.outcome, DialogOutcome::Unconfirmed));
        assert_eq!(receipt.snapshot.unwrap().dialog, dialog);
        withdrawals(&db);
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn thread_activity_rejects_extra_fields_without_interpreting_them_as_updates() {
    use crate::chats::ChatActivityAction;
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seeded(&db);
    let (c, host, mut calls) = connect(db.clone()).await;
    let thread = c.chat(ChatId::User(7)).unwrap().thread(ID).unwrap();
    let req = p::SetTypingRequest {
        target: sent().target,
        action: p::TypingAction::Cancel as i32,
        thread_root_id: Some(ID),
    };
    for extra in [scalar(1, 0), siblings(2, false)] {
        let mut work = Box::pin(thread.send_activity(ChatActivityAction::Cancel));
        let tx = held(&mut calls, &mut work, rpc::SET_TYPING, req).await;
        tx.send(Outcome::Payload(joined([scalar(1, 1), extra])))
            .unwrap();
        assert!(timeout(WAIT, work).await.unwrap().is_err());
        assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [7, ID]);
        assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
        assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
    }
    let deployment = c.recipient_deployment().await.unwrap();
    assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn malformed_dialog_sibling_is_unconfirmed_even_when_readback_matches() {
    for (method, bad_sibling) in [
        rpc::SET_DRAFT,
        rpc::SET_DIALOG_PIN,
        rpc::MOVE_DIALOG_TO_SPACE,
    ]
    .into_iter()
    .flat_map(|method| [(method, true), (method, false)])
    {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seeded(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let target = sent().target;
        let row = p::Dialog {
            target,
            draft_dialog_id: Some(13),
            draft_revision: Some(1),
            ..Default::default()
        };
        let scan = p::GetDialogsRequest {
            limit: Some(100),
            ..Default::default()
        };
        let page = |d| p::GetDialogsResponse {
            dialogs: vec![d],
            ..Default::default()
        };
        let mut after = row.clone();
        let (command, expected, envelope) = match method {
            rpc::SET_DRAFT => {
                let mut load = Box::pin(c.load_own_dialog(42, target.unwrap()));
                let tx = held(&mut calls, &mut load, rpc::GET_DIALOGS, scan.clone()).await;
                reply(tx, page(row.clone()));
                let basis = timeout(WAIT, load).await.unwrap().unwrap().basis.unwrap();
                after.draft_revision = Some(2);
                after.draft = Some(p::DraftMessage {
                    message: "new".into(),
                    ..Default::default()
                });
                let req = p::SetDraftRequest {
                    target,
                    draft: after.draft.clone(),
                    expected_dialog_id: Some(13),
                    expected_draft_revision: Some(1),
                };
                let command = Command::Save {
                    basis,
                    text: "new".into(),
                };
                let response = p::SetDraftResponse {
                    updates: vec![p::Update::default()],
                };
                (command, req.encode_to_vec(), response.encode_to_vec())
            }
            rpc::SET_DIALOG_PIN => {
                after.pinned = true;
                let req = p::SetDialogPinRequest {
                    target,
                    pinned: true,
                };
                let response = p::SetDialogPinResponse {
                    updates: vec![p::Update::default()],
                };
                (
                    Command::Pin { pinned: true },
                    req.encode_to_vec(),
                    response.encode_to_vec(),
                )
            }
            _ => {
                after.space_id = 8;
                let req = p::MoveDialogToSpaceRequest {
                    target,
                    space_id: 8,
                };
                let response = p::MoveDialogToSpaceResponse {
                    updates: vec![p::Update::default()],
                };
                (
                    Command::MoveToSpace { space_id: 8 },
                    req.encode_to_vec(),
                    response.encode_to_vec(),
                )
            }
        };
        let mut work = Box::pin(c.own_dialog_command(42, target.unwrap(), command));
        if method == rpc::SET_DRAFT {
            let tx = held(&mut calls, &mut work, rpc::GET_DIALOGS, scan.clone()).await;
            reply(tx, page(row));
        }
        let (r, tx) = tokio::select! {
            _ = &mut work => panic!("no dispatch"),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(r.method, method);
        assert!(r.payload == expected);
        let (tag, _) = prost::encoding::decode_key(&mut envelope.as_slice()).unwrap();
        let mut wire = siblings(tag, bad_sibling);
        if !bad_sibling {
            // All three methods return updates only, not a success field.
            wire.extend(scalar(2, 1));
        }
        tx.send(Outcome::Payload(wire)).unwrap();
        let tx = held(&mut calls, &mut work, rpc::GET_DIALOGS, scan).await;
        withdrawals(&db);
        reply(tx, page(after.clone()));
        let receipt = timeout(WAIT, work).await.unwrap().unwrap();
        assert!(
            matches!(receipt.outcome, DialogOutcome::Unconfirmed),
            "{method}"
        );
        assert_eq!(receipt.snapshot.unwrap().dialog, after);
        withdrawals(&db);
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}
