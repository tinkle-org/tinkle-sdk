use super::*;
use crate::{chats::ChannelHistoryScope::*, CancelToken};
use methods::channelsservice as ch;
use p::update::Change;
use tinkle_sdk_storage::ChatRow;

#[path = "channel_receipt_tests.rs"]
mod receipts;
#[path = "channel_repair_tests.rs"]
mod repair;

const ROOM: &str = "target:room:7";
const ID: i64 = 9_007_199_254_740_993;

fn room(db: &Storage, kind: p::ChatType) {
    db.upsert_chat(
        OWNER,
        &ChatRow {
            chat_id: 7,
            proto: p::Chat {
                chat_id: 7,
                chat_type: kind as i32,
                ..Default::default()
            }
            .encode_to_vec(),
        },
    )
    .unwrap();
}

fn message(id: i64, seq: i64) -> p::Message {
    p::Message {
        target: Some(canonical(ROOM).unwrap()),
        ..body(id, seq)
    }
}

fn seed(db: &Storage) {
    room(db, p::ChatType::Channel);
    let bodies = [message(ID, 1), message(30, 2), message(9, 3)];
    let ops = history_ops(42, canonical(ROOM).unwrap(), ROOM, &bodies, &[], &[]).unwrap();
    let proof = db.capture_message_scope(OWNER, ROOM).unwrap();
    db.apply_journal_page_with_scope(OWNER, ROOM, &ops, 71, &proof)
        .unwrap();
}

fn removed(message_id: i64) -> p::Update {
    p::Update {
        change: Some(Change::MessagesRemoved(p::MessagesRemoved {
            target: Some(canonical(ROOM).unwrap()),
            removals: vec![p::MessageRemoval {
                message_id,
                scope: 1,
                message_revision: None,
            }],
        })),
    }
}

fn delete(ids: Vec<i64>) -> p::DeleteChannelMessagesRequest {
    p::DeleteChannelMessagesRequest {
        channel_id: 7,
        message_ids: ids,
    }
}

#[tokio::test]
async fn only_visible_channel_anchors_and_bounded_selections_dispatch() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let deployment = c.recipient_deployment().await.unwrap();
    assert!(chat.delete_channel_messages(vec![ID], None).await.is_err());
    seed(&db);
    room(&db, p::ChatType::Group);
    for wrong in [c.chat(ChatId::User(7)).unwrap(), chat.clone()] {
        assert!(wrong.read_channel_through(ID).await.is_err());
        assert!(wrong.delete_channel_messages(vec![9], None).await.is_err());
        assert!(wrong.clear_channel_history(ID, ForMe, None).await.is_err());
    }
    room(&db, p::ChatType::Broadcast);
    for ids in [vec![], vec![-1], vec![0], vec![ID, ID], (1..=101).collect()] {
        assert!(chat.delete_channel_messages(ids, None).await.is_err());
    }
    for id in [-1, 0, 32] {
        assert!(chat.read_channel_through(id).await.is_err());
        assert!(chat.clear_channel_history(id, ForMe, None).await.is_err());
    }
    assert!(chat.local_message(32).await.unwrap().messages[0].is_none());
    assert_eq!(chat.local_messages(10).await.unwrap().messages.len(), 3);
    assert!(c
        .channels()
        .get_channel_messages(Default::default())
        .await
        .is_err());
    assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert!(calls.is_empty());
    for success in [false, true] {
        let mut work = Box::pin(chat.read_channel_through(ID));
        let request = p::ReadChannelHistoryRequest {
            channel_id: 7,
            max_id: ID,
        };
        reply(
            held(&mut calls, &mut work, ch::READ_CHANNEL_HISTORY, request).await,
            p::ReadChannelHistoryResponse {
                success,
                updates: vec![],
            },
        );
        assert_eq!(work.await.unwrap(), success);
        let state = chat.local_read_state().await.unwrap();
        assert!(state.read_inbox_max_id.is_none());
        let job = db.next_unread_repair(OWNER, &deployment, 0).unwrap();
        assert_eq!(job.unwrap().request().target, ROOM);
    }
    for (scope, all) in [(ForMe, false), (ForEveryone, true)] {
        let mut work = Box::pin(chat.clear_channel_history(30, scope, None));
        let request = p::DeleteChannelHistoryRequest {
            channel_id: 7,
            max_id: 30,
            for_everyone: Some(all),
        };
        reply(
            held(&mut calls, &mut work, ch::DELETE_CHANNEL_HISTORY, request).await,
            p::DeleteChannelHistoryResponse {
                success: all,
                updates: vec![],
            },
        );
        assert_eq!(work.await.unwrap(), all);
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
    }
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn affected_count_is_not_identity_and_withdrawals_survive_invalid_receipts() {
    for n in [None, Some(-1), Some(101), Some(0), Some(1), Some(100)] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let ids: Vec<_> = (1..100).chain([ID]).collect();
        let mut work = Box::pin(chat.delete_channel_messages(ids.clone(), None));
        let tx = held(
            &mut calls,
            &mut work,
            ch::DELETE_CHANNEL_MESSAGES,
            delete(ids),
        )
        .await;
        let count_only = matches!(n, Some(0 | 100));
        reply(
            tx,
            p::DeleteChannelMessagesResponse {
                affected: n.map(|deleted_count| p::DeleteMessagesResponse {
                    deleted_count,
                    updates: if count_only {
                        vec![]
                    } else {
                        vec![removed(ID)]
                    },
                }),
                updates: if count_only {
                    vec![]
                } else {
                    vec![removed(9), removed(0)]
                },
            },
        );
        let result = work.await;
        match n {
            Some(v @ 0..=100) => assert_eq!(result.unwrap(), v as u32),
            _ => assert!(matches!(result, Err(TinkleError::Codec(_)))),
        }
        let expected = if count_only {
            vec![9, 30, ID]
        } else if n.is_none() {
            vec![30, ID]
        } else {
            vec![30]
        };
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), expected);
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn compatibility_reply_routes_both_lists_without_rewriting_the_receipt() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db);
    let (c, host, mut calls) = connect(db.clone()).await;
    let request = delete(vec![ID, 9]);
    let api = c.channels();
    let mut work = Box::pin(api.delete_channel_messages(request.clone()));
    let response = p::DeleteChannelMessagesResponse {
        affected: Some(p::DeleteMessagesResponse {
            deleted_count: 2,
            updates: vec![removed(9)],
        }),
        updates: vec![removed(ID)],
    };
    reply(
        held(&mut calls, &mut work, ch::DELETE_CHANNEL_MESSAGES, request).await,
        response.clone(),
    );
    assert_eq!(work.await.unwrap(), response);
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [30]);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn contradictory_channel_receipts_cannot_confirm_a_mutation() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    for wire in [
        vec![10, 0, 10, 0],
        vec![10, 4, 8, 2, 8, 1],
        vec![10, 6, 8, 0x81, 0x80, 0x80, 0x80, 0x10],
    ] {
        let mut work = Box::pin(chat.delete_channel_messages(vec![9], None));
        held(
            &mut calls,
            &mut work,
            ch::DELETE_CHANNEL_MESSAGES,
            delete(vec![9]),
        )
        .await
        .send(Outcome::Payload(wire))
        .unwrap();
        assert!(matches!(work.await, Err(TinkleError::Codec(_))));
    }
    let mut work = Box::pin(chat.read_channel_through(ID));
    let request = p::ReadChannelHistoryRequest {
        channel_id: 7,
        max_id: ID,
    };
    held(&mut calls, &mut work, ch::READ_CHANNEL_HISTORY, request)
        .await
        .send(Outcome::Payload(vec![8, 2]))
        .unwrap();
    assert!(matches!(work.await, Err(TinkleError::Codec(_))));
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn cancellation_denial_and_replacement_fence_late_effects() {
    for action in ["cancel", "drop", "denied", "wipe", "owner", "session"] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let deployment = c.recipient_deployment().await.unwrap();
        let pending = || {
            db.next_channel_repair(OWNER, &deployment, 0)
                .unwrap()
                .is_some()
        };
        let early = CancelToken::new();
        early.cancel();
        assert!(chat
            .clear_channel_history(ID, ForEveryone, Some(early))
            .await
            .is_err());
        assert!(!pending());
        let token = CancelToken::new();
        let mut work = Box::pin(chat.delete_channel_messages(vec![ID], Some(token.clone())));
        let tx = held(
            &mut calls,
            &mut work,
            ch::DELETE_CHANNEL_MESSAGES,
            delete(vec![ID]),
        )
        .await;
        assert!(pending());
        let late = p::DeleteChannelMessagesResponse {
            affected: Some(Default::default()),
            updates: vec![removed(ID)],
        };
        match action {
            "drop" => drop(work),
            "cancel" => {
                token.cancel();
                assert_eq!(work.await.unwrap_err().code(), ErrorCode::Cancelled);
            }
            "denied" => {
                tx.send(Outcome::Error(RpcError {
                    code: ErrorCode::PermissionDenied as i32,
                    message: "private diagnostic".into(),
                }))
                .unwrap();
                let e = work.await.unwrap_err();
                assert_eq!(e.code(), ErrorCode::PermissionDenied);
                assert!(!e.to_string().contains("private diagnostic"));
            }
            _ => {
                match action {
                    "wipe" => db.clear_principal(OWNER).unwrap(),
                    "owner" => {
                        c.set_principal_user_id(43).await;
                        c.set_principal_user_id(42).await;
                    }
                    _ => c.replace_trust_source(source()).await.unwrap(),
                }
                let _ = tx.send(Outcome::Payload(late.encode_to_vec()));
                assert!(timeout(WAIT, work).await.unwrap().is_err());
            }
        }
        c.close().await;
        host.close().await;
        assert_eq!(pending(), action != "wipe");
        if action != "wipe" {
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
        }
        assert!(db.cached_message_ids("user:43", ROOM).unwrap().is_empty());
        assert!(calls.is_empty());
    }
}

// Ordinary supervision may also consume the independent target and marker queues.
async fn exact(calls: &mut Calls, ids: &[i64]) -> oneshot::Sender<Outcome> {
    timeout(WAIT, async {
        loop {
            let (req, tx) = calls.recv().await.unwrap();
            match req.method.as_str() {
                ch::GET_CHANNEL_MESSAGES => {
                    let get = p::GetChannelMessagesRequest::decode(&*req.payload).unwrap();
                    assert_eq!(get.channel_id, 7);
                    assert_eq!(get.message_ids, ids);
                    return tx;
                }
                rpc::GET_DIALOGS => reply(tx, p::GetDialogsResponse::default()),
                method => answer_history(method, tx),
            }
        }
    })
    .await
    .unwrap()
}

fn answer_history(method: &str, tx: oneshot::Sender<Outcome>) {
    match method {
        rpc::GET_HISTORY => reply(
            tx,
            p::GetHistoryResponse {
                more_available: Some(false),
                ..Default::default()
            },
        ),
        rpc::LIST_MESSAGE_CHANGES => reply(
            tx,
            p::ListMessageChangesResponse {
                more_available: Some(false),
                ..Default::default()
            },
        ),
        _ => panic!("unexpected dispatch: {method}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ambiguous_delete_reopens_as_exact_reads_not_command_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    seed(&db);
    let (c, host, mut calls) = connect(db.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let ids = vec![ID, 9, 30];
    let mut work = Box::pin(chat.delete_channel_messages(ids.clone(), None));
    held(
        &mut calls,
        &mut work,
        ch::DELETE_CHANNEL_MESSAGES,
        delete(ids.clone()),
    )
    .await
    .send(Outcome::Error(RpcError {
        code: ErrorCode::Unavailable as i32,
        message: "uncertain".into(),
    }))
    .unwrap();
    assert_eq!(work.await.unwrap_err().code(), ErrorCode::Unavailable);
    c.close().await;
    host.close().await;
    drop((chat, db, c));
    let db = open();
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    assert_eq!(chat.local_messages(10).await.unwrap().messages.len(), 3);
    assert!(calls.is_empty());
    let sub = c.subscribe_chat_revisions(42).await.unwrap();
    let initial = sub.next().await.unwrap().unwrap();
    c.start(vec![]).await.unwrap();
    let tx = exact(&mut calls, &ids).await;
    let mut newer = message(9, 3);
    newer.body_revision = Some(3);
    newer.message = "newer".into();
    let mut hidden = message(ID, 1);
    hidden.ttl_period = 10;
    hidden.body_revision = Some(5);
    reply(
        tx,
        p::GetChannelMessagesResponse {
            messages: vec![newer, hidden],
        },
    );
    timeout(WAIT, async {
        while db
            .next_channel_repair(OWNER, &deployment, 0)
            .unwrap()
            .is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(sub.next().await.unwrap().unwrap().revision > initial.revision);
    let page = chat.local_messages_by_id(ids).await.unwrap();
    assert!(page.messages[0].is_none() && page.messages[2].is_none());
    assert_eq!(page.messages[1].as_ref().unwrap().text, "newer");
    c.close().await;
    host.close().await;
    // Omission withdrew a cached revision, not its identity. The stronger TTL floor remains.
    let bodies = [message(30, 2), message(ID, 1)];
    let ops = history_ops(42, canonical(ROOM).unwrap(), ROOM, &bodies, &[], &[]).unwrap();
    let proof = db.capture_message_scope(OWNER, ROOM).unwrap();
    db.hydrate_messages_fenced(OWNER, ROOM, &ops, &proof)
        .unwrap();
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30]);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
}

#[tokio::test]
async fn denied_exact_read_withdraws_only_the_requested_cached_revision() {
    for code in [ErrorCode::NotFound, ErrorCode::PermissionDenied] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let scope = c.recipient_deployment().await.unwrap();
        db.capture_dialog_scope(OWNER)
            .unwrap()
            .reserve_channel_reads(&db, &scope, ROOM, &[ID], true, || true)
            .unwrap();
        c.start(vec![]).await.unwrap();
        exact(&mut calls, &[ID])
            .await
            .send(Outcome::Error(RpcError {
                code: code as i32,
                message: "untrusted".into(),
            }))
            .unwrap();
        timeout(WAIT, async {
            while db.cached_message_ids(OWNER, ROOM).unwrap().contains(&ID) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30]);
        assert!(db.next_channel_repair(OWNER, &scope, 0).unwrap().is_none());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn live_hint_does_not_authorize_a_foreign_or_duplicate_body() {
    for bad in [body(ID, 1), message(1, 4), message(9, 3)] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let scope = c.recipient_deployment().await.unwrap();
        for id in [9, ID] {
            let hint = p::MessageChanged {
                target: Some(canonical(ROOM).unwrap()),
                message_id: id,
                body_revision: 3,
                change_kind: p::TargetChangeKind::Edited as i32,
                ..Default::default()
            };
            host.host
                .notify(
                    prost_types::Any {
                        type_url: "type.googleapis.com/tinkle.v1.MessageChanged".into(),
                        value: hint.encode_to_vec(),
                    }
                    .encode_to_vec(),
                )
                .await
                .unwrap();
        }
        let selected = || db.next_channel_repair(OWNER, &scope, 0).unwrap();
        timeout(WAIT, async {
            while !selected().is_some_and(|job| job.ids() == [9, ID]) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(calls.is_empty());
        c.start(vec![]).await.unwrap();
        let tx = exact(&mut calls, &[9, ID]).await;
        let mut first = message(9, 3);
        first.body_revision = Some(4);
        first.message = "uncommitted".into();
        reply(
            tx,
            p::GetChannelMessagesResponse {
                messages: vec![first, bad],
            },
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(selected().unwrap().ids(), [9, ID]);
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let page = chat.local_message(9).await.unwrap();
        assert_eq!(page.messages[0].as_ref().unwrap().body_revision, Some(2));
        c.close().await;
        host.close().await;
    }
}
