use super::*;
use crate::session_review_tests::mutation_response::{joined, message as field, scalar};

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

#[tokio::test]
async fn false_and_invalid_replies_withdraw_activity_in_both_envelopes() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db);
    let (c, host, mut calls) = connect(db).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let other = c.chat(ChatId::Room(8)).unwrap();
    let third = c.chat(ChatId::Room(9)).unwrap();
    let observed = chat.observe_activity().await.unwrap();
    assert!(observed.next().await.unwrap().is_some());
    let mut read = Box::pin(chat.read_channel_through(ID));
    let request = p::ReadChannelHistoryRequest {
        channel_id: 7,
        max_id: ID,
    };
    reply(
        held(&mut calls, &mut read, ch::READ_CHANNEL_HISTORY, request).await,
        p::ReadChannelHistoryResponse {
            success: false,
            updates: vec![update(Change::ChatRemoved(p::ChatRemoved { chat_id: 7 }))],
        },
    );
    assert!(!read.await.unwrap());
    assert!(timeout(WAIT, observed.next())
        .await
        .unwrap()
        .unwrap()
        .is_none());
    assert!(other.observe_activity().await.is_ok());
    assert!(third.observe_activity().await.is_ok());
    let mut work = Box::pin(chat.delete_channel_messages(vec![9], None));
    let tx = held(
        &mut calls,
        &mut work,
        ch::DELETE_CHANNEL_MESSAGES,
        delete(vec![9]),
    )
    .await;
    reply(
        tx,
        p::DeleteChannelMessagesResponse {
            affected: Some(p::DeleteMessagesResponse {
                deleted_count: 2,
                updates: vec![update(Change::ChatMembersChanged(p::ChatMembersChanged {
                    chat_id: 8,
                    user_ids: vec![42],
                }))],
            }),
            updates: vec![update(Change::ChatMemberPermissionsChanged(
                p::ChatMemberPermissionsChanged {
                    chat_id: 9,
                    user_id: 42,
                },
            ))],
        },
    );
    assert!(matches!(work.await, Err(TinkleError::Codec(_))));
    assert!(other.observe_activity().await.is_err());
    assert!(third.observe_activity().await.is_err());
    let direct = c.chat(ChatId::User(7)).unwrap();
    assert!(direct.observe_activity().await.is_ok());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn domain_privacy_withdraws_only_on_the_original_generation() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, _) = connect(db).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let observed = chat.observe_activity().await.unwrap();
    let socket = c.session_generation().unwrap();
    let caller = c.for_session_generation(socket.clone());
    let hint = update(Change::TypingChanged(p::TypingChanged {
        target: Some(canonical(KEY).unwrap()),
        actor_id: 7,
        action: p::TypingAction::Typing as i32,
        expires_at: Some((std::time::SystemTime::now() + WAIT).into()),
        thread_root_id: None,
    }));
    assert!(caller.live_activity(&socket, &hint).await);
    let changes = [update(Change::PrivacyChanged(p::PrivacyChanged {
        kind: p::PrivacyKind::Presence as i32,
    }))];
    let stale = crate::liveness::LiveGeneration::new(true, socket.source_revision);
    let stale_caller = c.for_session_generation(stale.clone());
    assert!(
        crate::service_catalog::route_domain_hints(&stale_caller, &stale, &changes)
            .await
            .is_err()
    );
    assert_eq!(observed.next().await.unwrap().unwrap().activities.len(), 1);
    crate::service_catalog::route_domain_hints(&caller, &socket, &changes)
        .await
        .unwrap();
    let next = timeout(WAIT, observed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(next.activities.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn bad_count_salvages_only_independently_framed_withdrawals() {
    for (compat, count) in [
        (false, joined([scalar(1, 1), scalar(1, 0)])),
        (false, scalar(1, 1 << 32)),
        (true, scalar(1, 1 << 32)),
    ] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let request = delete(vec![ID, 9]);
        let mut work = Box::pin(async {
            if compat {
                c.channels()
                    .delete_channel_messages(request.clone())
                    .await
                    .map(|_| ())
            } else {
                chat.delete_channel_messages(vec![ID, 9], None)
                    .await
                    .map(|_| ())
            }
        });
        let tx = held(
            &mut calls,
            &mut work,
            ch::DELETE_CHANNEL_MESSAGES,
            request.clone(),
        )
        .await;
        let positive = update(Change::MessageAdded(p::MessageAdded {
            message: Some(message(77, 4)),
        }));
        let lost = update(Change::ChatRemoved(p::ChatRemoved { chat_id: 7 }));
        let ambiguous = if compat {
            joined([removed(30).encode_to_vec(), removed(30).encode_to_vec()])
        } else {
            Vec::new()
        };
        let nested = joined([
            count,
            field(2, removed(9).encode_to_vec()),
            field(2, lost.encode_to_vec()),
            field(2, positive.encode_to_vec()),
        ]);
        tx.send(Outcome::Payload(joined([
            field(1, nested),
            field(2, ambiguous),
            field(2, removed(ID).encode_to_vec()),
        ])))
        .unwrap();
        assert!(matches!(work.await, Err(TinkleError::Codec(_))));
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [30]);
        assert!(chat.observe_activity().await.is_err());
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
        c.close().await;
        host.close().await;
    }
}

#[test]
fn ambiguous_affected_or_nested_target_cannot_authorize_a_removal() {
    use crate::service_catalog::mutation_response::channel_negatives;
    let nested = field(1, field(2, removed(9).encode_to_vec()));
    let outer = field(2, removed(ID).encode_to_vec());
    let duplicate = joined([nested.clone(), nested, outer.clone()]);
    let target = joined([scalar(1, 7), scalar(2, 7)]);
    let removal = joined([scalar(1, 9), scalar(2, 1)]);
    let ambiguous = field(3, joined([field(1, target), field(2, removal)]));
    let bad_target = joined([field(1, field(2, ambiguous)), outer]);
    for wire in [duplicate, bad_target] {
        assert_eq!(
            channel_negatives(ch::DELETE_CHANNEL_MESSAGES, &wire),
            [removed(ID)]
        );
    }
}

#[tokio::test]
async fn absent_negative_fences_hydration_before_and_after_commit() {
    for denied in [false, true] {
        for before in [false, true] {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            seed(&db);
            let (c, host, mut calls) = connect(db.clone()).await;
            let scope = c.recipient_deployment().await.unwrap();
            db.capture_dialog_scope(OWNER)
                .unwrap()
                .reserve_channel_reads(&db, &scope, ROOM, &[77], true, || true)
                .unwrap();
            let proof = db.capture_message_scope(OWNER, ROOM).unwrap();
            let target = canonical(ROOM).unwrap();
            let ops = history_ops(42, target, ROOM, &[message(77, 4)], &[], &[]).unwrap();
            c.start(vec![]).await.unwrap();
            let tx = exact(&mut calls, &[77]).await;
            if before {
                db.hydrate_messages_fenced(OWNER, ROOM, &ops, &proof)
                    .unwrap();
            }
            if denied {
                tx.send(Outcome::Error(RpcError {
                    code: ErrorCode::NotFound as i32,
                    message: String::new(),
                }))
                .unwrap();
            } else {
                reply(tx, p::GetChannelMessagesResponse::default());
            }
            timeout(WAIT, async {
                while db.next_channel_repair(OWNER, &scope, 0).unwrap().is_some() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            assert!(db
                .hydrate_messages_fenced(OWNER, ROOM, &ops, &proof)
                .is_err());
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
            let fresh = db.capture_message_scope(OWNER, ROOM).unwrap();
            db.hydrate_messages_fenced(OWNER, ROOM, &ops, &fresh)
                .unwrap();
            assert!(db.cached_message_ids(OWNER, ROOM).unwrap().contains(&77));
            c.close().await;
            host.close().await;
        }
    }
}

#[test]
fn omission_preserves_a_newer_revision_than_the_selected_copy() {
    let db = Storage::open_in_memory().unwrap();
    seed(&db);
    db.capture_dialog_scope(OWNER)
        .unwrap()
        .reserve_channel_reads(&db, "a", ROOM, &[ID], true, || true)
        .unwrap();
    let job = db.next_channel_repair(OWNER, "a", 0).unwrap().unwrap();
    let mut newer = message(ID, 1);
    newer.body_revision = Some(3);
    let ops = history_ops(42, canonical(ROOM).unwrap(), ROOM, &[newer], &[], &[]).unwrap();
    let proof = db.capture_message_scope(OWNER, ROOM).unwrap();
    db.hydrate_messages_fenced(OWNER, ROOM, &ops, &proof)
        .unwrap();
    job.finish(&db, Some(CacheOps::default()), || true).unwrap();
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
}

#[tokio::test]
async fn unknown_rooms_survive_reopen_but_confirmed_groups_retire() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, host, mut calls) = connect(db.clone()).await;
    let scope = c.recipient_deployment().await.unwrap();
    for (chat_id, embedded, kind) in [(8, 8, 0), (9, 7, 1), (10, 10, 99), (11, 11, 1), (7, 7, 2)] {
        let proto = p::Chat {
            chat_id: embedded,
            chat_type: kind,
            ..Default::default()
        };
        db.upsert_chat(
            OWNER,
            &ChatRow {
                chat_id,
                proto: proto.encode_to_vec(),
            },
        )
        .unwrap();
        let target = format!("target:room:{chat_id}");
        db.capture_dialog_scope(OWNER)
            .unwrap()
            .reserve_channel_reads(&db, &scope, &target, &[ID], true, || true)
            .unwrap();
    }
    c.start(vec![]).await.unwrap();
    timeout(WAIT, async {
        loop {
            let (req, tx) = calls.recv().await.unwrap();
            match req.method.as_str() {
                rpc::GET_MESSAGES => {
                    let request = p::GetMessagesRequest::decode(&*req.payload).unwrap();
                    assert_eq!(request.target, Some(canonical("target:room:11").unwrap()));
                    assert_eq!(request.message_ids, [ID]);
                    reply(tx, p::GetMessagesResponse::default());
                    break;
                }
                rpc::GET_DIALOGS => reply(tx, p::GetDialogsResponse::default()),
                other => answer_history(other, tx),
            }
        }
    })
    .await
    .unwrap();
    // The last room's request proves every earlier selector had a supervisor turn.
    let held = exact(&mut calls, &[ID]).await;
    c.close().await;
    drop(held);
    host.close().await;
    drop((c, db));
    let db = open();
    let mut after = 0;
    for expected in [8, 9, 10, 7] {
        let job = db
            .next_channel_repair(OWNER, &scope, after)
            .unwrap()
            .unwrap();
        assert_eq!(job.room().chat_id, expected);
        assert_eq!(job.ids(), [ID]);
        after = job.serial();
    }
}

#[tokio::test]
async fn clear_rechecks_the_cached_prefix_in_bounded_batches_across_restart() {
    for lost in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        room(&db, p::ChatType::Channel);
        let bodies: Vec<_> = (1..=106).map(|seq| message(ID - seq, seq)).collect();
        let target = canonical(ROOM).unwrap();
        let ops = history_ops(42, target, ROOM, &bodies, &[], &[]).unwrap();
        db.apply_journal_page_fenced(OWNER, ROOM, &ops, 71, 0)
            .unwrap();
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let max_id = ID - 105;
        let mut work = Box::pin(chat.clear_channel_history(max_id, ForMe, None));
        let req = p::DeleteChannelHistoryRequest {
            channel_id: 7,
            max_id,
            for_everyone: Some(false),
        };
        let tx = held(&mut calls, &mut work, ch::DELETE_CHANNEL_HISTORY, req).await;
        if lost {
            tx.send(Outcome::Error(RpcError {
                code: ErrorCode::Unavailable as i32,
                message: String::new(),
            }))
            .unwrap();
            assert_eq!(work.await.unwrap_err().code(), ErrorCode::Unavailable);
        } else {
            reply(
                tx,
                p::DeleteChannelHistoryResponse {
                    success: true,
                    updates: vec![],
                },
            );
            assert!(work.await.unwrap());
        }
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap().len(), 106);
        let ids: Vec<_> = bodies.iter().map(|m| m.message_id).collect();
        c.start(vec![]).await.unwrap();
        let tx = exact(&mut calls, &ids[..100]).await;
        reply(
            tx,
            p::GetChannelMessagesResponse {
                messages: vec![bodies[0].clone()],
            },
        );
        let pending = exact(&mut calls, &ids[100..105]).await;
        c.close().await;
        drop(pending);
        host.close().await;
        drop((chat, c, db));
        let db = open();
        let (c, host, mut calls) = connect(db.clone()).await;
        c.start(vec![]).await.unwrap();
        let tx = exact(&mut calls, &ids[100..105]).await;
        reply(tx, p::GetChannelMessagesResponse::default());
        timeout(WAIT, async {
            while db.cached_message_ids(OWNER, ROOM).unwrap().len() > 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            db.cached_message_ids(OWNER, ROOM).unwrap(),
            [ID - 106, ID - 1]
        );
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
        c.close().await;
        host.close().await;
    }
}
