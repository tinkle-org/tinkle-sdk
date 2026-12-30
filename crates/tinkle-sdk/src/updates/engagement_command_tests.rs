use super::*;
use crate::session_review_tests::mutation_response::{joined, message as field, scalar};

#[path = "engagement_delivery_tests.rs"]
mod delivery;

fn retained(sql: &rusqlite::Connection) -> Vec<u8> {
    assert_eq!(count(sql, "community_intent_v1"), 1);
    sql.query_row(
        "SELECT body FROM community_intent_v1 WHERE principal='user:42' AND slot='reaction/target:room:7/1'",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

fn plain(revision: i64) -> p::Message {
    let mut m = reacted(revision);
    m.reactions.as_mut().unwrap().results.truncate(1);
    m
}

#[tokio::test]
async fn reaction_count_cannot_narrow_in_receipt_or_sibling() {
    for sibling in [false, true] {
        run(async |client, _, _, db, sql, calls| {
            let target = body(1, 1).target.unwrap();
            let send = client.set_message_reaction(42, target, 1, Some("⭐".into()), false);
            let (result, ()) = tokio::join!(send, async {
                let (r, tx) = calls.0.recv().await.unwrap();
                assert_eq!(r.method, rpc::SEND_REACTION);
                let count = joined([
                    field(1, choice(0, None).encode_to_vec()),
                    scalar(2, 4_294_967_297),
                    scalar(3, 1),
                ]);
                let mut wide = body(1, 2).encode_to_vec();
                wide.extend(field(10, joined([scalar(1, 1), field(2, count)])));
                let mut wire = if sibling {
                    joined([
                        field(1, plain(2).encode_to_vec()),
                        field(4, field(7, field(1, wide))),
                    ])
                } else {
                    field(1, wide)
                };
                wire.extend(field(4, field(27, field(1, scalar(1, 7)))));
                tx.send(Outcome::Payload(wire)).unwrap();
            });
            assert!(matches!(result, Err(SendError::Rpc(TinkleError::Codec(_)))));
            assert_eq!(count(sql, "community_intent_v1"), 1);
            assert!(!db.stream_state(USER, "target:user:7").unwrap().valid);
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        })
        .await;
    }
}

#[tokio::test]
async fn rejected_choice_keeps_withdrawals_not_positive_siblings() {
    for cached in [false, true] {
        run(async |client, reader, pass, db, sql, calls| {
            if cached {
                put(db, &body(1, 1));
            }
            put(db, &body(3, 1));
            db.save_journal(USER, ROOM, 71).unwrap();
            let target = body(1, 1).target;
            let send = client.set_message_reaction(42, target.unwrap(), 1, None, false);
            let (result, original) = tokio::join!(send, async {
                let (r, tx) = calls.0.recv().await.unwrap();
                assert_eq!(r.method, rpc::SEND_REACTION);
                let removed = Change::MessagesRemoved(p::MessagesRemoved {
                    target,
                    removals: vec![p::MessageRemoval {
                        message_id: 3,
                        scope: 1,
                        message_revision: None,
                    }],
                });
                let changes = [
                    reaction_update(plain(3)),
                    removed,
                    Change::ConversationAccessChanged(p::ConversationAccessChanged {
                        target: Some(parse_target_key("target:user:7").unwrap()),
                    }),
                ];
                let response = p::SendReactionResponse {
                    message: Some(plain(2)),
                    updates: changes
                        .into_iter()
                        .map(|change| p::Update {
                            change: Some(change),
                        })
                        .collect(),
                    ..Default::default()
                };
                tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
                r.payload
            });
            assert!(matches!(result, Err(SendError::Conflict)));
            assert!(retained(sql) == original);
            assert!(!db.stream_state(USER, "target:user:7").unwrap().valid);
            let expected = if cached { vec![1] } else { vec![] };
            assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), expected);
            let chat = client.chat(ChatId::Room(7)).unwrap();
            assert!(chat.local_reactions(1).await.unwrap().results.is_none());
            assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(71));
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
        })
        .await;
    }
}

#[tokio::test]
async fn sqlite_denial_cached_reaction() {
    held_sqlite_reaction(true, false).await;
}

#[tokio::test]
async fn sqlite_denial_uncached_reaction() {
    held_sqlite_reaction(false, false).await;
}

#[tokio::test]
async fn sqlite_drop_cached_reaction() {
    held_sqlite_reaction(true, true).await;
}

#[tokio::test]
async fn sqlite_drop_uncached_reaction() {
    held_sqlite_reaction(false, true).await;
}

async fn held_sqlite_reaction(cached: bool, cancel: bool) {
    run(async |client, _, _, db, sql, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let target = body(1, 1).target.unwrap();
        if cached {
            put(db, &body(1, 1));
        }
        let mut work = Box::pin(async {
            if cached {
                chat.replace_reactions(1, replacements(), true, true).await
            } else {
                client
                    .set_message_reaction(42, target, 1, Some("⭐".into()), true)
                    .await
            }
        });
        let (r, tx) = tokio::select! {
            result = &mut work => panic!("early completion: {result:?}"),
            call = calls.0.recv() => call.unwrap(),
        };
        assert_eq!(r.method, rpc::SEND_REACTION);
        let socket = client.session_generation().unwrap();
        sql.execute_batch("BEGIN IMMEDIATE").unwrap();
        let response = p::SendReactionResponse {
            message: Some(if cached { reacted(2) } else { plain(2) }),
            updates: vec![p::Update {
                change: Some(Change::MessageAdded(p::MessageAdded {
                    message: Some(body(3, 1)),
                })),
            }],
            ..Default::default()
        };
        tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
        // Wait for both lifecycle gates and the SDK connection, not just dispatch.
        while client.checkpoint_save.try_lock().is_ok()
            || db.try_capture_live_message_scope(USER).unwrap().is_some()
        {
            assert!(futures_util::poll!(&mut work).is_pending());
            tokio::task::yield_now().await;
        }
        assert!(client.session_state.active_on(&socket));
        assert!(retained(sql) == r.payload);
        if cancel {
            drop(work);
            sql.execute_batch("ROLLBACK").unwrap();
            // Dropping the waiter does not join the blocking storage worker.
            drop(client.checkpoint_save.lock().await);
            drop(socket.engagement_dispatch.write().await);
        } else {
            client.session_state.denial(socket);
            sql.execute_batch("ROLLBACK").unwrap();
            assert!(matches!(work.await, Err(SendError::ScopeChanged)));
        }
        assert!(retained(sql) == r.payload);
        let snapshot = db.capture_search_snapshot(USER).unwrap();
        let stored = db.search_reference(&snapshot, ROOM, 1).unwrap();
        assert!(stored == cached.then(|| body(1, 1).encode_to_vec()));
        assert!(db.search_reference(&snapshot, ROOM, 3).unwrap().is_none());
        assert_eq!(count(sql, "engagement_refresh_v1"), 2);
        assert!(calls.0.is_empty());
    })
    .await;
}

#[tokio::test]
async fn denial_while_reaction_settlement_waits_preserves_intent() {
    for cached in [false, true] {
        run(async |client, _, _, db, sql, calls| {
            if cached {
                put(db, &body(1, 1));
            }
            let target = body(1, 1).target.unwrap();
            let mut work =
                Box::pin(client.set_message_reaction(42, target, 1, Some("⭐".into()), false));
            let (r, tx) = tokio::select! {
                result = &mut work => panic!("early completion: {result:?}"),
                call = calls.0.recv() => call.unwrap(),
            };
            assert_eq!(r.method, rpc::SEND_REACTION);
            let gate = client.checkpoint_save.lock().await;
            let response = p::SendReactionResponse {
                message: Some(plain(2)),
                ..Default::default()
            };
            tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
            // Scope::store holds the connection gate while waiting for checkpoint_save.
            while client.connect_lock.lock.try_lock().is_ok() {
                assert!(futures_util::poll!(&mut work).is_pending());
                tokio::task::yield_now().await;
            }
            let socket = client.session_generation().unwrap();
            assert!(client.session_state.active_on(&socket));
            client.session_state.denial(socket);
            drop(gate);
            let result = work.await;
            assert!(retained(sql) == r.payload);
            assert!(matches!(result, Err(SendError::ScopeChanged)));
            let snapshot = db.capture_search_snapshot(USER).unwrap();
            let stored = db.search_reference(&snapshot, ROOM, 1).unwrap();
            assert!(stored == cached.then(|| body(1, 1).encode_to_vec()));
        })
        .await;
    }
}

#[tokio::test]
async fn uncached_reaction_reserves_recents_without_granting_a_local_body() {
    run(async |client, reader, pass, db, sql, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let target = body(1, 1).target.unwrap();
        let legacy = || client.set_message_reaction(42, target, 1, Some("⭐".into()), true);
        assert!(matches!(
            chat.replace_reactions(1, replacements(), false, true).await,
            Err(SendError::NotFound)
        ));
        assert_eq!(count(sql, "community_intent_v1"), 0);
        sql.execute_batch(
            "CREATE TRIGGER refuse_recents BEFORE INSERT ON engagement_refresh_v1
             BEGIN SELECT RAISE(ABORT,'blocked'); END;",
        )
        .unwrap();
        assert!(matches!(legacy().await, Err(SendError::Storage)));
        assert!(calls.0.is_empty());
        let original = retained(sql);
        sql.execute_batch("DROP TRIGGER refuse_recents").unwrap();
        let deployment = client.recipient_deployment().await.unwrap();
        let (result, ()) = tokio::join!(legacy(), async {
            let (r, tx) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::SEND_REACTION);
            assert!(r.payload == original);
            let job = db.next_engagement_refresh(USER, &deployment, 0).unwrap().unwrap();
            assert!(job.target.is_empty() && job.message_id == 0);
            tx.send(Outcome::Error(RpcError {
                code: 14,
                message: "private diagnostic".into(),
            }))
            .unwrap();
        });
        assert!(matches!(result, Err(SendError::Rpc(e))
            if e.code() == crate::ErrorCode::Unavailable && !e.to_string().contains("private diagnostic")));
        assert!(retained(sql) == original);
        assert_eq!(count(sql, "engagement_refresh_v1"), 2);
        let job = db.next_engagement_refresh(USER, &deployment, 0).unwrap().unwrap();
        let exact = db.next_engagement_refresh(USER, &deployment, job.serial).unwrap().unwrap();
        assert!(exact.force_reactions && exact.target == ROOM && exact.message_id == 1);
        reader.refresh_engagement(42, &deployment, exact).await.unwrap();
        assert!(calls.0.is_empty());
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
    })
    .await;
}

#[tokio::test]
async fn uncached_reaction_repair_requires_visible_body() {
    run(async |client, reader, pass, db, sql, calls| {
        let target = body(1, 1).target;
        let deployment = client.recipient_deployment().await.unwrap();
        let send = client.set_message_reaction(42, target.unwrap(), 1, None, false);
        let (result, original) = tokio::join!(send, async {
            let (r, tx) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::SEND_REACTION);
            let request = p::SendReactionRequest::decode(&*r.payload).unwrap();
            assert_eq!((request.target, request.message_id), (target, 1));
            assert!(request.reactions.is_empty() && request.save_to_recents.is_none());
            let response = p::SendReactionResponse {
                message: Some(plain(2)), // The caller's choice is still present.
                ..Default::default()
            };
            tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
            r.payload
        });
        assert!(matches!(result, Err(SendError::Conflict)));
        assert!(retained(sql) == original);
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        assert_eq!(count(sql, "engagement_refresh_v1"), 1);
        let job = db
            .next_engagement_refresh(USER, &deployment, 0)
            .unwrap()
            .unwrap();
        assert!(job.force_reactions && job.target == ROOM && job.message_id == 1);
        // A separate disclosure, not the command or its receipt, supplies access.
        put(db, &body(1, 1));
        let (result, ()) = tokio::join!(reader.refresh_engagement(42, &deployment, job), async {
            let (r, tx) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::GET_MESSAGES);
            let request = p::GetMessagesRequest {
                target,
                message_ids: vec![1],
            };
            assert!(r.payload == request.encode_to_vec());
            let response = p::GetMessagesResponse {
                messages: vec![plain(3)],
                ..Default::default()
            };
            tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
        });
        result.unwrap();
        let chat = client.chat(ChatId::Room(7)).unwrap();
        assert!(chat.local_reactions(1).await.unwrap().results.unwrap()[0].chosen);
        assert!(retained(sql) == original);
        assert_eq!(count(sql, "engagement_refresh_v1"), 0);
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
    })
    .await;
}

#[tokio::test]
async fn uncached_reaction_withdrawal_defeats_matching_choice() {
    run(async |client, _, _, db, sql, calls| {
        let target = body(1, 1).target;
        let send = client.set_message_reaction(42, target.unwrap(), 1, Some("⭐".into()), false);
        let (result, ()) = tokio::join!(send, async {
            let (r, tx) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::SEND_REACTION);
            let lost = Change::ConversationAccessChanged(p::ConversationAccessChanged { target });
            let response = p::SendReactionResponse {
                message: Some(plain(2)),
                updates: vec![p::Update { change: Some(lost) }],
                ..Default::default()
            };
            tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
        });
        assert!(matches!(result, Err(SendError::Conflict)));
        assert_eq!(count(sql, "community_intent_v1"), 1);
        assert!(!db.stream_state(USER, ROOM).unwrap().valid);
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    })
    .await;
}

#[tokio::test]
async fn alternating_reaction_writers_cannot_retire_an_unconfirmed_cached_choice() {
    for legacy_first in [true, false] {
        run(async |client, reader, pass, db, sql, calls| {
            put(db, &body(1, 1));
            let chat = client.chat(ChatId::Room(7)).unwrap();
            let target = body(1, 1).target.unwrap();
            let send = async |legacy: bool, save: bool| {
                if legacy {
                    client
                        .set_message_reaction(42, target, 1, Some("⭐".into()), save)
                        .await
                } else {
                    chat.replace_reactions(1, vec![replacements().remove(0)], false, save)
                        .await
                }
            };
            let mut first = Box::pin(send(legacy_first, true));
            let (r, tx) = tokio::select! {
                result = &mut first => panic!("no dispatch: {result:?}"),
                call = calls.0.recv() => call.unwrap(),
            };
            assert_eq!(r.method, rpc::SEND_REACTION);
            let original = retained(sql);
            let req = p::SendReactionRequest::decode(&*original).unwrap();
            assert!(crate::community::valid_operation_key(&req.operation_id));
            let expected = p::SendReactionRequest {
                target: Some(target),
                message_id: 1,
                reactions: vec![choice(0, None)],
                save_to_recents: Some(true),
                animate: None,
                operation_id: req.operation_id,
            };
            assert!(r.payload == original && original == expected.encode_to_vec());
            assert_eq!(count(sql, "engagement_dispatch_v1"), 1);
            assert!(matches!(
                send(!legacy_first, true).await,
                Err(SendError::Busy)
            ));
            drop(first);
            let response = |message| {
                let r = p::SendReactionResponse {
                    message: Some(message),
                    ..Default::default()
                };
                Outcome::Payload(r.encode_to_vec())
            };
            tx.send(response(plain(2))).unwrap();
            let g = client.session_generation().unwrap();
            drop(g.engagement_dispatch.write().await);
            assert_eq!(count(sql, "engagement_dispatch_v1"), 0);
            assert_eq!(count(sql, "engagement_refresh_v1"), 2);
            assert!(matches!(
                send(!legacy_first, false).await,
                Err(SendError::Conflict)
            ));
            assert!(calls.0.is_empty());
            assert!(chat.local_reactions(1).await.unwrap().results.is_none());
            for (i, reply) in [body(1, 2), reacted(2), plain(2)].into_iter().enumerate() {
                let (result, ()) = tokio::join!(send(!legacy_first, true), async {
                    let (r, tx) = calls.0.recv().await.unwrap();
                    assert_eq!(r.method, rpc::SEND_REACTION);
                    assert!(r.payload == original && retained(sql) == original);
                    tx.send(response(reply)).unwrap();
                });
                if i < 2 {
                    assert!(matches!(result, Err(SendError::Conflict)));
                    assert!(retained(sql) == original);
                    assert!(chat.local_reactions(1).await.unwrap().results.is_none());
                } else {
                    result.unwrap();
                }
            }
            assert_eq!(count(sql, "community_intent_v1"), 0);
            let choices = chat.local_reactions(1).await.unwrap().results.unwrap();
            assert_eq!(choices.len(), 1);
            assert!(choices[0].chosen && choices[0].choice == replacements()[0]);
            let recent = client.local_recent_reactions().await.unwrap();
            assert!(recent.choices.is_none());
            assert_eq!(count(sql, "engagement_refresh_v1"), 1);
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
        })
        .await;
    }
}

#[tokio::test]
async fn malformed_engagement_sibling_preserves_independent_withdrawals_not_the_receipt() {
    for (method, tag, legacy) in [
        (rpc::SEND_REACTION, 4, true),
        (rpc::SEND_REACTION, 4, false),
        (rpc::SEND_VOTE, 4, false),
        (rpc::CLOSE_POLL, 2, false),
    ] {
        run(async |client, reader, pass, db, sql, calls| {
            let chat = client.chat(ChatId::Room(7)).unwrap();
            let target = body(1, 1).target;
            put(db, &body(1, 1));
            put(db, &poll_body(1, false, &[], false));
            put(db, &body(3, 1));
            db.save_journal(USER, ROOM, 71).unwrap();
            db.save_journal(USER, "target:user:7", 18).unwrap();
            let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
            let command = async {
                match method {
                    rpc::SEND_REACTION if legacy => {
                        client
                            .set_message_reaction(42, target.unwrap(), 1, Some("⭐".into()), false)
                            .await
                    }
                    rpc::SEND_REACTION => {
                        chat.replace_reactions(1, replacements(), true, false).await
                    }
                    rpc::SEND_VOTE => {
                        chat.vote_poll(2, vec![poll.options[0].handle.clone()])
                            .await
                    }
                    rpc::CLOSE_POLL => chat.close_poll(2).await,
                    _ => unreachable!(),
                }
            };
            let (result, ()) = tokio::join!(command, async {
                let (r, tx) = calls.0.recv().await.unwrap();
                assert_eq!(r.method, method);
                let reply = match method {
                    rpc::SEND_REACTION => {
                        assert!(r.payload == retained(sql));
                        if legacy {
                            plain(2)
                        } else {
                            reacted(2)
                        }
                    }
                    rpc::SEND_VOTE => {
                        let expected = p::SendVoteRequest {
                            target,
                            message_id: 2,
                            options: vec![vec![255, 0].into()],
                        };
                        assert!(r.payload == expected.encode_to_vec());
                        poll_body(2, false, &[0], false)
                    }
                    _ => {
                        let expected = p::ClosePollRequest {
                            target,
                            message_id: 2,
                        };
                        assert!(r.payload == expected.encode_to_vec());
                        poll_body(2, false, &[], true)
                    }
                };
                let removed = |id| {
                    let item = field(2, joined([scalar(1, id), scalar(2, 1)]));
                    field(3, joined([field(1, target.unwrap().encode_to_vec()), item]))
                };
                let positive = p::Update {
                    change: Some(reaction_update(reacted(7))),
                };
                tx.send(Outcome::Payload(joined([
                    field(1, reply.encode_to_vec()),
                    field(tag, removed(3)),
                    field(tag, field(999, [])),
                    field(tag, joined([removed(1), removed(2)])),
                    field(tag, positive.encode_to_vec()),
                    field(tag, field(27, field(1, scalar(1, 7)))),
                ])))
                .unwrap();
            });
            assert!(matches!(result, Err(SendError::Rpc(TinkleError::Codec(_)))));
            assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), [1, 2]);
            assert!(!db.stream_state(USER, "target:user:7").unwrap().valid);
            assert!(db.stream_state(USER, ROOM).unwrap().valid);
            assert!(chat.local_reactions(1).await.unwrap().results.is_none());
            let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
            assert!(!poll.closed && poll.total_voters == Some(0));
            assert_eq!(
                count(sql, "community_intent_v1"),
                i64::from(method == rpc::SEND_REACTION)
            );
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
            assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(71));
        })
        .await;
    }
}
