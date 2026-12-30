use super::*;
use crate::session_review_tests::mutation_response::{joined, message as field, scalar};

#[path = "channel_delivery_tests.rs"]
mod delivery;

fn access() -> Vec<u8> {
    field(2, field(27, field(1, scalar(1, 7))))
}

#[tokio::test]
async fn compatibility_count_uses_distinct_ids_and_keeps_only_withdrawals_on_error() {
    for count in [Some(2), Some(-1), None, Some(0), Some(1)] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db);
        db.save_journal(OWNER, KEY, 41).unwrap();
        let (c, host, mut calls) = connect(db.clone()).await;
        let api = c.channels();
        let request = delete(vec![ID, ID]);
        let mut work = Box::pin(api.delete_channel_messages(request.clone()));
        let tx = held(&mut calls, &mut work, ch::DELETE_CHANNEL_MESSAGES, request).await;
        let valid = matches!(count, Some(0 | 1));
        let positive = p::Update {
            change: Some(Change::MessageAdded(p::MessageAdded {
                message: Some(message(77, 4)),
            })),
        };
        let lost = p::Update {
            change: Some(Change::ConversationAccessChanged(
                p::ConversationAccessChanged {
                    target: Some(canonical(KEY).unwrap()),
                },
            )),
        };
        let response = p::DeleteChannelMessagesResponse {
            affected: count.map(|deleted_count| p::DeleteMessagesResponse {
                deleted_count,
                updates: if valid {
                    vec![]
                } else {
                    vec![removed(9), lost]
                },
            }),
            updates: if valid {
                vec![]
            } else {
                vec![positive, removed(ID)]
            },
        };
        reply(tx, response.clone());
        let result = timeout(WAIT, work).await.unwrap();
        if valid {
            assert_eq!(result.unwrap(), response);
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
        } else {
            assert!(matches!(result, Err(TinkleError::Codec(_))), "{count:?}");
            let expected = if count.is_some() {
                vec![30]
            } else {
                vec![9, 30]
            };
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), expected);
        }
        assert_eq!(
            db.stream_state(OWNER, KEY).unwrap().valid,
            valid || count.is_none()
        );
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn compatibility_delete_fences_held_withdrawals() {
    for replace in [false, true] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db);
        let (c, host, mut calls) = connect(db.clone()).await;
        let api = c.channels();
        for bad in [delete(vec![]), delete(vec![0]), delete(vec![ID; 101])] {
            assert!(matches!(
                timeout(WAIT, api.delete_channel_messages(bad))
                    .await
                    .unwrap(),
                Err(TinkleError::Codec(_))
            ));
        }
        assert!(calls.is_empty());
        let request = delete(vec![ID]);
        let mut work = Box::pin(api.delete_channel_messages(request.clone()));
        let tx = held(&mut calls, &mut work, ch::DELETE_CHANNEL_MESSAGES, request).await;
        let late = p::DeleteChannelMessagesResponse {
            affected: Some(p::DeleteMessagesResponse {
                deleted_count: 2,
                updates: vec![removed(9)],
            }),
            updates: vec![removed(ID)],
        };
        let outcome = Outcome::Payload(late.encode_to_vec());
        if replace {
            c.replace_trust_source(source()).await.unwrap();
            c.set_principal_user_id(42).await;
            let _ = tx.send(outcome);
            assert!(timeout(WAIT, work).await.unwrap().is_err());
        } else {
            drop(work);
            let _ = tx.send(outcome);
            timeout(WAIT, c.account().get_sessions())
                .await
                .unwrap()
                .unwrap();
        }
        c.close().await;
        host.close().await;
        assert!(calls.is_empty());
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
    }
}

#[tokio::test]
async fn cancellation_interrupts_held_channel_selection_before_reservation() {
    use crate::chats::snapshots::tests::HOLD;
    use tokio::sync::Notify;

    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db);
    let (c, host, calls) = connect(db.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let chat = c.chat(ChatId::Room(7)).unwrap();
    for clear in [false, true] {
        let token = CancelToken::new();
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut work = Box::pin(HOLD.scope(gates.clone(), async {
            if clear {
                chat.clear_channel_history(30, ForEveryone, Some(token.clone()))
                    .await
                    .map(drop)
            } else {
                chat.delete_channel_messages(vec![ID], Some(token.clone()))
                    .await
                    .map(drop)
            }
        }));
        tokio::select! {
            result = &mut work => panic!("selection not held: {result:?}"),
            selected = timeout(WAIT, gates.0.notified()) => selected.unwrap(),
        }
        token.cancel();
        // The snapshot is deliberately never released.
        let error = timeout(WAIT, work).await.unwrap().unwrap_err();
        assert_eq!(error.code(), ErrorCode::Cancelled);
        assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
        assert!(db
            .next_channel_repair(OWNER, &deployment, 0)
            .unwrap()
            .is_none());
        assert!(calls.is_empty());
    }
    c.close().await;
    host.close().await;
}

async fn history_request<T>(
    calls: &mut Calls,
    work: &mut (impl Future<Output = Result<T, TinkleError>> + Unpin),
    everyone: Option<bool>,
) -> oneshot::Sender<Outcome> {
    if let Some(all) = everyone {
        let req = p::DeleteChannelHistoryRequest {
            channel_id: 7,
            max_id: 30,
            for_everyone: Some(all),
        };
        held(calls, work, ch::DELETE_CHANNEL_HISTORY, req).await
    } else {
        let req = p::ReadChannelHistoryRequest {
            channel_id: 7,
            max_id: 30,
        };
        held(calls, work, ch::READ_CHANNEL_HISTORY, req).await
    }
}

#[tokio::test]
async fn nested_deletion_salvages_only_unambiguous_withdrawals_on_both_routes() {
    for compat in [false, true] {
        for case in ["future", "malformed", "duplicate"] {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            seed(&db);
            db.save_journal(OWNER, KEY, 41).unwrap();
            let (c, host, mut calls) = connect(db.clone()).await;
            let chat = c.chat(ChatId::Room(7)).unwrap();
            let request = delete(vec![ID, 9]);
            let mut work = Box::pin(async {
                if compat {
                    c.channels()
                        .delete_channel_messages(request.clone())
                        .await
                        .map(drop)
                } else {
                    chat.delete_channel_messages(vec![ID, 9], None)
                        .await
                        .map(drop)
                }
            });
            let tx = held(
                &mut calls,
                &mut work,
                ch::DELETE_CHANNEL_MESSAGES,
                request.clone(),
            )
            .await;
            let positive = p::Update {
                change: Some(Change::MessageAdded(p::MessageAdded {
                    message: Some(message(77, 4)),
                })),
            };
            let mut affected = joined([scalar(1, 2), field(2, removed(9).encode_to_vec())]);
            match case {
                "future" => affected.extend(field(2, field(999, removed(30).encode_to_vec()))),
                "malformed" => {
                    let mut bad = removed(30).encode_to_vec();
                    bad.push(0xff);
                    affected.extend(field(2, bad));
                }
                _ => {}
            }
            affected.extend(access());
            let mut wire = field(1, affected);
            if case == "duplicate" {
                wire.extend(field(1, field(2, removed(30).encode_to_vec())));
            }
            wire.extend(field(2, positive.encode_to_vec()));
            wire.extend(field(2, removed(ID).encode_to_vec()));
            tx.send(Outcome::Payload(wire)).unwrap();
            assert!(matches!(
                timeout(WAIT, work).await.unwrap(),
                Err(TinkleError::Codec(_))
            ));
            // Duplicate affected envelopes invalidate both, not the outer list.
            let duplicate = case == "duplicate";
            let expected = if duplicate { vec![9, 30] } else { vec![30] };
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), expected);
            assert_eq!(db.stream_state(OWNER, KEY).unwrap().valid, duplicate);
            assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
            assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
            assert!(calls.is_empty());
            c.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn channel_history_boolean_is_independent_of_future_and_ambiguous_siblings() {
    for clear in [false, true] {
        for malformed in [false, true] {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            seed(&db);
            db.save_journal(OWNER, KEY, 41).unwrap();
            let (c, host, mut calls) = connect(db.clone()).await;
            let chat = c.chat(ChatId::Room(7)).unwrap();
            let mut work = Box::pin(async {
                if clear {
                    chat.clear_channel_history(30, ForEveryone, None).await
                } else {
                    chat.read_channel_through(30).await
                }
            });
            let tx = history_request(&mut calls, &mut work, clear.then_some(true)).await;
            let mut wire = joined([
                scalar(1, 0),
                field(2, removed(ID).encode_to_vec()),
                field(2, field(999, removed(30).encode_to_vec())),
                access(),
            ]);
            if malformed {
                wire.extend(scalar(1, 1));
            }
            tx.send(Outcome::Payload(wire)).unwrap();
            let result = timeout(WAIT, work).await.unwrap();
            if malformed {
                assert!(matches!(result, Err(TinkleError::Codec(_))));
            } else {
                assert!(!result.unwrap());
            }
            assert!(!db.stream_state(OWNER, KEY).unwrap().valid);
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30]);
            assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
            let state = chat.local_read_state().await.unwrap();
            assert!(state.read_inbox_max_id.is_none());
            assert!(calls.is_empty());
            c.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn held_channel_history_keeps_only_original_read_demand_after_interruption() {
    for clear in [false, true] {
        for case in ["drop", "cancel", "aba", "wipe"] {
            if !clear && case == "cancel" {
                continue;
            }
            let db = Arc::new(Storage::open_in_memory().unwrap());
            seed(&db);
            let (c, host, mut calls) = connect(db.clone()).await;
            let deployment = c.recipient_deployment().await.unwrap();
            let chat = c.chat(ChatId::Room(7)).unwrap();
            let token = CancelToken::new();
            let mut work = Box::pin(async {
                if clear {
                    chat.clear_channel_history(30, ForMe, Some(token.clone()))
                        .await
                } else {
                    chat.read_channel_through(30).await
                }
            });
            let tx = history_request(&mut calls, &mut work, clear.then_some(false)).await;
            let pending = |p| db.next_channel_repair(p, &deployment, 0).unwrap();
            let ids = if clear { vec![ID, 30] } else { vec![30] };
            assert_eq!(pending(OWNER).unwrap().ids(), ids);
            let late = Outcome::Payload(joined([
                scalar(1, 1),
                field(2, removed(30).encode_to_vec()),
            ]));
            match case {
                "drop" => {
                    drop(work);
                    let _ = tx.send(late);
                }
                "cancel" => {
                    token.cancel();
                    let err = timeout(WAIT, work).await.unwrap().unwrap_err();
                    assert_eq!(err.code(), ErrorCode::Cancelled);
                    let _ = tx.send(late);
                }
                _ => {
                    if case == "wipe" {
                        db.clear_principal(OWNER).unwrap();
                        seed(&db);
                    } else {
                        c.set_principal_user_id(43).await;
                        c.set_principal_user_id(42).await;
                    }
                    let _ = tx.send(late);
                    assert!(timeout(WAIT, work).await.unwrap().is_err());
                }
            }
            c.close().await;
            host.close().await;
            assert!(calls.is_empty());
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID]);
            assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
            assert!(pending("user:43").is_none());
            if case == "wipe" {
                assert!(pending(OWNER).is_none());
            } else {
                assert_eq!(pending(OWNER).unwrap().ids(), ids);
            }
        }
    }
}
