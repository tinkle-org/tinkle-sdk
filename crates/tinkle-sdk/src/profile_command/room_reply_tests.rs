use super::*;
use crate::cache_projector::project_entities_to_ops;
use p::update::Change;
use tinkle_sdk_schema::methods::{channelsservice::GET_CHANNELS, messagesservice as m};

mod channel_photo {
    include!("channel_photo_reply_tests.rs");
}

fn edit() -> p::EditChatPhotoRequest {
    p::EditChatPhotoRequest {
        chat_id: 7,
        operation_id: 29,
        photo: Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::FileId(12)),
        }),
    }
}

fn changed(chat_id: i64) -> p::Update {
    p::Update {
        change: Some(Change::ChatChanged(p::ChatChanged { chat_id })),
    }
}

fn removed(chat_id: i64) -> p::Update {
    p::Update {
        change: Some(Change::ChatRemoved(p::ChatRemoved { chat_id })),
    }
}

fn chat(chat_id: i64, chat_type: i32) -> p::Chat {
    p::Chat {
        chat_id,
        chat_type,
        owner_id: 42,
        title: "cached".into(),
        photo: Some(p::ChatPhoto {
            photo_id: 41,
            file_id: 9,
            representation_revision: Some(1),
            metadata: Some(p::ImageMetadata {
                width: 320,
                height: 320,
                format: 1,
                validation: Some(p::MediaValidation {
                    profile: 2,
                    version: 1,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn seed(db: &Storage) {
    for principal in [OWNER, "user:43"] {
        db.hydrate_entity_snapshot(
            principal,
            &project_entities_to_ops(&[], &[chat(7, 1), chat(8, 2)]),
        )
        .unwrap();
    }
}

fn cached(db: &Storage, id: i64) -> p::Chat {
    p::Chat::decode(&*db.get_chat(OWNER, id).unwrap().unwrap().proto).unwrap()
}

fn representation(chat_id: i64) -> p::Update {
    p::Update {
        change: Some(Change::ChatPhotoRepresentationChanged(
            p::ChatPhotoRepresentationChanged {
                chat_id,
                photo_id: 41,
                main_file_id: 9,
                representation_revision: 2,
            },
        )),
    }
}

fn thumbnail(file_id: i64) -> p::Thumbnail {
    p::Thumbnail {
        file_id,
        width: 80,
        height: 80,
    }
}

#[tokio::test]
async fn standalone_chat_removed_keeps_read_barrier_and_permit_until_commit() {
    blocked_room(false, false).await;
}

#[tokio::test]
async fn chat_removed_releases_read_barrier_before_blocked_pin_repair() {
    blocked_room(true, false).await;
    blocked_room(true, true).await;
}

async fn blocked_room(pins: bool, mixed: bool) {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (mut client, host, mut calls) = connected(db.clone()).await;
        let slots = Arc::new(Semaphore::new(1));
        client.photo_deliveries = slots.clone();
        seed(&db);
        let sql = rusqlite::Connection::open(path).unwrap();
        sql.execute_batch(
            "CREATE TRIGGER block_room BEFORE DELETE ON chats
            BEGIN SELECT RAISE(ABORT,'blocked'); END;",
        )
        .unwrap();
        let mut updates = vec![removed(7)];
        if mixed {
            // A message negative for a different room must commit even while
            // the chat write retries. Only the pin hint's queues are blocked.
            let other = p::Target { kind: Some(p::target::Kind::ChatId(9)) };
            let mut body = added(51);
            if let Some(Change::MessageAdded(v)) = &mut body.change {
                v.message.as_mut().unwrap().target = Some(other);
            }
            let caller = client.for_session_generation(client.session_generation().unwrap());
            caller.apply_message_updates(
                caller.message_update_scope().await.unwrap(),
                &[body],
                &caller.live_mgr().await.unwrap(),
            ).await;
            assert_eq!(db.cached_message_ids(OWNER, "target:room:9").unwrap(), [51]);
            updates.push(p::Update {
                change: Some(Change::MessagesRemoved(p::MessagesRemoved {
                    target: Some(other),
                    removals: vec![p::MessageRemoval { message_id: 51, scope: 1, message_revision: None }],
                })),
            });
        }
        if pins {
            sql.execute_batch(
                "CREATE TRIGGER block_primary BEFORE INSERT ON message_repairs_v1
                 WHEN NEW.target='target:room:7'
                 BEGIN SELECT RAISE(ABORT,'blocked'); END;
                 CREATE TRIGGER block_retry BEFORE INSERT ON message_retry_v1
                 WHEN NEW.target='target:room:7'
                 BEGIN SELECT RAISE(ABORT,'blocked'); END;",
            ).unwrap();
            updates.push(p::Update {
                change: Some(Change::MessagePinsChanged(p::MessagePinsChanged {
                    target: Some(room()),
                    thread_root_id: None,
                    message_ids: vec![51],
                })),
            });
        }
        let messages = client.messages();
        let mut attempt = Box::pin(messages.cancel_chat_photo_update(
            p::CancelChatPhotoUpdateRequest {
                chat_id: 7,
                operation_id: 29,
            },
            None,
        ));
        let (rpc, respond) = tokio::select! {
            r = calls.recv() => r.unwrap(),
            _ = &mut attempt => panic!("early cancel"),
        };
        assert_eq!(rpc.method, m::CANCEL_CHAT_PHOTO_UPDATE);
        let checkpoint = client.checkpoint_save.lock().await;
        respond
            .send(
                p::CancelChatPhotoUpdateResponse {
                    photo_update: None,
                    updates,
                }
                .encode_to_vec(),
            )
            .unwrap();
        while client.pending_message_withdrawals.load(Ordering::SeqCst) == 0 {
            assert!(futures_util::poll!(&mut attempt).is_pending());
            tokio::task::yield_now().await;
        }
        drop(attempt);
        assert!(slots.try_acquire().is_err());
        assert!(client.cache_read_admission(m::GET_CHATS, OWNER).is_err());
        drop(checkpoint);
        if mixed {
            while !db.cached_message_ids(OWNER, "target:room:9").unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        }
        assert!(db.get_chat(OWNER, 7).unwrap().is_some());
        assert!(client.cache_read_admission(m::GET_CHATS, OWNER).is_err());
        assert!(slots.try_acquire().is_err());
        sql.execute_batch("DROP TRIGGER block_room").unwrap();
        if pins {
            while client.pending_message_withdrawals.load(Ordering::SeqCst) != 0 {
                tokio::task::yield_now().await;
            }
            assert!(db.get_chat(OWNER, 7).unwrap().is_none());
            client.cache_read_admission(m::GET_CHATS, OWNER).unwrap();
            assert!(slots.try_acquire().is_err());
            sql.execute_batch("DROP TRIGGER block_primary; DROP TRIGGER block_retry").unwrap();
        }
        drop(slots.acquire().await.unwrap());
        let repaired: bool = sql.query_row(
            "SELECT EXISTS(SELECT 1 FROM message_repairs_v1 WHERE principal=? AND deployment=? AND target='target:room:7')",
            (OWNER, client.recipient_deployment().await.unwrap()),
            |row| row.get(0),
        ).unwrap();
        assert_eq!(repaired, pins);
        client.cache_read_admission(m::GET_CHATS, OWNER).unwrap();
        assert!(db.get_chat(OWNER, 7).unwrap().is_none());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn room_repair_rejects_invalid_geometry_and_thumbnail_substitution_or_removal() {
    timeout(WAIT, async {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(db.clone()).await;
        let mut old = chat(7, 1);
        old.photo.as_mut().unwrap().thumbnail = Some(thumbnail(33));
        db.hydrate_entity_snapshot(
            OWNER,
            &project_entities_to_ops(&[], &[old.clone(), chat(8, 1)]),
        )
        .unwrap();
        let messages = client.messages();
        for (id, replacement) in [
            (7, None),
            (7, Some(thumbnail(34))),
            (
                8,
                Some(p::Thumbnail {
                    width: 41,
                    ..thumbnail(34)
                }),
            ),
        ] {
            let mut room = chat(id, 1);
            let photo = room.photo.as_mut().unwrap();
            photo.representation_revision = Some(2);
            photo.thumbnail = replacement;
            let (result, ()) = tokio::join!(
                messages.cancel_chat_photo_update(
                    p::CancelChatPhotoUpdateRequest {
                        chat_id: 7,
                        operation_id: 29
                    },
                    None
                ),
                async {
                    let (rpc, respond) = calls.recv().await.unwrap();
                    assert_eq!(rpc.method, m::CANCEL_CHAT_PHOTO_UPDATE);
                    respond
                        .send(
                            p::CancelChatPhotoUpdateResponse {
                                photo_update: None,
                                updates: vec![representation(id), changed(id)],
                            }
                            .encode_to_vec(),
                        )
                        .unwrap();
                    let (rpc, respond) = calls.recv().await.unwrap();
                    assert_eq!(rpc.method, m::GET_CHATS);
                    respond
                        .send(p::GetChatsResponse { chats: vec![room] }.encode_to_vec())
                        .unwrap();
                }
            );
            assert!(result.is_err());
            assert_eq!(cached(&db, 7), old);
            assert_eq!(cached(&db, 8), chat(8, 1));
            assert_eq!(db.file_refcount(OWNER, "", 33).unwrap(), 1);
            assert_eq!(db.file_refcount(OWNER, "", 34).unwrap(), 0);
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn chat_photo_direct_invalid_edit_only_withdraws_unambiguous_original_room() {
    use crate::session_review_tests::mutation_response::{joined, message, scalar};
    for wipe in [false, true] {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(db.clone()).await;
            seed(&db);
            let messages = client.messages();
            let (result, ()) = tokio::join!(messages.edit_chat_photo(edit()), async {
                let (rpc, respond) = calls.recv().await.unwrap();
                assert_eq!(rpc.method, m::EDIT_CHAT_PHOTO);
                if wipe {
                    db.clear_principal(OWNER).unwrap();
                    seed(&db);
                }
                // Duplicate success and malformed ChatRemoved(8) must not
                // invalidate the independently framed removal of room 7.
                respond
                    .send(joined([
                        scalar(1, 1),
                        scalar(1, 0),
                        message(3, message(22, joined([scalar(1, 7), scalar(1, 8)]))),
                        message(3, removed(7).encode_to_vec()),
                    ]))
                    .unwrap();
            });
            assert!(result.is_err());
            assert_eq!(db.get_chat(OWNER, 7).unwrap().is_some(), wipe);
            assert_eq!(cached(&db, 8), chat(8, 2));
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn chat_photo_removed_vetoes_only_same_room_siblings_and_fences_old_snapshots() {
    for (cancel, valid) in [(false, false), (false, true), (true, false), (true, true)] {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(db.clone()).await;
            seed(&db);
            let key = "target:room:7";
            let proof = db.capture_message_scope(OWNER, key).unwrap();
            let Some(Change::MessageAdded(body)) = added(51).change else {
                unreachable!()
            };
            let mut ops =
                crate::cache_projector::project_message_to_ops(key, &body.message.unwrap())
                    .unwrap();
            ops.dialogs.clear();
            db.apply_journal_page_with_scope(OWNER, key, &ops, 101, &proof)
                .unwrap();
            let old = db.capture_dialog_scope(OWNER).unwrap();
            let sending = client.sending();
            let job = sending
                .enqueue_chat_photo("job".into(), edit())
                .await
                .unwrap();
            if cancel {
                assert!(db
                    .transition_outgoing_action(
                        OWNER,
                        &job,
                        crate::OutgoingState::ActionDispatching,
                        &[],
                        None,
                    )
                    .unwrap());
            }
            let mut other = added(53);
            if let Some(Change::MessageAdded(v)) = &mut other.change {
                v.message.as_mut().unwrap().target = Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(8)),
                });
            }
            let photo_update = valid.then_some(p::ChatPhotoUpdate {
                chat_id: 7,
                operation_id: 29,
                revision: if cancel { 2 } else { 1 },
                state: if cancel { 2 } else { 1 },
                ..Default::default()
            });
            let updates = vec![
                added(52),
                other,
                changed(7),
                removed(7),
                representation(7),
                removed(0),
            ];
            let attempt = async {
                if cancel {
                    sending.cancel_chat_photo_update(job.job_id, None).await
                } else {
                    sending
                        .resume(job.job_id, crate::SendRetry::Never, None)
                        .await
                }
            };
            let (result, ()) = tokio::join!(attempt, async {
                let (rpc, respond) = calls.recv().await.unwrap();
                let wire = if cancel {
                    assert_eq!(rpc.method, m::CANCEL_CHAT_PHOTO_UPDATE);
                    p::CancelChatPhotoUpdateResponse {
                        photo_update,
                        updates,
                    }
                    .encode_to_vec()
                } else {
                    assert_eq!(rpc.method, m::EDIT_CHAT_PHOTO);
                    p::EditChatPhotoResponse {
                        photo_update,
                        updates,
                        ..Default::default()
                    }
                    .encode_to_vec()
                };
                respond.send(wire).unwrap();
            });
            assert_eq!(result.is_ok(), valid, "{result:?}");
            assert!(db.get_chat(OWNER, 7).unwrap().is_none());
            assert_eq!(cached(&db, 8), chat(8, 2));
            assert_eq!(db.file_refcount(OWNER, "", 9).unwrap(), 1);
            assert_eq!(db.file_refcount("user:43", "", 9).unwrap(), 2);
            assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [51]);
            assert_eq!(db.load_journal(OWNER, key).unwrap(), Some(101));
            assert!(db.stream_state(OWNER, key).unwrap().valid);
            assert_eq!(
                db.cached_message_ids(OWNER, "target:room:8").unwrap(),
                if valid { vec![53] } else { vec![] }
            );
            let room = project_entities_to_ops(&[], &[chat(7, 1)]);
            assert!(db
                .hydrate_entity_snapshot_fenced(OWNER, &room, &old)
                .is_err());
            db.hydrate_entity_snapshot_fenced(
                OWNER,
                &room,
                &db.capture_dialog_scope(OWNER).unwrap(),
            )
            .unwrap();
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn chat_photo_cancel_missing_receipt_still_reads_current_rooms_under_original_fence() {
    for wipe in [false, true] {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(db.clone()).await;
            seed(&db);
            let messages = client.messages();
            let mut group = chat(7, 1);
            group.title = "current".into();
            group.photo = None;
            let mut channel = chat(8, 2);
            channel.photo.as_mut().unwrap().representation_revision = Some(2);
            channel.photo.as_mut().unwrap().thumbnail = Some(thumbnail(34));
            let (result, ()) = tokio::join!(
                messages.cancel_chat_photo_update(
                    p::CancelChatPhotoUpdateRequest {
                        chat_id: 7,
                        operation_id: 29
                    },
                    None
                ),
                async {
                    let (rpc, respond) = calls.recv().await.unwrap();
                    assert_eq!(rpc.method, m::CANCEL_CHAT_PHOTO_UPDATE);
                    respond
                        .send(
                            p::CancelChatPhotoUpdateResponse {
                                photo_update: None,
                                updates: vec![added(52), changed(7), representation(8), changed(7)],
                            }
                            .encode_to_vec(),
                        )
                        .unwrap();
                    let (rpc, respond) = calls.recv().await.unwrap();
                    assert_eq!(rpc.method, m::GET_CHATS);
                    assert_eq!(
                        rpc.payload,
                        p::GetChatsRequest { chat_ids: vec![7] }.encode_to_vec()
                    );
                    if wipe {
                        db.clear_principal(OWNER).unwrap();
                        seed(&db);
                    }
                    respond
                        .send(
                            p::GetChatsResponse {
                                chats: vec![group.clone()],
                            }
                            .encode_to_vec(),
                        )
                        .unwrap();
                    if !wipe {
                        let (rpc, respond) = calls.recv().await.unwrap();
                        assert_eq!(rpc.method, GET_CHANNELS);
                        assert_eq!(
                            rpc.payload,
                            p::GetChannelsRequest {
                                channel_ids: vec![8]
                            }
                            .encode_to_vec()
                        );
                        respond
                            .send(
                                p::GetChannelsResponse {
                                    chats: vec![channel.clone()],
                                }
                                .encode_to_vec(),
                            )
                            .unwrap();
                    }
                }
            );
            assert!(result.is_err());
            assert_eq!(cached(&db, 7), if wipe { chat(7, 1) } else { group });
            assert_eq!(cached(&db, 8), if wipe { chat(8, 2) } else { channel });
            assert!(db
                .cached_message_ids(OWNER, "target:room:7")
                .unwrap()
                .is_empty());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }
}
