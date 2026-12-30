use super::*;
use tinkle_sdk_schema::methods::channelsservice as ch;

const KEY: &str = "11111111-1111-4111-8111-111111111111";

fn channel_edit() -> p::EditPhotoRequest {
    p::EditPhotoRequest {
        channel_id: 8,
        request_id: KEY.into(),
        photo: edit().photo,
    }
}

fn status(state: i32) -> p::ChannelPhotoUpdate {
    p::ChannelPhotoUpdate {
        channel_id: 8,
        request_id: KEY.into(),
        revision: state as u64,
        state,
        photo_id: (state == 3).then_some(73),
        reference_withheld: (state == 3).then_some(false),
        retain_until: (state == 3).then_some(prost_types::Timestamp {
            seconds: 2_000_000_000,
            nanos: 0,
        }),
        ..Default::default()
    }
}

fn channel_message(id: i64) -> p::Update {
    let mut entry = added(id);
    let Some(Change::MessageAdded(v)) = &mut entry.change else {
        unreachable!()
    };
    v.message.as_mut().unwrap().target = Some(p::Target {
        kind: Some(p::target::Kind::ChatId(8)),
    });
    entry
}

#[tokio::test]
async fn channel_photo_direct_edit_rejects_main_alias_without_losing_removal() {
    timeout(WAIT, async {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(db.clone()).await;
        seed(&db);
        let bytes = channel_edit().encode_to_vec();
        let (result, ()) = tokio::join!(
            client.call_raw(ch::EDIT_PHOTO, bytes.clone(), 3000),
            async {
                let (rpc, respond) = calls.recv().await.unwrap();
                assert_eq!(rpc.method, ch::EDIT_PHOTO);
                assert_eq!(rpc.payload, bytes);
                respond
                    .send(
                        p::EditPhotoResponse {
                            success: true,
                            photo_update: Some(p::ChannelPhotoUpdate {
                                photo_id: Some(12),
                                ..status(3)
                            }),
                            updates: vec![channel_message(51), representation(8), removed(8)],
                        }
                        .encode_to_vec(),
                    )
                    .unwrap();
            }
        );
        assert!(matches!(result, Err(TinkleError::Codec(_))));
        assert!(db.get_chat(OWNER, 8).unwrap().is_none());
        assert!(db
            .cached_message_ids(OWNER, "target:room:8")
            .unwrap()
            .is_empty());
        assert_eq!(cached(&db, 7), chat(7, 1));
        assert!(db.get_chat("user:43", 8).unwrap().is_some());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn channel_photo_retained_edit_and_cancel_remove_only_the_affected_room() {
    for cancel in [false, true] {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(db.clone()).await;
            seed(&db);
            let sending = client.sending();
            let job = sending
                .enqueue_channel_photo("channel".into(), channel_edit())
                .await
                .unwrap();
            let (result, ()) = tokio::join!(
                sending.resume(job.job_id.clone(), crate::SendRetry::Never, None),
                async {
                    let (rpc, respond) = calls.recv().await.unwrap();
                    assert_eq!(rpc.method, ch::EDIT_PHOTO);
                    let updates = if cancel {
                        vec![]
                    } else {
                        vec![changed(8), channel_message(52), added(53), removed(8)]
                    };
                    respond
                        .send(
                            p::EditPhotoResponse {
                                success: !cancel,
                                photo_update: Some(status(if cancel { 1 } else { 3 })),
                                updates,
                            }
                            .encode_to_vec(),
                        )
                        .unwrap();
                }
            );
            let mut result = result.unwrap();
            if cancel {
                assert_eq!(result.state, crate::OutgoingState::ActionPending);
                let (decision, ()) = tokio::join!(
                    sending.cancel_channel_photo_update(job.job_id.clone(), None),
                    async {
                        let (rpc, respond) = calls.recv().await.unwrap();
                        assert_eq!(rpc.method, ch::CANCEL_PHOTO_UPDATE);
                        respond
                            .send(
                                p::CancelPhotoUpdateResponse {
                                    photo_update: Some(status(3)),
                                    updates: vec![
                                        removed(8),
                                        representation(8),
                                        channel_message(52),
                                        added(53),
                                    ],
                                }
                                .encode_to_vec(),
                            )
                            .unwrap();
                    }
                );
                result = decision.unwrap();
            }
            assert_eq!(result.state, crate::OutgoingState::ActionSucceeded);
            assert_eq!(
                sending
                    .retained_channel_photo_update(job.job_id)
                    .await
                    .unwrap(),
                Some(status(3))
            );
            assert!(db.get_chat(OWNER, 8).unwrap().is_none());
            assert_eq!(cached(&db, 7), chat(7, 1));
            assert!(db
                .cached_message_ids(OWNER, "target:room:8")
                .unwrap()
                .is_empty());
            assert_eq!(db.cached_message_ids(OWNER, "target:room:7").unwrap(), [53]);
            assert_eq!(db.file_refcount(OWNER, "", 9).unwrap(), 1);
            assert_eq!(db.file_refcount("user:43", "", 9).unwrap(), 2);
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn channel_photo_direct_cancel_repairs_only_current_channel_even_without_receipt() {
    for withdraw in [false, true] {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(db.clone()).await;
            seed(&db);
            let channels = client.channels();
            let mut current = chat(8, 2);
            let photo = current.photo.as_mut().unwrap();
            photo.representation_revision = Some(2);
            photo.thumbnail = Some(thumbnail(34));
            let (result, ()) = tokio::join!(
                channels.cancel_photo_update(
                    p::CancelPhotoUpdateRequest {
                        channel_id: 8,
                        request_id: KEY.into()
                    },
                    None,
                ),
                async {
                    let (rpc, respond) = calls.recv().await.unwrap();
                    assert_eq!(rpc.method, ch::CANCEL_PHOTO_UPDATE);
                    respond
                        .send(
                            p::CancelPhotoUpdateResponse {
                                photo_update: None,
                                updates: vec![
                                    channel_message(51),
                                    representation(8),
                                    representation(8),
                                ],
                            }
                            .encode_to_vec(),
                        )
                        .unwrap();
                    let (rpc, respond) = calls.recv().await.unwrap();
                    assert_eq!(rpc.method, GET_CHANNELS);
                    assert_eq!(
                        rpc.payload,
                        p::GetChannelsRequest {
                            channel_ids: vec![8]
                        }
                        .encode_to_vec()
                    );
                    if withdraw {
                        db.capture_dialog_scope(OWNER)
                            .unwrap()
                            .withdraw_reply_chats(&db, &[8], || true)
                            .unwrap();
                    }
                    respond
                        .send(
                            p::GetChannelsResponse {
                                chats: vec![current.clone()],
                            }
                            .encode_to_vec(),
                        )
                        .unwrap();
                }
            );
            assert!(result.is_err());
            if withdraw {
                assert!(db.get_chat(OWNER, 8).unwrap().is_none());
            } else {
                assert_eq!(cached(&db, 8), current);
            }
            assert_eq!(
                db.file_refcount(OWNER, "", 34).unwrap(),
                i64::from(!withdraw)
            );
            assert!(db
                .cached_message_ids(OWNER, "target:room:8")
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
