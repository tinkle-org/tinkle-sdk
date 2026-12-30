use super::*;
use methods::messagesservice as rpc;

fn edit() -> p::EditChatPhotoRequest {
    let VisualAction::EditChatPhoto(edit) = command(i64::MAX) else {
        unreachable!()
    };
    edit
}

fn success() -> p::ChatPhotoUpdate {
    p::ChatPhotoUpdate {
        chat_id: 7,
        operation_id: i64::MAX,
        state: 3,
        revision: 3,
        photo_id: Some(41),
        reference_withheld: Some(false),
        retain_until: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
        ..Default::default()
    }
}

async fn exchange<T>(
    requests: &mut Requests,
    method: &str,
    payload: &[u8],
    reply: Vec<u8>,
    call: impl Future<Output = T>,
) -> T {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut call = std::pin::pin!(call);
        let (request, tx) = tokio::select! {
            r = requests.recv() => r.unwrap(),
            _ = &mut call => panic!("premature result for {method}"),
        };
        assert_eq!(request.method, method);
        assert_eq!(request.payload, payload);
        tx.send(Outcome::Payload(reply)).unwrap();
        call.await
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn raw_chat_photo_commands_require_exact_keys_and_truthful_receipts() {
    let (client, host, mut requests) = connect().await;
    let edit = edit();
    let committed = p::EditChatPhotoResponse::retain(success()).encode_to_vec();
    let mut raw = vec![18, 2, 8, 9];
    raw.extend_from_slice(
        &p::EditChatPhotoRequest {
            photo: None,
            ..edit.clone()
        }
        .encode_to_vec(),
    );
    let selector = edit.query(true);
    let confirmed = p::CancelChatPhotoUpdateResponse {
        photo_update: Some(success()),
        updates: vec![],
    }
    .encode_to_vec();
    for (method, bytes, good) in [
        (rpc::EDIT_CHAT_PHOTO, &raw, &committed),
        (rpc::CANCEL_CHAT_PHOTO_UPDATE, &selector, &confirmed),
        (rpc::GET_CHAT_PHOTO_UPDATE, &selector, &confirmed),
    ] {
        assert!(client
            .call_raw(method, bytes.repeat(2), 1000)
            .await
            .is_err());
        assert!(requests.is_empty());
        let call = || client.call_raw(method, bytes.clone(), 2000);
        assert_eq!(
            exchange(&mut requests, method, bytes, good.clone(), call())
                .await
                .unwrap(),
            *good
        );
        assert!(
            exchange(&mut requests, method, bytes, good.repeat(2), call())
                .await
                .is_err()
        );
        if method == rpc::EDIT_CHAT_PHOTO {
            let mismatch = p::EditChatPhotoResponse {
                success: false,
                photo_update: Some(success()),
                updates: vec![],
            };
            assert!(exchange(
                &mut requests,
                method,
                bytes,
                mismatch.encode_to_vec(),
                call()
            )
            .await
            .is_err());
        }
        for bad in [
            p::ChatPhotoUpdate {
                chat_id: 8,
                ..success()
            },
            p::ChatPhotoUpdate {
                operation_id: 44,
                ..success()
            },
        ] {
            let reply = if method == rpc::EDIT_CHAT_PHOTO {
                p::EditChatPhotoResponse::retain(bad).encode_to_vec()
            } else {
                p::GetChatPhotoUpdateResponse {
                    photo_update: Some(bad),
                    photo: None,
                }
                .encode_to_vec()
            };
            assert!(exchange(&mut requests, method, bytes, reply, call())
                .await
                .is_err());
        }
    }
    let messages = client.messages();
    // Legal reordering is preserved on first dispatch, not a new encoding for a retry.
    assert!(client
        .call_raw(rpc::EDIT_CHAT_PHOTO, edit.encode_to_vec(), 500)
        .await
        .is_err());
    assert!(requests.is_empty());
    assert!(matches!(
        client
            .sending()
            .enqueue_chat_photo("alias".into(), edit.clone())
            .await,
        Err(SendError::Conflict)
    ));
    let remove = p::EditChatPhotoRequest {
        operation_id: 0,
        chat_id: 7,
        photo: Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::Empty(true)),
        }),
    };
    let remove_wire = remove.encode_to_vec();
    for bad in [vec![], committed] {
        assert!(exchange(
            &mut requests,
            rpc::EDIT_CHAT_PHOTO,
            &remove_wire,
            bad,
            messages.edit_chat_photo(remove.clone())
        )
        .await
        .is_err());
    }
    let receipt = p::EditChatPhotoResponse {
        success: true,
        ..Default::default()
    };
    assert_eq!(
        exchange(
            &mut requests,
            rpc::EDIT_CHAT_PHOTO,
            &remove_wire,
            receipt.encode_to_vec(),
            messages.edit_chat_photo(remove.clone())
        )
        .await
        .unwrap(),
        receipt
    );
    for bad in [
        p::EditChatPhotoRequest {
            operation_id: 3,
            ..remove.clone()
        },
        p::EditChatPhotoRequest {
            operation_id: 0,
            ..edit
        },
    ] {
        assert!(client
            .call_raw(rpc::EDIT_CHAT_PHOTO, bad.encode_to_vec(), 1000)
            .await
            .is_err());
    }
    assert!(client
        .sending()
        .enqueue_chat_photo("remove".into(), remove)
        .await
        .is_err());
    assert!(requests.is_empty());
    client.close().await;
    host.close().await;
}

fn photo() -> p::ChatPhoto {
    p::ChatPhoto {
        photo_id: 41,
        file_id: 9,
        representation_revision: Some(1),
        metadata: Some(p::ImageMetadata {
            width: 160,
            height: 320,
            format: 1,
            validation: Some(p::MediaValidation {
                profile: 2,
                version: 1,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn direct_chat_photo_lookup_discloses_only_the_current_original_group_photo() {
    let (client, host, mut requests) = connect().await;
    let messages = client.messages();
    let selector = p::GetChatPhotoUpdateRequest {
        chat_id: 7,
        operation_id: i64::MAX,
    };
    let original = p::GetChatPhotoUpdateResponse {
        photo_update: Some(success()),
        photo: Some(photo()),
    };
    let enriched = p::ChatPhoto {
        representation_revision: Some(2),
        thumbnail: Some(p::Thumbnail {
            file_id: 12,
            width: 40,
            height: 80,
        }),
        ..photo()
    };
    for (current, expected) in [
        (Some(enriched.clone()), Some(enriched)),
        (
            Some(p::ChatPhoto {
                photo_id: 42,
                ..photo()
            }),
            None,
        ),
        (
            Some(p::ChatPhoto {
                file_id: 11,
                ..photo()
            }),
            None,
        ),
        (None, None),
    ] {
        let rooms = p::GetChatsResponse {
            chats: vec![p::Chat {
                chat_id: 7,
                chat_type: p::ChatType::Group as i32,
                photo: current,
                ..Default::default()
            }],
        };
        let mut call = Box::pin(messages.get_chat_photo_update(selector, None));
        let (req, tx) = tokio::select! {
            r = requests.recv() => r.unwrap(),
            r = &mut call => panic!("premature status: {r:?}"),
        };
        assert_eq!(req.method, rpc::GET_CHAT_PHOTO_UPDATE);
        assert_eq!(req.payload, selector.encode_to_vec());
        tx.send(Outcome::Payload(original.encode_to_vec())).unwrap();
        let result = exchange(
            &mut requests,
            rpc::GET_CHATS,
            &p::GetChatsRequest { chat_ids: vec![7] }.encode_to_vec(),
            rooms.encode_to_vec(),
            call,
        )
        .await
        .unwrap();
        assert_eq!(result.photo_update, Some(success()));
        assert_eq!(result.photo, expected);
    }
    let mut duplicate = original.encode_to_vec();
    duplicate.extend(
        p::GetChatPhotoUpdateResponse {
            photo_update: None,
            photo: Some(photo()),
        }
        .encode_to_vec(),
    );
    assert!(exchange(
        &mut requests,
        rpc::GET_CHAT_PHOTO_UPDATE,
        &selector.encode_to_vec(),
        duplicate,
        messages.get_chat_photo_update(selector, None)
    )
    .await
    .is_err());
    let mut held = Box::pin(messages.get_chat_photo_update(selector, None));
    let (_, tx) = tokio::select! {
        r = requests.recv() => r.unwrap(),
        r = &mut held => panic!("premature status: {r:?}"),
    };
    client
        .sqlite_storage()
        .unwrap()
        .clear_principal("user:42")
        .unwrap();
    tx.send(Outcome::Payload(
        p::GetChatPhotoUpdateResponse {
            photo_update: Some(success()),
            photo: None,
        }
        .encode_to_vec(),
    ))
    .unwrap();
    assert!(held.await.is_err());
    assert!(requests.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn chat_photo_rejects_merged_sources_aliases_and_substituted_mains() {
    let (client, host, requests) = connect().await;
    let sending = client.sending();
    let request = edit();
    let mut duplicate = request.encode_to_vec();
    duplicate.extend_from_slice(&[18, 2, 8, 10]);
    assert!(sending
        .enqueue_action_raw("invalid".into(), rpc::EDIT_CHAT_PHOTO.into(), duplicate)
        .await
        .is_err());
    let mut bad = request.clone();
    bad.photo = Some(p::ChatPhotoSource {
        input: Some(p::chat_photo_source::Input::Photo(p::PhotoSource {
            file_id: 9,
            metadata: photo().metadata,
            thumbnail: Some(p::ThumbnailSource {
                file_id: 11,
                width: 60,
                height: 60,
            }),
            ..Default::default()
        })),
    });
    assert!(sending
        .enqueue_chat_photo("invalid".into(), bad)
        .await
        .is_err());
    assert!(sending.jobs().await.unwrap().is_empty());
    let job = sending
        .enqueue_chat_photo("a".into(), request.clone())
        .await
        .unwrap();
    let other = p::EditChatPhotoRequest {
        chat_id: 8,
        ..request.clone()
    };
    assert!(matches!(
        sending.enqueue_chat_photo("b".into(), other).await,
        Err(SendError::Conflict)
    ));
    assert_eq!(sending.get("a".into()).await.unwrap(), job);
    assert!(client
        .call_raw(rpc::EDIT_CHAT_PHOTO, request.encode_to_vec(), 500)
        .await
        .is_err());
    let result = |photo| {
        p::GetChatPhotoUpdateResponse {
            photo_update: Some(success()),
            photo: Some(photo),
        }
        .encode_to_vec()
    };
    assert!(request
        .queried(
            &result(p::ChatPhoto {
                file_id: 11,
                ..photo()
            }),
            false
        )
        .is_err());
    assert_eq!(request.queried(&result(photo()), false).unwrap(), success());
    assert!(requests.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn chat_photo_binding_refusal_never_queries_or_cancels_the_winning_request() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("claims.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let (client, host, mut requests) = connect_with(open(), |_| {}).await;
    let (other, peer, competing) = connect_with(open(), |_| {}).await;
    let sending = client.sending();
    let id = "collision".to_string();
    sending
        .enqueue_chat_photo(id.clone(), edit())
        .await
        .unwrap();
    let mut call = Box::pin(sending.resume(id.clone(), SendRetry::Never, None));
    let (req, tx) = tokio::select! {
        r = requests.recv() => r.unwrap(),
        r = &mut call => panic!("premature dispatch: {r:?}"),
    };
    assert_eq!(req.method, rpc::EDIT_CHAT_PHOTO);
    let rejected = async || {
        for cancel in [false, true] {
            let reader = other.sending();
            let result = tokio::time::timeout(Duration::from_secs(2), async {
                if cancel {
                    reader.cancel_chat_photo_update(id.clone(), None).await
                } else {
                    reader.get_chat_photo_update(id.clone(), None).await
                }
            })
            .await
            .unwrap();
            assert!(matches!(result, Err(SendError::Conflict)));
        }
        assert!(competing.is_empty());
    };
    rejected().await;
    let checkpoint = client.checkpoint_save.lock().await;
    tx.send(Outcome::Error(RpcError {
        code: crate::ErrorCode::AlreadyExists as i32,
        message: "key already bound".into(),
    }))
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            assert!(futures_util::poll!(&mut call).is_pending());
            if futures_util::poll!(Box::pin(client.connect_lock.lock())).is_pending() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(call);
    assert_eq!(
        other.sending().get(id.clone()).await.unwrap().state,
        OutgoingState::ActionDispatching
    );
    rejected().await;
    drop(checkpoint);
    tokio::time::timeout(Duration::from_secs(3), async {
        while client.photo_deliveries.available_permits() != 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let job = sending.get(id.clone()).await.unwrap();
    assert_eq!(job.state, OutgoingState::Rejected);
    assert!(!job.last_outcome.unwrap().unknown_outcome);
    assert!(sending
        .get_chat_photo_update(id.clone(), None)
        .await
        .is_err());
    assert!(sending
        .cancel_chat_photo_update(id.clone(), None)
        .await
        .is_err());
    assert!(sending.discard(id).await.unwrap());
    assert!(matches!(
        sending.enqueue_chat_photo("alias".into(), edit()).await,
        Err(SendError::Conflict)
    ));
    assert!(requests.is_empty());
    other.close().await;
    peer.close().await;
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_chat_photo_read_keeps_the_receipt_but_not_a_withdrawn_body() {
    let (client, host, mut requests) = connect().await;
    let messages = client.messages();
    let query = p::GetChatPhotoUpdateRequest {
        chat_id: 7,
        operation_id: i64::MAX,
    };
    let mut call = Box::pin(messages.get_chat_photo_update(query, None));
    let (_, tx) = tokio::select! {
        r = requests.recv() => r.unwrap(),
        r = &mut call => panic!("premature status: {r:?}"),
    };
    tx.send(Outcome::Payload(
        p::GetChatPhotoUpdateResponse {
            photo_update: Some(success()),
            photo: Some(photo()),
        }
        .encode_to_vec(),
    ))
    .unwrap();
    let (read, tx) = tokio::select! {
        r = requests.recv() => r.unwrap(),
        r = &mut call => panic!("premature disclosure: {r:?}"),
    };
    assert_eq!(read.method, rpc::GET_CHATS);
    let caller = client.for_session_generation(client.session_generation().unwrap());
    let removal = p::Update {
        change: Some(p::update::Change::ConversationAccessChanged(
            p::ConversationAccessChanged {
                target: Some(room(7)),
            },
        )),
    };
    caller
        .apply_message_updates(
            caller.message_update_scope().await.unwrap(),
            &[removal],
            &caller.live_mgr().await.unwrap(),
        )
        .await;
    tx.send(Outcome::Payload(
        p::GetChatsResponse {
            chats: vec![p::Chat {
                chat_id: 7,
                chat_type: p::ChatType::Group as i32,
                photo: Some(photo()),
                ..Default::default()
            }],
        }
        .encode_to_vec(),
    ))
    .unwrap();
    let result = call.await.unwrap();
    assert_eq!(result.photo_update, Some(success()));
    assert_eq!(result.photo, None);
    assert!(requests.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn chat_photo_direct_command_cannot_cross_a_same_owner_wipe_without_siblings() {
    for cancel in [false, true] {
        let (client, host, mut requests) = connect().await;
        let (method, payload, response) = if cancel {
            (
                rpc::CANCEL_CHAT_PHOTO_UPDATE,
                edit().query(true),
                p::CancelChatPhotoUpdateResponse {
                    photo_update: Some(success()),
                    updates: vec![],
                }
                .encode_to_vec(),
            )
        } else {
            (
                rpc::EDIT_CHAT_PHOTO,
                edit().encode_to_vec(),
                p::EditChatPhotoResponse::retain(success()).encode_to_vec(),
            )
        };
        let mut held = Box::pin(client.call_raw(method, payload.clone(), 3000));
        let (sent, tx) = tokio::select! {
            r = requests.recv() => r.unwrap(),
            r = &mut held => panic!("premature status: {r:?}"),
        };
        assert_eq!(sent.payload, payload);
        client
            .sqlite_storage()
            .unwrap()
            .clear_principal("user:42")
            .unwrap();
        tx.send(Outcome::Payload(response)).unwrap();
        assert!(held.await.is_err());
        assert!(requests.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn chat_photo_hint_refetch_cannot_change_the_original_main() {
    let (client, host, mut requests) = connect().await;
    let messages = client.messages();
    let query = p::GetChatPhotoUpdateRequest {
        chat_id: 7,
        operation_id: i64::MAX,
    };
    let mut call = Box::pin(messages.get_chat_photo_update(query, None));
    let status = |file_id| {
        p::GetChatPhotoUpdateResponse {
            photo_update: Some(success()),
            photo: Some(p::ChatPhoto { file_id, ..photo() }),
        }
        .encode_to_vec()
    };
    for (method, bytes) in [
        (rpc::GET_CHAT_PHOTO_UPDATE, status(9)),
        (
            rpc::GET_CHATS,
            p::GetChatsResponse {
                chats: vec![p::Chat {
                    chat_id: 7,
                    chat_type: p::ChatType::Group as i32,
                    photo: Some(photo()),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
        ),
        (rpc::GET_CHAT_PHOTO_UPDATE, status(10)),
    ] {
        let (sent, tx) = tokio::select! {
            r = requests.recv() => r.unwrap(),
            r = &mut call => panic!("premature status: {r:?}"),
        };
        assert_eq!(sent.method, method);
        if method == rpc::GET_CHATS {
            client.live_mgr().await.unwrap().mark_action_hint();
        } else {
            assert_eq!(sent.payload, query.encode_to_vec());
        }
        tx.send(Outcome::Payload(bytes)).unwrap();
    }
    assert!(matches!(call.await, Err(TinkleError::Codec(_))));
    assert!(requests.is_empty());
    client.close().await;
    host.close().await;
}
