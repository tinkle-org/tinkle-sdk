use super::*;
use tinkle_sdk::photo_replacement::VisualAction;
use tinkle_sdk_schema::methods::channelsservice as ch;

fn edit(channel_id: i64) -> p::EditPhotoRequest {
    p::EditPhotoRequest {
        channel_id,
        request_id: UUID.into(),
        photo: photo(),
    }
}

fn accepted() -> p::ChannelPhotoUpdate {
    p::ChannelPhotoUpdate {
        channel_id: 7,
        request_id: UUID.into(),
        state: 3,
        revision: 2,
        retain_until: deadline(3),
        photo_id: Some(41),
        reference_withheld: Some(false),
        ..Default::default()
    }
}

fn lookup(main: i64) -> p::GetPhotoUpdateResponse {
    p::GetPhotoUpdateResponse {
        photo_update: Some(accepted()),
        photo: Some(p::ChatPhoto {
            photo_id: 41,
            file_id: main,
            representation_revision: Some(1),
            metadata: Some(p::ImageMetadata {
                width: 240,
                height: 240,
                format: 1,
                validation: Some(p::MediaValidation {
                    profile: 2,
                    version: 1,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    }
}

#[tokio::test]
async fn channel_photo_direct_lookup_returns_only_status_without_original_source_proof() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let query = p::GetPhotoUpdateRequest {
        channel_id: 7,
        request_id: UUID.into(),
    };
    let wire = lookup(9).encode_to_vec();
    let mut repeated = wire.clone();
    repeated.extend(wire::message(2, lookup(9).photo.unwrap().encode_to_vec()));
    let steps = [wire.clone(), wire, repeated]
        .map(|response| (ch::GET_PHOTO_UPDATE, query.encode_to_vec(), reply(response)));
    let (client, host, pending) = scripted(db.clone(), steps.into()).await;
    let typed = client
        .channels()
        .get_photo_update(query.clone(), None)
        .await
        .unwrap();
    assert_eq!(typed.photo_update, Some(accepted()));
    assert!(typed.photo.is_none());
    let raw = client
        .call_raw(ch::GET_PHOTO_UPDATE, query.encode_to_vec(), 3000)
        .await
        .unwrap();
    assert_eq!(raw, typed.encode_to_vec());
    assert!(client
        .channels()
        .get_photo_update(query, None)
        .await
        .is_err());
    assert_eq!(db.file_refcount("user:42", "", 9).unwrap(), 0);
    assert!(db.get_chat("user:42", 7).unwrap().is_none());
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_photo_retained_lookup_binds_the_main_without_granting_the_body() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let case = action_hint_cases()
        .into_iter()
        .find(|c| c.submit == ch::EDIT_PHOTO)
        .unwrap();
    let mut steps = vec![(
        case.submit,
        case.request.clone(),
        reply(case.submitted_pending.clone()),
    )];
    let mut duplicate = lookup(9).encode_to_vec();
    duplicate.extend(wire::message(2, lookup(9).photo.unwrap().encode_to_vec()));
    let hidden = p::GetPhotoUpdateResponse {
        photo_update: Some(p::ChannelPhotoUpdate {
            photo_id: None,
            reference_withheld: Some(true),
            ..accepted()
        }),
        photo: None,
    };
    for wire in [
        lookup(10).encode_to_vec(),
        duplicate,
        lookup(9).encode_to_vec(),
        hidden.encode_to_vec(),
        lookup(10).encode_to_vec(),
    ] {
        steps.push((case.query, case.selector.clone(), reply(wire)));
    }
    let (client, host, pending) = scripted(db.clone(), steps).await;
    let id = "retained".to_owned();
    enqueue_case(&client, id.clone(), &case).await;
    let sending = client.sending();
    let original = sending
        .resume(id.clone(), SendRetry::Never, None)
        .await
        .unwrap();
    let read = || sending.get_channel_photo_update(id.clone(), None);
    for _ in 0..2 {
        assert!(matches!(read().await, Err(SendError::InvalidRequest)));
        assert_eq!(sending.get(id.clone()).await.unwrap(), original);
    }
    let committed = read().await.unwrap();
    assert_eq!(committed.state, S::ActionSucceeded);
    assert_eq!(
        committed.response,
        p::EditPhotoResponse {
            success: true,
            photo_update: Some(accepted()),
            updates: vec![],
        }
        .encode_to_vec()
    );
    let withheld = read().await.unwrap();
    assert_eq!(withheld.state, S::ActionSucceeded);
    assert!(matches!(read().await, Err(SendError::InvalidRequest)));
    assert_eq!(sending.get(id.clone()).await.unwrap(), withheld);
    assert_eq!(
        sending
            .retained_channel_photo_update(id.clone())
            .await
            .unwrap(),
        hidden.photo_update
    );
    assert_eq!(
        db.outgoing_action_evidence("user:42", &committed.source, &id)
            .unwrap(),
        Some(accepted().encode_to_vec())
    );
    assert!(db.get_chat("user:42", 7).unwrap().is_none());
    for file in [9, 10] {
        assert_eq!(db.file_refcount("user:42", "", file).unwrap(), 0);
    }
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_photo_uuid_has_one_original_across_races_discard_and_restart() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("channel");
    let open = async || {
        let client = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            returning(),
            Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
        );
        client.set_principal_user_id(42).await;
        client
    };
    let left = open().await;
    let right = open().await;
    let a = left.sending();
    let b = right.sending();
    let (raw, typed) = tokio::join!(
        a.enqueue_action_raw("raw".into(), ch::EDIT_PHOTO.into(), edit(7).encode_to_vec()),
        b.enqueue_channel_photo("typed".into(), edit(8))
    );
    let winner = match (raw, typed) {
        (Ok(job), Err(SendError::Conflict)) | (Err(SendError::Conflict), Ok(job)) => job,
        _ => panic!("expected exactly one channel binding"),
    };
    assert_eq!(
        a.enqueue_action_raw(
            winner.job_id.clone(),
            ch::EDIT_PHOTO.into(),
            winner.payload.clone()
        )
        .await
        .unwrap(),
        winner
    );
    let (discarded, reused) = tokio::join!(
        a.discard(winner.job_id.clone()),
        b.enqueue_visual_action(42, "alias".into(), VisualAction::EditChannelPhoto(edit(9)))
    );
    assert!(discarded.unwrap());
    assert!(matches!(reused, Err(SendError::Conflict)));
    left.close().await;
    right.close().await;
    drop((left, right));
    let reopened = open().await;
    let sending = reopened.sending();
    for id in ["alias".into(), winner.job_id] {
        assert!(matches!(
            sending.enqueue_channel_photo(id, edit(9)).await,
            Err(SendError::Conflict)
        ));
    }
    assert!(sending.jobs().await.unwrap().is_empty());
    reopened.close().await;
}

#[tokio::test]
async fn channel_photo_raw_wire_rejects_merged_fields_and_shares_the_uuid_reservation() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let case = action_hint_cases()
        .into_iter()
        .find(|c| c.submit == ch::EDIT_PHOTO)
        .unwrap();
    let raw = wire::joined([
        wire::message(3, UUID.as_bytes()),
        wire::message(2, photo().unwrap().encode_to_vec()),
        wire::scalar(1, 7),
    ]);
    let (client, host, pending) = scripted(
        Arc::new(Storage::open_in_memory().unwrap()),
        vec![
            (ch::EDIT_PHOTO, raw.clone(), reply(case.submitted_pending)),
            (
                ch::GET_PHOTO_UPDATE,
                case.selector.clone(),
                reply(case.queried_success),
            ),
        ],
    )
    .await;
    for (method, original) in [
        (ch::EDIT_PHOTO, &raw),
        (ch::GET_PHOTO_UPDATE, &case.selector),
        (ch::CANCEL_PHOTO_UPDATE, &case.selector),
    ] {
        let mut merged = original.clone();
        merged.extend(wire::scalar(1, 7));
        assert!(client.call_raw(method, merged, 2000).await.is_err());
    }
    let merged = wire::joined([
        wire::scalar(1, 7),
        wire::message(2, wire::joined([wire::scalar(1, 9), wire::scalar(1, 9)])),
        wire::message(3, UUID.as_bytes()),
    ]);
    assert!(client
        .call_raw(ch::EDIT_PHOTO, merged.clone(), 2000)
        .await
        .is_err());
    assert!(matches!(
        client
            .sending()
            .enqueue_action_raw("raw".into(), ch::EDIT_PHOTO.into(), merged)
            .await,
        Err(SendError::InvalidRequest)
    ));
    client.call_raw(ch::EDIT_PHOTO, raw, 2000).await.unwrap();
    assert!(matches!(
        client
            .sending()
            .enqueue_channel_photo("new".into(), edit(8))
            .await,
        Err(SendError::Conflict)
    ));
    client
        .call_raw(ch::GET_PHOTO_UPDATE, case.selector, 2000)
        .await
        .unwrap();
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}
