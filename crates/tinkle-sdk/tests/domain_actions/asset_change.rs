//! Original keys are shared by creates and updates, never by the current head.
use super::*;
use tinkle_sdk_schema::methods::stickersservice as s;

fn create() -> p::CreateStickerAssetRequest {
    p::CreateStickerAssetRequest {
        kind: 1,
        request_id: UUID.into(),
        source: asset(),
        ..Default::default()
    }
}

fn update() -> p::UpdateStickerAssetRequest {
    p::UpdateStickerAssetRequest {
        asset_id: 31,
        expected_version: 5,
        request_id: UUID.into(),
        fallback_text: Some("new".into()),
        ..Default::default()
    }
}

#[tokio::test]
async fn lost_asset_submit_and_cancel_reopen_only_by_the_original_selector() {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    for case in action_hint_cases()
        .into_iter()
        .filter(|case| case.query == s::GET_ASSET_CHANGE)
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("uncertain");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        for (method, payload) in [
            (case.submit, case.request.clone()),
            (s::CANCEL_ASSET_CHANGE, case.selector.clone()),
        ] {
            let (client, host, requests) =
                scripted(open(), vec![(method, payload.clone(), Default::default())]).await;
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let mut pending = Box::pin(client.call_raw(method,payload,3000));
                tokio::select! {
                    result = &mut pending => panic!("unexpected early command result: {result:?}"),
                    () = async {
                        while !requests.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
                    } => {}
                }
                host.close().await;
                assert!(pending.await.is_err());
            }).await.unwrap();
            client.close().await;
            drop(client);
            let expected = if method == case.submit {
                case.queried_pending.clone()
            } else {
                case.queried_success.clone()
            };
            let (client, host, requests) = scripted(
                open(),
                vec![(case.query, case.selector.clone(), reply(expected.clone()))],
            )
            .await;
            let status = client
                .call_raw(case.query, case.selector.clone(), 3000)
                .await
                .unwrap();
            assert_eq!(status, expected);
            assert!(requests.lock().unwrap().is_empty());
            assert!(client
                .call_raw(case.submit, case.request.clone(), 3000)
                .await
                .is_err());
            client.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn sticker_asset_uuid_survives_discard_and_cannot_move_between_methods() {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("assets");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (left, server, a) = scripted(open(), vec![]).await;
    let (right, peer, b) = scripted(open(), vec![]).await;
    let one = left.sending();
    let two = right.sending();
    let (add, edit) = tokio::join!(
        one.enqueue_create_asset("create".into(), create()),
        two.enqueue_update_asset("update".into(), update()),
    );
    let job = match (add, edit) {
        (Ok(row), Err(SendError::Conflict)) | (Err(SendError::Conflict), Ok(row)) => row,
        _ => panic!("one actor UUID must have exactly one retained winner"),
    };
    assert_eq!(
        two.enqueue_action_raw(job.job_id.clone(), job.method.clone(), job.payload.clone())
            .await
            .unwrap(),
        job
    );
    assert!(one.discard(job.job_id).await.unwrap());
    assert!(a.lock().unwrap().is_empty() && b.lock().unwrap().is_empty());
    left.close().await;
    right.close().await;
    server.close().await;
    peer.close().await;
    drop((left, right));
    let (client, host, requests) = scripted(open(), vec![]).await;
    let sending = client.sending();
    assert!(matches!(
        sending
            .enqueue_create_asset("another".into(), create())
            .await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        sending
            .enqueue_update_asset("reused".into(), update())
            .await,
        Err(SendError::Conflict)
    ));
    for asset_id in [None, Some(31)] {
        let q = p::GetAssetChangeRequest {
            request_id: UUID.into(),
            asset_id,
        };
        assert!(client
            .stickers()
            .get_asset_change(q.clone(), None)
            .await
            .is_err());
        assert!(client
            .call_raw(s::CANCEL_ASSET_CHANGE, q.encode_to_vec(), 3000)
            .await
            .is_err());
    }
    assert!(requests.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn sticker_asset_direct_attempt_preserves_wire_and_original_create_locator() {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    let case = action_hint_cases()
        .into_iter()
        .find(|c| c.submit == s::CREATE_STICKER_ASSET)
        .unwrap();
    let request = wire::joined([
        wire::message(4, UUID.as_bytes()),
        wire::scalar(1, 1),
        wire::message(2, asset().unwrap().encode_to_vec()),
    ]);
    let (client, host, pending) = scripted(
        Arc::new(Storage::open_in_memory().unwrap()),
        vec![
            (
                case.submit,
                request.clone(),
                reply(case.submitted_pending.clone()),
            ),
            (
                case.query,
                case.selector.clone(),
                reply(case.queried_success.clone()),
            ),
        ],
    )
    .await;
    let duplicate = wire::joined([request.clone(), wire::message(4, UUID.as_bytes())]);
    assert!(client
        .call_raw(case.submit, duplicate.clone(), 3000)
        .await
        .is_err());
    assert!(client
        .sending()
        .enqueue_action_raw("bad".into(), case.submit.into(), duplicate)
        .await
        .is_err());
    assert_eq!(
        client
            .call_raw(case.submit, request.clone(), 3000)
            .await
            .unwrap(),
        case.submitted_pending
    );
    assert!(client.call_raw(case.submit, request, 3000).await.is_err());
    let wrong = p::GetAssetChangeRequest {
        request_id: UUID.into(),
        asset_id: Some(31),
    };
    assert!(client
        .stickers()
        .get_asset_change(wrong, None)
        .await
        .is_err());
    assert_eq!(
        client
            .call_raw(case.query, case.selector, 3000)
            .await
            .unwrap(),
        case.queried_success
    );
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}
