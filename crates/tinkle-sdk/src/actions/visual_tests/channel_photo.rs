use super::*;
use methods::channelsservice as rpc;
use tokio::time::timeout;

const UUID: &str = "11111111-1111-4111-8111-111111111111";
const JOB: &str = "channel";

fn edit() -> p::EditPhotoRequest {
    p::EditPhotoRequest {
        channel_id: 7,
        request_id: UUID.into(),
        photo: Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::FileId(9)),
        }),
    }
}

async fn refused(client: &Client) {
    let sending = client.sending();
    let query = p::GetPhotoUpdateRequest {
        channel_id: 7,
        request_id: UUID.into(),
    };
    let cancel = p::CancelPhotoUpdateRequest {
        channel_id: 7,
        request_id: UUID.into(),
    };
    assert!(matches!(
        sending.get_channel_photo_update(JOB.into(), None).await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        sending.cancel_channel_photo_update(JOB.into(), None).await,
        Err(SendError::Conflict)
    ));
    assert!(client
        .channels()
        .get_photo_update(query.clone(), None)
        .await
        .is_err());
    assert!(client
        .channels()
        .cancel_photo_update(cancel.clone(), None)
        .await
        .is_err());
    assert!(client
        .call_raw(rpc::GET_PHOTO_UPDATE, query.encode_to_vec(), 1000)
        .await
        .is_err());
    assert!(client
        .call_raw(rpc::CANCEL_PHOTO_UPDATE, cancel.encode_to_vec(), 1000)
        .await
        .is_err());
    sending.recover_next_action(&mut VecDeque::new()).await;
}

#[tokio::test]
async fn channel_photo_collision_is_fenced_across_handles_and_after_waiter_drop() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("channels");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let (client, host, mut calls) = connect_with(open(), |_| {}).await;
    let (other, peer, competing) = connect_with(open(), |_| {}).await;
    let sending = client.sending();
    sending
        .enqueue_channel_photo(JOB.into(), edit())
        .await
        .unwrap();
    let mut attempt = Box::pin(sending.resume(JOB.into(), SendRetry::Never, None));
    let (request, reply) = tokio::select! {
        r = calls.recv() => r.unwrap(),
        r = &mut attempt => panic!("unexpected dispatch: {r:?}"),
    };
    assert_eq!(request.method, rpc::EDIT_PHOTO);
    assert_eq!(request.payload, edit().encode_to_vec());
    timeout(Duration::from_secs(3), refused(&other))
        .await
        .unwrap();
    let checkpoint = client.checkpoint_save.lock().await;
    reply
        .send(Outcome::Error(RpcError {
            code: crate::ErrorCode::AlreadyExists as i32,
            message: "UUID collision".into(),
        }))
        .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            assert!(futures_util::poll!(&mut attempt).is_pending());
            if futures_util::poll!(Box::pin(client.connect_lock.lock())).is_pending() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(attempt);
    timeout(Duration::from_secs(3), refused(&other))
        .await
        .unwrap();
    drop(checkpoint);
    timeout(Duration::from_secs(3), async {
        while client.photo_deliveries.available_permits() != 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let job = sending.get(JOB.into()).await.unwrap();
    assert_eq!(job.state, OutgoingState::Rejected);
    assert!(!job.last_outcome.unwrap().unknown_outcome);
    timeout(Duration::from_secs(3), refused(&other))
        .await
        .unwrap();
    assert!(sending.discard(JOB.into()).await.unwrap());
    assert!(matches!(
        other
            .sending()
            .enqueue_channel_photo("replacement".into(), edit())
            .await,
        Err(SendError::Conflict)
    ));
    assert!(other
        .call_raw(rpc::EDIT_PHOTO, edit().encode_to_vec(), 1000)
        .await
        .is_err());
    assert!(calls.is_empty() && competing.is_empty());
    other.close().await;
    peer.close().await;
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_photo_legacy_ambiguous_collision_is_not_a_recovery_selector() {
    let (client, host, calls) = connect().await;
    let sending = client.sending();
    let job = sending
        .enqueue_channel_photo(JOB.into(), edit())
        .await
        .unwrap();
    let db = client.sqlite_storage().unwrap();
    let p = "user:42";
    assert!(db
        .transition_outgoing_action(p, &job, OutgoingState::ActionDispatching, &[], None)
        .unwrap());
    let job = sending.get(JOB.into()).await.unwrap();
    let collision = tinkle_sdk_storage::OutgoingOutcome {
        code: crate::ErrorCode::AlreadyExists as i32,
        raw_code: None,
        unknown_outcome: true,
    };
    assert!(db
        .transition_outgoing_action(
            p,
            &job,
            OutgoingState::ActionUnconfirmed,
            &[],
            Some(&collision)
        )
        .unwrap());
    let before = sending.get(JOB.into()).await.unwrap();
    timeout(Duration::from_secs(3), async {
        refused(&client).await;
        assert!(matches!(
            sending
                .resume(JOB.into(), SendRetry::ExactKeyedRequest, None)
                .await,
            Err(SendError::Conflict)
        ));
    })
    .await
    .unwrap();
    assert_eq!(sending.get(JOB.into()).await.unwrap(), before);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}
