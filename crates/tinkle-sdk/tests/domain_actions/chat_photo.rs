//! A retained numeric operation is not authority to read a current room photo.
use super::*;
use syntra_core::{proto::Frame, ErrorCode};
use tinkle_sdk::photo_replacement::VisualAction;
use tinkle_sdk_schema::methods::messagesservice as m;

const CHAT: i64 = 7;
const OP: i64 = i64::MAX;
const JOB: &str = "room-photo";

fn edit() -> p::EditChatPhotoRequest {
    p::EditChatPhotoRequest {
        chat_id: CHAT,
        operation_id: OP,
        photo: photo(),
    }
}

fn raw_edit() -> Vec<u8> {
    // Legal noncanonical order: a decode/re-encode must not replace the original.
    wire::joined([
        wire::scalar(3, OP as u64),
        wire::message(2, photo().unwrap().encode_to_vec()),
        wire::scalar(1, CHAT as u64),
    ])
}

fn query() -> p::GetChatPhotoUpdateRequest {
    p::GetChatPhotoUpdateRequest {
        chat_id: CHAT,
        operation_id: OP,
    }
}

fn pending() -> p::ChatPhotoUpdate {
    p::ChatPhotoUpdate {
        chat_id: CHAT,
        operation_id: OP,
        state: 1,
        revision: 1,
        ..Default::default()
    }
}

fn committed() -> p::ChatPhotoUpdate {
    p::ChatPhotoUpdate {
        state: 3,
        revision: 2,
        photo_id: Some(41),
        reference_withheld: Some(false),
        retain_until: deadline(3),
        ..pending()
    }
}

fn lookup(status: p::ChatPhotoUpdate, photo: Option<p::ChatPhoto>) -> Expected {
    let response = p::GetChatPhotoUpdateResponse {
        photo_update: Some(status),
        photo,
    };
    (
        m::GET_CHAT_PHOTO_UPDATE,
        query().encode_to_vec(),
        reply(response.encode_to_vec()),
    )
}

#[tokio::test]
async fn numeric_key_has_one_original_job_across_writers_and_reopen() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("claims.db");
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
    let other = p::EditChatPhotoRequest {
        photo: Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::FileId(10)),
        }),
        ..edit()
    };
    let (raw, typed) = tokio::join!(
        a.enqueue_action_raw("raw".into(), m::EDIT_CHAT_PHOTO.into(), raw_edit()),
        b.enqueue_chat_photo("typed".into(), other.clone())
    );
    left.close().await;
    right.close().await;
    drop((left, right));
    let (winner, loser) = match (raw, typed) {
        (Ok(job), Err(SendError::Conflict)) if job.payload == raw_edit() => (job, other),
        (Err(SendError::Conflict), Ok(job)) if job.payload == other.encode_to_vec() => {
            (job, edit())
        }
        _ => panic!("expected exactly one durable claim and one conflict"),
    };

    let client = open().await;
    let sending = client.sending();
    assert_eq!(
        sending
            .enqueue_action_raw(
                winner.job_id.clone(),
                m::EDIT_CHAT_PHOTO.into(),
                winner.payload.clone()
            )
            .await
            .unwrap(),
        winner
    );
    for chat_id in [CHAT, CHAT + 1] {
        let command = VisualAction::EditChatPhoto(p::EditChatPhotoRequest {
            chat_id,
            ..loser.clone()
        });
        assert!(matches!(
            sending
                .enqueue_visual_action(42, "alias".into(), command)
                .await,
            Err(SendError::Conflict)
        ));
    }
    assert_eq!(sending.jobs().await.unwrap().len(), 1);
    assert_eq!(sending.get(winner.job_id.clone()).await.unwrap(), winner);
    let distinct = p::EditChatPhotoRequest {
        operation_id: OP - 1,
        ..loser
    };
    sending
        .enqueue_chat_photo("distinct".into(), distinct)
        .await
        .unwrap();
    client.close().await;
}

// Frame::default() holds the response until the peer closes. Inspect the durable
// state only after the fixture has verified the exact method and request bytes.
async fn lose_reply(
    host: syntra_net::tcp::HostHandle,
    script: Arc<Mutex<std::collections::VecDeque<Expected>>>,
    attempt: impl std::future::Future<Output = Result<tinkle_sdk::OutgoingJob, SendError>>,
    inspect: impl FnOnce(),
) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut attempt = Box::pin(attempt);
        tokio::select! {
            _ = &mut attempt => panic!("command returned before socket loss"),
            () = async {
                while !script.lock().unwrap().is_empty() {
                    tokio::task::yield_now().await;
                }
            } => (),
        }
        inspect();
        host.close().await;
        assert!(matches!(
            attempt.await,
            Err(SendError::Rpc(_) | SendError::ScopeChanged)
        ));
        assert!(script.lock().unwrap().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lost_edit_then_lost_cancel_reopen_with_exact_reads_and_never_replay() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lost.db");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let bytes = raw_edit();
    assert_ne!(bytes, edit().encode_to_vec());
    let steps = vec![(m::EDIT_CHAT_PHOTO, bytes.clone(), Frame::default())];
    let (client, host, script) = scripted(open(), steps).await;
    let sending = client.sending();
    let prepared = sending
        .enqueue_action_raw(JOB.into(), m::EDIT_CHAT_PHOTO.into(), bytes.clone())
        .await
        .unwrap();
    assert_eq!(prepared.state, S::ActionPrepared);
    assert_eq!(prepared.target_key, "target:room:7");
    assert_eq!(prepared.payload, bytes);
    let read = || {
        open()
            .outgoing("user:42", &prepared.source, JOB)
            .unwrap()
            .unwrap()
    };
    assert_eq!(read(), prepared);
    let submit = sending.resume(JOB.into(), SendRetry::Never, None);
    lose_reply(host, script, submit, || {
        let dispatched = read();
        assert_eq!(dispatched.state, S::ActionDispatching);
        assert_eq!(dispatched.payload, bytes);
    })
    .await;
    client.close().await;
    drop(client);

    let unresolved = read();
    assert!(matches!(
        unresolved.state,
        S::ActionUnconfirmed | S::ActionDispatching
    ));
    assert!(unresolved.response.is_empty());
    assert_eq!(unresolved.payload, bytes);
    let steps = vec![
        lookup(pending(), None),
        (
            m::CANCEL_CHAT_PHOTO_UPDATE,
            query().encode_to_vec(),
            Frame::default(),
        ),
    ];
    let (client, host, script) = scripted(open(), steps).await;
    let sending = client.sending();
    let prior = sending
        .resume(JOB.into(), SendRetry::ExactKeyedRequest, None)
        .await
        .unwrap();
    assert_eq!(prior.state, S::ActionPending);
    assert_eq!(prior.payload, bytes);
    let cancel = sending.cancel_chat_photo_update(JOB.into(), None);
    lose_reply(host, script, cancel, || assert_eq!(read(), prior)).await;
    client.close().await;
    drop(client);
    assert_eq!(read(), prior);

    let foreign = p::ChatPhotoUpdate {
        chat_id: CHAT + 1,
        ..committed()
    };
    let steps = vec![
        (
            m::GET_CHAT_PHOTO_UPDATE,
            query().encode_to_vec(),
            profile_rpc_error(ErrorCode::NotFound),
        ),
        lookup(foreign, None),
        lookup(committed(), None),
    ];
    let (client, host, script) = scripted(open(), steps).await;
    let sending = client.sending();
    let retry = sending
        .resume(JOB.into(), SendRetry::ExactKeyedRequest, None)
        .await;
    assert!(matches!(retry, Err(SendError::Rpc(e)) if e.code() == ErrorCode::NotFound));
    assert_eq!(sending.get(JOB.into()).await.unwrap(), prior);
    assert!(matches!(
        sending.get_chat_photo_update(JOB.into(), None).await,
        Err(SendError::InvalidRequest)
    ));
    assert_eq!(sending.get(JOB.into()).await.unwrap(), prior);
    let accepted = sending
        .get_chat_photo_update(JOB.into(), None)
        .await
        .unwrap();
    assert_eq!(accepted.state, S::ActionSucceeded);
    assert_eq!(accepted.payload, bytes);
    assert!(script.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
    drop(client);

    let canceled = p::ChatPhotoUpdate {
        state: 5,
        revision: 2,
        retain_until: deadline(5),
        ..pending()
    };
    let (client, host, script) = scripted(open(), vec![lookup(canceled, None)]).await;
    let sending = client.sending();
    assert!(matches!(
        sending.get_chat_photo_update(JOB.into(), None).await,
        Err(SendError::Conflict)
    ));
    assert_eq!(sending.get(JOB.into()).await.unwrap(), accepted);
    assert_eq!(
        sending
            .retained_chat_photo_update(JOB.into())
            .await
            .unwrap(),
        Some(committed())
    );
    assert!(script.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

fn original_photo() -> p::ChatPhoto {
    p::ChatPhoto {
        photo_id: 41,
        file_id: 9,
        metadata: Some(p::ImageMetadata {
            width: 64,
            height: 64,
            format: p::ImageFormat::Png as i32,
            validation: Some(p::MediaValidation {
                profile: p::MediaValidationProfile::Image as i32,
                version: 1,
            }),
            ..Default::default()
        }),
        representation_revision: Some(1),
        ..Default::default()
    }
}

#[tokio::test]
async fn retained_lookup_checks_original_main_and_never_caches_a_photo() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let original = original_photo();
    let replacement = p::ChatPhoto {
        photo_id: 42,
        file_id: 10,
        ..original.clone()
    };
    let hidden = p::ChatPhotoUpdate {
        photo_id: None,
        reference_withheld: Some(true),
        ..committed()
    };
    let merged = wire::joined([
        wire::message(1, committed().encode_to_vec()),
        wire::message(2, replacement.encode_to_vec()),
        wire::message(2, original.encode_to_vec()),
    ]);
    let bad = [
        lookup(
            committed(),
            Some(p::ChatPhoto {
                file_id: 10,
                ..original.clone()
            }),
        ),
        lookup(
            committed(),
            Some(p::ChatPhoto {
                photo_id: 42,
                ..original.clone()
            }),
        ),
        lookup(hidden, Some(original.clone())),
        (
            m::GET_CHAT_PHOTO_UPDATE,
            query().encode_to_vec(),
            reply(merged),
        ),
    ];
    let submit = p::EditChatPhotoResponse {
        photo_update: Some(pending()),
        ..Default::default()
    };
    let mut steps = vec![(
        m::EDIT_CHAT_PHOTO,
        edit().encode_to_vec(),
        reply(submit.encode_to_vec()),
    )];
    let bad_count = bad.len();
    steps.extend(bad);
    steps.extend([lookup(committed(), Some(original)), lookup(hidden, None)]);
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, host, script) = scripted(db.clone(), steps).await;
    let sending = client.sending();
    let command = || VisualAction::EditChatPhoto(edit());
    let prepared = sending
        .enqueue_visual_action(42, JOB.into(), command())
        .await
        .unwrap();
    let dispatched = sending
        .dispatch_visual_action(42, JOB.into(), prepared.revision, command())
        .await
        .unwrap();
    assert_eq!(dispatched.state, S::ActionPending);
    let prior = sending.get(JOB.into()).await.unwrap();
    let check = || sending.get_chat_photo_update(JOB.into(), None);
    for _ in 0..bad_count {
        assert!(matches!(check().await, Err(SendError::InvalidRequest)));
        assert_eq!(sending.get(JOB.into()).await.unwrap(), prior);
        assert!(db.get_chat("user:42", CHAT).unwrap().is_none());
    }
    let accepted = check().await.unwrap();
    assert_eq!(accepted.state, S::ActionSucceeded);
    assert_eq!(
        accepted.response,
        p::EditChatPhotoResponse {
            success: true,
            photo_update: Some(committed()),
            updates: vec![],
        }
        .encode_to_vec()
    );
    assert!(db.get_chat("user:42", CHAT).unwrap().is_none());
    assert_eq!(check().await.unwrap().state, S::ActionSucceeded);
    assert_eq!(
        sending
            .retained_chat_photo_update(JOB.into())
            .await
            .unwrap(),
        Some(hidden)
    );
    assert!(db.get_chat("user:42", CHAT).unwrap().is_none());
    assert!(script.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn live_receipt_discloses_only_a_consistent_current_representation() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let current = |photo| {
        let room = p::Chat {
            chat_id: CHAT,
            chat_type: p::ChatType::Group as i32,
            photo: Some(photo),
            ..Default::default()
        };
        (
            m::GET_CHATS,
            p::GetChatsRequest {
                chat_ids: vec![CHAT],
            }
            .encode_to_vec(),
            reply(p::GetChatsResponse { chats: vec![room] }.encode_to_vec()),
        )
    };
    let enriched = |file_id| p::ChatPhoto {
        representation_revision: Some(2),
        thumbnail: Some(p::Thumbnail {
            file_id,
            width: 32,
            height: 32,
        }),
        ..original_photo()
    };
    let replacement = p::ChatPhoto {
        photo_id: 42,
        file_id: 10,
        ..original_photo()
    };
    let steps = vec![
        lookup(committed(), Some(original_photo())),
        current(enriched(11)),
        lookup(committed(), Some(enriched(11))),
        current(replacement),
        lookup(committed(), Some(enriched(11))),
        current(original_photo()),
        lookup(committed(), Some(enriched(11))),
        current(enriched(12)),
    ];
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, host, script) = scripted(db.clone(), steps).await;
    let messages = client.messages();
    for expected in [Some(enriched(11)), None, None] {
        let live = messages.get_chat_photo_update(query(), None).await.unwrap();
        assert_eq!(live.photo_update, Some(committed()));
        assert_eq!(live.photo, expected);
    }
    let conflicting = messages.get_chat_photo_update(query(), None).await;
    client.close().await;
    host.close().await;
    assert!(script.lock().unwrap().is_empty());
    assert!(db.get_chat("user:42", CHAT).unwrap().is_none());
    // Equal representation revisions cannot name different completed thumbnails.
    match conflicting {
        Err(tinkle_sdk::TinkleError::Codec(_)) => (),
        Ok(live) if live.photo.is_none() => assert_eq!(live.photo_update, Some(committed())),
        _ => panic!("contradictory equal-revision thumbnails must not authorize disclosure"),
    }
}
