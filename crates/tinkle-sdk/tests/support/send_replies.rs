use super::*;
use tinkle_sdk_schema::methods::messagesservice as m;

fn text(key: i64) -> p::SendMessageRequest {
    p::SendMessageRequest {
        target: target(),
        idempotency_key: key,
        message: "original".into(),
        ..Default::default()
    }
}

fn message(id: i64) -> p::Message {
    p::Message {
        target: target(),
        from_id: 42,
        message_id: id,
        message: "original".into(),
        accept_seq: Some(id),
        body_revision: Some(1),
        ..Default::default()
    }
}

fn accepted(key: i64, id: i64) -> p::Update {
    p::Update {
        change: Some(p::update::Change::MessageAccepted(p::MessageAccepted {
            target: target(),
            idempotency_key: key,
            message_id: id,
        })),
    }
}

enum Evidence {
    Identity,
    Removed,
    Floor(i64),
    Rebuilt,
    WithdrawAfter,
}

async fn generic_acceptance(media: bool, evidence: Evidence) {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let key = i64::MIN;
    let id = 50;
    let updates = vec![accepted(key, id)];
    let users = vec![p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id: 7,
            name: Some("withheld".into()),
            ..Default::default()
        })),
    }];
    let chats = vec![p::Chat {
        chat_id: 7,
        ..Default::default()
    }];
    let (method, request, payload, disclosed, identity) = if media {
        let req = p::SendMediaRequest {
            target: target(),
            idempotency_key: key,
            media: Some(p::MediaSource {
                media: Some(p::media_source::Media::Geo(Default::default())),
            }),
            ..Default::default()
        };
        (
            m::SEND_MEDIA,
            OutgoingRequest::Media(req.clone()),
            req.encode_to_vec(),
            p::SendMediaResponse {
                message: Some(p::Message {
                    media: Some(p::Media {
                        media: Some(p::media::Media::Geo(Default::default())),
                    }),
                    message: String::new(),
                    ..message(id)
                }),
                users,
                chats,
                ..Default::default()
            }
            .encode_to_vec(),
            p::SendMediaResponse {
                updates,
                ..Default::default()
            }
            .encode_to_vec(),
        )
    } else {
        (
            m::SEND_MESSAGE,
            OutgoingRequest::Text(text(key)),
            text(key).encode_to_vec(),
            p::SendMessageResponse {
                message: Some(message(id)),
                users,
                chats,
                ..Default::default()
            }
            .encode_to_vec(),
            p::SendMessageResponse {
                updates,
                ..Default::default()
            }
            .encode_to_vec(),
        )
    };
    let bytes = if matches!(evidence, Evidence::Identity) {
        identity.clone()
    } else {
        disclosed.clone()
    };
    let (client, host, pending) =
        scripted(db.clone(), vec![(method, payload.clone(), reply(bytes))]).await;
    let sending = client.sending();
    let frozen = sending
        .enqueue("generic".into(), request.clone())
        .await
        .unwrap();
    let withdraw = |floor| {
        let mut ops = tinkle_sdk_storage::CacheOps::default();
        if let Some(revision) = floor {
            ops.body_invalidations
                .push((frozen.target_key.clone(), id, revision));
        } else {
            ops.remove_messages.push((frozen.target_key.clone(), id));
        }
        db.apply_journal_page_fenced(
            "user:42",
            &frozen.target_key,
            &ops,
            17,
            frozen.cache_generation,
        )
        .unwrap();
    };
    match evidence {
        Evidence::Removed => withdraw(None),
        Evidence::Floor(rev) => withdraw(Some(rev)),
        Evidence::Rebuilt => {
            db.mark_rebuild("user:42", &frozen.target_key).unwrap();
            let generation = db
                .install_snapshot("user:42", &frozen.target_key, 17, 0, None)
                .unwrap();
            assert_ne!(generation, frozen.cache_generation);
        }
        _ => (),
    }
    let mut job = sending
        .resume("generic".into(), SendRetry::Never, None)
        .await
        .unwrap();
    assert_eq!(job.state, S::Accepted);
    assert_eq!(job.payload, payload);
    assert_eq!(
        db.outgoing("user:42", &job.source, "generic").unwrap(),
        Some(job.clone())
    );
    if matches!(evidence, Evidence::WithdrawAfter) {
        assert_eq!(job.response, disclosed);
        assert_eq!(sending.get("generic".into()).await.unwrap(), job);
        assert!(visible(&db, id));
        withdraw(None);
        job.response = identity;
    } else {
        assert_eq!(job.response, identity);
        assert!(db.get_user("user:42", 7).unwrap().is_none());
        assert!(db.get_chat("user:42", 7).unwrap().is_none());
    }
    assert_eq!(sending.get("generic".into()).await.unwrap(), job);
    assert_eq!(
        sending.enqueue("generic".into(), request).await.unwrap(),
        job
    );
    for retry in [SendRetry::Never, SendRetry::ExactKeyedRequest] {
        assert_eq!(
            sending.resume("generic".into(), retry, None).await.unwrap(),
            job
        );
    }
    assert!(!visible(&db, id));
    let journal = (!matches!(evidence, Evidence::Identity)).then_some(17);
    assert_eq!(
        db.load_journal("user:42", &frozen.target_key).unwrap(),
        journal
    );
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn generic_live_identity_is_terminal_without_replay() {
    for media in [false, true] {
        generic_acceptance(media, Evidence::Identity).await;
    }
}

#[tokio::test]
async fn generic_tombstoned_body_never_enters_the_receipt_or_cache() {
    for media in [false, true] {
        generic_acceptance(media, Evidence::Removed).await;
    }
}

#[tokio::test]
async fn generic_body_at_or_below_floor_never_enters_the_receipt_or_cache() {
    for media in [true, false] {
        for floor in [1, 2] {
            generic_acceptance(media, Evidence::Floor(floor)).await;
        }
    }
}

#[tokio::test]
async fn generic_readback_after_removal_keeps_only_the_accepted_identity() {
    for media in [false, true] {
        generic_acceptance(media, Evidence::WithdrawAfter).await;
    }
}

#[tokio::test]
async fn generic_acceptance_cannot_adopt_a_rebuilt_target() {
    for media in [false, true] {
        generic_acceptance(media, Evidence::Rebuilt).await;
    }
}

#[tokio::test]
async fn a_tombstone_cannot_convert_a_foreign_sender_into_an_acceptance() {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let req = text(-55);
    let bytes = p::SendMessageResponse {
        message: Some(p::Message {
            from_id: 43,
            ..message(50)
        }),
        updates: vec![accepted(-55, 50)],
        ..Default::default()
    }
    .encode_to_vec();
    let (client, host, pending) = scripted(
        db.clone(),
        vec![(m::SEND_MESSAGE, req.encode_to_vec(), reply(bytes))],
    )
    .await;
    let sending = client.sending();
    let job = sending
        .enqueue("foreign".into(), OutgoingRequest::Text(req))
        .await
        .unwrap();
    db.apply_journal_page_fenced(
        "user:42",
        &job.target_key,
        &tinkle_sdk_storage::CacheOps {
            remove_messages: vec![(job.target_key.clone(), 50)],
            ..Default::default()
        },
        17,
        job.cache_generation,
    )
    .unwrap();
    assert!(matches!(
        sending
            .resume(job.job_id.clone(), SendRetry::Never, None)
            .await,
        Err(SendError::InvalidRequest)
    ));
    let uncertain = sending.get(job.job_id).await.unwrap();
    assert_eq!(uncertain.state, S::Unconfirmed);
    assert!(uncertain.response.is_empty());
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[derive(Clone, Copy)]
enum ScheduleCase {
    RemovedLater,
    AtFloor,
    RemovedInReply,
    Pending,
}

async fn scheduled_receipt(method: &'static str, case: ScheduleCase) {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let due = Some(2_000_000_000);
    let keys = [i64::MIN, i64::MAX];
    let (request, payload) = match method {
        m::SEND_MESSAGE => {
            let r = p::SendMessageRequest {
                schedule_date: due,
                ..text(keys[0])
            };
            (OutgoingRequest::Text(r.clone()), r.encode_to_vec())
        }
        m::SEND_MEDIA => {
            let r = p::SendMediaRequest {
                target: target(),
                idempotency_key: keys[0],
                schedule_date: due,
                media: source(81),
                ..Default::default()
            };
            (OutgoingRequest::Media(r.clone()), r.encode_to_vec())
        }
        m::SEND_ALBUM => {
            let r = p::SendAlbumRequest {
                target: target(),
                schedule_date: due,
                items: keys
                    .into_iter()
                    .zip([81, 82])
                    .map(|(idempotency_key, file)| p::AlbumItem {
                        idempotency_key,
                        media: source(file),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            };
            (OutgoingRequest::Album(r.clone()), r.encode_to_vec())
        }
        _ => unreachable!(),
    };
    let pending = matches!(case, ScheduleCase::Pending);
    let last = if method == m::SEND_ALBUM { 51 } else { 50 };
    // The three scheduled responses share body, user and chat tags; no file status.
    let mut bytes = Vec::new();
    for id in 50..=last {
        let mut body = message(id);
        body.schedule_date = due;
        body.scheduled_state = if pending {
            body.accept_seq = None;
            p::MessageScheduledState::Pending as i32
        } else {
            p::MessageScheduledState::Sent as i32
        };
        if method != m::SEND_MESSAGE {
            body.message.clear();
            body.album_id = (method == m::SEND_ALBUM).then_some(9);
            body.media = Some(p::Media {
                media: Some(p::media::Media::Photo(p::Photo {
                    file_id: 81 + (id - 50),
                    ..Default::default()
                })),
            });
        }
        bytes.extend(wire::message(1, body.encode_to_vec()));
    }
    if !pending {
        let user = p::User {
            user_type: Some(p::user::UserType::Data(p::user::UserData {
                id: 7,
                name: Some("peer".into()),
                ..Default::default()
            })),
        };
        let chat = p::Chat {
            chat_id: 7,
            ..Default::default()
        };
        bytes.extend(wire::message(2, user.encode_to_vec()));
        bytes.extend(wire::message(3, chat.encode_to_vec()));
    }
    let wire = if matches!(case, ScheduleCase::RemovedInReply) {
        mixed_reply(5, bytes.clone(), 55, last)
    } else {
        bytes.clone()
    };
    let (client, host, calls) =
        scripted(db.clone(), vec![(method, payload.clone(), reply(wire))]).await;
    let sending = client.sending();
    let frozen = sending
        .enqueue("scheduled".into(), request.clone())
        .await
        .unwrap();
    let withdraw = |floor: bool| {
        let mut ops = tinkle_sdk_storage::CacheOps::default();
        if floor {
            ops.body_invalidations
                .push((frozen.target_key.clone(), last, 1));
        } else {
            ops.remove_messages.push((frozen.target_key.clone(), last));
        }
        db.apply_journal_page_fenced(
            "user:42",
            &frozen.target_key,
            &ops,
            17,
            frozen.cache_generation,
        )
        .unwrap();
    };
    if matches!(case, ScheduleCase::AtFloor) {
        withdraw(true);
    }
    let mut job = sending
        .resume("scheduled".into(), SendRetry::Never, None)
        .await
        .unwrap();
    assert_eq!(job.payload, payload);
    assert_eq!(
        job.state,
        if pending {
            S::AcceptedPending
        } else {
            S::Accepted
        }
    );
    assert_eq!(
        db.outgoing("user:42", &job.source, "scheduled").unwrap(),
        Some(job.clone())
    );
    match case {
        ScheduleCase::RemovedLater => {
            assert_eq!(job.response, bytes);
            assert_eq!(sending.get("scheduled".into()).await.unwrap(), job);
            assert!(visible(&db, last));
            withdraw(false);
            job.response.clear();
        }
        ScheduleCase::Pending => assert_eq!(job.response, bytes),
        ScheduleCase::AtFloor | ScheduleCase::RemovedInReply => {
            assert!(job.response.is_empty());
            assert!(db.get_user("user:42", 7).unwrap().is_none());
            assert!(db.get_chat("user:42", 7).unwrap().is_none());
        }
    }
    let cursor = db.load_journal("user:42", &job.target_key).unwrap();
    assert_eq!(sending.get("scheduled".into()).await.unwrap(), job);
    assert_eq!(
        sending.enqueue("scheduled".into(), request).await.unwrap(),
        job
    );
    for retry in [SendRetry::Never, SendRetry::ExactKeyedRequest] {
        assert_eq!(
            sending
                .resume("scheduled".into(), retry, None)
                .await
                .unwrap(),
            job
        );
    }
    assert!(!visible(&db, last));
    assert!(db
        .list_message_files("user:42", &job.target_key, last)
        .unwrap()
        .is_empty());
    if !matches!(case, ScheduleCase::RemovedLater) {
        assert!(!visible(&db, 50));
        assert!(db
            .list_message_files("user:42", &job.target_key, 50)
            .unwrap()
            .is_empty());
    } else if method == m::SEND_ALBUM {
        // Withholding a receipt does not delete a still-authorized sibling.
        assert!(visible(&db, 50));
    }
    assert_eq!(db.load_journal("user:42", &job.target_key).unwrap(), cursor);
    assert!(calls.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn scheduled_sent_album_readback_withholds_group_after_second_member_removal() {
    scheduled_receipt(m::SEND_ALBUM, ScheduleCase::RemovedLater).await;
}

#[tokio::test]
async fn scheduled_sent_single_readback_withholds_after_removal() {
    for method in [m::SEND_MESSAGE, m::SEND_MEDIA] {
        scheduled_receipt(method, ScheduleCase::RemovedLater).await;
    }
}

#[tokio::test]
async fn scheduled_sent_withdrawals_retain_only_acceptance() {
    for method in [m::SEND_MESSAGE, m::SEND_MEDIA, m::SEND_ALBUM] {
        scheduled_receipt(method, ScheduleCase::AtFloor).await;
    }
    scheduled_receipt(m::SEND_ALBUM, ScheduleCase::RemovedInReply).await;
}

#[tokio::test]
async fn scheduled_pending_receipts_stay_pending_without_hydration_or_retry() {
    for method in [m::SEND_MESSAGE, m::SEND_MEDIA, m::SEND_ALBUM] {
        scheduled_receipt(method, ScheduleCase::Pending).await;
    }
}

#[tokio::test]
async fn direct_send_receipts_do_not_settle_retained_jobs() {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let mut cases = action_hint_cases().into_iter();
    let media = cases.next().unwrap();
    let album = cases.next().unwrap();
    let req = text(-99);
    let response = p::SendMessageResponse {
        updates: vec![accepted(-99, 77)],
        ..Default::default()
    };
    let steps = vec![
        (
            m::SEND_MESSAGE,
            req.encode_to_vec(),
            reply(response.encode_to_vec()),
        ),
        (
            m::SEND_MEDIA,
            media.request.clone(),
            reply(media.submitted_pending.clone()),
        ),
        (
            m::SEND_ALBUM,
            album.request.clone(),
            reply(album.submitted_pending.clone()),
        ),
    ];
    let (client, host, pending) = scripted(db.clone(), steps).await;
    let sending = client.sending();
    let prepared = sending
        .enqueue("text".into(), OutgoingRequest::Text(req.clone()))
        .await
        .unwrap();
    enqueue_case(&client, "media".into(), &media).await;
    enqueue_case(&client, "album".into(), &album).await;
    let before = sending.jobs().await.unwrap();
    let direct = client.messages();
    assert_eq!(direct.send_message(req).await.unwrap(), response);
    assert_eq!(
        direct
            .send_media(p::SendMediaRequest::decode(&*media.request).unwrap())
            .await
            .unwrap()
            .encode_to_vec(),
        media.submitted_pending
    );
    assert_eq!(
        direct
            .send_album(p::SendAlbumRequest::decode(&*album.request).unwrap())
            .await
            .unwrap()
            .encode_to_vec(),
        album.submitted_pending
    );
    assert_eq!(sending.jobs().await.unwrap(), before);
    assert_eq!(sending.get("text".into()).await.unwrap(), prepared);
    assert!(!visible(&db, 77));
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn retained_text_withdrawal_keeps_only_the_keyed_identity() {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let request = text(i64::MIN);
    let body = p::SendMessageResponse {
        message: Some(message(50)),
        updates: vec![accepted(i64::MIN, 50); 2],
        ..Default::default()
    };
    let steps = vec![(
        m::SEND_MESSAGE,
        request.encode_to_vec(),
        reply(mixed_reply(4, body.encode_to_vec(), 51, 50)),
    )];
    let (client, host, pending) = scripted(db.clone(), steps).await;
    let sending = client.sending();
    let id = format!("text:{}", i64::MIN as u64);
    let frozen = sending
        .enqueue(id.clone(), OutgoingRequest::Text(request))
        .await
        .unwrap();
    let result = sending
        .resume_text(target().unwrap(), id.clone())
        .await
        .unwrap();
    assert!(matches!(
        result.outcome,
        tinkle_sdk::sending::TextOutcome::AcceptedWithheld(Some(50))
    ));
    let job = sending
        .resume(id, SendRetry::ExactKeyedRequest, None)
        .await
        .unwrap();
    assert_eq!(job.payload, frozen.payload);
    assert_eq!(job.state, S::Accepted);
    assert_eq!(
        p::SendMessageResponse::decode(&*job.response).unwrap(),
        p::SendMessageResponse {
            updates: vec![accepted(i64::MIN, 50)],
            ..Default::default()
        }
    );
    assert!(!visible(&db, 50) && !visible(&db, 51));
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn retained_send_replies_withdraw_independently_and_recover_only_by_status() {
    let _permit = TEST_ADMISSION.acquire().await.unwrap();
    for c in action_hint_cases()
        .into_iter()
        .filter(|c| matches!(c.submit, m::SEND_MEDIA | m::SEND_ALBUM))
    {
        let keys = if c.submit == m::SEND_ALBUM {
            vec![i64::MAX, -1]
        } else {
            vec![i64::MIN]
        };
        let success = send_status(&keys, 3, true);
        let mut foreign = success.clone();
        foreign.accepted.last_mut().unwrap().idempotency_key = -55;
        let mut malformed = success.clone();
        malformed.accepted[0].reference_withheld = None;
        let mut invalid = vec![
            vec![],
            wire::message(4, foreign.encode_to_vec()),
            wire::message(4, malformed.encode_to_vec()),
            c.submitted_pending.repeat(2),
        ];
        if keys.len() > 1 {
            let mut reordered = success.clone();
            reordered.accepted.swap(0, 1);
            invalid.push(wire::message(4, reordered.encode_to_vec()));
        }
        for bad in invalid {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let seed = p::SendMessageResponse {
                message: Some(message(50)),
                ..Default::default()
            };
            let steps = vec![
                (
                    m::SEND_MESSAGE,
                    text(-3).encode_to_vec(),
                    reply(seed.encode_to_vec()),
                ),
                (
                    c.submit,
                    c.request.clone(),
                    reply(mixed_reply(5, bad, 51, 50)),
                ),
                (
                    c.query,
                    c.selector.clone(),
                    reply(c.queried_success.clone()),
                ),
            ];
            let (client, host, pending) = scripted(db.clone(), steps).await;
            let sending = client.sending();
            sending
                .enqueue("seed".into(), OutgoingRequest::Text(text(-3)))
                .await
                .unwrap();
            sending
                .resume("seed".into(), SendRetry::Never, None)
                .await
                .unwrap();
            assert!(visible(&db, 50));
            let before = db.load_journal("user:42", "target:room:7").unwrap();
            enqueue_case(&client, "file".into(), &c).await;
            assert!(sending
                .resume("file".into(), SendRetry::Never, None)
                .await
                .is_err());
            let job = sending.get("file".into()).await.unwrap();
            assert!(matches!(
                job.state,
                S::ActionDispatching | S::ActionUnconfirmed
            ));
            assert!(job.response.is_empty());
            assert_eq!(job.payload, c.request);
            let recovered = sending
                .resume("file".into(), SendRetry::ExactKeyedRequest, None)
                .await
                .unwrap();
            assert_eq!(recovered.state, S::ActionSucceeded);
            assert_eq!(recovered.payload, job.payload);
            assert_eq!(
                sending.retained_send_status("file".into()).await.unwrap(),
                Some(success.clone())
            );
            assert!(!visible(&db, 50) && !visible(&db, 51));
            assert_eq!(db.load_journal("user:42", "target:room:7").unwrap(), before);
            assert!(pending.lock().unwrap().is_empty());
            client.close().await;
            host.close().await;
        }
    }
}
