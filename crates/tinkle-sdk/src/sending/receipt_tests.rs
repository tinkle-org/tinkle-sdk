use super::*;
use crate::session_review_tests::support;
use p::media_source::Media;
use tinkle_sdk_schema::methods::messagesservice::{SEND_MEDIA, SEND_MESSAGE};

const OWNER: &str = "user:42";
const TARGET: p::Target = p::Target {
    kind: Some(p::target::Kind::ChatId(7)),
};
const ACCEPTED: p::MessageAccepted = p::MessageAccepted {
    target: Some(TARGET),
    idempotency_key: i64::MIN,
    message_id: i64::MAX,
};

fn request(media: Option<Media>) -> OutgoingRequest {
    match media {
        None => OutgoingRequest::Text(p::SendMessageRequest {
            target: Some(TARGET),
            idempotency_key: i64::MIN,
            message: "original".into(),
            ..Default::default()
        }),
        Some(media) => OutgoingRequest::Media(p::SendMediaRequest {
            target: Some(TARGET),
            idempotency_key: i64::MIN,
            media: Some(p::MediaSource { media: Some(media) }),
            ..Default::default()
        }),
    }
}

fn receipt(method: &str, accepted: p::MessageAccepted) -> Vec<u8> {
    let updates = vec![p::Update {
        change: Some(p::update::Change::MessageAccepted(accepted)),
    }];
    match method {
        SEND_MESSAGE => p::SendMessageResponse {
            updates,
            ..Default::default()
        }
        .encode_to_vec(),
        SEND_MEDIA => p::SendMediaResponse {
            updates,
            ..Default::default()
        }
        .encode_to_vec(),
        _ => unreachable!(),
    }
}

async fn check_readback(media: Option<Media>) {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let client = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        db.clone(),
    );
    client.set_principal_user_id(42).await;
    let sending = client.sending();
    let id = String::from("opaque");
    let job = sending.enqueue(id.clone(), request(media)).await.unwrap();
    assert!(db
        .transition_outgoing(OWNER, &job, OutgoingState::Dispatching, &[])
        .unwrap());
    let pending = sending.get(id.clone()).await.unwrap();
    // Live dispatch and offline recipient settlement must accept identical evidence.
    let bytes = receipt(&pending.method, ACCEPTED);
    assert_eq!(
        accepted_messages(&pending, &bytes).unwrap(),
        (vec![], vec![], vec![])
    );
    assert!(accepted_messages(&pending, &[]).is_err());
    assert!(db
        .transition_outgoing(OWNER, &pending, OutgoingState::Accepted, &bytes)
        .unwrap());
    let settled = sending.get(id.clone()).await.unwrap();
    assert_eq!(settled.response, bytes);
    for retry in [SendRetry::Never, SendRetry::ExactKeyedRequest] {
        assert_eq!(
            sending.resume(id.clone(), retry, None).await.unwrap(),
            settled
        );
    }
    assert_eq!(sending.get(id).await.unwrap(), settled);
    assert!(db
        .cached_message_ids(OWNER, &job.target_key)
        .unwrap()
        .is_empty());
    assert_eq!(db.load_journal(OWNER, &job.target_key).unwrap(), None);
}

#[tokio::test]
async fn generic_text_receipt_is_terminal_offline() {
    check_readback(None).await;
}

#[tokio::test]
async fn generic_geo_receipt_is_terminal_offline() {
    check_readback(Some(Media::Geo(Default::default()))).await;
}

#[tokio::test]
async fn generic_contact_receipt_is_terminal_offline() {
    check_readback(Some(Media::Contact(p::ContactSource {
        first_name: "A".into(),
        phone_number: "123".into(),
        ..Default::default()
    })))
    .await;
}

#[tokio::test]
async fn generic_poll_receipt_is_terminal_offline() {
    check_readback(Some(Media::Poll(p::PollSource {
        question: "Choose".into(),
        answers: [0, 1]
            .map(|n| p::PollAnswer {
                text: n.to_string(),
                option: vec![n].into(),
            })
            .into(),
        ..Default::default()
    })))
    .await;
}

#[test]
fn retained_receipt_requires_exact_identity_and_immediate_request() {
    for media in [None, Some(Media::Geo(Default::default()))] {
        let mut req = request(media);
        let (method, _, payload) = req.encode().unwrap();
        let mut job = OutgoingJob {
            job_id: "opaque".into(),
            source: "a".repeat(64),
            target_key: "target:room:7".into(),
            method: method.into(),
            payload,
            state: OutgoingState::Accepted,
            response: receipt(method, ACCEPTED),
            last_outcome: None,
            revision: 2,
            cache_generation: 0,
            cache_incarnation: 0,
        };
        assert!(accepted_messages(&job, &job.response).unwrap().0.is_empty());
        let valid = job.response.clone();
        let mut wrong_target = ACCEPTED;
        wrong_target.target = Some(p::Target {
            kind: Some(p::target::Kind::UserId(7)),
        });
        let mut wrong_key = ACCEPTED;
        wrong_key.idempotency_key = 1;
        let mut missing_id = ACCEPTED;
        missing_id.message_id = 0;
        for bad in [
            vec![],
            vec![0xff],
            valid.repeat(2),
            [valid.as_slice(), &[0x12, 0]].concat(),
            [valid.as_slice(), &[0x1a, 0]].concat(),
            [valid.as_slice(), &[0xf8, 0x07, 1]].concat(),
            receipt(method, wrong_target),
            receipt(method, wrong_key),
            receipt(method, missing_id),
        ] {
            job.response = bad;
            assert!(accepted_messages(&job, &job.response).is_err());
        }
        job.response = valid;
        job.target_key = "target:user:7".into();
        assert!(accepted_messages(&job, &job.response).is_err());
        job.target_key = "target:room:7".into();
        job.payload.extend([0xf8, 0x07, 1]);
        assert!(accepted_messages(&job, &job.response).is_err());
        match &mut req {
            OutgoingRequest::Text(r) => r.schedule_date = Some(123),
            OutgoingRequest::Media(r) => r.schedule_date = Some(123),
            OutgoingRequest::Album(_) => unreachable!(),
        }
        job.payload = req.encode().unwrap().2;
        assert!(accepted_messages(&job, &job.response).is_err());
        if let OutgoingRequest::Media(mut r) = req {
            r.schedule_date = None;
            r.media = Some(p::MediaSource {
                media: Some(Media::Voice(p::VoiceSource {
                    file_id: 1,
                    duration_ms: 10,
                    ..Default::default()
                })),
            });
            job.payload = r.encode_to_vec();
            assert!(accepted_messages(&job, &job.response).is_err());
        }
    }
}

fn dispatch(req: OutgoingRequest) -> OutgoingJob {
    let (method, _, payload) = req.encode().unwrap();
    OutgoingJob {
        job_id: "opaque".into(),
        source: "a".repeat(64),
        target_key: "target:room:7".into(),
        method: method.into(),
        payload,
        state: OutgoingState::Dispatching,
        response: vec![],
        last_outcome: None,
        revision: 1,
        cache_generation: 0,
        cache_incarnation: 0,
    }
}

#[test]
fn scheduled_withheld_readback_requires_accepted_state_and_exact_request() {
    let photo = p::MediaSource {
        media: Some(Media::Photo(p::PhotoSource {
            file_id: 81,
            ..Default::default()
        })),
    };
    let album = OutgoingRequest::Album(p::SendAlbumRequest {
        target: Some(TARGET),
        items: [1, 2]
            .map(|idempotency_key| p::AlbumItem {
                idempotency_key,
                media: Some(photo.clone()),
                ..Default::default()
            })
            .into(),
        ..Default::default()
    });
    for mut req in [request(None), request(photo.media), album] {
        let due = match &mut req {
            OutgoingRequest::Text(r) => &mut r.schedule_date,
            OutgoingRequest::Media(r) => &mut r.schedule_date,
            OutgoingRequest::Album(r) => &mut r.schedule_date,
        };
        *due = Some(2_000_000_000);
        let mut job = dispatch(req);
        assert!(accepted_messages(&job, &[]).is_err());
        job.state = OutgoingState::AcceptedPending;
        assert!(accepted_messages(&job, &[]).is_err());
        job.state = OutgoingState::Accepted;
        assert_eq!(
            accepted_messages(&job, &[]).unwrap(),
            (vec![], vec![], vec![])
        );
        job.response = vec![0x12, 0];
        assert!(accepted_messages(&job, &job.response).is_err());
        job.response.clear();
        job.target_key = "target:user:7".into();
        assert!(accepted_messages(&job, &[]).is_err());
    }
}

fn original() -> p::Message {
    p::Message {
        message_id: ACCEPTED.message_id,
        target: Some(TARGET),
        from_id: 42,
        message: "original".into(),
        accept_seq: Some(1),
        ..Default::default()
    }
}

#[tokio::test]
async fn stored_body_requires_original_sender_and_a_revision_above_the_floor() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let client = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        db.clone(),
    );
    client.set_principal_user_id(42).await;
    let sending = client.sending();
    for (id, sender) in [("foreign", 43), ("original", 42)] {
        let job = sending.enqueue(id.into(), request(None)).await.unwrap();
        assert!(db
            .transition_outgoing(OWNER, &job, OutgoingState::Dispatching, &[])
            .unwrap());
        let pending = sending.get(id.into()).await.unwrap();
        let bytes = p::SendMessageResponse {
            message: Some(p::Message {
                from_id: sender,
                body_revision: Some(2),
                ..original()
            }),
            ..Default::default()
        }
        .encode_to_vec();
        assert!(db
            .transition_outgoing(OWNER, &pending, OutgoingState::Accepted, &bytes)
            .unwrap());
        let invalidate = |revision| {
            db.apply_journal_page_fenced(
                OWNER,
                &job.target_key,
                &tinkle_sdk_storage::CacheOps {
                    body_invalidations: vec![(
                        job.target_key.clone(),
                        ACCEPTED.message_id,
                        revision,
                    )],
                    ..Default::default()
                },
                19 + revision,
                job.cache_generation,
            )
            .unwrap();
        };
        invalidate(1);
        let result = sending
            .resume(id.into(), SendRetry::ExactKeyedRequest, None)
            .await;
        if sender != 42 {
            assert!(matches!(result, Err(SendError::InvalidRequest)));
            assert!(matches!(
                sending.get(id.into()).await,
                Err(SendError::InvalidRequest)
            ));
            assert!(matches!(
                sending.enqueue(id.into(), request(None)).await,
                Err(SendError::InvalidRequest)
            ));
            assert!(db
                .cached_message_ids(OWNER, &job.target_key)
                .unwrap()
                .is_empty());
            continue;
        }
        let accepted = result.unwrap();
        assert_eq!(accepted.response, bytes);
        assert_eq!(sending.get(id.into()).await.unwrap(), accepted);
        assert_eq!(
            db.cached_message_ids(OWNER, &job.target_key).unwrap(),
            [ACCEPTED.message_id]
        );
        invalidate(2);
        let withheld = sending.get(id.into()).await.unwrap();
        assert_eq!(withheld.response, receipt(SEND_MESSAGE, ACCEPTED));
        assert_eq!(withheld.revision, accepted.revision);
        assert_eq!(
            sending
                .resume(id.into(), SendRetry::ExactKeyedRequest, None)
                .await
                .unwrap(),
            withheld
        );
        assert!(db
            .cached_message_ids(OWNER, &job.target_key)
            .unwrap()
            .is_empty());
    }
}

#[test]
fn disclosed_text_cannot_override_a_foreign_or_merged_receipt() {
    let job = dispatch(request(None));
    let body = p::SendMessageResponse {
        message: Some(original()),
        ..Default::default()
    }
    .encode_to_vec();
    let accepted = receipt(SEND_MESSAGE, ACCEPTED);
    assert!(accepted_messages(&job, &[body.clone(), accepted.clone()].concat()).is_ok());
    let foreign = receipt(
        SEND_MESSAGE,
        p::MessageAccepted {
            idempotency_key: 1,
            ..ACCEPTED
        },
    );
    for bad in [
        body.repeat(2),
        [body.clone(), foreign, accepted].concat(),
        [
            body,
            receipt(
                SEND_MESSAGE,
                p::MessageAccepted {
                    message_id: 5,
                    ..ACCEPTED
                },
            ),
        ]
        .concat(),
    ] {
        assert!(accepted_messages(&job, &bad).is_err());
    }
}

#[test]
fn keyed_text_distinguishes_withheld_identity_from_a_merged_acceptance() {
    use crate::session_review_tests::mutation_response as wire;
    let mut job = dispatch(request(None));
    job.job_id = format!("text:{}", i64::MIN as u64);
    let valid = receipt(SEND_MESSAGE, ACCEPTED);
    let single = carriers::received(SEND_MESSAGE, Ok(valid.repeat(2)), None).unwrap();
    assert_eq!(single.bytes, valid);
    assert!(accepted_messages(&job, &single).unwrap().0.is_empty());
    assert!(accepted_messages(&job, &[]).unwrap().0.is_empty());
    let merged = wire::message(4, wire::message(5, ACCEPTED.encode_to_vec().repeat(2)));
    assert!(carriers::received(SEND_MESSAGE, Ok(merged), None).is_err());
    let orphan = p::SendMessageResponse {
        users: vec![Default::default()],
        ..Default::default()
    };
    assert!(accepted_messages(&job, &orphan.encode_to_vec()).is_err());
}

#[test]
fn non_file_media_cannot_disclose_an_unrequested_file_or_status() {
    let job = dispatch(request(Some(Media::Geo(Default::default()))));
    let mut reply = p::SendMediaResponse {
        message: Some(p::Message {
            media: Some(p::Media {
                media: Some(p::media::Media::Photo(p::Photo {
                    file_id: 99,
                    ..Default::default()
                })),
            }),
            message: String::new(),
            ..original()
        }),
        ..Default::default()
    };
    assert!(accepted_messages(&job, &reply.encode_to_vec()).is_err());
    reply
        .message
        .as_mut()
        .unwrap()
        .media
        .as_mut()
        .unwrap()
        .media = Some(p::media::Media::Geo(Default::default()));
    assert!(accepted_messages(&job, &reply.encode_to_vec()).is_ok());
    reply.send_status = Some(Default::default());
    assert!(accepted_messages(&job, &reply.encode_to_vec()).is_err());
}
