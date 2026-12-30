use super::*;
use tinkle_sdk::{OutgoingRequest, OutgoingState as S, SendError, SendRetry};

async fn enqueue_text(client: &Client, id: &str) {
    client
        .sending()
        .enqueue(
            id.into(),
            OutgoingRequest::Text(SendMessageRequest {
                target: target(),
                message: "accepted".into(),
                idempotency_key: 9,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
}

async fn enqueue_media(client: &Client, id: &str) {
    client
        .sending()
        .enqueue(
            id.into(),
            OutgoingRequest::Media(SendMediaRequest {
                target: target(),
                idempotency_key: 9,
                media: Some(MediaSource {
                    media: Some(media_source::Media::Photo(PhotoSource {
                        file_id: 81,
                        ..Default::default()
                    })),
                }),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
}

fn status() -> SendStatus {
    SendStatus {
        target: target(),
        idempotency_key: 9,
        revision: 2,
        state: SendState::Succeeded as i32,
        accepted: vec![SendReceipt {
            idempotency_key: 9,
            message_id: Some(body().message_id),
            reference_withheld: Some(false),
            ..Default::default()
        }],
        retain_until: Some(prost_types::Timestamp {
            seconds: 2_000_000_000,
            nanos: 0,
        }),
        ..Default::default()
    }
}

async fn seed(client: &Client, f: &Fixture) {
    rows(f, vec![data("previous disclosure", None)]);
    client.load_dialogs(dialogs_request()).await.unwrap();
    assert_basic(client, f, "previous disclosure").await;
    f.state.lock().unwrap().account_data.viewer.rows = None;
}

async fn assert_withdrawn(client: &Client) {
    assert!(matches!(
        stable_snapshot(|| client.local_users(OWNER, vec![PEER]))
            .await
            .unwrap()[0],
        LocalUser::Unknown { user_id: PEER }
    ));
}

#[tokio::test]
async fn failed_outbox_settlement_withholds_text_sidecars() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("send-cas.sqlite");
    let (client, _) = manual(&f, &path).await;
    let sql = rusqlite::Connection::open(path).unwrap();
    // Reject settlement, not the dispatch record or the separate directory write.
    sql.execute_batch(
        "CREATE TRIGGER reject_settlement BEFORE UPDATE ON outgoing_jobs
        WHEN OLD.state=1 BEGIN SELECT RAISE(ABORT,'settlement failure'); END;",
    )
    .unwrap();

    for (id, matches) in [("matching", true), ("mismatched", false)] {
        seed(&client, &f).await;
        enqueue_text(&client, id).await;
        let mut message = body();
        if !matches {
            message.target = Some(Target {
                kind: Some(target::Kind::ChatId(6)),
            });
        }
        reply(
            &f,
            messages::SEND_MESSAGE,
            SendMessageResponse {
                message: Some(message),
                users: vec![data("live reply", None)],
                ..Default::default()
            },
        );
        assert!(matches!(
            client
                .sending()
                .resume(id.into(), SendRetry::Never, None)
                .await,
            Err(SendError::Storage)
        ));
        assert_withdrawn(&client).await;
        let calls = f.state.lock().unwrap().application_calls;
        let job = client
            .sending()
            .resume(id.into(), SendRetry::Never, None)
            .await
            .unwrap();
        assert_eq!(job.state, S::Dispatching);
        assert!(job.response.is_empty());
        assert_eq!(f.state.lock().unwrap().application_calls, calls);
    }
    client.stop().await;
}

#[tokio::test]
async fn failed_media_settlement_does_not_release_a_matching_user() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("media-cas.sqlite");
    let (client, _) = manual(&f, &path).await;
    seed(&client, &f).await;
    enqueue_media(&client, "media").await;
    let sql = rusqlite::Connection::open(path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_media BEFORE UPDATE ON outgoing_jobs
         WHEN NEW.state=16 BEGIN SELECT RAISE(ABORT,'blocked'); END;",
    )
    .unwrap();
    let mut message = body();
    message.message.clear();
    message.media = Some(Media {
        media: Some(media::Media::Photo(Photo {
            file_id: 81,
            ..Default::default()
        })),
    });
    reply(
        &f,
        messages::SEND_MEDIA,
        SendMediaResponse {
            message: Some(message),
            send_status: Some(status()),
            users: vec![data("not committed", None)],
            ..Default::default()
        },
    );
    let sending = client.sending();
    assert!(matches!(
        sending.resume("media".into(), SendRetry::Never, None).await,
        Err(SendError::Storage)
    ));
    assert_eq!(
        sending.get("media".into()).await.unwrap().state,
        S::ActionDispatching
    );
    assert_withdrawn(&client).await;
    client.stop().await;
}

#[tokio::test]
async fn action_sidecars_are_bound_and_finished_before_hydration_or_query_settlement() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("send-status.sqlite")).await;

    for id in [
        "missing",
        "wrong-key",
        "wrong-body",
        "wrong-file",
        "matching",
    ] {
        seed(&client, &f).await;
        enqueue_media(&client, id).await;
        let mut receipt = status();
        let mut message = body();
        message.message.clear();
        message.media = Some(Media {
            media: Some(media::Media::Photo(Photo {
                file_id: if id == "wrong-file" { 82 } else { 81 },
                ..Default::default()
            })),
        });
        if id == "wrong-key" {
            receipt.idempotency_key += 1;
            receipt.accepted[0].idempotency_key += 1;
        }
        if id == "wrong-body" {
            message.message_id += 1;
        }
        reply(
            &f,
            messages::SEND_MEDIA,
            SendMediaResponse {
                message: Some(message),
                send_status: (id != "missing").then_some(receipt),
                users: vec![data("media disclosure", None)],
                ..Default::default()
            },
        );
        let sending = client.sending();
        let mut resume = Box::pin(sending.resume(id.into(), SendRetry::Never, None));
        if matches!(id, "missing" | "wrong-key") {
            assert!(matches!(resume.await, Err(SendError::InvalidRequest)));
            assert_withdrawn(&client).await;
            assert_eq!(
                sending.get(id.into()).await.unwrap().state,
                S::ActionDispatching
            );
            // A second unbound envelope cannot advance the job. No mutation is replayed.
            seed(&client, &f).await;
            reply(
                &f,
                messages::GET_SEND_STATUS,
                GetSendStatusResponse {
                    send_status: None,
                    users: vec![data("unbound status disclosure", None)],
                    ..Default::default()
                },
            );
            assert!(matches!(
                sending.get_send_status(id.into(), None).await,
                Err(SendError::InvalidRequest)
            ));
            assert_withdrawn(&client).await;
            let mut withheld = status();
            withheld.accepted[0].message_id = None;
            withheld.accepted[0].reference_withheld = Some(true);
            seed(&client, &f).await;
            reply(
                &f,
                messages::GET_SEND_STATUS,
                GetSendStatusResponse {
                    send_status: Some(withheld),
                    users: vec![data("status never grants fields", None)],
                    ..Default::default()
                },
            );
            let calls = f.state.lock().unwrap().application_calls;
            let recovered = sending
                .resume(id.into(), SendRetry::ExactKeyedRequest, None)
                .await
                .unwrap();
            assert_eq!(recovered.state, S::ActionSucceeded);
            assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
            assert_withdrawn(&client).await;
        } else {
            rows(&f, vec![]);
            let gate = arm(&f, messages::GET_MESSAGES);
            tokio::select! {
                _ = &mut resume => panic!("send did not reach hydration"),
                entered = timeout(WAIT, gate.entered.notified()) => entered.unwrap(),
            }
            if id == "matching" {
                assert_basic(&client, &f, "media disclosure").await;
            } else {
                assert_withdrawn(&client).await;
            }
            assert_eq!(
                sending.get(id.into()).await.unwrap().state,
                S::ActionSucceeded
            );
            gate.released.notify_one();
            assert_eq!(
                timeout(WAIT, resume).await.unwrap().unwrap().state,
                S::ActionSucceeded
            );
            f.state.lock().unwrap().account_data.viewer.rows = None;
        }
    }
    client.stop().await;
}

#[tokio::test]
async fn cancel_during_send_sidecars_retains_withdrawal_and_settles_the_receipt() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, store) = manual(&f, &dir.path().join("send-cancel.sqlite")).await;
    seed(&client, &f).await;
    enqueue_text(&client, "text").await;
    reply(
        &f,
        messages::SEND_MESSAGE,
        SendMessageResponse {
            message: Some(body()),
            users: vec![data("interrupted disclosure", None)],
            ..Default::default()
        },
    );
    let gate = arm(&f, messages::SEND_MESSAGE);
    let token = tinkle_sdk::CancelToken::new();
    let sending = client.sending();
    let mut resume = Box::pin(sending.resume("text".into(), SendRetry::Never, Some(token.clone())));
    tokio::select! {
        _ = &mut resume => panic!("send completed before reply"),
        entered = timeout(WAIT, gate.entered.notified()) => entered.unwrap(),
    }
    store.snapshot_gate.store(true, Ordering::SeqCst);
    gate.released.notify_one();
    tokio::select! {
        _ = &mut resume => panic!("send completed before the directory merge wait"),
        entered = timeout(WAIT, store.snapshot_entered.notified()) => entered.unwrap(),
    }
    token.cancel();
    let job = timeout(WAIT, resume).await.unwrap().unwrap();
    assert_eq!(job.state, S::Accepted);
    assert_withdrawn(&client).await;
    client.stop().await;
}

#[tokio::test]
async fn directory_capture_storage_failure_does_not_block_sends_or_status_recovery() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("send-preflight.sqlite");
    let (client, _) = manual(&f, &path).await;
    seed(&client, &f).await;
    enqueue_text(&client, "text").await;
    enqueue_media(&client, "media").await;
    let sql = rusqlite::Connection::open(path).unwrap();
    sql.execute_batch("ALTER TABLE directory_v1 RENAME TO held_directory")
        .unwrap();

    reply(
        &f,
        messages::SEND_MESSAGE,
        SendMessageResponse {
            message: Some(body()),
            users: vec![data("cannot authorize", None)],
            ..Default::default()
        },
    );
    let sending = client.sending();
    assert_eq!(
        sending
            .resume("text".into(), SendRetry::Never, None)
            .await
            .unwrap()
            .state,
        S::Accepted
    );
    let mut pending = status();
    pending.state = SendState::Pending as i32;
    pending.revision = 1;
    pending.accepted.clear();
    pending.retain_until = None;
    reply(
        &f,
        messages::SEND_MEDIA,
        SendMediaResponse {
            send_status: Some(pending.clone()),
            ..Default::default()
        },
    );
    assert_eq!(
        sending
            .resume("media".into(), SendRetry::Never, None)
            .await
            .unwrap()
            .state,
        S::ActionPending
    );
    reply(
        &f,
        messages::GET_SEND_STATUS,
        GetSendStatusResponse {
            send_status: Some(pending),
            ..Default::default()
        },
    );
    assert_eq!(
        sending
            .get_send_status("media".into(), None)
            .await
            .unwrap()
            .state,
        S::ActionPending
    );

    sql.execute_batch("ALTER TABLE held_directory RENAME TO directory_v1")
        .unwrap();
    assert_withdrawn(&client).await;
    client.stop().await;
}
