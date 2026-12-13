//! Typed authoring retains original bytes in outgoing_jobs through lost results and reopen.
mod support;
use prost::Message as _;
use std::sync::{Arc, Mutex};
use tinkle_sdk::{
    sending::{AuthoredSendInput as Input, AuthoredSendState as State},
    Client, SendError, Storage,
};
use tinkle_sdk_schema::proto as p;

fn peer(id: i64) -> p::Target {
    p::Target {
        kind: Some(p::target::Kind::UserId(id)),
    }
}
fn reply() -> Input {
    Input::Reply {
        text: " exact 😀 reply \n".into(),
        message_id: 9_007_199_254_740_993,
        thread_root_id: Some(9_007_199_254_740_992),
    }
}
fn local(db: Arc<Storage>) -> Client {
    Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        db,
    )
}

#[tokio::test]
async fn prepare_freezes_inputs_and_lane_without_network_and_discovers_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("authored.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let client = local(db.clone());
    client.set_principal_user_id(42).await;
    let first = client
        .sending()
        .prepare_authored_send(42, peer(7), "gesture".into(), reply())
        .await
        .unwrap();
    assert_eq!(first.state, State::Prepared);
    assert!(first.can_retry && !first.can_dismiss);
    let original = client
        .sending()
        .get(first.operation_id.clone())
        .await
        .unwrap();
    let request = p::SendMessageRequest::decode(original.payload.as_slice()).unwrap();
    assert_eq!(request.message, " exact 😀 reply \n");
    assert_eq!(
        request.reply_to.as_ref().unwrap().reply_to_message_id,
        9_007_199_254_740_993
    );
    assert_ne!(request.idempotency_key, 0);
    assert_eq!(
        first,
        client
            .sending()
            .prepare_authored_send(42, peer(7), "gesture".into(), reply())
            .await
            .unwrap()
    );
    let mut changed = reply();
    if let Input::Reply { text, .. } = &mut changed {
        text.push('!');
    }
    assert!(matches!(
        client
            .sending()
            .prepare_authored_send(42, peer(7), "gesture".into(), changed)
            .await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        client
            .sending()
            .prepare_authored_send(42, peer(7), "second-tap".into(), reply())
            .await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        client
            .sending()
            .retry_authored_send(
                42,
                peer(8),
                first.operation_id.clone(),
                first.revision,
                None
            )
            .await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        client.sending().authored_sends(43, peer(7)).await,
        Err(SendError::ScopeChanged)
    ));
    assert!(matches!(
        client
            .sending()
            .resume(
                first.operation_id.clone(),
                tinkle_sdk::SendRetry::ExactKeyedRequest,
                None
            )
            .await,
        Err(SendError::Conflict)
    ));
    assert!(!client
        .sending()
        .discard(first.operation_id.clone())
        .await
        .unwrap());
    client.close().await;
    drop((client, db));
    let client = local(Arc::new(Storage::open(path.to_str().unwrap()).unwrap()));
    client.set_principal_user_id(42).await;
    assert_eq!(
        client.sending().authored_sends(42, peer(7)).await.unwrap(),
        vec![first.clone()]
    );
    assert_eq!(
        original.payload,
        client
            .sending()
            .get(first.operation_id)
            .await
            .unwrap()
            .payload
    );
    client.close().await;
}

#[tokio::test]
async fn typed_poll_and_daily_validation_preserve_order_and_private_destination() {
    let client = local(Arc::new(Storage::open_in_memory().unwrap()));
    client.set_principal_user_id(42).await;
    let poll = client
        .sending()
        .prepare_authored_send(
            42,
            peer(7),
            "poll".into(),
            Input::Poll {
                question: " Q? ".into(),
                answers: vec![" first ".into(), "二".into()],
            },
        )
        .await
        .unwrap();
    let job = client.sending().get(poll.operation_id).await.unwrap();
    let request = p::SendMediaRequest::decode(job.payload.as_slice()).unwrap();
    let p::media_source::Media::Poll(poll) = request.media.unwrap().media.unwrap() else {
        panic!("poll expected")
    };
    assert_eq!(poll.question, " Q? ");
    assert_eq!(
        poll.answers
            .iter()
            .map(|a| (a.text.as_str(), a.option.as_ref()))
            .collect::<Vec<_>>(),
        vec![(" first ", &[0][..]), ("二", &[1][..])]
    );
    let input = Input::DailyReply {
        text: "private".into(),
        author_id: 7,
        daily_id: i64::MAX,
    };
    assert!(client
        .sending()
        .prepare_authored_send(42, peer(8), "daily".into(), input.clone())
        .await
        .is_err());
    let daily = client
        .sending()
        .prepare_authored_send(42, peer(7), "daily".into(), input)
        .await
        .unwrap();
    let request = p::SendMessageRequest::decode(
        client
            .sending()
            .get(daily.operation_id)
            .await
            .unwrap()
            .payload
            .as_slice(),
    )
    .unwrap();
    assert_eq!(request.reply_to.unwrap().daily_id, Some(i64::MAX));
    assert_eq!(request.schedule_date, None);
    assert!(client
        .sending()
        .prepare_authored_send(
            42,
            peer(42),
            "self".into(),
            Input::DailyReply {
                text: "self".into(),
                author_id: 42,
                daily_id: 1
            }
        )
        .await
        .is_err());
    client.close().await;
}

#[tokio::test]
async fn daily_alternative_rejects_message_quote_thread_schedule_and_room_before_dispatch() {
    let client = local(Arc::new(Storage::open_in_memory().unwrap()));
    client.set_principal_user_id(42).await;
    let base = p::SendMessageRequest {
        target: Some(peer(7)),
        message: "private".into(),
        idempotency_key: i64::MIN,
        reply_to: Some(p::ReplyInput {
            daily_id: Some(8),
            ..Default::default()
        }),
        ..Default::default()
    };
    for n in 0..7 {
        let mut req = base.clone();
        match n {
            0 => req.reply_to.as_mut().unwrap().reply_to_message_id = 1,
            1 => req.reply_to.as_mut().unwrap().quote_text = "quote".into(),
            2 => req
                .reply_to
                .as_mut()
                .unwrap()
                .quote_entities
                .push(p::Entity::default()),
            3 => req.reply_to.as_mut().unwrap().thread_root_id = Some(1),
            4 => req.schedule_date = Some(i32::MAX),
            5 => {
                req.target = Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(7)),
                })
            }
            _ => req.reply_to.as_mut().unwrap().daily_id = Some(0),
        }
        assert!(client
            .sending()
            .enqueue(format!("bad-{n}"), tinkle_sdk::OutgoingRequest::Text(req))
            .await
            .is_err());
    }
    assert!(client.sending().jobs().await.unwrap().is_empty());
    let job = client
        .sending()
        .enqueue(
            "valid-private".into(),
            tinkle_sdk::OutgoingRequest::Text(base),
        )
        .await
        .unwrap();
    assert_eq!(
        p::SendMessageRequest::decode(job.payload.as_slice())
            .unwrap()
            .idempotency_key,
        i64::MIN
    );
    client.close().await;
}

#[tokio::test]
async fn lost_reply_reopen_exact_retry_withheld_success_and_terminal_cas() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outbox.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let server = tokio::spawn(async move {
        for attempt in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let seen = seen.clone();
            let handle = support::accept(stream, move |request, _| {
                assert!(request.method.ends_with("/SendMessage"));
                seen.lock().unwrap().push(request.payload);
                async move {
                    use syntra_core::proto::{
                        frame::Body, rpc_result::Outcome, Frame, RpcError, RpcResult,
                    };
                    Frame {
                        body: Some(Body::Result(RpcResult {
                            outcome: Some(if attempt == 0 {
                                Outcome::Error(RpcError {
                                    code: 14,
                                    message: "unknown outcome".into(),
                                })
                            } else {
                                Outcome::Payload(p::SendMessageResponse::default().encode_to_vec())
                            }),
                        })),
                        ..Default::default()
                    }
                }
            })
            .await
            .unwrap();
            while !handle.is_closed() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            handle.close().await;
        }
    });
    let client = Client::new_sqlite(
        config.clone(),
        support::source(),
        Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
    );
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    let first = client
        .sending()
        .prepare_authored_send(42, peer(7), "gesture".into(), reply())
        .await
        .unwrap();
    assert!(requests.lock().unwrap().is_empty());
    let uncertain = client
        .sending()
        .retry_authored_send(
            42,
            peer(7),
            first.operation_id.clone(),
            first.revision,
            None,
        )
        .await
        .unwrap();
    assert_eq!(uncertain.state, State::Unconfirmed);
    assert!(!uncertain.can_dismiss);
    client.close().await;
    drop(client);
    let client = Client::new_sqlite(
        config,
        support::source(),
        Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
    );
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    assert_eq!(
        client.sending().authored_sends(42, peer(7)).await.unwrap(),
        vec![uncertain.clone()]
    );
    assert_eq!(requests.lock().unwrap().len(), 1);
    assert!(matches!(
        client
            .sending()
            .retry_authored_send(
                42,
                peer(7),
                first.operation_id.clone(),
                first.revision,
                None
            )
            .await,
        Err(SendError::Conflict)
    ));
    let accepted = client
        .sending()
        .retry_authored_send(
            42,
            peer(7),
            uncertain.operation_id.clone(),
            uncertain.revision,
            None,
        )
        .await
        .unwrap();
    assert_eq!(accepted.state, State::AcceptedWithheld);
    assert!(!accepted.can_retry && accepted.can_dismiss);
    assert_eq!(requests.lock().unwrap().len(), 2);
    {
        let calls = requests.lock().unwrap();
        assert_eq!(calls[0], calls[1]);
    }
    assert!(client
        .sending()
        .dismiss_authored_send(
            42,
            peer(7),
            accepted.operation_id.clone(),
            uncertain.revision
        )
        .await
        .is_err());
    client
        .sending()
        .dismiss_authored_send(
            42,
            peer(7),
            accepted.operation_id.clone(),
            accepted.revision,
        )
        .await
        .unwrap();
    assert!(client
        .sending()
        .authored_sends(42, peer(7))
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        client
            .sending()
            .prepare_authored_send(42, peer(7), "gesture".into(), reply())
            .await,
        Err(SendError::Conflict)
    ));
    client.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn scheduled_pending_and_withheld_results_never_become_history_or_allow_rekey() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scheduled.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let handle = support::accept(stream, move |request, _| {
            let r = p::SendMessageRequest::decode(request.payload.as_slice()).unwrap();
            assert!(request.method.ends_with("/SendMessage"));
            seen.lock().unwrap().push(request.payload);
            async move {
                let response = p::SendMessageResponse {
                    message: (r.target == Some(peer(7))).then_some(p::Message {
                        message_id: 123,
                        target: r.target,
                        message: r.message,
                        scheduled_state: p::MessageScheduledState::Pending as i32,
                        schedule_date: r.schedule_date,
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                syntra_core::proto::Frame {
                    body: Some(syntra_core::proto::frame::Body::Result(
                        syntra_core::proto::RpcResult {
                            outcome: Some(syntra_core::proto::rpc_result::Outcome::Payload(
                                response.encode_to_vec(),
                            )),
                        },
                    )),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap();
        while !handle.is_closed() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        handle.close().await;
    });
    let client = Client::new_sqlite(
        config,
        support::source(),
        Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
    );
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    for (id, expected) in [(7, State::Scheduled), (8, State::AcceptedWithheld)] {
        let job = client
            .sending()
            .prepare_authored_send(
                42,
                peer(id),
                format!("schedule-{id}"),
                Input::ScheduledText {
                    text: "later".into(),
                    due: i32::MAX,
                },
            )
            .await
            .unwrap();
        let cancelled = tinkle_sdk::CancelToken::default();
        cancelled.cancel();
        assert_eq!(
            client
                .sending()
                .retry_authored_send(
                    42,
                    peer(id),
                    job.operation_id.clone(),
                    job.revision,
                    Some(cancelled)
                )
                .await
                .unwrap(),
            job
        );
        let accepted = client
            .sending()
            .retry_authored_send(42, peer(id), job.operation_id.clone(), job.revision, None)
            .await
            .unwrap();
        assert_eq!(accepted.state, expected);
        assert!(!accepted.can_retry && !accepted.can_dismiss);
        assert!(client
            .sending()
            .retry_authored_send(
                42,
                peer(id),
                job.operation_id.clone(),
                accepted.revision,
                None
            )
            .await
            .is_err());
        assert!(client
            .sending()
            .dismiss_authored_send(42, peer(id), job.operation_id, accepted.revision)
            .await
            .is_err());
    }
    assert_eq!(requests.lock().unwrap().len(), 2);
    assert_eq!(
        rusqlite::Connection::open(&path)
            .unwrap()
            .query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    client.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn deployment_and_account_changes_do_not_inherit_authored_jobs() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let client = local(db.clone());
    client.set_principal_user_id(42).await;
    let job = client
        .sending()
        .prepare_authored_send(42, peer(7), "scoped".into(), reply())
        .await
        .unwrap();
    let mut trust = support::trust();
    trust.scope = "other-deployment".into();
    let other = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        tinkle_sdk::TrustSource::Bootstrap(trust),
        db,
    );
    other.set_principal_user_id(42).await;
    assert!(other
        .sending()
        .authored_sends(42, peer(7))
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        other
            .sending()
            .retry_authored_send(42, peer(7), job.operation_id.clone(), job.revision, None)
            .await,
        Err(SendError::NotFound)
    ));
    client.set_principal_user_id(43).await;
    assert!(matches!(
        client
            .sending()
            .retry_authored_send(42, peer(7), job.operation_id, job.revision, None)
            .await,
        Err(SendError::ScopeChanged)
    ));
    client.close().await;
    other.close().await;
}
