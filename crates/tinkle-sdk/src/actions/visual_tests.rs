use super::*;
use crate::{session_review_tests::support, Enrollment, Storage, TrustSource};
use prost::Message;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods;

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

fn command(operation_id: i64) -> VisualAction {
    VisualAction::EditChatPhoto(p::EditChatPhotoRequest {
        chat_id: 7,
        operation_id,
        photo: Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::FileId(9)),
        }),
    })
}

type Requests = tokio::sync::mpsc::Receiver<(Vec<u8>, tokio::sync::oneshot::Sender<Outcome>)>;

async fn connect() -> (Client, syntra_net::tcp::HostHandle, Requests) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let client = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        Arc::new(Storage::open_in_memory().unwrap()),
    );
    let (tx, requests) = tokio::sync::mpsc::channel(2);
    let server = tokio::spawn(async move {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                async move {
                    let outcome = match req.method.as_str() {
                        methods::accountservice::GET_SESSIONS => Outcome::Payload(vec![]),
                        methods::connectionservice::KEEP_ALIVE => Outcome::Payload(
                            p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                        ),
                        p::EditChatPhotoRequest::METHOD | p::SendAlbumRequest::METHOD => {
                            let (reply, rx) = tokio::sync::oneshot::channel();
                            tx.send((req.payload, reply)).await.unwrap();
                            rx.await.unwrap_or(Outcome::Payload(vec![]))
                        }
                        _ => panic!("unexpected method: {}", req.method),
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    });
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    (client, server.await.unwrap(), requests)
}

#[tokio::test]
async fn prepared_dispatch_uses_stored_request_once_even_if_waiter_drops() {
    let (client, host, mut requests) = connect().await;
    let sending = client.sending();
    for key in [1, 2] {
        let id = format!("photo-{key}");
        let prepared = sending
            .enqueue_visual_action(42, id.clone(), command(key))
            .await
            .unwrap();
        let original = sending.get(id.clone()).await.unwrap();
        let dispatch =
            || sending.dispatch_visual_action(42, id.clone(), prepared.revision, command(key));
        let mut attempt = Box::pin(dispatch());
        let (bytes, reply) = tokio::select! {
            r = requests.recv() => r.unwrap(),
            result = &mut attempt => panic!("premature result: {result:?}"),
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("no request"),
        };
        assert_eq!(bytes, original.payload);
        assert_eq!(
            sending.get(id.clone()).await.unwrap().state,
            OutgoingState::ActionDispatching
        );
        assert!(matches!(dispatch().await, Err(SendError::Busy)));
        let expected = if key == 1 {
            let response = p::EditChatPhotoResponse {
                photo_update: Some(p::ChatPhotoUpdate {
                    chat_id: 7,
                    operation_id: key,
                    state: 1,
                    revision: 1,
                    ..Default::default()
                }),
                ..Default::default()
            };
            reply
                .send(Outcome::Payload(response.encode_to_vec()))
                .unwrap();
            let summary = attempt.await.unwrap();
            assert_eq!(summary.state, OutgoingState::ActionPending);
            assert_eq!(summary.revision, 2);
            OutgoingState::ActionPending
        } else {
            drop(attempt);
            drop(reply);
            OutgoingState::ActionDispatching
        };
        let current = sending
            .enqueue_visual_action(42, id.clone(), command(key))
            .await
            .unwrap();
        assert_eq!(current.state, expected);
        assert!(matches!(
            sending
                .dispatch_visual_action(42, id, current.revision, command(key))
                .await,
            Err(SendError::Conflict)
        ));
        assert!(requests.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn visual_denial_settles_unconfirmed_and_preserves_redacted_rpc() {
    let (client, host, mut requests) = connect().await;
    let sending = client.sending();
    let prepared = sending
        .enqueue_visual_action(42, "denied".into(), command(1))
        .await
        .unwrap();
    let mut attempt = Box::pin(sending.dispatch_visual_action(
        42,
        prepared.job_id.clone(),
        prepared.revision,
        command(1),
    ));
    let (_, reply) = tokio::select! {
        r = requests.recv() => r.unwrap(),
        result = &mut attempt => panic!("premature result: {result:?}"),
        _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("no request"),
    };
    let code = syntra_core::ErrorCode::PermissionDenied;
    reply
        .send(Outcome::Error(RpcError {
            code: code as i32,
            message: "private source".into(),
        }))
        .unwrap();
    let error = attempt.await.unwrap_err();
    assert!(!format!("{error:?}").contains("private source"));
    assert!(matches!(error, SendError::Rpc(e) if e.code() == code));
    assert!(!client.session_state.authenticated());
    let job = sending.get(prepared.job_id).await.unwrap();
    assert_eq!(job.state, OutgoingState::ActionUnconfirmed);
    let outcome = job.last_outcome.unwrap();
    assert_eq!(outcome.code, code as i32);
    assert!(outcome.unknown_outcome);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn withdrawal_during_dispatch_transition_blocks_the_rpc() {
    let (client, host, requests) = connect().await;
    let sending = client.sending();
    let id = "queued".to_owned();
    sending
        .enqueue_visual_action(42, id.clone(), command(1))
        .await
        .unwrap();
    let job = sending.get(id.clone()).await.unwrap();
    let generation = client.session_generation().unwrap();
    let scope = Scope::capture(&client)
        .await
        .unwrap()
        .with_generation(generation.clone());
    // Hold the commit gate so the first poll stops inside the dispatch transition.
    let gate = client.checkpoint_save.lock().await;
    let mut attempt =
        Box::pin(sending.run_action::<p::EditChatPhotoRequest>(&scope, job, false, false, None));
    assert!(futures_util::poll!(&mut attempt).is_pending());
    client.session_state.denial(generation);
    drop(gate);
    assert!(matches!(attempt.await, Err(SendError::ScopeChanged)));
    assert!(requests.is_empty());
    assert_eq!(
        sending.get(id).await.unwrap().state,
        OutgoingState::ActionDispatching
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn inactive_returning_socket_cannot_submit_prepared_visual_or_album() {
    let (client, host, requests) = connect().await;
    let sending = client.sending();
    let prepared = sending
        .enqueue_visual_action(42, "visual".into(), command(1))
        .await
        .unwrap();
    let album = p::SendAlbumRequest {
        target: Some(room(7)),
        items: [1, 2]
            .into_iter()
            .map(|file_id| p::AlbumItem {
                idempotency_key: file_id,
                media: Some(p::MediaSource {
                    media: Some(p::media_source::Media::Photo(p::PhotoSource {
                        file_id,
                        ..Default::default()
                    })),
                }),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    sending
        .enqueue("album".into(), OutgoingRequest::Album(album))
        .await
        .unwrap();
    client
        .session_state
        .denial(client.session_generation().unwrap());
    assert!(client.is_connected().await);
    assert!(matches!(
        sending
            .dispatch_visual_action(42, prepared.job_id, prepared.revision, command(1))
            .await,
        Err(SendError::ScopeChanged)
    ));
    let attempt = sending.resume("album".into(), SendRetry::Never, None);
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(5), attempt).await,
        Ok(Err(SendError::ScopeChanged))
    ));
    assert!(requests.is_empty());
    for job in sending.jobs().await.unwrap() {
        assert_eq!(job.state, OutgoingState::ActionPrepared);
        assert_eq!(job.revision, 0);
    }
    client.close().await;
    host.close().await;
}
