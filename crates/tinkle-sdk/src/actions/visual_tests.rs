use super::*;
use crate::{session_review_tests::support, Enrollment, Storage, TrustSource};
use prost::Message;
use std::time::Duration;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods;

#[path = "visual_tests/channel_photo.rs"]
mod channel_photo_tests;
#[path = "visual_tests/chat_photo.rs"]
mod chat_photo_tests;
#[path = "visual_tests/profile_operation.rs"]
mod profile_operation_tests;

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

fn profile_request() -> p::SetProfilePhotoRequest {
    p::SetProfilePhotoRequest {
        request_id: "11111111-1111-4111-8111-111111111111".into(),
        expected_revision: 7,
        source: Some(p::ProfilePhotoSource {
            file_id: 9,
            metadata: Some(p::ImageMetadata {
                width: 2,
                height: 2,
                format: 1,
                validation: Some(p::MediaValidation {
                    profile: 1,
                    version: 1,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    }
}

type Requests = tokio::sync::mpsc::Receiver<(RpcRequest, tokio::sync::oneshot::Sender<Outcome>)>;

async fn connect() -> (Client, syntra_net::tcp::HostHandle, Requests) {
    connect_with(Storage::open_in_memory().unwrap(), |_| {}).await
}

async fn connect_with(
    storage: Storage,
    configure: impl FnOnce(&mut crate::ClientConfig),
) -> (Client, syntra_net::tcp::HostHandle, Requests) {
    connect_fixture(storage, configure, false).await
}

async fn connect_fixture(
    storage: Storage,
    configure: impl FnOnce(&mut crate::ClientConfig),
    bind_account: bool,
) -> (Client, syntra_net::tcp::HostHandle, Requests) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let mut config = support::config(listener.local_addr().unwrap());
    configure(&mut config);
    let client = Client::new_sqlite(
        config,
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        Arc::new(storage),
    );
    client.set_principal_user_id(42).await;
    let mut sessions = p::GetSessionsResponse::default();
    if bind_account {
        let (store, active) =
            crate::enrollment::review_tests::fixture_store(&client, 4_102_444_800).await;
        client.bind_enrollment_store(store.clone()).await.unwrap();
        client
            .retirement
            .bind(support::trust(), &active, store, false, false);
        client.arm_retirement_schedule().await;
        sessions.sessions.push(p::Session {
            id: active.session_id,
            current: true,
            ..Default::default()
        });
    }
    let (tx, requests) = tokio::sync::mpsc::channel(2);
    let server = tokio::spawn(async move {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                let sessions = sessions.encode_to_vec();
                async move {
                    let outcome = match req.method.as_str() {
                        methods::accountservice::GET_SESSIONS => Outcome::Payload(sessions),
                        methods::connectionservice::KEEP_ALIVE => Outcome::Payload(
                            p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                        ),
                        p::EditChatPhotoRequest::METHOD
                        | p::EditChatPhotoRequest::GET
                        | p::EditPhotoRequest::METHOD
                        | p::EditPhotoRequest::GET
                        | p::EditPhotoRequest::CANCEL
                        | p::UpdateStickerAssetRequest::METHOD
                        | p::CreateStickerAssetRequest::METHOD
                        | p::CreateStickerAssetRequest::GET
                        | p::CreateStickerAssetRequest::CANCEL
                        | methods::messagesservice::GET_CHATS
                        | p::EditChatPhotoRequest::CANCEL
                        | p::SetProfilePhotoRequest::METHOD
                        | p::SetProfilePhotoRequest::CANCEL
                        | p::SetProfilePhotoRequest::GET
                        | p::SendAlbumRequest::CANCEL
                        | p::SendAlbumRequest::METHOD => {
                            let (reply, rx) = tokio::sync::oneshot::channel();
                            tx.send((req, reply)).await.unwrap();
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
    client.connect().await.unwrap();
    if bind_account {
        let review = client.subscribe_session_state().await.unwrap();
        crate::session_review_tests::review(&review).await;
        review.stop();
    }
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
        let (call, reply) = tokio::select! {
            r = requests.recv() => r.unwrap(),
            result = &mut attempt => panic!("premature result: {result:?}"),
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("no request"),
        };
        assert_eq!(call.payload, original.payload);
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
async fn raw_sticker_denial_preserves_code_but_never_echoes_private_details() {
    use tinkle_sdk_schema::methods::stickersservice as s;
    let (client, host, mut calls) = connect().await;
    let req = p::UpdateStickerAssetRequest {
        request_id: "11111111-1111-4111-8111-111111111111".into(),
        asset_id: 31,
        expected_version: 5,
        fallback_text: Some("new".into()),
        ..Default::default()
    };
    let (answer, ()) = tokio::join!(
        client.call_raw(s::UPDATE_STICKER_ASSET, req.encode_to_vec(), 3000),
        async {
            let (request, reply) = tokio::time::timeout(Duration::from_secs(3), calls.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(request.method, s::UPDATE_STICKER_ASSET);
            reply
                .send(Outcome::Error(RpcError {
                    code: crate::ErrorCode::PermissionDenied as i32,
                    message: "private diagnostic".into(),
                }))
                .unwrap();
        }
    );
    let error = answer.unwrap_err();
    assert_eq!(error.code(), crate::ErrorCode::PermissionDenied);
    assert!(!format!("{error:?}").contains("private diagnostic"));
    assert!(!client.session_state.authenticated());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn sticker_asset_claim_refusal_survives_waiter_drop_and_blocks_both_selectors() {
    use tinkle_sdk_schema::methods::stickersservice as s;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("collision.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let (client, host, mut calls) = connect_with(open(), |_| {}).await;
    let (other, peer, competing) = connect_with(open(), |_| {}).await;
    let id = "11111111-1111-4111-8111-111111111111";
    let edit = p::UpdateStickerAssetRequest {
        asset_id: 7,
        expected_version: 8,
        request_id: id.into(),
        fallback_text: Some("new".into()),
        ..Default::default()
    };
    let selector = p::GetAssetChangeRequest {
        request_id: id.into(),
        asset_id: Some(7),
    }
    .encode_to_vec();
    let mut attempt =
        Box::pin(client.call_raw(s::UPDATE_STICKER_ASSET, edit.encode_to_vec(), 5000));
    let (request, reply) = tokio::select! {
        r = calls.recv() => r.unwrap(),
        r = &mut attempt => panic!("unexpected attempt result: {r:?}"),
    };
    assert_eq!(request.method, s::UPDATE_STICKER_ASSET);
    let gate = client.checkpoint_save.lock().await;
    reply
        .send(Outcome::Error(RpcError {
            code: crate::ErrorCode::AlreadyExists as i32,
            message: "collision".into(),
        }))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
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
    for method in [s::GET_ASSET_CHANGE, s::CANCEL_ASSET_CHANGE] {
        assert!(other
            .call_raw(method, selector.clone(), 1000)
            .await
            .is_err());
    }
    drop(gate);
    tokio::time::timeout(Duration::from_secs(3), async {
        while client.photo_deliveries.available_permits() != 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let sending = other.sending();
    let job = sending.get(format!("asset-change:{id}")).await.unwrap();
    assert_eq!(job.state, OutgoingState::Rejected);
    assert!(!job.last_outcome.unwrap().unknown_outcome);
    for method in [s::GET_ASSET_CHANGE, s::CANCEL_ASSET_CHANGE] {
        assert!(other
            .call_raw(method, selector.clone(), 1000)
            .await
            .is_err());
    }
    assert!(calls.is_empty() && competing.is_empty());
    other.close().await;
    peer.close().await;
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
async fn held_cancel_never_delivers_a_commit_or_hints_after_denial_or_replacement() {
    for replace in [false, true] {
        let (client, host, mut requests) = connect().await;
        let sending = client.sending();
        let id = "held".to_string();
        let prepared = sending
            .enqueue_visual_action(42, id.clone(), command(1))
            .await
            .unwrap();
        let generation = client.session_generation().unwrap();
        let manager = client.live_mgr().await.unwrap();
        let pending = p::ChatPhotoUpdate {
            chat_id: 7,
            operation_id: 1,
            state: 1,
            revision: 1,
            ..Default::default()
        };
        let paired = async {
            let (_, tx) = requests.recv().await.unwrap();
            tx.send(Outcome::Payload(
                p::EditChatPhotoResponse::retain(pending).encode_to_vec(),
            ))
            .unwrap();
        };
        let (result, ()) = tokio::join!(
            sending.dispatch_visual_action(42, id.clone(), prepared.revision, command(1)),
            paired
        );
        assert_eq!(result.unwrap().state, OutgoingState::ActionPending);
        let mut cancel = Box::pin(sending.cancel_chat_photo_update(id.clone(), None));
        let (call, tx) = tokio::select! {
            r = requests.recv() => r.unwrap(),
            r = &mut cancel => panic!("premature decision: {r:?}"),
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("no cancel"),
        };
        assert_eq!(
            p::CancelChatPhotoUpdateRequest::decode(call.payload.as_slice()).unwrap(),
            p::CancelChatPhotoUpdateRequest {
                chat_id: 7,
                operation_id: 1,
            }
        );
        let replacement = crate::liveness::LiveGeneration::new(true, generation.source_revision);
        if replace {
            client.session_state.network(replacement.clone(), true);
        } else {
            client.session_state.denial(generation.clone());
        }
        let response = p::CancelChatPhotoUpdateResponse {
            photo_update: Some(p::ChatPhotoUpdate {
                state: 3,
                revision: 2,
                retain_until: Some(prost_types::Timestamp {
                    seconds: 2_000_000_000,
                    nanos: 0,
                }),
                reference_withheld: Some(true),
                ..pending
            }),
            updates: vec![p::Update {
                change: Some(p::update::Change::ChatPhotoUpdateChanged(
                    p::ChatPhotoUpdateChanged {
                        chat_id: 7,
                        operation_id: 1,
                        revision: 2,
                    },
                )),
            }],
        };
        tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
        assert!(cancel.await.is_err());
        assert_eq!(manager.action_hint_revision(), 0);
        assert_eq!(
            sending.retained_chat_photo_update(id).await.unwrap(),
            Some(pending)
        );
        assert!(requests.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn dropping_pending_decision_delivers_removal_but_not_addition() {
    let (client, host, _) = connect().await;
    let scope = Scope::capture(&client)
        .await
        .unwrap()
        .with_generation(client.session_generation().unwrap());
    let add = |id| p::Update {
        change: Some(p::update::Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                target: Some(room(7)),
                from_id: 3,
                message_id: id,
                accept_seq: Some(id),
                body_revision: Some(1),
                message: "body".into(),
                ..Default::default()
            }),
        })),
    };
    let remove = p::Update {
        change: Some(p::update::Change::MessagesRemoved(p::MessagesRemoved {
            target: Some(room(7)),
            removals: vec![p::MessageRemoval {
                message_id: 51,
                scope: 1,
                message_revision: None,
            }],
        })),
    };
    let caller = scope.caller();
    let mgr = caller.live_mgr().await.unwrap();
    caller
        .apply_message_updates(
            caller.message_update_scope().await.unwrap(),
            &[add(51)],
            &mgr,
        )
        .await;
    let visible = |id| {
        let snapshot = scope.storage.capture_search_snapshot("user:42").unwrap();
        scope
            .storage
            .search_reference(&snapshot, "target:room:7", id)
            .unwrap()
            .is_some()
    };
    assert!(visible(51));
    let reply = ActionReply::capture(&scope).await.unwrap();
    let response = p::CancelChatPhotoUpdateResponse {
        photo_update: Some(p::ChatPhotoUpdate {
            chat_id: 7,
            operation_id: 1,
            state: 2,
            revision: 2,
            ..Default::default()
        }),
        updates: vec![add(52), remove],
    };
    let (_, delivery) = reply
        .finish(
            p::EditChatPhotoRequest::CANCEL,
            &response.encode_to_vec(),
            decode::<p::CancelChatPhotoUpdateResponse>,
        )
        .await
        .unwrap();
    assert!(visible(51));
    drop(delivery);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while visible(51) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!visible(52));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn retained_profile_replies_withdraw_while_settlement_is_blocked() {
    for cancel in [false, true] {
        for settle in [false, true] {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let (client, host, mut requests) = connect().await;
                let sending = client.sending();
                let id = "held-profile".to_owned();
                let request = profile_request();
                let job = sending
                    .enqueue_profile_photo(id.clone(), request.clone())
                    .await
                    .unwrap();
                let caller = client.for_session_generation(client.session_generation().unwrap());
                let db = client.sqlite_storage().unwrap();
                let visible = || db.cached_message_ids("user:42", "target:room:7").unwrap();
                caller
                    .apply_message_updates(
                        caller.message_update_scope().await.unwrap(),
                        &[profile_reply_addition(51)],
                        &caller.live_mgr().await.unwrap(),
                    )
                    .await;
                assert_eq!(visible(), vec![51]);

                let pending = p::ProfilePhotoUpdate {
                    request_id: request.request_id.clone(),
                    state: 1,
                    revision: 1,
                    ..Default::default()
                };
                if cancel {
                    let (result, ()) = tokio::join!(
                        sending.resume(id.clone(), SendRetry::Never, None),
                        async {
                            let (_, tx) = requests.recv().await.unwrap();
                            tx.send(Outcome::Payload(
                                p::SetProfilePhotoResponse::retain(pending.clone()).encode_to_vec(),
                            ))
                            .unwrap();
                        }
                    );
                    assert_eq!(result.unwrap().state, OutgoingState::ActionPending);
                }
                let updates = vec![
                    profile_reply_addition(52),
                    p::Update {
                        change: Some(p::update::Change::MessagesRemoved(p::MessagesRemoved {
                            target: Some(room(7)),
                            removals: vec![p::MessageRemoval {
                                message_id: 51,
                                scope: 1,
                                message_revision: None,
                            }],
                        })),
                    },
                ];
                let (wire, expected, before, after) = if cancel {
                    (
                        p::CancelProfilePhotoUpdateResponse {
                            photo_update: Some(p::ProfilePhotoUpdate {
                                state: 2,
                                revision: 2,
                                ..pending
                            }),
                            updates,
                        }
                        .encode_to_vec(),
                        request.query(true),
                        OutgoingState::ActionPending,
                        OutgoingState::ActionProcessing,
                    )
                } else {
                    (
                        p::SetProfilePhotoResponse {
                            updates,
                            ..p::SetProfilePhotoResponse::retain(pending)
                        }
                        .encode_to_vec(),
                        request.encode_to_vec(),
                        OutgoingState::ActionDispatching,
                        OutgoingState::ActionPending,
                    )
                };
                let mut attempt = Box::pin(async {
                    if cancel {
                        sending.cancel_profile_photo_update(id.clone(), None).await
                    } else {
                        sending.resume(id.clone(), SendRetry::Never, None).await
                    }
                });
                let (call, reply) = tokio::select! {
                    call = requests.recv() => call.unwrap(),
                    result = &mut attempt => panic!("profile command did not dispatch: {result:?}"),
                };
                assert_eq!(call.payload, expected);
                // Outbox settlement needs the connection gate; the message writer does not.
                let gate = client.connect_lock.lock().await;
                reply.send(Outcome::Payload(wire)).unwrap();
                tokio::select! {
                    () = async {
                        while visible().contains(&51) {
                            tokio::task::yield_now().await;
                        }
                    } => (),
                    result = &mut attempt => panic!("profile command settled through the gate: {result:?}"),
                }
                assert!(visible().is_empty());
                assert_eq!(db.outgoing("user:42", &job.source, &id).unwrap().unwrap().state, before);

                if settle {
                    drop(gate);
                    assert_eq!(attempt.await.unwrap().state, after);
                    assert_eq!(visible(), vec![52]);
                } else {
                    drop(attempt);
                    drop(gate);
                    assert_eq!(sending.get(id.clone()).await.unwrap().state, before);
                    assert!(visible().is_empty());
                }
                client.close().await;
                host.close().await;
                assert!(requests.is_empty());
            })
            .await
            .unwrap_or_else(|_| panic!("profile reply stalled (cancel={cancel}, settle={settle})"));
        }
    }
}

#[tokio::test]
async fn retained_profile_cancel_hint_get_settlement_hits_original_deadline() {
    let budget = Duration::from_secs(4);
    let (client, host, mut requests) = connect_with(Storage::open_in_memory().unwrap(), |config| {
        config.connection.max_rpc_timeout = budget;
    })
    .await;
    let sending = client.sending();
    let id = "profile-cancel-reread".to_owned();
    let request = profile_request();
    let pending = p::ProfilePhotoUpdate {
        request_id: request.request_id.clone(),
        state: 1,
        revision: 1,
        ..Default::default()
    };
    sending
        .enqueue_profile_photo(id.clone(), request.clone())
        .await
        .unwrap();
    let (job, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(sending.resume(id.clone(), SendRetry::Never, None), async {
            let (call, reply) = requests.recv().await.unwrap();
            assert_eq!(call.method, p::SetProfilePhotoRequest::METHOD);
            assert_eq!(call.payload, request.encode_to_vec());
            reply
                .send(Outcome::Payload(
                    p::SetProfilePhotoResponse::retain(pending.clone()).encode_to_vec(),
                ))
                .unwrap();
        })
    })
    .await
    .expect("Set did not settle");
    let job = job.unwrap();
    assert_eq!(job.state, OutgoingState::ActionPending);

    let mut cancel = Box::pin(sending.cancel_profile_photo_update(id.clone(), None));
    let (call, reply) = tokio::select! {
        result = &mut cancel => panic!("Cancel did not dispatch: {result:?}"),
        call = tokio::time::timeout(budget, requests.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(call.method, p::SetProfilePhotoRequest::CANCEL);
    assert_eq!(
        call.payload,
        p::CancelProfilePhotoUpdateRequest {
            request_id: request.request_id.clone(),
        }
        .encode_to_vec()
    );
    let manager = client.live_mgr().await.unwrap();
    let revision = manager.action_hint_revision();
    host.host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.ProfilePhotoUpdateChanged".into(),
                value: p::ProfilePhotoUpdateChanged {
                    request_id: request.request_id.clone(),
                    revision: 3,
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    tokio::time::timeout(budget, async {
        while manager.action_hint_revision() == revision {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("newer profile hint was not received");

    // Spend half of Cancel's budget before the Get can start.
    tokio::time::pause();
    tokio::time::advance(budget / 2).await;
    tokio::time::resume();
    let processing = p::ProfilePhotoUpdate {
        state: 2,
        revision: 2,
        ..pending
    };
    let before_get_dispatch = tokio::time::Instant::now();
    reply
        .send(Outcome::Payload(
            p::CancelProfilePhotoUpdateResponse {
                photo_update: Some(processing.clone()),
                updates: vec![],
            }
            .encode_to_vec(),
        ))
        .unwrap();
    let (call, reply) = tokio::select! {
        result = &mut cancel => panic!("Cancel did not reread: {result:?}"),
        call = tokio::time::timeout(budget, requests.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(call.method, p::SetProfilePhotoRequest::GET);
    assert_eq!(
        call.payload,
        p::GetProfilePhotoUpdateRequest {
            request_id: request.request_id.clone(),
        }
        .encode_to_vec()
    );

    let db = client.sqlite_storage().unwrap();
    let retained = || db.outgoing("user:42", &job.source, &id).unwrap().unwrap();
    let before_get = retained();
    assert_eq!(before_get.state, OutgoingState::ActionProcessing);
    assert_eq!(before_get.revision, job.revision + 1);
    assert_eq!(request.submitted(&before_get.response).unwrap(), processing);

    let checkpoint = client.checkpoint_save.lock().await;
    reply
        .send(Outcome::Payload(
            p::GetProfilePhotoUpdateResponse {
                photo_update: Some(p::ProfilePhotoUpdate {
                    state: 3,
                    revision: 3,
                    gallery_revision: 8,
                    reference_withheld: Some(true),
                    retain_until: Some(prost_types::Timestamp {
                        seconds: 4_102_444_800,
                        nanos: 0,
                    }),
                    ..processing
                }),
                photo: None,
            }
            .encode_to_vec(),
        ))
        .unwrap();
    // The Get's storage worker takes the connection gate before waiting for the checkpoint.
    tokio::time::timeout(budget, async {
        loop {
            assert!(futures_util::poll!(&mut cancel).is_pending());
            let mut probe = Box::pin(client.connect_lock.lock());
            if futures_util::poll!(&mut probe).is_pending() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Get reply did not reach settlement");
    assert_eq!(retained(), before_get);

    // Cross the original deadline, but not a fresh one started at Get or settlement.
    tokio::time::pause();
    tokio::time::advance(budget / 2 + Duration::from_millis(100)).await;
    tokio::time::resume();
    let result = tokio::time::timeout(budget / 4, cancel)
        .await
        .expect("caller kept waiting for Get settlement past its deadline");
    assert!(
        matches!(result, Err(SendError::Rpc(error)) if error.code() == crate::ErrorCode::DeadlineExceeded)
    );
    assert!(
        before_get_dispatch.elapsed() < budget,
        "Get must time out before a fresh budget could have expired"
    );
    assert_eq!(retained(), before_get);
    drop(checkpoint);
    // Drain the admitted storage read; an expired caller must not settle the Get afterward.
    let connection = tokio::time::timeout(budget, client.connect_lock.lock())
        .await
        .expect("Get settlement worker did not release the connection gate");
    assert_eq!(retained(), before_get);
    drop(connection);
    assert!(requests.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn retained_profile_history_reread_survives_rejection_and_reply_deadline() {
    for (valid, expire) in [(false, false), (false, true), (true, true)] {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (client, host, requests) = connect().await;
            let scope = Scope::capture(&client)
                .await
                .unwrap()
                .with_generation(client.session_generation().unwrap());
            let caller = scope.caller();
            let deployment = caller.recipient_deployment().await.unwrap();
            let repairs_pending = || {
                scope.storage.message_repairs_pending("user:42", &deployment).unwrap()
            };
            let token = crate::CancelToken::new();
            let budget = caller.call_budget(2_000).unwrap();
            let method = p::SetProfilePhotoRequest::CANCEL;
            let reply = ActionReply::capture_command(&scope, method, &budget, &token)
                .await
                .unwrap();
            let bytes = p::CancelProfilePhotoUpdateResponse {
                photo_update: valid.then(|| p::ProfilePhotoUpdate {
                    request_id: "11111111-1111-4111-8111-111111111111".into(),
                    state: 2,
                    revision: 2,
                    ..Default::default()
                }),
                updates: vec![
                    profile_reply_addition(52),
                    p::Update {
                        change: Some(p::update::Change::HistoryChanged(p::HistoryChanged {
                            target: Some(room(8)),
                        })),
                    },
                ],
            }
            .encode_to_vec();
            let checkpoint = client.checkpoint_save.lock().await;
            let mut wait = Box::pin(async {
                let (_, delivery) = reply
                    .finish(method, &bytes, |receipt| {
                        let status = decode::<p::CancelProfilePhotoUpdateResponse>(receipt)?
                            .photo_update
                            .ok_or(SendError::InvalidRequest)?;
                        status.validate()?;
                        Ok(status)
                    })
                    .await?;
                // The valid branch simulates a CAS that finished while sibling writes were blocked.
                Delivery::resolve(delivery, Ok(())).await
            });
            assert!(futures_util::poll!(&mut wait).is_pending());
            assert!(!repairs_pending());

            if expire {
                tokio::time::pause();
                tokio::time::advance(std::time::Duration::from_secs(2)).await;
                tokio::time::resume();
                assert!(matches!(wait.await, Err(SendError::Rpc(error)) if error.code() == crate::ErrorCode::DeadlineExceeded));
                assert_eq!(Arc::strong_count(&scope), 2, "worker must keep the original scope");
                assert!(!repairs_pending());
                drop(checkpoint);
            } else {
                drop(checkpoint);
                assert!(matches!(wait.await, Err(SendError::InvalidRequest)));
            }

            while Arc::strong_count(&scope) != 1 {
                tokio::task::yield_now().await;
            }
            assert!(repairs_pending());
            assert!(scope.storage.cached_message_ids("user:42", "target:room:7").unwrap().is_empty());
            assert!(scope.storage.load_journal("user:42", "target:room:8").unwrap().is_none());
            assert!(requests.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }
}

fn profile_reply_addition(id: i64) -> p::Update {
    p::Update {
        change: Some(p::update::Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                target: Some(room(7)),
                from_id: 3,
                message_id: id,
                accept_seq: Some(id),
                body_revision: Some(1),
                message: "sibling".into(),
                ..Default::default()
            }),
        })),
    }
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
    // Wait past reply preflight until the dispatch worker owns the original scope.
    let mut attempt =
        Box::pin(sending.run_action::<p::EditChatPhotoRequest>(&scope, job, false, false, None));
    let gate = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            // Let the separate selector-claim read finish, but never poll the
            // dispatch transition without holding its commit gate.
            let gate = client.checkpoint_save.lock().await;
            assert!(futures_util::poll!(&mut attempt).is_pending());
            if Arc::strong_count(&scope) > 1 {
                break gate;
            }
            drop(gate);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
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

fn album_request() -> p::SendAlbumRequest {
    p::SendAlbumRequest {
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
    }
}

#[tokio::test]
async fn retained_cancel_send_withdraws_before_settlement_even_on_socket_retirement() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = connect().await;
        let db = client.sqlite_storage().unwrap();
        let generation = client.session_generation().unwrap();
        let caller = client.for_session_generation(generation.clone());
        let sending = client.sending();
        let job = sending
            .enqueue("album".into(), OutgoingRequest::Album(album_request()))
            .await
            .unwrap();
        assert!(db
            .transition_outgoing_action(
                "user:42",
                &job,
                OutgoingState::ActionDispatching,
                &[],
                None
            )
            .unwrap());
        caller
            .apply_message_updates(
                caller.message_update_scope().await.unwrap(),
                &[profile_reply_addition(51)],
                &caller.live_mgr().await.unwrap(),
            )
            .await;
        let visible = || db.cached_message_ids("user:42", "target:room:7").unwrap();
        assert_eq!(visible(), [51]);
        let mut attempt = Box::pin(sending.cancel_send(job.job_id.clone(), None));
        let (req, reply) = tokio::select! {
            call = calls.recv() => call.unwrap(),
            _ = &mut attempt => panic!("missing album cancellation"),
        };
        assert_eq!(req.method, p::SendAlbumRequest::CANCEL);
        assert_eq!(req.payload, album_request().query(true));
        let checkpoint = client.checkpoint_save.lock().await;
        let response = p::CancelSendResponse {
            send_status: Some(p::SendStatus {
                target: Some(room(7)),
                idempotency_key: 1,
                revision: 2,
                state: 2,
                ..Default::default()
            }),
            updates: vec![
                profile_reply_addition(52),
                p::Update {
                    change: Some(p::update::Change::MessagesRemoved(p::MessagesRemoved {
                        target: Some(room(7)),
                        removals: vec![p::MessageRemoval {
                            message_id: 51,
                            scope: 1,
                            message_revision: None,
                        }],
                    })),
                },
            ],
        };
        reply
            .send(Outcome::Payload(response.encode_to_vec()))
            .unwrap();
        while client.pending_message_withdrawals.load(Ordering::SeqCst) == 0 {
            assert!(futures_util::poll!(&mut attempt).is_pending());
            tokio::task::yield_now().await;
        }
        assert_eq!(client.pending_message_withdrawals.load(Ordering::SeqCst), 1);
        drop(attempt);
        host.close().await;
        generation.closed.cancelled().await;
        drop(checkpoint);
        while client.pending_message_withdrawals.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
        assert!(visible().is_empty());
        let retained = db
            .outgoing("user:42", &job.source, &job.job_id)
            .unwrap()
            .unwrap();
        assert_eq!(retained.state, OutgoingState::ActionDispatching);
        assert_eq!(retained.payload, job.payload);
        assert!(calls.is_empty());
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn inactive_returning_socket_cannot_submit_prepared_visual_or_album() {
    let (client, host, requests) = connect().await;
    let sending = client.sending();
    let prepared = sending
        .enqueue_visual_action(42, "visual".into(), command(1))
        .await
        .unwrap();
    let album = album_request();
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
