//! Durable domain-key recovery, cancellation races and independent accepted identities.
#![cfg(tinkle_async_actions)]
#[path = "domain_actions/asset_change.rs"]
mod asset_change;
#[path = "domain_actions/channel_photo.rs"]
mod channel_photo;
#[path = "domain_actions/chat_photo.rs"]
mod chat_photo;
mod support;
#[path = "support/mutation_response.rs"]
mod wire;
use prost::Message;
use std::sync::{
    atomic::{AtomicI32, Ordering},
    Arc, Mutex,
};
use syntra_core::secure_channel::{self, Mode, Secret32};
use tinkle_sdk::{Client, OutgoingRequest, OutgoingState as S, SendError, SendRetry, Storage};
use tinkle_sdk_schema::proto as p;

// Leave room for overlapping status reads and recovery under the eight shared send workers.
static TEST_ADMISSION: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

const UUID: &str = "11111111-1111-4111-8111-111111111111";
const UPDATE_UUID: &str = "22222222-2222-4222-8222-222222222222";
fn target() -> Option<p::Target> {
    Some(p::Target {
        kind: Some(p::target::Kind::ChatId(7)),
    })
}
fn deadline(state: i32) -> Option<prost_types::Timestamp> {
    (state >= 3).then_some(prost_types::Timestamp {
        seconds: 2_000_000_000,
        nanos: 0,
    })
}
fn reply(bytes: Vec<u8>) -> syntra_core::proto::Frame {
    syntra_core::proto::Frame {
        version: 1,
        request_id: 1,
        body: Some(syntra_core::proto::frame::Body::Result(
            syntra_core::proto::RpcResult {
                outcome: Some(syntra_core::proto::rpc_result::Outcome::Payload(bytes)),
            },
        )),
    }
}
fn source(file_id: i64) -> Option<p::MediaSource> {
    Some(p::MediaSource {
        media: Some(p::media_source::Media::Photo(p::PhotoSource {
            file_id,
            ..Default::default()
        })),
    })
}
fn photo() -> Option<p::ChatPhotoSource> {
    Some(p::ChatPhotoSource {
        input: Some(p::chat_photo_source::Input::Photo(p::PhotoSource {
            file_id: 9,
            ..Default::default()
        })),
    })
}
fn profile() -> p::SetProfilePhotoRequest {
    p::SetProfilePhotoRequest {
        request_id: UUID.into(),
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
fn asset() -> Option<p::StickerAssetSource> {
    Some(p::StickerAssetSource {
        file_id: 9,
        metadata: Some(p::StickerMetadata {
            width: 2,
            height: 2,
            format: 4,
            validation: Some(p::MediaValidation {
                profile: 1,
                version: 1,
            }),
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// Real encrypted request fixtures return owning-domain status snapshots, never cached-body authority.
#[tokio::test]
async fn all_photo_and_asset_owners_persist_original_keys_and_cancel_claimed_work() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    for terminal in [3, 4, 5] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = support::config(listener.local_addr().unwrap());
        let phase = Arc::new(AtomicI32::new(1));
        let remote_phase = phase.clone();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let handle = support::accept_with_security(stream, security, move |r, _| {
                let phase = remote_phase.clone();
                let calls = recorded.clone();
                async move {
                    if r.method.ends_with("/GetSessions") {
                        return reply(vec![]);
                    }
                    if r.method.ends_with("/KeepAlive") {
                        let ping = p::KeepAliveRequest::decode(r.payload.as_slice()).unwrap();
                        return reply(
                            p::KeepAliveResponse {
                                sequence: ping.sequence,
                            }
                            .encode_to_vec(),
                        );
                    }
                    calls
                        .lock()
                        .unwrap()
                        .push((r.method.clone(), r.payload.clone()));
                    let state = phase.load(Ordering::SeqCst);
                    let query = r.method.contains("/Get");
                    let cancel = r.method.contains("/Cancel");
                    let failure = if state == 4 { 3 } else { 0 };
                    let photo_id = (state == 3).then_some(41);
                    let withheld = (state == 3).then_some(false);
                    macro_rules! status {
                        ($status:expr,$submit:ty,$get:ty,$cancel:ty,$field:ident) => {{
                            let bytes = if query {
                                let mut v = <$get>::default();
                                v.$field = Some($status);
                                v.encode_to_vec()
                            } else if cancel {
                                let mut v = <$cancel>::default();
                                v.$field = Some($status);
                                v.encode_to_vec()
                            } else {
                                let mut v = <$submit>::default();
                                v.$field = Some($status);
                                v.encode_to_vec()
                            };
                            reply(bytes)
                        }};
                    }
                    if r.method.contains("MessagesService") {
                        if !query && !cancel {
                            let v = p::EditChatPhotoRequest::decode(r.payload.as_slice()).unwrap();
                            assert_eq!(v.operation_id, 19);
                        } else if query {
                            let v =
                                p::GetChatPhotoUpdateRequest::decode(r.payload.as_slice()).unwrap();
                            assert_eq!((v.chat_id, v.operation_id), (7, 19));
                        } else {
                            let v = p::CancelChatPhotoUpdateRequest::decode(r.payload.as_slice())
                                .unwrap();
                            assert_eq!((v.chat_id, v.operation_id), (7, 19));
                        }
                        status!(
                            p::ChatPhotoUpdate {
                                chat_id: 7,
                                operation_id: 19,
                                state,
                                revision: state as u64,
                                failure,
                                photo_id,
                                reference_withheld: withheld,
                                retain_until: deadline(state)
                            },
                            p::EditChatPhotoResponse,
                            p::GetChatPhotoUpdateResponse,
                            p::CancelChatPhotoUpdateResponse,
                            photo_update
                        )
                    } else if r.method.contains("ChannelsService") {
                        if !query && !cancel {
                            let v = p::EditPhotoRequest::decode(r.payload.as_slice()).unwrap();
                            assert_eq!(v.request_id, UUID);
                        } else if query {
                            let v = p::GetPhotoUpdateRequest::decode(r.payload.as_slice()).unwrap();
                            assert_eq!((v.channel_id, v.request_id), (7, UUID.into()));
                        } else {
                            let v =
                                p::CancelPhotoUpdateRequest::decode(r.payload.as_slice()).unwrap();
                            assert_eq!((v.channel_id, v.request_id), (7, UUID.into()));
                        }
                        status!(
                            p::ChannelPhotoUpdate {
                                channel_id: 7,
                                request_id: UUID.into(),
                                state,
                                revision: state as u64,
                                failure,
                                photo_id,
                                reference_withheld: withheld,
                                retain_until: deadline(state)
                            },
                            p::EditPhotoResponse,
                            p::GetPhotoUpdateResponse,
                            p::CancelPhotoUpdateResponse,
                            photo_update
                        )
                    } else if r.method.contains("AccountService") {
                        if !query && !cancel {
                            let v =
                                p::SetProfilePhotoRequest::decode(r.payload.as_slice()).unwrap();
                            assert_eq!(v.expected_revision, 7);
                            assert_eq!(v.request_id, UUID);
                        }
                        status!(
                            p::ProfilePhotoUpdate {
                                request_id: UUID.into(),
                                state,
                                revision: state as u64,
                                failure,
                                photo_id,
                                reference_withheld: withheld,
                                gallery_revision: if state == 3 { 8 } else { 0 },
                                retain_until: deadline(state)
                            },
                            p::SetProfilePhotoResponse,
                            p::GetProfilePhotoUpdateResponse,
                            p::CancelProfilePhotoUpdateResponse,
                            photo_update
                        )
                    } else {
                        let asset_id = if query {
                            p::GetAssetChangeRequest::decode(r.payload.as_slice())
                                .unwrap()
                                .asset_id
                        } else if cancel {
                            p::CancelAssetChangeRequest::decode(r.payload.as_slice())
                                .unwrap()
                                .asset_id
                        } else if r.method.ends_with("/UpdateStickerAsset") {
                            let v =
                                p::UpdateStickerAssetRequest::decode(r.payload.as_slice()).unwrap();
                            assert_eq!(v.expected_version, 5);
                            assert_eq!(v.request_id, UPDATE_UUID);
                            Some(v.asset_id)
                        } else {
                            let v =
                                p::CreateStickerAssetRequest::decode(r.payload.as_slice()).unwrap();
                            assert_eq!(v.request_id, UUID);
                            None
                        };
                        let s = p::AssetChange {
                            request_id: if asset_id.is_some() {
                                UPDATE_UUID
                            } else {
                                UUID
                            }
                            .into(),
                            asset_id,
                            state,
                            revision: state as u64,
                            failure,
                            accepted: (state == 3).then_some(p::AssetReference {
                                asset_id: asset_id.unwrap_or(31),
                                asset_version: 6,
                            }),
                            reference_withheld: withheld,
                            retain_until: deadline(state),
                        };
                        if r.method.ends_with("/UpdateStickerAsset") {
                            status!(
                                s,
                                p::UpdateStickerAssetResponse,
                                p::GetAssetChangeResponse,
                                p::CancelAssetChangeResponse,
                                asset_change
                            )
                        } else {
                            status!(
                                s,
                                p::CreateStickerAssetResponse,
                                p::GetAssetChangeResponse,
                                p::CancelAssetChangeResponse,
                                asset_change
                            )
                        }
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
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let client = Client::new_sqlite(config, returning(), db.clone());
        client.set_principal_user_id(42).await;
        let canonical = p::EditPhotoRequest {
            channel_id: 7,
            photo: photo(),
            request_id: UUID.into(),
        }
        .encode_to_vec();
        // Singular IDs cannot be merged, even when both values agree.
        let method = tinkle_sdk_schema::methods::channelsservice::EDIT_PHOTO;
        for duplicate in [7, 8] {
            let mut bad = canonical.clone();
            bad.extend([0x08, duplicate]);
            assert!(matches!(
                client
                    .sending()
                    .enqueue_action_raw("channel".into(), method.into(), bad)
                    .await,
                Err(SendError::InvalidRequest)
            ));
        }
        // Legal field reordering must survive preparation and dispatch unchanged.
        let raw = wire::joined([
            wire::message(3, UUID.as_bytes()),
            wire::message(2, photo().unwrap().encode_to_vec()),
            wire::scalar(1, 7),
        ]);
        assert_ne!(raw, canonical);
        client
            .sending()
            .enqueue_chat_photo(
                "chat".into(),
                p::EditChatPhotoRequest {
                    chat_id: 7,
                    operation_id: 19,
                    photo: photo(),
                },
            )
            .await
            .unwrap();
        let channel = client
            .sending()
            .enqueue_action_raw(
                "channel".into(),
                "/tinkle.v1.ChannelsService/EditPhoto".into(),
                raw.clone(),
            )
            .await
            .unwrap();
        assert_eq!(channel.payload, raw);
        client
            .sending()
            .enqueue_profile_photo("profile".into(), profile())
            .await
            .unwrap();
        client
            .sending()
            .enqueue_create_asset(
                "create".into(),
                p::CreateStickerAssetRequest {
                    kind: 1,
                    source: asset(),
                    request_id: UUID.into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        client
            .sending()
            .enqueue_update_asset(
                "update".into(),
                p::UpdateStickerAssetRequest {
                    asset_id: 31,
                    source: asset(),
                    expected_version: 5,
                    request_id: UPDATE_UUID.into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(calls.lock().unwrap().is_empty());
        client.connect().await.unwrap();
        for id in ["chat", "channel", "profile", "create", "update"] {
            assert_eq!(
                client
                    .sending()
                    .resume(id.into(), SendRetry::Never, None)
                    .await
                    .unwrap()
                    .state,
                S::ActionPending
            );
        }
        phase.store(2, Ordering::SeqCst);
        macro_rules! cancel_owner {
            ($method:ident,$id:literal) => {
                assert_eq!(
                    client
                        .sending()
                        .$method($id.into(), None)
                        .await
                        .unwrap()
                        .state,
                    S::ActionProcessing
                )
            };
        }
        cancel_owner!(cancel_chat_photo_update, "chat");
        cancel_owner!(cancel_channel_photo_update, "channel");
        cancel_owner!(cancel_profile_photo_update, "profile");
        cancel_owner!(cancel_asset_change, "create");
        cancel_owner!(cancel_asset_change, "update");
        assert!(calls
            .lock()
            .unwrap()
            .iter()
            .any(|(path, bytes)| path == method && bytes == &raw));
        phase.store(terminal, Ordering::SeqCst);
        for id in ["chat", "channel", "profile", "create", "update"] {
            let j = client
                .sending()
                .resume(id.into(), SendRetry::ExactKeyedRequest, None)
                .await
                .unwrap();
            assert_eq!(
                j.state,
                match terminal {
                    3 => S::ActionSucceeded,
                    4 => S::ActionFailed,
                    _ => S::ActionCanceled,
                }
            );
        }
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, _)| !m.contains("/Get") && !m.contains("/Cancel"))
                .count(),
            5
        );
        let old = client.sending().get("profile".into()).await.unwrap();
        let mut changed = profile();
        changed.expected_revision = 8;
        assert!(client
            .sending()
            .enqueue_profile_photo("profile".into(), changed)
            .await
            .is_err());
        assert_eq!(
            client
                .sending()
                .get("profile".into())
                .await
                .unwrap()
                .payload,
            old.payload
        );
        client.close().await;
        server.await.unwrap();
    }
}

fn send_status(keys: &[i64], state: i32, withheld: bool) -> p::SendStatus {
    p::SendStatus {
        target: target(),
        idempotency_key: keys[0],
        state,
        revision: if state == 1 { 1 } else { 2 },
        failure: if state == 4 { 1 } else { 0 },
        accepted: if state == 3 {
            keys.iter()
                .enumerate()
                .map(|(i, key)| p::SendReceipt {
                    idempotency_key: *key,
                    message_id: (!withheld).then_some(10 + i as i64),
                    album_id: (keys.len() > 1 && !withheld).then_some(700),
                    reference_withheld: Some(withheld),
                })
                .collect()
        } else {
            vec![]
        },
        retain_until: deadline(state),
    }
}

fn edited_body(message_id: i64, album_id: Option<i64>) -> p::Message {
    p::Message {
        message_id,
        album_id,
        target: target(),
        from_id: 42,
        accept_seq: Some(message_id),
        body_revision: Some(9),
        message: "edited elsewhere".into(),
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: 99,
                representation_revision: Some(1),
                ..Default::default()
            })),
        }),
        ..Default::default()
    }
}

/// A lost response survives restart; receipt order and current-body reads never resurrect old media.
#[tokio::test]
async fn lost_album_and_single_send_recover_current_bodies_and_all_ordered_receipts() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    for album in [false, true] {
        for withheld in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("cache.sqlite");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let config = support::config(listener.local_addr().unwrap());
            let calls = Arc::new(Mutex::new(Vec::new()));
            let recorded = calls.clone();
            let keys = if album {
                vec![i64::MIN, 19]
            } else {
                vec![i64::MIN]
            };
            let server_keys = keys.clone();
            let server = tokio::spawn(async move {
                for attempt in 0..2 {
                    let (stream, _) = listener.accept().await.unwrap();
                    let keys = server_keys.clone();
                    let calls = recorded.clone();
                    let handle = support::accept(stream, move |r, _| {
                        let keys = keys.clone();
                        let calls = calls.clone();
                        async move {
                            calls.lock().unwrap().push(r.method.clone());
                            if attempt == 0 {
                                assert!(r.method.ends_with(if album {
                                    "/SendAlbum"
                                } else {
                                    "/SendMedia"
                                }));
                                return reply(vec![]);
                            }
                            if r.method.ends_with("/GetSendStatus") {
                                let q =
                                    p::GetSendStatusRequest::decode(r.payload.as_slice()).unwrap();
                                assert_eq!(q.target, target());
                                assert!(keys.contains(&q.idempotency_key));
                                return reply(
                                    p::GetSendStatusResponse {
                                        send_status: Some(send_status(&keys, 3, withheld)),
                                        ..Default::default()
                                    }
                                    .encode_to_vec(),
                                );
                            }
                            assert!(r.method.ends_with("/GetMessages"));
                            let q = p::GetMessagesRequest::decode(r.payload.as_slice()).unwrap();
                            assert!(!withheld);
                            assert_eq!(q.target, target());
                            assert_eq!(
                                q.message_ids,
                                (0..keys.len()).map(|i| 10 + i as i64).collect::<Vec<_>>()
                            );
                            reply(
                                p::GetMessagesResponse {
                                    messages: q
                                        .message_ids
                                        .into_iter()
                                        .rev()
                                        .map(|id| edited_body(id, album.then_some(700)))
                                        .collect(),
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                            )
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
            let storage = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
            let client = Client::new_sqlite(config.clone(), support::source(), storage.clone());
            client.set_principal_user_id(42).await;
            client.connect().await.unwrap();
            let request = if album {
                OutgoingRequest::Album(p::SendAlbumRequest {
                    target: target(),
                    items: keys
                        .iter()
                        .map(|key| p::AlbumItem {
                            idempotency_key: *key,
                            media: source(9),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                })
            } else {
                OutgoingRequest::Media(p::SendMediaRequest {
                    target: target(),
                    idempotency_key: keys[0],
                    media: source(9),
                    ..Default::default()
                })
            };
            let original = client
                .sending()
                .enqueue("send".into(), request)
                .await
                .unwrap();
            assert!(client
                .sending()
                .resume("send".into(), SendRetry::Never, None)
                .await
                .is_err());
            assert_eq!(
                client.sending().get("send".into()).await.unwrap().state,
                S::ActionDispatching
            );
            client.close().await;
            drop(client);
            drop(storage);
            let storage = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
            let client = Client::new_sqlite(config, support::source(), storage.clone());
            client.set_principal_user_id(42).await;
            client.connect().await.unwrap();
            let settled = client
                .sending()
                .get_send_status("send".into(), None)
                .await
                .unwrap();
            assert_eq!(settled.state, S::ActionSucceeded);
            assert_eq!(settled.payload, original.payload);
            let s = client
                .sending()
                .retained_send_status("send".into())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                s.accepted
                    .iter()
                    .map(|r| r.idempotency_key)
                    .collect::<Vec<_>>(),
                keys
            );
            let q = client
                .messages()
                .get_send_status(
                    p::GetSendStatusRequest {
                        target: target(),
                        idempotency_key: *keys.last().unwrap(),
                    },
                    None,
                )
                .await
                .unwrap()
                .send_status
                .unwrap();
            assert_eq!(q.idempotency_key, keys[0]);
            assert_eq!(q.accepted, s.accepted);
            let messages = storage
                .get_messages("user:42", "target:room:7", 10, None)
                .unwrap();
            assert_eq!(messages.len(), if withheld { 0 } else { keys.len() });
            for row in messages {
                let body = p::Message::decode(row.proto.as_slice()).unwrap();
                assert_eq!(body.album_id, album.then_some(700));
                assert_eq!(body.from_id, 42);
                assert_eq!(body.message, "edited elsewhere");
                assert!(
                    matches!(body.media.unwrap().media,Some(p::media::Media::Photo(p))if p.file_id==99)
                );
            }
            assert_eq!(
                calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|m| m.ends_with("/SendMedia") || m.ends_with("/SendAlbum"))
                    .count(),
                1
            );
            client.close().await;
            server.await.unwrap();
        }
    }
}

/// A bad current body must not publish its siblings or undo the original acceptance.
#[tokio::test]
async fn retained_send_recovery_checks_sender_and_album_before_hydrating() {
    use tinkle_sdk_schema::methods::messagesservice as m;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    for (method, from_id, album_id) in [
        (m::SEND_MEDIA, 43, None),
        (m::SEND_MEDIA, 42, Some(700)),
        (m::SEND_ALBUM, 43, Some(700)),
        (m::SEND_ALBUM, 42, None),
        (m::SEND_ALBUM, 42, Some(701)),
    ] {
        let c = action_hint_cases()
            .into_iter()
            .find(|c| c.submit == method)
            .unwrap();
        let keys: &[i64] = if method == m::SEND_ALBUM {
            &[i64::MAX, -1]
        } else {
            &[i64::MIN]
        };
        let status = send_status(keys, 3, false);
        let lookup = || {
            (
                c.query,
                c.selector.clone(),
                reply(wire::message(1, status.encode_to_vec())),
            )
        };
        let request = p::GetMessagesRequest {
            target: target(),
            message_ids: status
                .accepted
                .iter()
                .map(|r| r.message_id.unwrap())
                .collect(),
        };
        let fetch = |messages| {
            (
                m::GET_MESSAGES,
                request.encode_to_vec(),
                reply(
                    p::GetMessagesResponse {
                        messages,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ),
            )
        };
        let mut bodies: Vec<_> = status
            .accepted
            .iter()
            .map(|r| edited_body(r.message_id.unwrap(), r.album_id))
            .collect();
        let last = bodies.last_mut().unwrap();
        let edited = last.clone();
        last.from_id = from_id;
        last.album_id = album_id;
        let steps = vec![
            (
                c.submit,
                c.request.clone(),
                reply(c.submitted_pending.clone()),
            ),
            lookup(),
            fetch(bodies),
            lookup(),
            // GetMessages may omit the first album member.
            fetch(vec![edited.clone()]),
        ];
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, host, pending) = scripted(db.clone(), steps).await;
        enqueue_case(&client, "send".into(), &c).await;
        let sending = client.sending();
        sending
            .resume("send".into(), SendRetry::Never, None)
            .await
            .unwrap();
        let result = sending.get_send_status("send".into(), None).await;
        assert!(
            matches!(result, Err(SendError::InvalidRequest)),
            "{method}: sender {from_id}, album {album_id:?}"
        );
        let accepted = sending.get("send".into()).await.unwrap();
        assert_eq!(accepted.state, S::ActionSucceeded);
        assert_eq!(accepted.payload, c.request);
        assert_eq!(
            sending.retained_send_status("send".into()).await.unwrap(),
            Some(status)
        );
        let messages = || {
            db.get_messages("user:42", "target:room:7", 10, None)
                .unwrap()
        };
        let due = || db.send_hydration_due("user:42", &accepted.source).unwrap();
        assert!(messages().is_empty());
        for id in request.message_ids {
            assert!(db
                .list_message_files("user:42", "target:room:7", id)
                .unwrap()
                .is_empty());
        }
        assert_eq!(due(), ["send"]);
        let recovered = sending.get_send_status("send".into(), None).await.unwrap();
        assert_eq!(recovered, accepted);
        let rows = messages();
        assert_eq!(rows.len(), 1);
        assert_eq!(p::Message::decode(&*rows[0].proto).unwrap(), edited);
        assert!(due().is_empty());
        assert!(pending.lock().unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn profile_raw_and_typed_writers_share_one_uuid_across_reopen() {
    use tinkle_sdk_schema::methods::accountservice::SET_PROFILE_PHOTO;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("claims.db");
    let open = async || {
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let client = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            returning(),
            Arc::new(db),
        );
        client.set_principal_user_id(42).await;
        client
    };
    let left = open().await;
    let right = open().await;
    let raw = wire::joined([
        wire::message(3, UUID),
        wire::message(1, profile().source.unwrap().encode_to_vec()),
        wire::scalar(2, 7),
    ]);
    let typed = profile().encode_to_vec();
    assert_ne!(raw, typed);
    let a = left.sending();
    let b = right.sending();
    let (a, b) = tokio::join!(
        a.enqueue_action_raw("raw".into(), SET_PROFILE_PHOTO.into(), raw.clone()),
        b.enqueue_profile_photo("typed".into(), profile())
    );
    let (winner, loser, other_bytes) = match (a, b) {
        (Ok(job), Err(SendError::Conflict)) if job.payload == raw => (job, "typed", typed),
        (Err(SendError::Conflict), Ok(job)) if job.payload == typed => (job, "raw", raw),
        result => panic!("unexpected claim results: {result:?}"),
    };
    left.close().await;
    right.close().await;
    drop((left, right));

    let client = open().await;
    let sending = client.sending();
    let enqueue = |id, bytes| sending.enqueue_action_raw(id, SET_PROFILE_PHOTO.into(), bytes);
    assert_eq!(
        enqueue(winner.job_id.clone(), winner.payload.clone())
            .await
            .unwrap(),
        winner
    );
    assert!(matches!(
        enqueue(winner.job_id.clone(), other_bytes).await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        enqueue(loser.into(), winner.payload.clone()).await,
        Err(SendError::Conflict)
    ));
    assert_eq!(sending.jobs().await.unwrap().len(), 1);
    assert_eq!(sending.get(winner.job_id.clone()).await.unwrap(), winner);
    client.close().await;
}

/// Invalid UUIDs, zero numeric keys, recursive unknown fields and mismatched owner methods consume no job.
#[tokio::test]
async fn invalid_domain_inputs_and_unknown_fields_never_create_jobs() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let storage = Arc::new(Storage::open_in_memory().unwrap());
    let client = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        storage,
    );
    client.set_principal_user_id(42).await;
    let mut r = profile();
    r.request_id = UUID.to_uppercase(); // This UUID has only digits; use an uppercase hexadecimal identifier explicitly.
    r.request_id = "AAAAAAAA-1111-4111-8111-111111111111".into();
    assert!(client
        .sending()
        .enqueue_profile_photo("bad".into(), r)
        .await
        .is_err());
    assert!(client
        .sending()
        .enqueue_chat_photo(
            "bad".into(),
            p::EditChatPhotoRequest {
                chat_id: 7,
                operation_id: 0,
                photo: photo()
            }
        )
        .await
        .is_err());
    let mut raw = profile().encode_to_vec();
    raw.extend([0x98, 0x06, 1]);
    assert!(client
        .sending()
        .enqueue_action_raw(
            "bad".into(),
            "/tinkle.v1.AccountService/SetProfilePhoto".into(),
            raw
        )
        .await
        .is_err());
    assert!(client.sending().jobs().await.unwrap().is_empty());
    client.close().await;
}

#[tokio::test]
async fn durable_sticker_update_requires_source_or_fallback_and_validates_present_source() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let client = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        Arc::new(Storage::open_in_memory().unwrap()),
    );
    client.set_principal_user_id(42).await;
    let sending = client.sending();
    let request = p::UpdateStickerAssetRequest {
        asset_id: 31,
        expected_version: 5,
        request_id: UUID.into(),
        ..Default::default()
    };
    assert!(matches!(
        sending
            .enqueue_update_asset("empty".into(), request.clone())
            .await,
        Err(SendError::InvalidRequest)
    ));
    let fallback_only = p::UpdateStickerAssetRequest {
        fallback_text: Some(String::new()),
        ..request.clone()
    };
    let invalid_source = p::UpdateStickerAssetRequest {
        source: Some(p::StickerAssetSource {
            file_id: 0,
            ..asset().unwrap()
        }),
        ..fallback_only.clone()
    };
    assert!(sending
        .enqueue_update_asset("bad-source".into(), invalid_source)
        .await
        .is_err());
    assert!(sending.jobs().await.unwrap().is_empty());

    for (id, request) in [
        ("fallback-only", fallback_only),
        (
            "source-only",
            p::UpdateStickerAssetRequest {
                request_id: UPDATE_UUID.into(),
                source: asset(),
                ..request
            },
        ),
    ] {
        assert_eq!(
            sending
                .enqueue_update_asset(id.into(), request)
                .await
                .unwrap()
                .state,
            S::ActionPrepared
        );
    }
    client.close().await;
}

/// Current withheld responses stay withheld, while private remembered IDs reject later identity swaps.
#[tokio::test]
async fn accepted_identity_is_immutable_across_withholding_and_restart() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("cache.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let phase = Arc::new(AtomicI32::new(0));
    let remote = phase.clone();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let remote = remote.clone();
            let handle = support::accept(stream, move |r, _| {
                let phase = remote.clone();
                async move {
                    if r.method.ends_with("/GetMessages") {
                        return reply(p::GetMessagesResponse::default().encode_to_vec());
                    }
                    let mode = phase.load(Ordering::SeqCst);
                    let mut s = send_status(&[19], 3, mode == 1);
                    if mode == 2 {
                        s.accepted[0].message_id = Some(99);
                    }
                    if r.method.ends_with("/SendMedia") {
                        reply(
                            p::SendMediaResponse {
                                send_status: Some(s),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                        )
                    } else {
                        assert!(r.method.ends_with("/GetSendStatus"));
                        reply(
                            p::GetSendStatusResponse {
                                send_status: Some(s),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                        )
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
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let c = Client::new_sqlite(config.clone(), support::source(), db);
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    c.sending()
        .enqueue(
            "send".into(),
            OutgoingRequest::Media(p::SendMediaRequest {
                target: target(),
                idempotency_key: 19,
                media: source(9),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        c.sending()
            .resume("send".into(), SendRetry::Never, None)
            .await
            .unwrap()
            .state,
        S::ActionSucceeded
    );
    c.close().await;
    drop(c);
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let c = Client::new_sqlite(config, support::source(), db);
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    phase.store(1, Ordering::SeqCst);
    c.sending()
        .get_send_status("send".into(), None)
        .await
        .unwrap();
    let hidden = c
        .sending()
        .retained_send_status("send".into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hidden.accepted[0].message_id, None);
    assert_eq!(hidden.accepted[0].reference_withheld, Some(true));
    phase.store(2, Ordering::SeqCst);
    assert!(matches!(
        c.sending().get_send_status("send".into(), None).await,
        Err(tinkle_sdk::SendError::Conflict)
    ));
    assert_eq!(
        c.sending()
            .retained_send_status("send".into())
            .await
            .unwrap(),
        Some(hidden)
    );
    c.close().await;
    server.await.unwrap();
}

/// Individually valid partial disclosures must not poison durable evidence when combined.
#[tokio::test]
async fn alternating_album_disclosures_validate_merged_evidence_before_commit() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    for conflict in ["duplicate-message", "different-album", "none"] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = support::config(listener.local_addr().unwrap());
        let phase = Arc::new(AtomicI32::new(0));
        let remote = phase.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let handle = support::accept(stream, move |r, _| {
                let phase = remote.clone();
                async move {
                    if r.method.ends_with("/GetMessages") {
                        return reply(p::GetMessagesResponse::default().encode_to_vec());
                    }
                    let mode = phase.load(Ordering::SeqCst);
                    let mut s = send_status(&[19, 20], 3, true);
                    let slot = usize::from(mode == 1);
                    s.accepted[slot].reference_withheld = Some(false);
                    s.accepted[slot].message_id =
                        Some(if slot == 1 && conflict == "duplicate-message" {
                            10
                        } else {
                            10 + slot as i64
                        });
                    s.accepted[slot].album_id =
                        Some(if slot == 1 && conflict == "different-album" {
                            701
                        } else {
                            700
                        });
                    if r.method.ends_with("/SendAlbum") {
                        reply(
                            p::SendAlbumResponse {
                                send_status: Some(s),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                        )
                    } else {
                        assert!(r.method.ends_with("/GetSendStatus"));
                        reply(
                            p::GetSendStatusResponse {
                                send_status: Some(s),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                        )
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
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let c = Client::new_sqlite(config, support::source(), db.clone());
        c.set_principal_user_id(42).await;
        c.connect().await.unwrap();
        c.sending()
            .enqueue(
                "album".into(),
                OutgoingRequest::Album(p::SendAlbumRequest {
                    target: target(),
                    items: [19, 20]
                        .into_iter()
                        .map(|idempotency_key| p::AlbumItem {
                            idempotency_key,
                            media: source(9),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        let old = c
            .sending()
            .resume("album".into(), SendRetry::Never, None)
            .await
            .unwrap();
        let evidence = db
            .outgoing_action_evidence("user:42", &old.source, "album")
            .unwrap();
        phase.store(1, Ordering::SeqCst);
        let result = c.sending().get_send_status("album".into(), None).await;
        if conflict == "none" {
            let job = result.unwrap();
            let s = p::SendStatus::decode(
                db.outgoing_action_evidence("user:42", &job.source, "album")
                    .unwrap()
                    .unwrap()
                    .as_slice(),
            )
            .unwrap();
            assert_eq!(
                s.accepted.iter().map(|r| r.message_id).collect::<Vec<_>>(),
                [Some(10), Some(11)]
            );
            // Private memory never overrides the current disclosure decision.
            let current = c
                .sending()
                .retained_send_status("album".into())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(current.accepted[0].reference_withheld, Some(true));
        } else {
            assert!(
                matches!(result, Err(tinkle_sdk::SendError::InvalidRequest)),
                "{conflict}: {result:?}"
            );
            let retained = c.sending().get("album".into()).await.unwrap();
            assert_eq!(retained.revision, old.revision);
            assert_eq!(retained.response, old.response);
            assert_eq!(
                db.outgoing_action_evidence("user:42", &old.source, "album")
                    .unwrap(),
                evidence
            );
        }
        // A later consistent disclosure still succeeds; rejected evidence cannot poison recovery.
        phase.store(2, Ordering::SeqCst);
        c.sending()
            .get_send_status("album".into(), None)
            .await
            .unwrap();
        c.close().await;
        server.await.unwrap();
    }
}

/// A wire capacity error can follow owner admission; status failures never authorize resubmission.
#[tokio::test]
async fn resource_exhausted_keeps_submission_uncertain_and_recovery_read_only() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let phase = Arc::new(AtomicI32::new(0));
    let remote = phase.clone();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let handle = support::accept(stream, move |r, _| {
            let phase = remote.clone();
            let calls = recorded.clone();
            async move {
                calls.lock().unwrap().push(r.method.clone());
                if phase.load(Ordering::SeqCst) == 0 {
                    return syntra_core::proto::Frame {
                        body: Some(syntra_core::proto::frame::Body::Result(
                            syntra_core::proto::RpcResult {
                                outcome: Some(syntra_core::proto::rpc_result::Outcome::Error(
                                    syntra_core::proto::RpcError {
                                        code: syntra_core::ErrorCode::ResourceExhausted as i32,
                                        message: "response exceeds native transport budget".into(),
                                    },
                                )),
                            },
                        )),
                        ..Default::default()
                    };
                }
                assert!(r.method.ends_with("/GetSendStatus"));
                reply(
                    p::GetSendStatusResponse {
                        send_status: Some(send_status(&[19], 3, true)),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
        })
        .await
        .unwrap();
        while !handle.is_closed() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        handle.close().await;
    });
    let c = Client::new_sqlite(
        config,
        support::source(),
        Arc::new(Storage::open_in_memory().unwrap()),
    );
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    c.sending()
        .enqueue(
            "send".into(),
            OutgoingRequest::Media(p::SendMediaRequest {
                target: target(),
                idempotency_key: 19,
                media: source(9),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(c
        .sending()
        .resume("send".into(), SendRetry::Never, None)
        .await
        .is_err());
    let uncertain = c.sending().get("send".into()).await.unwrap();
    assert_eq!(uncertain.state, S::ActionUnconfirmed);
    assert!(uncertain.last_outcome.as_ref().unwrap().unknown_outcome);
    assert_eq!(
        uncertain.last_outcome.as_ref().unwrap().code,
        syntra_core::ErrorCode::ResourceExhausted as i32
    );
    assert!(c
        .sending()
        .resume("send".into(), SendRetry::ExactKeyedRequest, None)
        .await
        .is_err());
    let retained = c.sending().get("send".into()).await.unwrap();
    assert_eq!(retained.revision, uncertain.revision);
    assert_eq!(retained.last_outcome, uncertain.last_outcome);
    phase.store(1, Ordering::SeqCst);
    assert_eq!(
        c.sending()
            .resume("send".into(), SendRetry::ExactKeyedRequest, None)
            .await
            .unwrap()
            .state,
        S::ActionSucceeded
    );
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|m| m.ends_with("/SendMedia"))
            .count(),
        1
    );
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|m| m.ends_with("/GetSendStatus"))
            .count(),
        2
    );
    c.close().await;
    server.await.unwrap();
}

/// Revalidated history has no tombstone for an unknown accepted ID; an old job cannot adopt it.
#[tokio::test]
async fn recovery_retains_success_without_hydrating_across_original_history_boundary() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let handle = support::accept(stream, move |r, _| async move {
            if r.method.ends_with("/SendMedia") {
                return reply(
                    p::SendMediaResponse {
                        send_status: Some(send_status(&[19], 1, false)),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                );
            }
            if r.method.ends_with("/GetSendStatus") {
                return reply(
                    p::GetSendStatusResponse {
                        send_status: Some(send_status(&[19], 3, false)),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                );
            }
            assert!(r.method.ends_with("/GetMessages"));
            reply(
                p::GetMessagesResponse {
                    messages: vec![p::Message {
                        message_id: 10,
                        target: target(),
                        from_id: 42,
                        accept_seq: Some(1),
                        message: "old accepted body".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        })
        .await
        .unwrap();
        while !handle.is_closed() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        handle.close().await;
    });
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = Client::new_sqlite(config, support::source(), db.clone());
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    c.sending()
        .enqueue(
            "send".into(),
            OutgoingRequest::Media(p::SendMediaRequest {
                target: target(),
                idempotency_key: 19,
                media: source(9),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let pending = c
        .sending()
        .resume("send".into(), SendRetry::Never, None)
        .await
        .unwrap();
    db.mark_rebuild("user:42", "target:room:7").unwrap();
    let generation = db
        .install_snapshot("user:42", "target:room:7", 5, 0, None)
        .unwrap();
    assert_ne!(generation, pending.cache_generation);
    assert!(matches!(
        c.sending().get_send_status("send".into(), None).await,
        Err(tinkle_sdk::SendError::ScopeChanged)
    ));
    let accepted = c.sending().get("send".into()).await.unwrap();
    assert_eq!(accepted.state, S::ActionSucceeded);
    assert_eq!(accepted.cache_generation, pending.cache_generation);
    assert!(db
        .get_messages("user:42", "target:room:7", 10, None)
        .unwrap()
        .is_empty());
    assert_eq!(
        db.load_journal("user:42", "target:room:7").unwrap(),
        Some(5)
    );
    c.close().await;
    server.await.unwrap();
}

/// A status fetched for a retired account cannot update its pending row or leak into the new account.
#[tokio::test]
async fn delayed_action_status_is_fenced_by_account_replacement() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let e = entered.clone();
    let done = release.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let handle = support::accept(stream, move |r, _| {
            let entered = e.clone();
            let release = done.clone();
            async move {
                if r.method.ends_with("/SendMedia") {
                    return reply(
                        p::SendMediaResponse {
                            send_status: Some(send_status(&[19], 1, false)),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    );
                }
                assert!(r.method.ends_with("/GetSendStatus"));
                entered.notify_one();
                release.notified().await;
                reply(
                    p::GetSendStatusResponse {
                        send_status: Some(send_status(&[19], 3, true)),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
        })
        .await
        .unwrap();
        while !handle.is_closed() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        handle.close().await;
    });
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = Client::new_sqlite(config, support::source(), db.clone());
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    c.sending()
        .enqueue(
            "send".into(),
            OutgoingRequest::Media(p::SendMediaRequest {
                target: target(),
                idempotency_key: 19,
                media: source(9),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let old = c
        .sending()
        .resume("send".into(), SendRetry::Never, None)
        .await
        .unwrap();
    let query = c.clone();
    let waiter =
        tokio::spawn(async move { query.sending().get_send_status("send".into(), None).await });
    entered.notified().await;
    c.set_principal_user_id(43).await;
    release.notify_one();
    assert!(waiter.await.unwrap().is_err());
    assert!(c.sending().jobs().await.unwrap().is_empty());
    assert_eq!(
        db.outgoing("user:42", &old.source, "send")
            .unwrap()
            .unwrap()
            .revision,
        old.revision
    );
    c.close().await;
    server.await.unwrap();
}

/// Every snapshot is a domain response; notification bytes contain demand only.
struct HintCase {
    submit: &'static str,
    query: &'static str,
    request: Vec<u8>,
    selector: Vec<u8>,
    submitted_pending: Vec<u8>,
    queried_pending: Vec<u8>,
    queried_success: Vec<u8>,
    queried_canceled: Vec<u8>,
    hint: Vec<u8>,
}

fn action_hint_cases() -> Vec<HintCase> {
    let mut cases = Vec::new();
    macro_rules! case {
        ($submit:literal,$query:literal,$request:expr,$selector:expr,$response:ty,$lookup:ty,$field:ident,$snapshot:expr,$hint:ident,$notification:expr) => {{
            let mut submitted = <$response>::default();
            submitted.$field = Some(($snapshot)(1));
            let mut pending = <$lookup>::default();
            pending.$field = Some(($snapshot)(1));
            let mut success = <$lookup>::default();
            success.$field = Some(($snapshot)(3));
            let mut canceled = <$lookup>::default();
            canceled.$field = Some(($snapshot)(5));
            cases.push(HintCase {
                submit: $submit,
                query: $query,
                request: $request.encode_to_vec(),
                selector: $selector.encode_to_vec(),
                submitted_pending: submitted.encode_to_vec(),
                queried_pending: pending.encode_to_vec(),
                queried_success: success.encode_to_vec(),
                queried_canceled: canceled.encode_to_vec(),
                hint: prost_types::Any {
                    type_url: concat!("type.googleapis.com/tinkle.v1.", stringify!($hint)).into(),
                    value: $notification.encode_to_vec(),
                }
                .encode_to_vec(),
            });
        }};
    }
    case!(
        "/tinkle.v1.MessagesService/SendMedia",
        "/tinkle.v1.MessagesService/GetSendStatus",
        p::SendMediaRequest {
            target: target(),
            media: source(9),
            idempotency_key: i64::MIN,
            ..Default::default()
        },
        p::GetSendStatusRequest {
            target: target(),
            idempotency_key: i64::MIN
        },
        p::SendMediaResponse,
        p::GetSendStatusResponse,
        send_status,
        |state| send_status(&[i64::MIN], state, true),
        SendStatusChanged,
        p::SendStatusChanged {
            target: target(),
            idempotency_key: i64::MIN,
            revision: 999
        }
    );
    case!(
        "/tinkle.v1.MessagesService/SendAlbum",
        "/tinkle.v1.MessagesService/GetSendStatus",
        p::SendAlbumRequest {
            target: target(),
            items: [i64::MAX, -1]
                .into_iter()
                .map(|idempotency_key| p::AlbumItem {
                    idempotency_key,
                    media: source(9),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        p::GetSendStatusRequest {
            target: target(),
            idempotency_key: i64::MAX
        },
        p::SendAlbumResponse,
        p::GetSendStatusResponse,
        send_status,
        |state| send_status(&[i64::MAX, -1], state, true),
        SendStatusChanged,
        p::SendStatusChanged {
            target: target(),
            idempotency_key: i64::MAX,
            revision: 999
        }
    );
    case!(
        "/tinkle.v1.MessagesService/EditChatPhoto",
        "/tinkle.v1.MessagesService/GetChatPhotoUpdate",
        p::EditChatPhotoRequest {
            chat_id: 7,
            photo: photo(),
            operation_id: 19
        },
        p::GetChatPhotoUpdateRequest {
            chat_id: 7,
            operation_id: 19
        },
        p::EditChatPhotoResponse,
        p::GetChatPhotoUpdateResponse,
        photo_update,
        |state| p::ChatPhotoUpdate {
            chat_id: 7,
            operation_id: 19,
            state,
            revision: if state == 1 { 1 } else { 2 },
            reference_withheld: (state == 3).then_some(true),
            retain_until: deadline(state),
            ..Default::default()
        },
        ChatPhotoUpdateChanged,
        p::ChatPhotoUpdateChanged {
            chat_id: 7,
            operation_id: 19,
            revision: 999
        }
    );
    case!(
        "/tinkle.v1.ChannelsService/EditPhoto",
        "/tinkle.v1.ChannelsService/GetPhotoUpdate",
        p::EditPhotoRequest {
            channel_id: 7,
            photo: photo(),
            request_id: UUID.into()
        },
        p::GetPhotoUpdateRequest {
            channel_id: 7,
            request_id: UUID.into()
        },
        p::EditPhotoResponse,
        p::GetPhotoUpdateResponse,
        photo_update,
        |state| p::ChannelPhotoUpdate {
            channel_id: 7,
            request_id: UUID.into(),
            state,
            revision: if state == 1 { 1 } else { 2 },
            reference_withheld: (state == 3).then_some(true),
            retain_until: deadline(state),
            ..Default::default()
        },
        ChannelPhotoUpdateChanged,
        p::ChannelPhotoUpdateChanged {
            channel_id: 7,
            request_id: UUID.into(),
            revision: 999
        }
    );
    case!(
        "/tinkle.v1.AccountService/SetProfilePhoto",
        "/tinkle.v1.AccountService/GetProfilePhotoUpdate",
        profile(),
        p::GetProfilePhotoUpdateRequest {
            request_id: UUID.into()
        },
        p::SetProfilePhotoResponse,
        p::GetProfilePhotoUpdateResponse,
        photo_update,
        |state| p::ProfilePhotoUpdate {
            request_id: UUID.into(),
            state,
            revision: if state == 1 { 1 } else { 2 },
            gallery_revision: if state == 3 { 8 } else { 0 },
            reference_withheld: (state == 3).then_some(true),
            retain_until: deadline(state),
            ..Default::default()
        },
        ProfilePhotoUpdateChanged,
        p::ProfilePhotoUpdateChanged {
            request_id: UUID.into(),
            revision: 999
        }
    );
    for update in [false, true] {
        let request_id = if update {
            "33333333-3333-4333-8333-333333333333"
        } else {
            UUID
        };
        let snapshot = |state| p::AssetChange {
            request_id: request_id.into(),
            asset_id: update.then_some(31),
            state,
            revision: if state == 1 { 1 } else { 2 },
            reference_withheld: (state == 3).then_some(true),
            retain_until: deadline(state),
            ..Default::default()
        };
        let notification = p::AssetChangeChanged {
            request_id: request_id.into(),
            asset_id: update.then_some(31),
            revision: 999,
        };
        let selector = p::GetAssetChangeRequest {
            request_id: request_id.into(),
            asset_id: update.then_some(31),
        };
        if update {
            case!(
                "/tinkle.v1.StickersService/UpdateStickerAsset",
                "/tinkle.v1.StickersService/GetAssetChange",
                p::UpdateStickerAssetRequest {
                    request_id: request_id.into(),
                    asset_id: 31,
                    expected_version: 5,
                    source: asset(),
                    ..Default::default()
                },
                selector,
                p::UpdateStickerAssetResponse,
                p::GetAssetChangeResponse,
                asset_change,
                snapshot,
                AssetChangeChanged,
                notification
            );
        } else {
            case!(
                "/tinkle.v1.StickersService/CreateStickerAsset",
                "/tinkle.v1.StickersService/GetAssetChange",
                p::CreateStickerAssetRequest {
                    request_id: request_id.into(),
                    kind: 1,
                    source: asset(),
                    ..Default::default()
                },
                selector,
                p::CreateStickerAssetResponse,
                p::GetAssetChangeResponse,
                asset_change,
                snapshot,
                AssetChangeChanged,
                notification
            );
        }
    }
    cases
}

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, c: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        if c.epoch != 1 || c.handle != [8; 8] {
            return Err(secure_channel::Error::Authentication);
        }
        Ok(Secret32::new([9; 32]))
    }
}

fn returning() -> tinkle_sdk::TrustSource {
    let enrollment = p::DeviceEnrollmentStatus {
        operation_id: UUID.into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        scope: 1,
        state: 2,
        user_id: 42,
        account_auth_epoch: 1,
        expires_at: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
    };
    tinkle_sdk::TrustSource::Returning {
        trust: support::trust(),
        enrollment: tinkle_sdk::Enrollment::from_active_status([9; 32], &enrollment).unwrap(),
    }
}

async fn enqueue_case(client: &Client, id: String, c: &HintCase) {
    let sending = client.sending();
    let request = match c.submit {
        tinkle_sdk_schema::methods::messagesservice::SEND_MEDIA => {
            OutgoingRequest::Media(p::SendMediaRequest::decode(c.request.as_slice()).unwrap())
        }
        tinkle_sdk_schema::methods::messagesservice::SEND_ALBUM => {
            OutgoingRequest::Album(p::SendAlbumRequest::decode(c.request.as_slice()).unwrap())
        }
        _ => {
            sending
                .enqueue_action_raw(id, c.submit.into(), c.request.clone())
                .await
                .unwrap();
            return;
        }
    };
    sending.enqueue(id, request).await.unwrap();
}

type Expected = (&'static str, Vec<u8>, syntra_core::proto::Frame);

async fn scripted(
    db: Arc<Storage>,
    steps: Vec<Expected>,
) -> (
    Client,
    syntra_net::tcp::HostHandle,
    Arc<Mutex<std::collections::VecDeque<Expected>>>,
) {
    scripted_with_storage(Some(db), steps).await
}

async fn scripted_with_storage(
    db: Option<Arc<Storage>>,
    steps: Vec<Expected>,
) -> (
    Client,
    syntra_net::tcp::HostHandle,
    Arc<Mutex<std::collections::VecDeque<Expected>>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let pending = Arc::new(Mutex::new(std::collections::VecDeque::from(steps)));
    let script = pending.clone();
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let script = script.clone();
            async move {
                match r.method.as_str() {
                    "/tinkle.v1.AccountService/GetSessions" => return reply(vec![]),
                    "/tinkle.v1.ConnectionService/KeepAlive" => {
                        let q = p::KeepAliveRequest::decode(&*r.payload).unwrap();
                        return reply(
                            p::KeepAliveResponse {
                                sequence: q.sequence,
                            }
                            .encode_to_vec(),
                        );
                    }
                    _ => {}
                }
                let response = {
                    let mut script = script.lock().unwrap();
                    let (method, payload, response) = script.pop_front().expect("unexpected RPC");
                    assert_eq!(r.method, method);
                    assert_eq!(r.payload, payload, "{method}");
                    response
                };
                if response.body.is_none() {
                    // The test closes the peer after observing the exact request.
                    std::future::pending::<()>().await;
                }
                response
            }
        })
        .await
        .unwrap()
    });
    let client = match db {
        Some(db) => Client::new_sqlite(config, returning(), db),
        None => Client::new(config, returning(), tinkle_sdk::InMemoryCursorStore::new()),
    };
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    (client, server.await.unwrap(), pending)
}

fn mixed_reply(tag: u32, receipt: Vec<u8>, id: i64, removed: i64) -> Vec<u8> {
    use p::update::Change;
    let entry = |change| {
        p::Update {
            change: Some(change),
        }
        .encode_to_vec()
    };
    let add = |message_id| {
        entry(Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                target: target(),
                message_id,
                from_id: 3,
                message: "sibling".into(),
                body_revision: Some(1),
                accept_seq: Some(message_id),
                ..Default::default()
            }),
        }))
    };
    let remove = |message_id| {
        entry(Change::MessagesRemoved(p::MessagesRemoved {
            target: target(),
            removals: vec![p::MessageRemoval {
                message_id,
                scope: 1,
                message_revision: None,
            }],
        }))
    };
    wire::joined([
        wire::message(tag, add(id)),
        wire::message(tag, [0xff]),
        wire::message(tag, wire::message(999, [])),
        receipt,
        // Last-one-wins decoding would incorrectly remove the independent addition.
        wire::message(tag, wire::joined([add(id), remove(id)])),
        wire::message(tag, remove(removed)),
        wire::message(tag, add(removed)),
        wire::message(tag, add(id)),
        wire::message(tag, wire::scalar(1, 0)),
    ])
}

fn visible(db: &Storage, id: i64) -> bool {
    let snapshot = db.capture_search_snapshot("user:42").unwrap();
    db.search_reference(&snapshot, "target:room:7", id)
        .unwrap()
        .is_some()
}

#[path = "support/send_replies.rs"]
mod send_replies;

#[tokio::test]
async fn durable_replies_route_independent_frames_and_keep_only_exact_status() {
    use tinkle_sdk_schema::methods::{
        accountservice as a, channelsservice as ch, messagesservice as m, stickersservice as s,
    };
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    for c in action_hint_cases() {
        let (tag, cancel) = match c.submit {
            a::SET_PROFILE_PHOTO => (4, a::CANCEL_PROFILE_PHOTO_UPDATE),
            ch::EDIT_PHOTO => (3, ch::CANCEL_PHOTO_UPDATE),
            m::EDIT_CHAT_PHOTO => (3, m::CANCEL_CHAT_PHOTO_UPDATE),
            s::CREATE_STICKER_ASSET | s::UPDATE_STICKER_ASSET => (3, s::CANCEL_ASSET_CHANGE),
            m::SEND_MEDIA | m::SEND_ALBUM => (0, m::CANCEL_SEND),
            _ => unreachable!(),
        };
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let submission = if tag == 0 {
            c.submitted_pending.clone()
        } else {
            mixed_reply(tag, c.submitted_pending.clone(), 51, 50)
        };
        // Each cancel has the exact Get selector and the same field-1 private status.
        let decision = mixed_reply(2, c.queried_success.clone(), 52, 51);
        let ambiguous = mixed_reply(2, c.queried_success.repeat(2), 53, 52);
        let steps = vec![
            (c.submit, c.request.clone(), reply(submission)),
            (cancel, c.selector.clone(), reply(decision)),
            (
                cancel,
                c.selector.clone(),
                reply(c.queried_canceled.clone()),
            ),
            (cancel, c.selector.clone(), reply(ambiguous)),
            (
                c.query,
                c.selector.clone(),
                reply(c.queried_success.clone()),
            ),
        ];
        let (client, host, pending) = scripted(db.clone(), steps).await;
        let id = "original".to_string();
        enqueue_case(&client, id.clone(), &c).await;
        let sending = client.sending();
        let job = sending
            .resume(id.clone(), SendRetry::Never, None)
            .await
            .unwrap();
        assert_eq!(job.state, S::ActionPending);
        assert_eq!(job.response, c.submitted_pending);
        assert_eq!(visible(&db, 51), tag != 0, "{}", c.submit);
        assert!(!visible(&db, 50));
        let decide = || async {
            match cancel {
                a::CANCEL_PROFILE_PHOTO_UPDATE => {
                    sending.cancel_profile_photo_update(id.clone(), None).await
                }
                ch::CANCEL_PHOTO_UPDATE => {
                    sending.cancel_channel_photo_update(id.clone(), None).await
                }
                m::CANCEL_CHAT_PHOTO_UPDATE => {
                    sending.cancel_chat_photo_update(id.clone(), None).await
                }
                s::CANCEL_ASSET_CHANGE => sending.cancel_asset_change(id.clone(), None).await,
                m::CANCEL_SEND => sending.cancel_send(id.clone(), None).await,
                _ => unreachable!(),
            }
        };
        let committed = decide().await.unwrap();
        assert_eq!(committed.state, S::ActionSucceeded, "{cancel}");
        assert_eq!(committed.payload, c.request);
        assert!(!visible(&db, 51) && visible(&db, 52), "{cancel}");
        assert!(matches!(decide().await, Err(SendError::Conflict)));
        assert!(visible(&db, 52));
        assert!(matches!(decide().await, Err(SendError::InvalidRequest)));
        assert!(!visible(&db, 52) && !visible(&db, 53), "{cancel}");
        let reread = sending
            .resume(id, SendRetry::ExactKeyedRequest, None)
            .await
            .unwrap();
        assert_eq!(reread.response, committed.response);
        assert_eq!(reread.revision, committed.revision);
        assert!(!visible(&db, 52));
        assert!(db
            .load_journal("user:42", "target:room:7")
            .unwrap()
            .is_none());
        assert!(db
            .cached_message_ids("user:43", "target:room:7")
            .unwrap()
            .is_empty());
        assert!(pending.lock().unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn direct_cancels_route_withdrawals_without_settling_or_publishing_bodies() {
    use tinkle_sdk_schema::methods::{
        accountservice as a, channelsservice as ch, messagesservice as m, stickersservice as s,
    };
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let cases = action_hint_cases();
    let seed = cases
        .iter()
        .find(|c| c.submit == m::EDIT_CHAT_PHOTO)
        .unwrap();
    for c in &cases {
        let method = match c.submit {
            m::SEND_MEDIA | m::SEND_ALBUM => m::CANCEL_SEND,
            m::EDIT_CHAT_PHOTO => m::CANCEL_CHAT_PHOTO_UPDATE,
            ch::EDIT_PHOTO => ch::CANCEL_PHOTO_UPDATE,
            a::SET_PROFILE_PHOTO => a::CANCEL_PROFILE_PHOTO_UPDATE,
            s::CREATE_STICKER_ASSET | s::UPDATE_STICKER_ASSET => s::CANCEL_ASSET_CHANGE,
            _ => unreachable!(),
        };
        for ambiguous in [false, true] {
            let receipt = c.queried_success.repeat(if ambiguous { 2 } else { 1 });
            let steps = vec![
                (
                    seed.submit,
                    seed.request.clone(),
                    reply(mixed_reply(3, seed.submitted_pending.clone(), 51, 50)),
                ),
                (
                    method,
                    c.selector.clone(),
                    reply(mixed_reply(2, receipt, 52, 51)),
                ),
            ];
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, pending) = scripted(db.clone(), steps).await;
            let id = "unchanged".to_string();
            enqueue_case(&client, id.clone(), seed).await;
            let job = client
                .sending()
                .resume(id.clone(), SendRetry::Never, None)
                .await
                .unwrap();
            assert!(visible(&db, 51));
            macro_rules! direct {
                ($family:ident, $name:ident, $request:ident) => {
                    client
                        .$family()
                        .$name(p::$request::decode(&*c.selector).unwrap(), None)
                        .await
                        .map(|r| r.encode_to_vec())
                };
            }
            let result = match method {
                m::CANCEL_SEND => direct!(messages, cancel_send, CancelSendRequest),
                m::CANCEL_CHAT_PHOTO_UPDATE => direct!(
                    messages,
                    cancel_chat_photo_update,
                    CancelChatPhotoUpdateRequest
                ),
                ch::CANCEL_PHOTO_UPDATE => {
                    direct!(channels, cancel_photo_update, CancelPhotoUpdateRequest)
                }
                a::CANCEL_PROFILE_PHOTO_UPDATE => direct!(
                    account,
                    cancel_profile_photo_update,
                    CancelProfilePhotoUpdateRequest
                ),
                s::CANCEL_ASSET_CHANGE => {
                    direct!(stickers, cancel_asset_change, CancelAssetChangeRequest)
                }
                _ => unreachable!(),
            };
            if ambiguous {
                assert!(matches!(result, Err(tinkle_sdk::TinkleError::Codec(_))));
            } else {
                assert_eq!(result.unwrap(), c.queried_success, "{method}");
            }
            assert!(!visible(&db, 51) && !visible(&db, 52), "{method}");
            assert_eq!(client.sending().get(id).await.unwrap(), job);
            assert_eq!(client.sending().jobs().await.unwrap().len(), 1);
            assert!(pending.lock().unwrap().is_empty());
            client.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn cancel_conflict_after_withholding_routes_only_withdrawals() {
    use tinkle_sdk_schema::methods::messagesservice as m;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let c = action_hint_cases()
        .into_iter()
        .find(|c| c.submit == m::EDIT_CHAT_PHOTO)
        .unwrap();
    let disclosed = |id| p::ChatPhotoUpdate {
        chat_id: 7,
        operation_id: 19,
        state: 3,
        revision: 2,
        photo_id: Some(id),
        reference_withheld: Some(false),
        retain_until: deadline(3),
        ..Default::default()
    };
    let first = p::EditChatPhotoResponse {
        success: true,
        photo_update: Some(disclosed(41)),
        updates: vec![],
    };
    let steps = vec![
        (
            c.submit,
            c.request.clone(),
            reply(mixed_reply(3, first.encode_to_vec(), 51, 50)),
        ),
        (
            c.query,
            c.selector.clone(),
            reply(c.queried_success.clone()),
        ),
        (
            m::CANCEL_CHAT_PHOTO_UPDATE,
            c.selector.clone(),
            reply(mixed_reply(
                2,
                wire::message(1, disclosed(42).encode_to_vec()),
                52,
                51,
            )),
        ),
    ];
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, host, pending) = scripted(db.clone(), steps).await;
    let id = "photo".to_string();
    enqueue_case(&client, id.clone(), &c).await;
    let sending = client.sending();
    let committed = sending
        .resume(id.clone(), SendRetry::Never, None)
        .await
        .unwrap();
    assert_eq!(committed.response, first.encode_to_vec());
    let hidden = sending
        .get_chat_photo_update(id.clone(), None)
        .await
        .unwrap();
    assert_eq!(
        sending
            .retained_chat_photo_update(id.clone())
            .await
            .unwrap()
            .unwrap()
            .photo_id,
        None
    );
    assert!(visible(&db, 51));
    assert!(matches!(
        sending.cancel_chat_photo_update(id.clone(), None).await,
        Err(SendError::Conflict)
    ));
    assert!(!visible(&db, 51));
    assert!(!visible(&db, 52));
    assert_eq!(sending.get(id.clone()).await.unwrap(), hidden);
    assert_eq!(
        db.outgoing_action_evidence("user:42", &hidden.source, &id)
            .unwrap(),
        Some(disclosed(41).encode_to_vec())
    );
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn imported_cancel_rejects_stale_revision_before_sibling_publication() {
    use tinkle_sdk::sending::attachments::{Command, Lane, LegacySelector};
    use tinkle_sdk_schema::methods::messagesservice as m;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let keys = [i64::MIN, -5];
    let selector = p::CancelSendRequest {
        target: target(),
        idempotency_key: keys[0],
    };
    let cancel = |revision, id| {
        let mut status = send_status(&keys, 2, true);
        status.revision = revision;
        (
            m::CANCEL_SEND,
            selector.encode_to_vec(),
            reply(mixed_reply(
                2,
                wire::message(1, status.encode_to_vec()),
                id,
                id - 1,
            )),
        )
    };
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, host, pending) = scripted(db.clone(), vec![cancel(2, 51), cancel(1, 52)]).await;
    let sending = client.sending();
    let room = target().unwrap();
    sending
        .adopt_chat_selector(
            42,
            room,
            Lane::Media,
            LegacySelector {
                id: UUID.into(),
                keys: keys.into(),
                asset: None,
            },
        )
        .await
        .unwrap();
    let decide = || sending.chat_attachment(42, room, Lane::Media, Command::Cancel);
    assert_eq!(decide().await.unwrap(), Some(S::ActionProcessing));
    let job = sending.get(UUID.into()).await.unwrap();
    assert!(visible(&db, 51));
    assert!(matches!(decide().await, Err(SendError::Conflict)));
    assert!(!visible(&db, 51));
    assert!(!visible(&db, 52));
    assert_eq!(sending.get(UUID.into()).await.unwrap(), job);
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn ambiguous_visual_submissions_recover_only_by_original_selector() {
    use tinkle_sdk_schema::methods::{
        accountservice as a, channelsservice as ch, messagesservice as m, stickersservice as s,
    };
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    for c in action_hint_cases() {
        let mut bad = c.submitted_pending.clone();
        match c.submit {
            a::SET_PROFILE_PHOTO => bad.extend(wire::scalar(2, 8)),
            ch::EDIT_PHOTO => bad.extend(wire::scalar(1, 1)),
            m::EDIT_CHAT_PHOTO => {
                let mut r = p::EditChatPhotoResponse::decode(&*bad).unwrap();
                r.photo_update.as_mut().unwrap().operation_id += 1;
                bad = r.encode_to_vec();
            }
            s::CREATE_STICKER_ASSET | s::UPDATE_STICKER_ASSET => {
                let r = p::GetAssetChangeResponse::decode(&*c.queried_success).unwrap();
                let mut status = r.asset_change.unwrap();
                status.asset_id = Some(31);
                status.reference_withheld = Some(false);
                status.accepted = Some(p::AssetReference {
                    asset_id: 31,
                    asset_version: 5,
                });
                bad = wire::message(2, status.encode_to_vec());
            }
            _ => continue,
        }
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let steps = vec![
            (c.submit, c.request.clone(), reply(bad)),
            (
                c.query,
                c.selector.clone(),
                reply(c.queried_success.repeat(2)),
            ),
            (
                c.query,
                c.selector.clone(),
                reply(c.queried_success.clone()),
            ),
        ];
        let (client, host, pending) = scripted(db, steps).await;
        let id = "unknown".to_string();
        enqueue_case(&client, id.clone(), &c).await;
        let sending = client.sending();
        for _ in 0..2 {
            assert!(matches!(
                sending
                    .resume(id.clone(), SendRetry::ExactKeyedRequest, None)
                    .await,
                Err(SendError::InvalidRequest)
            ));
            let job = sending.get(id.clone()).await.unwrap();
            assert_eq!(job.state, S::ActionUnconfirmed);
            assert!(job.response.is_empty());
            assert_eq!(job.payload, c.request);
        }
        let job = sending.resume(id, SendRetry::Never, None).await.unwrap();
        assert_eq!(job.state, S::ActionSucceeded);
        assert!(pending.lock().unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn profile_noop_recovers_at_original_revision_without_resubmitting() {
    use tinkle_sdk_schema::methods::accountservice as a;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let request = profile();
    let status = |gallery_revision| p::ProfilePhotoUpdate {
        request_id: request.request_id.clone(),
        state: 3,
        revision: 2,
        gallery_revision,
        reference_withheld: Some(true),
        retain_until: Some(prost_types::Timestamp {
            seconds: 2_000_000_000,
            nanos: 0,
        }),
        ..Default::default()
    };
    let expected = request.expected_revision;
    let query = p::GetProfilePhotoUpdateRequest {
        request_id: request.request_id.clone(),
    }
    .encode_to_vec();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, host, pending) = scripted(
        db,
        vec![
            (
                a::SET_PROFILE_PHOTO,
                request.encode_to_vec(),
                reply(
                    p::SetProfilePhotoResponse {
                        gallery_revision: expected - 1,
                        photo_update: Some(status(expected - 1)),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ),
            ),
            (
                a::GET_PROFILE_PHOTO_UPDATE,
                query,
                reply(
                    p::GetProfilePhotoUpdateResponse {
                        photo_update: Some(status(expected)),
                        photo: None,
                    }
                    .encode_to_vec(),
                ),
            ),
        ],
    )
    .await;
    let id = "profile-noop".to_owned();
    let sending = client.sending();
    sending
        .enqueue_profile_photo(id.clone(), request)
        .await
        .unwrap();
    assert!(matches!(
        sending.resume(id.clone(), SendRetry::Never, None).await,
        Err(SendError::InvalidRequest)
    ));
    let recovered = sending.resume(id, SendRetry::Never, None).await.unwrap();
    assert_eq!(recovered.state, S::ActionSucceeded);
    let receipt = p::SetProfilePhotoResponse::decode(recovered.response.as_slice()).unwrap();
    assert_eq!(receipt.gallery_revision, expected);
    assert_eq!(receipt.photo_update.unwrap().reference_withheld, Some(true));
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn direct_profile_photo_refuses_bootstrap_without_dispatch() {
    use tinkle_sdk_schema::methods::accountservice::SET_PROFILE_PHOTO;

    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        support::source(),
        Arc::new(Storage::open_in_memory().unwrap()),
    );
    client.set_principal_user_id(42).await;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let server = async {
        support::accept(listener.accept().await.unwrap().0, move |_, _| {
            observed.fetch_add(1, Ordering::SeqCst);
            async { reply(vec![]) }
        })
        .await
        .unwrap()
    };
    let (connected, host) = tokio::join!(client.connect(), server);
    connected.unwrap();

    let request = profile();
    assert!(matches!(
        client.account().set_profile_photo(request.clone()).await,
        Err(tinkle_sdk::TinkleError::NotConnected(_))
    ));
    assert!(matches!(
        client
            .call_raw(SET_PROFILE_PHOTO, request.encode_to_vec(), 1_000)
            .await,
        Err(tinkle_sdk::TinkleError::NotConnected(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn direct_profile_photo_accepts_returning_without_sqlite() {
    use tinkle_sdk_schema::methods::accountservice::SET_PROFILE_PHOTO;

    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let request = profile();
    let response = p::SetProfilePhotoResponse {
        photo_update: Some(p::ProfilePhotoUpdate {
            request_id: request.request_id.clone(),
            state: 1,
            revision: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let (client, host, pending) = scripted_with_storage(
        None,
        vec![(
            SET_PROFILE_PHOTO,
            request.encode_to_vec(),
            reply(response.encode_to_vec()),
        )],
    )
    .await;
    assert_eq!(
        client.account().set_profile_photo(request).await.unwrap(),
        response
    );
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn direct_profile_photo_checks_receipt_before_siblings_and_preserves_raw_request() {
    use tinkle_sdk::TinkleError;
    use tinkle_sdk_schema::methods::accountservice::SET_PROFILE_PHOTO;

    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let request = profile();
    let source = request.source.as_ref().unwrap();
    let raw = wire::joined([
        wire::message(3, request.request_id.as_bytes()),
        wire::scalar(2, request.expected_revision),
        wire::message(1, source.encode_to_vec()),
    ]);
    let canonical = request.encode_to_vec();
    assert_ne!(raw, canonical);
    assert_eq!(
        p::SetProfilePhotoRequest::decode(raw.as_slice()).unwrap(),
        request
    );
    let photo = p::ProfilePhoto {
        photo_id: 73,
        user_id: 42,
        file_id: source.file_id,
        metadata: source.metadata,
        created_at: Some(prost_types::Timestamp {
            seconds: 1_900_000_000,
            nanos: 0,
        }),
        ..Default::default()
    };
    let good = p::SetProfilePhotoResponse {
        gallery_revision: request.expected_revision,
        photo: Some(photo.clone()),
        photo_update: Some(p::ProfilePhotoUpdate {
            request_id: request.request_id.clone(),
            state: 3,
            revision: 2,
            gallery_revision: request.expected_revision,
            photo_id: Some(photo.photo_id),
            reference_withheld: Some(false),
            retain_until: deadline(3),
            ..Default::default()
        }),
        updates: vec![],
    };
    let mut wrong_owner = good.clone();
    wrong_owner.photo.as_mut().unwrap().user_id = 43;
    let mut missing_timestamp = good.clone();
    missing_timestamp.photo.as_mut().unwrap().created_at = None;
    let mut same_ids = good.clone();
    same_ids.photo.as_mut().unwrap().photo_id = photo.file_id;
    same_ids.photo_update.as_mut().unwrap().photo_id = Some(photo.file_id);
    let mut wrong_uuid = good.clone();
    wrong_uuid.photo_update.as_mut().unwrap().request_id =
        "33333333-3333-4333-8333-333333333333".into();
    let mut below_floor = good.clone();
    below_floor.gallery_revision -= 1;
    below_floor.photo_update.as_mut().unwrap().gallery_revision -= 1;
    let mut mismatched_revision = good.clone();
    mismatched_revision.gallery_revision += 1;
    let mut withheld = good.clone();
    let hidden = withheld.photo_update.as_mut().unwrap();
    hidden.photo_id = None;
    hidden.reference_withheld = Some(true);
    let invalid = [
        wrong_owner.encode_to_vec(),
        missing_timestamp.encode_to_vec(),
        same_ids.encode_to_vec(),
        wrong_uuid.encode_to_vec(),
        below_floor.encode_to_vec(),
        mismatched_revision.encode_to_vec(),
        withheld.encode_to_vec(),
        good.encode_to_vec().repeat(2),
        Vec::new(),
    ];
    for route in ["typed", "raw", "raw_cancellable", "generic"] {
        let wire_request = if matches!(route, "raw" | "raw_cancellable") {
            &raw
        } else {
            &canonical
        };
        let mut steps = vec![(
            SET_PROFILE_PHOTO,
            wire_request.clone(),
            reply(mixed_reply(4, good.encode_to_vec(), 51, 50)),
        )];
        steps.extend(invalid.iter().map(|receipt| {
            (
                SET_PROFILE_PHOTO,
                wire_request.clone(),
                reply(mixed_reply(4, receipt.clone(), 52, 51)),
            )
        }));
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, host, pending) = scripted(db.clone(), steps).await;
        if route == "raw" {
            let mut ambiguous = raw.clone();
            ambiguous.extend(wire::scalar(2, request.expected_revision));
            assert!(matches!(
                client.call_raw(SET_PROFILE_PHOTO, ambiguous, 30_000).await,
                Err(TinkleError::Codec(_))
            ));
            assert_eq!(pending.lock().unwrap().len(), 1 + invalid.len());
        }
        if route == "raw_cancellable" {
            let cancel = tinkle_sdk::CancelToken::new();
            cancel.cancel();
            let error = client
                .call_raw_cancellable(SET_PROFILE_PHOTO, raw.clone(), 30_000, &cancel)
                .await
                .unwrap_err();
            assert_eq!(error.code(), tinkle_sdk::ErrorCode::Cancelled);
            assert_eq!(pending.lock().unwrap().len(), 1 + invalid.len());
        }
        let invoke = || async {
            match route {
                "typed" => client.account().set_profile_photo(request.clone()).await,
                "raw" => {
                    let bytes = client
                        .call_raw(SET_PROFILE_PHOTO, raw.clone(), 30_000)
                        .await?;
                    Ok(p::SetProfilePhotoResponse::decode(bytes.as_slice()).unwrap())
                }
                "raw_cancellable" => {
                    let bytes = client
                        .call_raw_cancellable(
                            SET_PROFILE_PHOTO,
                            raw.clone(),
                            30_000,
                            &tinkle_sdk::CancelToken::new(),
                        )
                        .await?;
                    Ok(p::SetProfilePhotoResponse::decode(bytes.as_slice()).unwrap())
                }
                _ => {
                    client
                        .messages()
                        .call(SET_PROFILE_PHOTO, &request, 30_000)
                        .await
                }
            }
        };
        let accepted = invoke().await.unwrap();
        assert!(accepted.updates.is_empty(), "{route}");
        assert_eq!(accepted, good, "{route}");
        assert!(visible(&db, 51) && !visible(&db, 50), "{route}");
        for _ in &invalid {
            assert!(
                matches!(invoke().await, Err(TinkleError::Codec(_))),
                "{route}"
            );
            assert!(!visible(&db, 51) && !visible(&db, 52), "{route}");
        }
        assert!(client.sending().jobs().await.unwrap().is_empty());
        assert!(db
            .load_journal("user:42", "target:room:7")
            .unwrap()
            .is_none());
        assert!(pending.lock().unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn retained_profile_photo_binds_optional_bodies_on_submit_and_lookup() {
    use tinkle_sdk_schema::methods::accountservice as a;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let request = profile();
    let source = request.source.as_ref().unwrap();
    let photo = p::ProfilePhoto {
        photo_id: 73,
        user_id: 42,
        file_id: source.file_id,
        metadata: source.metadata,
        created_at: Some(prost_types::Timestamp {
            seconds: 1_900_000_000,
            nanos: 0,
        }),
        representation_revision: Some(1),
        thumbnail: Some(p::Thumbnail {
            file_id: source.file_id + 1,
            width: 1,
            height: 1,
        }),
        ..Default::default()
    };
    let status = p::ProfilePhotoUpdate {
        request_id: request.request_id.clone(),
        state: 3,
        revision: 2,
        gallery_revision: request.expected_revision,
        photo_id: Some(photo.photo_id),
        reference_withheld: Some(false),
        retain_until: deadline(3),
        ..Default::default()
    };
    let withheld = p::ProfilePhotoUpdate {
        photo_id: None,
        reference_withheld: Some(true),
        ..status.clone()
    };
    let selector = p::GetProfilePhotoUpdateRequest {
        request_id: request.request_id.clone(),
    }
    .encode_to_vec();
    let lookup = |status, photo| {
        p::GetProfilePhotoUpdateResponse {
            photo_update: Some(status),
            photo,
        }
        .encode_to_vec()
    };
    let good_lookup = lookup(status.clone(), Some(photo.clone()));
    let wrong_actor = p::ProfilePhoto {
        user_id: 43,
        ..photo.clone()
    };
    let withheld_body = lookup(withheld.clone(), Some(photo.clone()));
    let bad_lookups = [
        lookup(
            status.clone(),
            Some(p::ProfilePhoto {
                created_at: None,
                ..photo.clone()
            }),
        ),
        lookup(
            p::ProfilePhotoUpdate {
                photo_id: Some(photo.file_id),
                ..status.clone()
            },
            Some(p::ProfilePhoto {
                photo_id: photo.file_id,
                ..photo.clone()
            }),
        ),
        lookup(
            status.clone(),
            Some(p::ProfilePhoto {
                file_id: photo.file_id + 2,
                ..photo.clone()
            }),
        ),
        lookup(
            status.clone(),
            Some(p::ProfilePhoto {
                photo_id: photo.photo_id + 1,
                ..photo.clone()
            }),
        ),
        lookup(
            status.clone(),
            Some(p::ProfilePhoto {
                metadata: None,
                ..photo.clone()
            }),
        ),
        wire::joined([
            lookup(status.clone(), Some(wrong_actor.clone())),
            wire::message(2, photo.encode_to_vec()),
        ]),
    ];

    for submit_valid in [true, false] {
        let submit = p::SetProfilePhotoResponse {
            gallery_revision: request.expected_revision,
            photo: Some(if submit_valid {
                photo.clone()
            } else {
                wrong_actor.clone()
            }),
            photo_update: Some(status.clone()),
            updates: vec![],
        };
        let mut steps = vec![(
            a::SET_PROFILE_PHOTO,
            request.encode_to_vec(),
            reply(mixed_reply(4, submit.encode_to_vec(), 51, 50)),
        )];
        steps.extend(
            bad_lookups
                .iter()
                .cloned()
                .chain([
                    good_lookup.clone(),
                    lookup(withheld.clone(), None),
                    withheld_body.clone(),
                ])
                .map(|wire| (a::GET_PROFILE_PHOTO_UPDATE, selector.clone(), reply(wire))),
        );
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, host, pending) = scripted(db.clone(), steps).await;
        let id = "profile-body".to_owned();
        let sending = client.sending();
        sending
            .enqueue_profile_photo(id.clone(), request.clone())
            .await
            .unwrap();
        let submitted = sending.resume(id.clone(), SendRetry::Never, None).await;
        let before = sending.get(id.clone()).await.unwrap();
        if submit_valid {
            assert_eq!(submitted.unwrap(), before);
            assert_eq!(before.state, S::ActionSucceeded);
        } else {
            assert!(matches!(submitted, Err(SendError::InvalidRequest)));
            assert_eq!(before.state, S::ActionUnconfirmed);
            assert!(before.response.is_empty());
        }
        assert_eq!(visible(&db, 51), submit_valid);
        let evidence = || {
            db.outgoing_action_evidence("user:42", &before.source, &id)
                .unwrap()
        };
        let prior = evidence();
        assert_eq!(prior, submit_valid.then(|| status.encode_to_vec()));
        for _ in &bad_lookups {
            assert!(matches!(
                sending.get_profile_photo_update(id.clone(), None).await,
                Err(SendError::InvalidRequest)
            ));
            assert_eq!(sending.get(id.clone()).await.unwrap(), before);
            assert_eq!(evidence(), prior);
        }

        let accepted = sending
            .get_profile_photo_update(id.clone(), None)
            .await
            .unwrap();
        assert_eq!(accepted.state, S::ActionSucceeded);
        assert_eq!(accepted.payload, request.encode_to_vec());
        if submit_valid {
            assert_eq!(accepted, before);
        }
        let receipt = p::SetProfilePhotoResponse::decode(accepted.response.as_slice()).unwrap();
        assert_eq!(receipt.gallery_revision, request.expected_revision);
        assert_eq!(receipt.photo_update, Some(status.clone()));
        assert!(receipt.photo.is_none() && receipt.updates.is_empty());
        let hidden = sending
            .get_profile_photo_update(id.clone(), None)
            .await
            .unwrap();
        assert!(matches!(
            sending.get_profile_photo_update(id.clone(), None).await,
            Err(SendError::InvalidRequest)
        ));
        assert_eq!(sending.get(id.clone()).await.unwrap(), hidden);
        assert_eq!(
            sending
                .retained_profile_photo_update(id.clone())
                .await
                .unwrap(),
            Some(withheld.clone())
        );
        assert_eq!(evidence(), Some(status.encode_to_vec()));
        assert!(pending.lock().unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn retained_profile_photo_rejects_substituted_authored_sidecars() {
    use image::ImageEncoder;
    use tinkle_sdk_schema::methods::accountservice as a;

    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let preview = |shade| {
        let mut jpeg = Vec::new();
        image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 90)
            .write_image(&[shade; 3], 1, 1, image::ExtendedColorType::Rgb8)
            .unwrap();
        p::InlinePreview {
            width: 1,
            height: 1,
            jpeg: jpeg.into(),
        }
    };
    let mut request = profile();
    let source = request.source.as_mut().unwrap();
    let metadata = source.metadata.as_mut().unwrap();
    metadata.width = 4;
    metadata.height = 4;
    source.inline_preview = Some(preview(0));
    let thumbnail = p::Thumbnail {
        file_id: source.file_id + 1,
        width: 1,
        height: 1,
    };
    source.thumbnail = Some(p::ThumbnailSource {
        file_id: thumbnail.file_id,
        width: thumbnail.width,
        height: thumbnail.height,
    });
    let photo = p::ProfilePhoto {
        photo_id: 73,
        user_id: 42,
        file_id: source.file_id,
        metadata: source.metadata,
        created_at: Some(prost_types::Timestamp {
            seconds: 1_900_000_000,
            nanos: 0,
        }),
        inline_preview: source.inline_preview.clone(),
        representation_revision: Some(1),
        thumbnail: Some(thumbnail),
    };
    let status = p::ProfilePhotoUpdate {
        request_id: request.request_id.clone(),
        state: 3,
        revision: 2,
        gallery_revision: request.expected_revision,
        photo_id: Some(photo.photo_id),
        reference_withheld: Some(false),
        retain_until: deadline(3),
        ..Default::default()
    };
    let substituted = [
        p::ProfilePhoto {
            inline_preview: Some(preview(255)),
            ..photo.clone()
        },
        p::ProfilePhoto {
            thumbnail: Some(p::Thumbnail {
                file_id: thumbnail.file_id + 1,
                ..thumbnail
            }),
            ..photo.clone()
        },
        p::ProfilePhoto {
            thumbnail: Some(p::Thumbnail {
                width: 2,
                height: 2,
                ..thumbnail
            }),
            ..photo.clone()
        },
    ];
    let omitted = p::ProfilePhoto {
        inline_preview: None,
        thumbnail: None,
        ..photo.clone()
    };
    let selector = p::GetProfilePhotoUpdateRequest {
        request_id: request.request_id.clone(),
    }
    .encode_to_vec();
    for bad in substituted {
        let submit = p::SetProfilePhotoResponse {
            gallery_revision: request.expected_revision,
            photo_update: Some(status.clone()),
            photo: Some(bad.clone()),
            ..Default::default()
        };
        let mut steps = vec![(
            a::SET_PROFILE_PHOTO,
            request.encode_to_vec(),
            reply(submit.encode_to_vec()),
        )];
        steps.extend(
            [bad, omitted.clone(), photo.clone()]
                .into_iter()
                .map(|body| {
                    let response = p::GetProfilePhotoUpdateResponse {
                        photo_update: Some(status.clone()),
                        photo: Some(body),
                    };
                    (
                        a::GET_PROFILE_PHOTO_UPDATE,
                        selector.clone(),
                        reply(response.encode_to_vec()),
                    )
                }),
        );
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, host, pending) = scripted(db, steps).await;
        let sending = client.sending();
        let id = "authored-sidecars".to_owned();
        sending
            .enqueue_profile_photo(id.clone(), request.clone())
            .await
            .unwrap();
        assert!(matches!(
            sending.resume(id.clone(), SendRetry::Never, None).await,
            Err(SendError::InvalidRequest)
        ));
        let unconfirmed = sending.get(id.clone()).await.unwrap();
        assert_eq!(unconfirmed.state, S::ActionUnconfirmed);
        assert!(unconfirmed.response.is_empty());
        assert!(matches!(
            sending.get_profile_photo_update(id.clone(), None).await,
            Err(SendError::InvalidRequest)
        ));
        assert_eq!(sending.get(id.clone()).await.unwrap(), unconfirmed);
        let recovered = sending
            .get_profile_photo_update(id.clone(), None)
            .await
            .unwrap();
        assert_eq!(recovered.state, S::ActionSucceeded);
        assert_eq!(
            sending.get_profile_photo_update(id, None).await.unwrap(),
            recovered
        );
        let receipt = p::SetProfilePhotoResponse::decode(recovered.response.as_slice()).unwrap();
        assert_eq!(receipt.photo_update.as_ref(), Some(&status));
        assert!(receipt.photo.is_none());
        assert!(pending.lock().unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

fn profile_rpc_error(code: syntra_core::ErrorCode) -> syntra_core::proto::Frame {
    use syntra_core::proto::{frame, rpc_result, Frame, RpcError, RpcResult};
    Frame {
        body: Some(frame::Body::Result(RpcResult {
            outcome: Some(rpc_result::Outcome::Error(RpcError {
                code: code as i32,
                message: "unavailable".into(),
            })),
        })),
        ..Default::default()
    }
}

#[tokio::test]
async fn lost_profile_set_reopens_by_original_uuid_even_after_removal() {
    use syntra_core::{proto::Frame, ErrorCode};
    use tinkle_sdk_schema::methods::accountservice as a;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("set.db");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let id = "local-photo".to_string();
    let mut request = profile();
    let source = request.source.as_mut().unwrap();
    source.thumbnail = Some(p::ThumbnailSource {
        file_id: 10,
        width: 1,
        height: 1,
    });
    let bytes = wire::joined([
        wire::message(3, UUID),
        wire::scalar(2, request.expected_revision),
        wire::message(1, source.encode_to_vec()),
    ]);
    assert_ne!(bytes, request.encode_to_vec());
    let db = open();
    let steps = vec![(a::SET_PROFILE_PHOTO, bytes.clone(), Frame::default())];
    let (client, host, script) = scripted(db.clone(), steps).await;
    let sending = client.sending();
    let prepared = sending
        .enqueue_action_raw(id.clone(), a::SET_PROFILE_PHOTO.into(), bytes.clone())
        .await
        .unwrap();
    assert_eq!(prepared.target_key, "target:user:42");
    assert_eq!(prepared.payload, bytes);
    assert_eq!(prepared.state, S::ActionPrepared);
    assert_eq!(script.lock().unwrap().len(), 1);
    let read = |db: &Storage| {
        db.profile_photo_snapshot("user:42", &prepared.source, &id)
            .unwrap()
            .unwrap()
    };
    assert_eq!(read(&open()), (prepared.clone(), None));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut set = Box::pin(sending.resume(id.clone(), SendRetry::Never, None));
        tokio::select! {
            result = &mut set => panic!("Set returned before socket loss: {result:?}"),
            () = async {
                while !script.lock().unwrap().is_empty() {
                    tokio::task::yield_now().await;
                }
            } => (),
        }
        let (dispatch, evidence) = read(&db);
        assert_eq!(dispatch.state, S::ActionDispatching);
        assert_eq!(dispatch.payload, bytes);
        assert!(dispatch.response.is_empty() && evidence.is_none());
        host.close().await;
        assert!(set.await.is_err());
    })
    .await
    .unwrap();
    client.close().await;
    drop((client, db));

    let db = open();
    let uncertain = read(&db);
    assert!(matches!(
        uncertain.0.state,
        S::ActionUnconfirmed | S::ActionDispatching
    ));
    assert_eq!(uncertain.0.payload, bytes);
    assert!(uncertain.0.response.is_empty() && uncertain.1.is_none());
    let selector = p::GetProfilePhotoUpdateRequest {
        request_id: UUID.into(),
    }
    .encode_to_vec();
    let get = |status| {
        let response = p::GetProfilePhotoUpdateResponse {
            photo_update: Some(status),
            photo: None,
        };
        (
            a::GET_PROFILE_PHOTO_UPDATE,
            selector.clone(),
            reply(response.encode_to_vec()),
        )
    };
    let removed = || {
        let gallery = p::GetProfilePhotosResponse {
            photos: vec![],
            selected_photo_id: Some(0),
            gallery_revision: Some(9),
        };
        (
            a::GET_PROFILE_PHOTOS,
            vec![],
            reply(gallery.encode_to_vec()),
        )
    };
    let success = p::ProfilePhotoUpdate {
        request_id: UUID.into(),
        state: 3,
        revision: 3,
        photo_id: Some(73),
        reference_withheld: Some(false),
        gallery_revision: 8,
        retain_until: deadline(3),
        ..Default::default()
    };
    let hidden = p::ProfilePhotoUpdate {
        photo_id: None,
        reference_withheld: Some(true),
        ..success.clone()
    };
    let steps = vec![
        (
            a::GET_PROFILE_PHOTO_UPDATE,
            selector.clone(),
            profile_rpc_error(ErrorCode::NotFound),
        ),
        removed(),
        get(p::ProfilePhotoUpdate {
            request_id: "22222222-2222-4222-8222-222222222222".into(),
            ..success.clone()
        }),
        get(success.clone()),
        get(hidden.clone()),
    ];
    let (client, host, script) = scripted(db.clone(), steps).await;
    let sending = client.sending();
    let retry = sending
        .resume(id.clone(), SendRetry::ExactKeyedRequest, None)
        .await;
    assert!(matches!(retry, Err(SendError::Rpc(e)) if e.code() == ErrorCode::NotFound));
    let gallery = client
        .account()
        .get_owner_photo_gallery_for(42)
        .await
        .unwrap();
    assert_eq!(
        (gallery.gallery_revision, gallery.selected_photo_id),
        (9, 0)
    );
    assert!(gallery.photos.is_empty());
    assert_eq!(read(&db), uncertain);
    let check = || sending.get_profile_photo_update(id.clone(), None);
    assert!(matches!(check().await, Err(SendError::InvalidRequest)));
    assert_eq!(read(&db), uncertain);
    let accepted = check().await.unwrap();
    assert_eq!(accepted.state, S::ActionSucceeded);
    assert_eq!(accepted.payload, bytes);
    let withheld = check().await.unwrap();
    assert_eq!(withheld.state, S::ActionSucceeded);
    let retained = sending.retained_profile_photo_update(id.clone()).await;
    assert_eq!(retained.unwrap(), Some(hidden.clone()));
    assert!(script.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
    drop((client, db));

    let db = open();
    let prior = (withheld, Some(success.encode_to_vec()));
    assert_eq!(read(&db), prior);
    let conflicts = [
        p::ProfilePhotoUpdate {
            photo_id: Some(74),
            ..success.clone()
        },
        p::ProfilePhotoUpdate {
            gallery_revision: 9,
            ..hidden.clone()
        },
        p::ProfilePhotoUpdate {
            revision: 2,
            ..hidden.clone()
        },
        p::ProfilePhotoUpdate {
            revision: 4,
            ..hidden.clone()
        },
        p::ProfilePhotoUpdate {
            state: 5,
            gallery_revision: 0,
            reference_withheld: None,
            ..hidden.clone()
        },
    ];
    let mut steps: Vec<_> = conflicts.iter().cloned().map(get).collect();
    steps.extend([get(hidden), get(success.clone()), removed()]);
    let (client, host, script) = scripted(db.clone(), steps).await;
    let sending = client.sending();
    let check = || sending.get_profile_photo_update(id.clone(), None);
    for _ in conflicts {
        assert!(matches!(check().await, Err(SendError::Conflict)));
        assert_eq!(read(&db), prior);
    }
    assert_eq!(check().await.unwrap(), prior.0);
    let restored = check().await.unwrap();
    assert_eq!(restored.response, accepted.response);
    assert_eq!(restored.payload, bytes);
    let retained = sending.retained_profile_photo_update(id.clone()).await;
    assert_eq!(retained.unwrap(), Some(success));
    let current = client.account().get_owner_photo_gallery_for(42).await;
    assert_eq!(current.unwrap(), gallery);
    assert!(script.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn profile_cancel_requires_a_durable_fence_and_recovers_a_failed_write_by_get() {
    use tinkle_sdk_schema::methods::accountservice as a;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let c = action_hint_cases()
        .into_iter()
        .find(|c| c.submit == a::SET_PROFILE_PHOTO)
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cancel.db");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let cancel = |bytes| {
        (
            a::CANCEL_PROFILE_PHOTO_UPDATE,
            c.selector.clone(),
            reply(bytes),
        )
    };
    let pending = p::SetProfilePhotoResponse::decode(&*c.submitted_pending)
        .unwrap()
        .photo_update
        .unwrap();
    let steps = vec![
        (
            c.submit,
            c.request.clone(),
            reply(c.submitted_pending.clone()),
        ),
        cancel(wire::message(1, pending.encode_to_vec())),
        cancel(mixed_reply(2, c.queried_canceled.clone(), 55, 54)),
    ];
    let (client, host, script) = scripted(db.clone(), steps).await;
    let id = "cancel-write".to_string();
    enqueue_case(&client, id.clone(), &c).await;
    let sending = client.sending();
    let job = sending
        .resume(id.clone(), SendRetry::Never, None)
        .await
        .unwrap();
    let before = (job.clone(), Some(pending.encode_to_vec()));
    let read = |db: &Storage| {
        db.profile_photo_snapshot("user:42", &job.source, &id)
            .unwrap()
            .unwrap()
    };
    assert!(matches!(
        sending.cancel_profile_photo_update(id.clone(), None).await,
        Err(SendError::InvalidRequest)
    ));
    assert_eq!(read(&db), before);
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_evidence BEFORE INSERT ON outgoing_action_evidence_v1
         BEGIN SELECT RAISE(ABORT, 'reject'); END;",
    )
    .unwrap();
    assert!(matches!(
        sending.cancel_profile_photo_update(id.clone(), None).await,
        Err(SendError::Storage)
    ));
    assert_eq!(read(&db), before);
    assert!(!visible(&db, 55));
    assert!(script.lock().unwrap().is_empty());
    sql.execute_batch("DROP TRIGGER reject_evidence").unwrap();
    client.close().await;
    host.close().await;
    drop((client, db, sql));

    let db = open();
    assert_eq!(read(&db), before);
    let steps = vec![(c.query, c.selector, reply(c.queried_canceled))];
    let (client, host, script) = scripted(db.clone(), steps).await;
    let sending = client.sending();
    let recovered = sending
        .resume(id.clone(), SendRetry::ExactKeyedRequest, None)
        .await
        .unwrap();
    assert_eq!(recovered.state, S::ActionCanceled);
    assert_eq!(recovered.payload, c.request);
    assert_eq!(recovered.revision, job.revision + 1);
    assert!(!visible(&db, 55));
    assert!(script.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn lost_profile_cancel_reopens_for_exact_read_and_denial_never_undoes_success() {
    use syntra_core::proto::Frame;
    use syntra_core::ErrorCode;
    use tinkle_sdk_schema::methods::accountservice as a;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let c = action_hint_cases()
        .into_iter()
        .find(|c| c.submit == a::SET_PROFILE_PHOTO)
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gallery.db");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let cancel = |code| {
        (
            a::CANCEL_PROFILE_PHOTO_UPDATE,
            c.selector.clone(),
            profile_rpc_error(code),
        )
    };
    let steps = vec![
        (
            c.submit,
            c.request.clone(),
            reply(c.submitted_pending.clone()),
        ),
        (
            a::CANCEL_PROFILE_PHOTO_UPDATE,
            c.selector.clone(),
            Frame::default(),
        ),
    ];
    let (client, host, pending) = scripted(open(), steps).await;
    let id = "profile".to_string();
    enqueue_case(&client, id.clone(), &c).await;
    let sending = client.sending();
    let job = sending
        .resume(id.clone(), SendRetry::Never, None)
        .await
        .unwrap();
    assert_eq!(job.state, S::ActionPending);
    let mut attempt = Box::pin(sending.cancel_profile_photo_update(id.clone(), None));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::select! {
            result = &mut attempt => panic!("premature result: {result:?}"),
            () = async {
                while !pending.lock().unwrap().is_empty() {
                    tokio::task::yield_now().await;
                }
            } => (),
        }
        host.close().await;
        assert!(attempt.await.is_err());
    })
    .await
    .unwrap();
    assert_eq!(
        sending.get(id.clone()).await.unwrap().revision,
        job.revision
    );
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    drop(client);
    let steps = vec![
        (
            c.query,
            c.selector.clone(),
            reply(c.queried_success.clone()),
        ),
        cancel(ErrorCode::PermissionDenied),
    ];
    let (client, host, pending) = scripted(open(), steps).await;
    let sending = client.sending();
    let job = sending
        .resume(id.clone(), SendRetry::ExactKeyedRequest, None)
        .await
        .unwrap();
    assert_eq!(job.state, S::ActionSucceeded);
    let result = sending.cancel_profile_photo_update(id.clone(), None).await;
    assert!(matches!(result, Err(SendError::Rpc(e)) if e.code() == ErrorCode::PermissionDenied));
    let retained = sending
        .retained_profile_photo_update(id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((retained.state, retained.gallery_revision), (3, 8));
    assert!(pending.lock().unwrap().is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn cancel_album_requires_complete_order_and_processing_rereads_once() {
    use tinkle_sdk_schema::methods::messagesservice as m;
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    let c = action_hint_cases()
        .into_iter()
        .find(|c| c.submit == m::SEND_ALBUM)
        .unwrap();
    for terminal in [3, 5] {
        let cancel = |keys: &[i64], state, updates| {
            let response = p::CancelSendResponse {
                send_status: Some(send_status(keys, state, true)),
                updates,
            };
            (
                m::CANCEL_SEND,
                c.selector.clone(),
                reply(response.encode_to_vec()),
            )
        };
        let keys = [i64::MAX, -1];
        let hint = p::Update {
            change: Some(p::update::Change::SendStatusChanged(p::SendStatusChanged {
                target: target(),
                idempotency_key: -1,
                revision: 999,
            })),
        };
        let mut outcome = send_status(&keys, terminal, true);
        outcome.revision = 3;
        let steps = vec![
            (
                c.submit,
                c.request.clone(),
                reply(c.submitted_pending.clone()),
            ),
            cancel(&keys[..1], 3, vec![]),
            cancel(&[-1, i64::MAX], 3, vec![]),
            cancel(&keys, 1, vec![]),
            cancel(&keys, 2, vec![hint.clone(), hint]),
            (
                c.query,
                c.selector.clone(),
                reply(wire::message(1, outcome.encode_to_vec())),
            ),
        ];
        let (client, host, pending) =
            scripted(Arc::new(Storage::open_in_memory().unwrap()), steps).await;
        let id = "album".to_string();
        enqueue_case(&client, id.clone(), &c).await;
        let sending = client.sending();
        let job = sending
            .resume(id.clone(), SendRetry::Never, None)
            .await
            .unwrap();
        for _ in 0..3 {
            assert!(sending.cancel_send(id.clone(), None).await.is_err());
            assert_eq!(
                sending.get(id.clone()).await.unwrap().revision,
                job.revision
            );
        }
        let result = sending.cancel_send(id.clone(), None).await.unwrap();
        assert_eq!(result.revision, job.revision + 2);
        assert_eq!(
            sending.retained_send_status(id).await.unwrap(),
            Some(outcome)
        );
        assert!(pending.lock().unwrap().is_empty());
        client.close().await;
        host.close().await;
    }
}

/// In-flight hints require another read. Restart polls only pending work and sends due for hydration.
#[tokio::test]
async fn status_pushes_redemand_inflight_reads_and_restart_skips_settled_actions() {
    let _test = TEST_ADMISSION.acquire().await.unwrap();
    use std::sync::atomic::AtomicUsize;
    use syntra_runtime::{ConnectionConfig, FnHandler, HandlerOutcome};
    let cases = Arc::new(action_hint_cases());
    // Keep the last job pending so the first recovery rotation must pass every settled job.
    let pending_index = cases.len() - 1;
    let hydration_index = cases
        .iter()
        .position(|c| c.submit.ends_with("/SendMedia"))
        .unwrap();
    let queries = Arc::new(
        (0..cases.len())
            .map(|_| AtomicUsize::new(0))
            .collect::<Vec<_>>(),
    );
    let submits = Arc::new(AtomicUsize::new(0));
    let (entered_tx, mut entered_rx) = tokio::sync::mpsc::channel(8);
    let release = Arc::new(tokio::sync::Notify::new());
    let (host_tx, mut host_rx) = tokio::sync::mpsc::channel(2);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let data = cases.clone();
    let observed = queries.clone();
    let mutations = submits.clone();
    let gate = release.clone();
    let server = tokio::spawn(async move {
        for connection in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let data = data.clone();
            let observed = observed.clone();
            let mutations = mutations.clone();
            let gate = gate.clone();
            let entered = entered_tx.clone();
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let handler = Arc::new(FnHandler(move |method: String, payload: Vec<u8>, _| {
                let data = data.clone();
                let observed = observed.clone();
                let mutations = mutations.clone();
                let gate = gate.clone();
                let entered = entered.clone();
                async move {
                    let wrapped = method.ends_with("/InitConnect");
                    let (method, payload) = if wrapped {
                        let r = p::InitConnectRequest::decode(payload.as_slice()).unwrap();
                        (r.method, r.payload.to_vec())
                    } else {
                        (method, payload)
                    };
                    let bytes = if method.ends_with("/GetSessions") {
                        p::GetSessionsResponse::default().encode_to_vec()
                    } else if method.ends_with("/KeepAlive") {
                        p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(payload.as_slice())
                                .unwrap()
                                .sequence,
                        }
                        .encode_to_vec()
                    } else if let Some(c) = data
                        .iter()
                        .find(|c| c.submit == method && c.request == payload)
                    {
                        assert_eq!(connection, 0);
                        mutations.fetch_add(1, Ordering::SeqCst);
                        c.submitted_pending.clone()
                    } else {
                        let (index, c) = data
                            .iter()
                            .enumerate()
                            .find(|(_, c)| c.query == method && c.selector == payload)
                            .unwrap();
                        let count = observed[index].fetch_add(1, Ordering::SeqCst);
                        if connection == 0 && count == 0 {
                            entered.send(index).await.unwrap();
                            gate.notified().await;
                            c.queried_pending.clone()
                        } else if connection == 0 && index == pending_index {
                            c.queried_pending.clone()
                        } else {
                            c.queried_success.clone()
                        }
                    };
                    HandlerOutcome::Payload(if wrapped {
                        p::InitConnectResponse {
                            payload: bytes.into(),
                        }
                        .encode_to_vec()
                    } else {
                        bytes
                    })
                }
            }));
            let handle = syntra_net::tcp::accept_stream(
                stream,
                &security,
                support::factory(),
                handler,
                ConnectionConfig::default(),
                Default::default(),
            )
            .await
            .unwrap();
            host_tx.send(handle.host.clone()).await.unwrap();
            while !handle.is_closed() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            handle.close().await;
        }
    });
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("cache.sqlite");
    let storage = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let client = Client::new_sqlite(config.clone(), returning(), storage.clone());
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    let host = host_rx.recv().await.unwrap();
    for (i, c) in cases.iter().enumerate() {
        let id = format!("hint-{i}");
        enqueue_case(&client, id.clone(), c).await;
        assert_eq!(
            client
                .sending()
                .resume(id, SendRetry::Never, None)
                .await
                .unwrap()
                .state,
            S::ActionPending
        );
    }
    for (i, c) in cases.iter().enumerate() {
        let id = format!("hint-{i}");
        let query = client.clone();
        let key = id.clone();
        let waiter =
            tokio::spawn(async move { query.sending().resume(key, SendRetry::Never, None).await });
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), entered_rx.recv())
                .await
                .unwrap(),
            Some(i)
        );
        host.notify(c.hint.clone()).await.unwrap();
        let event = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let event = client.next_event().await.unwrap();
                // Local send receipt notices can be queued ahead of the server hint.
                if !matches!(&event, tinkle_sdk::SyncEvent::SendStatusChanged(v) if v.notification.revision != 999)
                {
                    break event;
                }
            }
        })
        .await
        .unwrap();
        assert!(matches!(
            event,
            tinkle_sdk::SyncEvent::SendStatusChanged(_)
                | tinkle_sdk::SyncEvent::ChatPhotoUpdateChanged(_)
                | tinkle_sdk::SyncEvent::ChannelPhotoUpdateChanged(_)
                | tinkle_sdk::SyncEvent::ProfilePhotoUpdateChanged(_)
                | tinkle_sdk::SyncEvent::AssetChangeChanged(_)
        ));
        assert_eq!(
            client.sending().get(id.clone()).await.unwrap().state,
            S::ActionPending
        );
        release.notify_one();
        let completed = waiter.await.unwrap().unwrap();
        let expected = if i == pending_index {
            S::ActionPending
        } else {
            S::ActionSucceeded
        };
        assert_eq!(completed.state, expected, "{}", c.submit);
        assert_eq!(queries[i].load(Ordering::SeqCst), 2);
    }
    // Simulate a restart after receipt commit but before hydration acknowledges that revision.
    let send = client
        .sending()
        .get(format!("hint-{hydration_index}"))
        .await
        .unwrap();
    assert!(storage
        .transition_outgoing_action("user:42", &send, S::ActionSucceeded, &send.response, None)
        .unwrap());
    assert_eq!(
        storage.send_hydration_due("user:42", &send.source).unwrap(),
        [send.job_id]
    );
    client.close().await;
    drop(client);
    drop(storage);
    let storage = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let client = Client::new_sqlite(config, returning(), storage.clone());
    client.set_principal_user_id(42).await;
    client.start(vec![]).await.unwrap();
    let _host = host_rx.recv().await.unwrap();
    let pending_id = format!("hint-{pending_index}");
    tokio::time::timeout(std::time::Duration::from_secs(45), async {
        while client
            .sending()
            .get(pending_id.clone())
            .await
            .unwrap()
            .state
            != S::ActionSucceeded
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    for (i, (c, n)) in cases.iter().zip(queries.iter()).enumerate() {
        assert_eq!(
            n.load(Ordering::SeqCst),
            if i == pending_index || i == hydration_index {
                3
            } else {
                2
            },
            "unexpected lookup count for {}",
            c.submit
        );
    }
    assert!(storage
        .send_hydration_due("user:42", &send.source)
        .unwrap()
        .is_empty());
    assert_eq!(submits.load(Ordering::SeqCst), cases.len());
    for j in client.sending().jobs().await.unwrap() {
        assert_eq!(j.state, S::ActionSucceeded);
    }
    client.close().await;
    server.await.unwrap();
}
