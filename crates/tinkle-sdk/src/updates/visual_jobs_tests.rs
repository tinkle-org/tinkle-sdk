use super::*;
use crate::session_review_tests::support;
use own_dialog_tests::{deny, fail_checkpoint, Gateway};
use p::update::Change;
use syntra_core::proto::rpc_result::Outcome;
use tinkle_sdk_schema::methods::{
    accountservice as a, channelsservice as c, messagesservice as m, stickersservice as s,
};
use tinkle_sdk_storage::{OutgoingJob, OutgoingState as S};

const USER: &str = "user:42";
const SELF: &str = "target:user:42";
const ROOM: &str = "target:room:7";
const UUID: &str = "aaaaaaaa-1111-4111-8111-111111111111";
const OTHER: &str = "bbbbbbbb-1111-4111-8111-111111111111";

async fn connected(db: Arc<Storage>) -> (Client, Gateway) {
    let (client, server) = own_dialog_tests::connected(db).await;
    // This gateway asserts RPC order and does not answer autonomous heartbeats.
    let mut heartbeat = {
        let mut live = client.live.write().await;
        live.as_mut().unwrap().liveness.take().unwrap()
    };
    heartbeat.shutdown().await;
    (client, server)
}

async fn start(db: Arc<Storage>) -> (Client, Client, Pass, Gateway) {
    let (client, server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        id: 42,
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
    };
    pass.begin(&db).unwrap();
    if reader.position(&pass).await.unwrap().checkpoint().is_none() {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
    }
    (client, reader, pass, server)
}

async fn exchange<T>(
    reader: &Client,
    pass: &Pass,
    scanned: bool,
    phase: &str,
    respond: impl std::future::Future<Output = T>,
) -> (Result<Step, TinkleError>, T) {
    let step = reader.update_step(pass, scanned);
    tokio::pin!(step);
    // An early worker result must not be hidden by the gateway's receive timeout.
    let reply = tokio::select! {
        biased;
        result = &mut step => match result {
            Err(error) => panic!("{phase}: recipient failed before fixture reply: {error:?}"),
            Ok(_) => panic!("{phase}: recipient completed before fixture reply"),
        },
        reply = respond => reply,
    };
    (step.await, reply)
}

fn read(db: &Storage, id: &str) -> OutgoingJob {
    db.outgoing(USER, &support::trust().outbox_namespace(), id)
        .unwrap()
        .unwrap()
}

fn dispatch(db: &Storage, id: &str, target: &str, method: &str, request: impl Message) {
    let scope = db.capture_message_scope(USER, target).unwrap();
    let job = OutgoingJob {
        job_id: id.into(),
        source: support::trust().outbox_namespace(),
        target_key: target.into(),
        method: method.into(),
        payload: request.encode_to_vec(),
        state: S::ActionPrepared,
        response: vec![],
        last_outcome: None,
        revision: 0,
        cache_generation: scope.generation(),
        cache_incarnation: scope.incarnation(),
    };
    db.insert_outgoing(USER, &job).unwrap();
    assert!(db
        .transition_outgoing_action(USER, &job, S::ActionDispatching, &[], None)
        .unwrap());
}

fn photo() -> Option<p::ChatPhotoSource> {
    Some(p::ChatPhotoSource {
        input: Some(p::chat_photo_source::Input::FileId(9)),
    })
}

fn chat() -> p::EditChatPhotoRequest {
    p::EditChatPhotoRequest {
        chat_id: 7,
        operation_id: i64::MAX,
        photo: photo(),
    }
}

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

fn chat_hint(revision: u64) -> p::Update {
    update(Change::ChatPhotoUpdateChanged(p::ChatPhotoUpdateChanged {
        chat_id: 7,
        operation_id: i64::MAX,
        revision,
    }))
}

fn chat_query() -> p::GetChatPhotoUpdateRequest {
    p::GetChatPhotoUpdateRequest {
        chat_id: 7,
        operation_id: i64::MAX,
    }
}

fn deadline() -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds: 2_000_000_000,
        nanos: 0,
    })
}

fn success(photo_id: Option<i64>) -> p::ChatPhotoUpdate {
    p::ChatPhotoUpdate {
        chat_id: 7,
        operation_id: i64::MAX,
        revision: 3,
        state: 3,
        photo_id,
        reference_withheld: Some(photo_id.is_none()),
        retain_until: deadline(),
        ..Default::default()
    }
}

fn reply(status: p::ChatPhotoUpdate) -> Vec<u8> {
    p::GetChatPhotoUpdateResponse {
        photo_update: Some(status),
        photo: None,
    }
    .encode_to_vec()
}

#[path = "visual_jobs_asset_tests.rs"]
mod asset;
#[path = "visual_jobs_profile_tests.rs"]
mod profile;
#[path = "visual_jobs_room_tests.rs"]
mod room;

#[tokio::test]
async fn visual_jobs_reread_original_selectors_and_commit_with_mixed_page_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "1", ROOM, m::EDIT_CHAT_PHOTO, chat());
    dispatch(
        &db,
        "2",
        ROOM,
        c::EDIT_PHOTO,
        p::EditPhotoRequest {
            channel_id: 7,
            request_id: UUID.into(),
            photo: photo(),
        },
    );
    let validation = Some(p::MediaValidation {
        profile: 1,
        version: 1,
    });
    let metadata = Some(p::ImageMetadata {
        width: 2,
        height: 2,
        format: 1,
        validation,
        ..Default::default()
    });
    dispatch(
        &db,
        "3",
        SELF,
        a::SET_PROFILE_PHOTO,
        p::SetProfilePhotoRequest {
            request_id: UUID.into(),
            expected_revision: 7,
            source: Some(p::ProfilePhotoSource {
                file_id: 9,
                metadata,
                ..Default::default()
            }),
        },
    );
    dispatch(
        &db,
        "4",
        SELF,
        s::CREATE_STICKER_ASSET,
        p::CreateStickerAssetRequest {
            request_id: UUID.into(),
            kind: 1,
            source: Some(p::StickerAssetSource {
                file_id: 9,
                metadata: Some(p::StickerMetadata {
                    width: 2,
                    height: 2,
                    format: 4,
                    validation,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    dispatch(
        &db,
        "5",
        SELF,
        s::UPDATE_STICKER_ASSET,
        p::UpdateStickerAssetRequest {
            request_id: OTHER.into(),
            asset_id: 31,
            expected_version: 5,
            fallback_text: Some("original".into()),
            ..Default::default()
        },
    );
    let updates = vec![
        update(Change::ChatPhotoUpdateChanged(p::ChatPhotoUpdateChanged {
            chat_id: 7,
            operation_id: i64::MAX,
            revision: 3,
        })),
        chat_hint(1),
        update(Change::ChannelPhotoUpdateChanged(
            p::ChannelPhotoUpdateChanged {
                channel_id: 7,
                request_id: UUID.into(),
                revision: 1,
            },
        )),
        update(Change::ProfilePhotoUpdateChanged(
            p::ProfilePhotoUpdateChanged {
                request_id: UUID.into(),
                revision: 2,
            },
        )),
        update(Change::AssetChangeChanged(p::AssetChangeChanged {
            request_id: UUID.into(),
            asset_id: None,
            revision: 1,
        })),
        update(Change::AssetChangeChanged(p::AssetChangeChanged {
            request_id: OTHER.into(),
            asset_id: Some(31),
            revision: 3,
        })),
        update(Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                target: Some(parse_target_key(ROOM).unwrap()),
                from_id: 42,
                message_id: 61,
                accept_seq: Some(1),
                body_revision: Some(1),
                message: "mixed".into(),
                ..Default::default()
            }),
        })),
    ];
    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    for fail in [true, false] {
        let (step, ()) = exchange(&reader, &pass, true, "mixed visual status", async {
            server.page(b"cut", b"next", updates.clone()).await;
            server
                .request(m::GET_CHAT_PHOTO_UPDATE, chat_query())
                .await
                .send(Outcome::Payload(reply(success(Some(12)))))
                .unwrap();
            server
                .request(
                    c::GET_PHOTO_UPDATE,
                    p::GetPhotoUpdateRequest {
                        channel_id: 7,
                        request_id: UUID.into(),
                    },
                )
                .await
                .send(Outcome::Payload(
                    p::GetPhotoUpdateResponse {
                        photo_update: Some(p::ChannelPhotoUpdate {
                            channel_id: 7,
                            request_id: UUID.into(),
                            state: 2,
                            revision: 2,
                            ..Default::default()
                        }),
                        photo: None,
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            server
                .request(
                    a::GET_PROFILE_PHOTO_UPDATE,
                    p::GetProfilePhotoUpdateRequest {
                        request_id: UUID.into(),
                    },
                )
                .await
                .send(Outcome::Payload(
                    p::GetProfilePhotoUpdateResponse {
                        photo_update: Some(p::ProfilePhotoUpdate {
                            request_id: UUID.into(),
                            state: 3,
                            revision: 3,
                            gallery_revision: 8,
                            photo_id: Some(73),
                            reference_withheld: Some(false),
                            retain_until: deadline(),
                            ..Default::default()
                        }),
                        photo: Some(p::ProfilePhoto {
                            photo_id: 73,
                            user_id: 42,
                            file_id: 9,
                            metadata,
                            created_at: Some(prost_types::Timestamp {
                                seconds: 1_900_000_000,
                                nanos: 0,
                            }),
                            ..Default::default()
                        }),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            for (uuid, asset_id) in [(UUID, None), (OTHER, Some(31))] {
                let held = server
                    .request(
                        s::GET_ASSET_CHANGE,
                        p::GetAssetChangeRequest {
                            request_id: uuid.into(),
                            asset_id,
                        },
                    )
                    .await;
                assert_eq!(read(&db, "1").state, S::ActionDispatching);
                held.send(Outcome::Payload(
                    p::GetAssetChangeResponse {
                        asset_change: Some(p::AssetChange {
                            request_id: uuid.into(),
                            asset_id,
                            state: 3,
                            revision: 3,
                            accepted: Some(p::AssetReference {
                                asset_id: asset_id.unwrap_or(30),
                                asset_version: 6,
                            }),
                            reference_withheld: Some(false),
                            retain_until: deadline(),
                            ..Default::default()
                        }),
                        asset: None,
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            }
        })
        .await;
        if fail {
            assert!(matches!(step, Err(TinkleError::CursorStore(_))));
            for id in ["1", "2", "3", "4", "5"] {
                let job = read(&db, id);
                assert_eq!(job.state, S::ActionDispatching);
                assert!(db
                    .outgoing_action_evidence(USER, &job.source, id)
                    .unwrap()
                    .is_none());
            }
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
            assert_eq!(
                reader.position(&pass).await.unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
            sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        } else {
            assert!(matches!(step, Ok(Step::Rescan)));
        }
    }
    drop(sql);
    drop(reader);
    server.close(client).await;
    drop(db);

    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let position = reader.position(&pass).await.unwrap();
    assert_eq!(position.checkpoint(), Some(&b"next"[..]));
    assert!(position.pending() == Pending::Refresh);
    reader.finish_recipient_scan(position).await.unwrap();
    assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), vec![61]);
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
    assert_eq!(read(&db, "1").payload, chat().encode_to_vec());
    assert_eq!(read(&db, "2").state, S::ActionProcessing);
    let profile = p::SetProfilePhotoResponse::decode(&*read(&db, "3").response).unwrap();
    assert!(profile.photo.is_none() && profile.updates.is_empty());
    assert_eq!(profile.gallery_revision, 8);
    for (id, locator) in [("4", None), ("5", Some(31))] {
        let status = client
            .sending()
            .retained_asset_change(id.into())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.asset_id, locator);
        assert_eq!(status.accepted.unwrap().asset_version, 6);
    }
    for (after, next, photo) in [
        (b"next".as_slice(), b"hide".as_slice(), None),
        (b"hide", b"oops", Some(13)),
    ] {
        let (step, ()) = exchange(&reader, &pass, true, "reopened chat status", async {
            server.page(after, next, vec![chat_hint(3)]).await;
            server
                .request(m::GET_CHAT_PHOTO_UPDATE, chat_query())
                .await
                .send(Outcome::Payload(reply(success(photo))))
                .unwrap();
        })
        .await;
        assert_eq!(step.is_ok(), photo.is_none());
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(&b"hide"[..])
        );
        let job = read(&db, "1");
        assert_eq!(job.state, S::ActionSucceeded);
        assert_eq!(
            p::EditChatPhotoResponse::decode(&*job.response)
                .unwrap()
                .photo_update,
            Some(success(None))
        );
        assert_eq!(
            db.outgoing_action_evidence(USER, &job.source, "1").unwrap(),
            Some(success(Some(12)).encode_to_vec())
        );
    }
    server.close(client).await;
}

#[tokio::test]
async fn malformed_denied_and_superseded_reads_cannot_settle_or_advance() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "opaque", ROOM, m::EDIT_CHAT_PHOTO, chat());
    let before = read(&db, "opaque");
    let good = reply(success(Some(12)));
    let other_main = p::GetChatPhotoUpdateResponse {
        photo_update: Some(success(Some(12))),
        photo: Some(p::ChatPhoto {
            photo_id: 12,
            file_id: 10,
            metadata: Some(p::ImageMetadata {
                width: 2,
                height: 2,
                format: 1,
                validation: Some(p::MediaValidation {
                    profile: 2,
                    version: 1,
                }),
                ..Default::default()
            }),
            representation_revision: Some(1),
            ..Default::default()
        }),
    };
    for (case, payload) in [
        vec![],
        other_main.encode_to_vec(),
        [good.clone(), good.clone()].concat(),
        reply(p::ChatPhotoUpdate {
            chat_id: 8,
            ..success(None)
        }),
        reply(p::ChatPhotoUpdate {
            operation_id: 1,
            ..success(None)
        }),
        reply(p::ChatPhotoUpdate {
            revision: 2,
            ..success(None)
        }),
        reply(p::ChatPhotoUpdate {
            photo_id: Some(12),
            ..success(None)
        }),
        good.clone(),
    ]
    .into_iter()
    .enumerate()
    {
        let phase = format!("chat status case {case}");
        let (step, ()) = exchange(&reader, &pass, true, &phase, async {
            server
                .page(b"cut", b"next", vec![chat_hint(3), chat_hint(1)])
                .await;
            let held = server.request(m::GET_CHAT_PHOTO_UPDATE, chat_query()).await;
            if payload == good {
                reader.live_mgr().await.unwrap().mark_action_hint();
            }
            held.send(Outcome::Payload(payload)).unwrap();
        })
        .await;
        assert!(matches!(step, Err(TinkleError::Codec(_))), "{phase}");
        assert_eq!(read(&db, "opaque"), before);
    }
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = exchange(&reader, &pass, true, "denied chat status", async {
        server.page(b"cut", b"next", vec![chat_hint(3)]).await;
        deny(server.request(m::GET_CHAT_PHOTO_UPDATE, chat_query()).await);
    })
    .await;
    assert!(matches!(step, Err(error) if error.code() == crate::ErrorCode::PermissionDenied));
    assert_eq!(read(&db, "opaque"), before);
    assert_eq!(
        pass.position(&db, &deployment).unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    server.close(client).await;
}

#[tokio::test]
async fn held_chat_photo_status_rechecks_competing_numeric_claim_before_checkpoint() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "original", ROOM, m::EDIT_CHAT_PHOTO, chat());
    let before = read(&db, "original");
    let (step, ()) = exchange(&reader, &pass, true, "competing room photo claim", async {
        server.page(b"cut", b"next", vec![chat_hint(3)]).await;
        let held = server.request(m::GET_CHAT_PHOTO_UPDATE, chat_query()).await;
        dispatch(
            &db,
            "conflict",
            "target:room:8",
            m::EDIT_CHAT_PHOTO,
            p::EditChatPhotoRequest {
                chat_id: 8,
                ..chat()
            },
        );
        held.send(Outcome::Payload(reply(success(Some(12)))))
            .unwrap();
    })
    .await;
    assert!(step.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    assert_eq!(read(&db, "original"), before);
    server.close(client).await;
}

#[tokio::test]
async fn malformed_or_unmatched_private_selectors_never_authorize_a_lookup() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "one", ROOM, m::EDIT_CHAT_PHOTO, chat());
    dispatch(&db, "two", ROOM, m::EDIT_CHAT_PHOTO, chat());
    for hint in [
        chat_hint(0),
        chat_hint(1),
        update(Change::ChatPhotoUpdateChanged(p::ChatPhotoUpdateChanged {
            chat_id: 8,
            operation_id: i64::MAX,
            revision: 1,
        })),
        update(Change::ChannelPhotoUpdateChanged(
            p::ChannelPhotoUpdateChanged {
                channel_id: 7,
                request_id: UUID.to_uppercase(),
                revision: 1,
            },
        )),
        update(Change::ProfilePhotoUpdateChanged(
            p::ProfilePhotoUpdateChanged {
                request_id: "00000000-0000-0000-0000-000000000000".into(),
                revision: 1,
            },
        )),
        update(Change::AssetChangeChanged(p::AssetChangeChanged {
            request_id: UUID.into(),
            asset_id: Some(0),
            revision: 1,
        })),
        update(Change::AssetChangeChanged(p::AssetChangeChanged {
            request_id: OTHER.into(),
            asset_id: None,
            revision: 1,
        })),
    ] {
        let (step, ()) = exchange(
            &reader,
            &pass,
            true,
            "invalid visual selector",
            server.page(b"cut", b"next", vec![hint]),
        )
        .await;
        assert!(step.is_err());
    }
    let mut raw = chat_hint(1).encode_to_vec();
    raw[2] += 2;
    raw.extend([8, 7]);
    assert!(!visual_jobs::valid_wire(&raw));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    server.close(client).await;
}
