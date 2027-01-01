use super::*;
use crate::{
    media::{
        MediaError, NativeMediaInput, NativeMediaKind, NativeMediaOutput, PlatformMediaPreparer,
    },
    photo_replacement::ProfilePhotoOrigin,
    sending::{
        attachments::{Command, Lane},
        PreparedAttachment,
    },
    SendError,
};
use methods::filesservice as files;
use OutgoingState as State;

struct Photo(u8);

#[async_trait::async_trait]
impl PlatformMediaPreparer for Photo {
    async fn prepare(&self, input: Arc<NativeMediaInput>) -> Result<NativeMediaOutput, MediaError> {
        use image::ImageEncoder as _;
        let file = std::fs::File::create(input.output_path()).unwrap();
        image::codecs::png::PngEncoder::new(file)
            .write_image(
                &[self.0, 2, 3, 255, self.0, 2, 3, 255],
                2,
                1,
                image::ExtendedColorType::Rgba8,
            )
            .unwrap();
        Ok(NativeMediaOutput {
            width: 2,
            height: 1,
            frame_count: 1,
            duration_ms: 0,
            audio_channels: 0,
            audio_sample_rate: 0,
            audio_samples: 0,
            waveform: vec![],
            thumbnail_frame: None,
        })
    }
}

async fn prepare_photo(
    client: &Client,
    calls: &mut Calls,
    path: &std::path::Path,
    key: &str,
    color: u8,
) -> PreparedAttachment {
    std::fs::write(path, [color]).unwrap();
    let sending = client.sending();
    let mut work = Box::pin(sending.prepare_native_attachment(
        key.into(),
        path,
        NativeMediaKind::Image,
        Arc::new(Photo(color)),
        None,
    ));
    for (part, file_id) in [
        (":main", i64::from(color)),
        (":thumbnail", 100 + i64::from(color)),
    ] {
        let (req, tx) = tokio::select! {
            result = &mut work => panic!("early preparation: {:?}", result.err()),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(req.method, files::BEGIN_UPLOAD);
        let upload = p::BeginUploadRequest::decode(req.payload.as_slice()).unwrap();
        assert!(upload.idempotency_key.ends_with(part));
        let manifest = sending
            .attachment_manifest(key.into())
            .await
            .unwrap()
            .unwrap();
        let artifact = if part == ":main" {
            manifest.artifact_path
        } else {
            manifest.thumbnail.unwrap().artifact_path
        };
        let bytes = std::fs::read(artifact).unwrap();
        let digest = crate::sha256(&bytes);
        assert_eq!(upload.size_bytes, bytes.len() as i64);
        assert_eq!(upload.sha256.as_deref(), Some(digest.as_slice()));
        reply(
            tx,
            p::BeginUploadResponse {
                upload_id: upload.idempotency_key,
                status: p::UploadStatus::Completed as i32,
                file: Some(p::FileInfo {
                    file_id,
                    size_bytes: upload.size_bytes,
                    sha256: digest.to_vec().into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
    }
    let prepared = timeout(WAIT, work).await.unwrap().unwrap();
    std::fs::remove_file(path).unwrap();
    prepared
}

fn accepted(keys: &[i64]) -> p::SendStatus {
    p::SendStatus {
        target: Some(canonical(KEY).unwrap()),
        idempotency_key: keys[0],
        state: 3,
        revision: 1,
        retain_until: Some(prost_types::Timestamp {
            seconds: 2_000_000_000,
            nanos: 0,
        }),
        accepted: keys
            .iter()
            .map(|&idempotency_key| p::SendReceipt {
                idempotency_key,
                reference_withheld: Some(true),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

#[tokio::test]
async fn unscoped_upload_requires_the_exact_protected_origin_before_explicit_status() {
    use crate::sending::ProtectedUpload;
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Storage::open(dir.path().join("upload.sqlite").to_str().unwrap()).unwrap());
    let database = db.authored_cache_identity().unwrap();
    let deployment = crate::files::transfer_namespace(&source(), OWNER);
    let begin = p::BeginUploadRequest {
        idempotency_key: "original".into(),
        size_bytes: 65537,
        mime_type: Some("image/png".into()),
        ..Default::default()
    };
    let proof = crate::files::upload_proof(&begin, &[7; 32]);
    assert_eq!(
        proof,
        include_str!("../../tests/fixtures/retained-upload.json").trim()
    );
    let job = tinkle_sdk_storage::FileTransferJob {
        job_id: "upload:original".into(),
        kind: "upload".into(),
        file_scope: String::new(),
        file_id: 0,
        upload_id: "retained".into(),
        state: "active".into(),
        session_json: proof.clone(),
        temp_path: String::new(),
        resume_offset: 1,
        updated_at: 1,
    };
    let old = db
        .create_or_compare_file_transfer_intent(OWNER, &job, &proof)
        .unwrap();
    db.bind_upload_part_size(OWNER, &old, &job.upload_id, 65536)
        .unwrap();
    let (client, host, mut calls) = connect_with_store(db.clone(), Some(4_102_444_800)).await;
    let trust = support::trust();
    let origin = || ProfilePhotoOrigin {
        owner: 42,
        trust: &trust,
        endpoint: ("127.0.0.1", client.config().primary_port),
        wire_epoch: env!("TINKLE_SCHEMA_WIRE_ID"),
        database: &database,
        incarnation: 0,
    };
    let record = || {
        let mut options = crate::UploadParams::new(begin.idempotency_key.clone(), 65537);
        options.mime_type = begin.mime_type.clone();
        ProtectedUpload {
            enrollment_scope: deployment.clone(),
            options,
            size_bytes: 65537,
            source_sha256: [7; 32],
            upload_id: Some("retained".into()),
            file_id: None,
        }
    };
    let sending = client.sending();
    for case in 0..4 {
        let mut bad = record();
        match case {
            0 => bad.enrollment_scope.clear(),
            1 => bad.upload_id = None,
            2 => bad.source_sha256[0] ^= 1,
            _ => bad.options.sha256 = Some(vec![7; 32]),
        }
        assert!(sending.adopt_upload(origin(), bad).await.is_err());
    }
    assert!(sending
        .adopt_upload(
            ProfilePhotoOrigin {
                database: "fresh",
                ..origin()
            },
            record()
        )
        .await
        .is_err());
    assert!(client
        .local_transfers(42)
        .await
        .unwrap()
        .transfers
        .is_empty());
    sending.adopt_upload(origin(), record()).await.unwrap();
    let window = client.local_transfers(42).await.unwrap();
    assert_eq!(window.transfers[0].confirmed_bytes, 0);
    assert!(window.transfers[0].can_abort);
    sending.adopt_upload(origin(), record()).await.unwrap();
    assert_eq!(client.local_transfers(42).await.unwrap(), window);
    assert!(calls.try_recv().is_err());
    let mut status = Box::pin(client.check_file_upload(42, window.transfers[0].id.clone()));
    let tx = held(
        &mut calls,
        &mut status,
        files::GET_UPLOAD_STATUS,
        p::GetUploadStatusRequest {
            upload_id: job.upload_id,
            page_token: None,
            page_size: Some(256),
        },
    )
    .await;
    reply(
        tx,
        p::GetUploadStatusResponse {
            status: 1,
            size_bytes: 65537,
            part_size_bytes: Some(65536),
            expires_at: Some(prost_types::Timestamp {
                seconds: 2_000_000_000,
                nanos: 0,
            }),
            received_ranges: vec![p::PartIndexRange {
                start_index: 1,
                end_index: 2,
            }],
            ..Default::default()
        },
    );
    assert_eq!(
        timeout(WAIT, status)
            .await
            .unwrap()
            .unwrap()
            .confirmed_bytes,
        1
    );
    assert!(calls.try_recv().is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn visual_preparations_reuse_exact_uploads_and_never_submit_on_inspection() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Storage::open(dir.path().join("visual.sqlite").to_str().unwrap()).unwrap());
    let (client, host, mut calls) = connect_with_store(db, Some(4_102_444_800)).await;
    let prepared = prepare_photo(&client, &mut calls, &dir.path().join("input"), "image", 11).await;
    let sending = client.sending();
    for channel in [false, true] {
        let write = sending
            .prepare_room_photo(42, i64::MAX, channel, "image".into())
            .await
            .unwrap();
        let photo = if channel {
            let request = p::EditPhotoRequest::decode(write.request()).unwrap();
            assert_eq!(request.channel_id, i64::MAX);
            assert!(tinkle_sdk_schema::sync::session_id(&request.request_id));
            request.photo
        } else {
            let request = p::EditChatPhotoRequest::decode(write.request()).unwrap();
            assert_eq!(request.chat_id, i64::MAX);
            assert!(request.operation_id > 0);
            request.photo
        };
        let Some(p::chat_photo_source::Input::Photo(source)) = photo.unwrap().input else {
            panic!("missing measured photo")
        };
        assert_eq!(source.file_id, prepared.file.file_id);
        assert_eq!(source.metadata.unwrap().width, 2);
        let thumbnail = source.thumbnail.unwrap();
        assert_eq!((thumbnail.width, thumbnail.height), (1, 1));
        assert_eq!(
            thumbnail.file_id,
            prepared.thumbnail.as_ref().unwrap().file_id
        );
        let reopen = || {
            sending.restore_visual_job(
                write.origin().unwrap(),
                write.target(),
                write.job_id().to_string(),
                write.request().to_vec(),
                None,
            )
        };
        let restored = reopen().await.unwrap();
        assert_eq!(restored.snapshot().unwrap().revision, 0);
        assert!(calls.try_recv().is_err());
        let mut attempt = Box::pin(restored.attempt());
        let (request, tx) = tokio::select! {
            result = &mut attempt => panic!("unexpected photo result: {result:?}"),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(request.payload, write.request());
        let until = Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        });
        if channel {
            assert_eq!(request.method, methods::channelsservice::EDIT_PHOTO);
            let original = p::EditPhotoRequest::decode(write.request()).unwrap();
            reply(
                tx,
                p::EditPhotoResponse {
                    success: true,
                    photo_update: Some(p::ChannelPhotoUpdate {
                        channel_id: original.channel_id,
                        request_id: original.request_id,
                        state: 3,
                        revision: 1,
                        retain_until: until,
                        reference_withheld: Some(true),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            );
        } else {
            assert_eq!(request.method, rpc::EDIT_CHAT_PHOTO);
            let original = p::EditChatPhotoRequest::decode(write.request()).unwrap();
            reply(
                tx,
                p::EditChatPhotoResponse {
                    success: true,
                    photo_update: Some(p::ChatPhotoUpdate {
                        chat_id: original.chat_id,
                        operation_id: original.operation_id,
                        state: 3,
                        revision: 1,
                        retain_until: until,
                        reference_withheld: Some(true),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            );
        }
        assert_eq!(
            timeout(WAIT, attempt).await.unwrap().unwrap(),
            crate::photo_replacement::ProfilePhotoState::Accepted
        );
        let done = reopen().await.unwrap();
        assert_eq!(done.snapshot().unwrap().asset, None);
        done.dismiss().await.unwrap();
        assert!(reopen().await.is_err());
    }
    let png = std::fs::read(
        sending
            .attachment_manifest("image".into())
            .await
            .unwrap()
            .unwrap()
            .artifact_path,
    )
    .unwrap();
    let key = "11111111-2222-4333-8444-555555555555";
    let token = crate::CancelToken::new();
    token.cancel();
    assert!(sending
        .upload_sticker_image(42, key.into(), png.clone(), token)
        .await
        .is_err());
    assert!(calls.try_recv().is_err());
    let mut upload = Box::pin(sending.upload_sticker_image(
        42,
        key.into(),
        png.clone(),
        crate::CancelToken::new(),
    ));
    let (req, tx) = tokio::select! {
        result = &mut upload => panic!("unexpected early result: {result:?}"),
        call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(req.method, files::BEGIN_UPLOAD);
    let begin = p::BeginUploadRequest::decode(req.payload.as_slice()).unwrap();
    assert_eq!(begin.idempotency_key, key);
    assert_eq!(begin.mime_type.as_deref(), Some("image/png"));
    assert_eq!(
        begin.processing_intent,
        Some(p::MediaProcessingIntent::Image as i32)
    );
    assert_eq!(
        begin.sha256.as_deref(),
        Some(crate::sha256(&png).as_slice())
    );
    reply(
        tx,
        p::BeginUploadResponse {
            upload_id: key.into(),
            status: p::UploadStatus::Completed as i32,
            file: Some(p::FileInfo {
                file_id: 567,
                mime_type: begin.mime_type,
                size_bytes: png.len() as i64,
                sha256: begin.sha256.unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    assert_eq!(timeout(WAIT, upload).await.unwrap().unwrap(), (567, 2, 1));
    use crate::photo_replacement::{ProfilePhotoState, VisualAction};
    let source = Some(p::StickerAssetSource {
        file_id: 567,
        metadata: Some(p::StickerMetadata {
            width: 2,
            height: 1,
            emoji: "⭐".into(),
            format: p::StickerFormat::Png as i32,
            validation: Some(p::MediaValidation {
                profile: 1,
                version: 1,
            }),
            ..Default::default()
        }),
        ..Default::default()
    });
    for update in [false, true] {
        let command = if update {
            VisualAction::UpdateStickerAsset(p::UpdateStickerAssetRequest {
                asset_id: 77,
                expected_version: u64::MAX - 1,
                source: source.clone(),
                ..Default::default()
            })
        } else {
            VisualAction::CreateStickerAsset(p::CreateStickerAssetRequest {
                kind: 1,
                source: source.clone(),
                ..Default::default()
            })
        };
        let write = sending.prepare_visual_job(42, command).await.unwrap();
        let reopen = || {
            sending.restore_visual_job(
                write.origin().unwrap(),
                write.target(),
                write.job_id().into(),
                write.request().to_vec(),
                None,
            )
        };
        assert!(calls.try_recv().is_err());
        let mut work = Box::pin(reopen().await.unwrap().attempt());
        let (request, tx) = tokio::select! {
            result = &mut work => panic!("unexpected sticker result: {result:?}"),
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        };
        assert_eq!(request.payload, write.request());
        let request_id = if update {
            assert_eq!(
                request.method,
                methods::stickersservice::UPDATE_STICKER_ASSET
            );
            let r = p::UpdateStickerAssetRequest::decode(write.request()).unwrap();
            assert_eq!(r.expected_version, u64::MAX - 1);
            assert_eq!(r.source, source);
            r.request_id
        } else {
            assert_eq!(
                request.method,
                methods::stickersservice::CREATE_STICKER_ASSET
            );
            let r = p::CreateStickerAssetRequest::decode(write.request()).unwrap();
            assert_eq!(r.source, source);
            r.request_id
        };
        let accepted = update.then_some(p::AssetReference {
            asset_id: 77,
            asset_version: u64::MAX,
        });
        let asset_change = Some(p::AssetChange {
            request_id,
            asset_id: update.then_some(77),
            state: 3,
            revision: 1,
            retain_until: Some(prost_types::Timestamp {
                seconds: 4_102_444_800,
                nanos: 0,
            }),
            reference_withheld: Some(!update),
            accepted,
            ..Default::default()
        });
        if update {
            reply(
                tx,
                p::UpdateStickerAssetResponse {
                    asset_change,
                    ..Default::default()
                },
            );
        } else {
            reply(
                tx,
                p::CreateStickerAssetResponse {
                    asset_change,
                    ..Default::default()
                },
            );
        }
        assert_eq!(
            timeout(WAIT, work).await.unwrap().unwrap(),
            ProfilePhotoState::Accepted
        );
        let done = reopen().await.unwrap();
        assert_eq!(done.snapshot().unwrap().asset, accepted);
        done.dismiss().await.unwrap();
        assert!(reopen().await.is_err());
    }
    assert!(sending.jobs().await.unwrap().is_empty());
    assert!(calls.try_recv().is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn publication_selection_resolves_completed_uploads_without_reopening_the_picker() {
    use crate::publications::{DraftChange, Kind};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("publication.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, host, mut calls) = connect(open()).await;
    let input = dir.path().join("input");
    prepare_photo(&client, &mut calls, &input, "prepared", 11).await;
    let kind = Kind::Post;
    let read = || client.local_publication_draft(42, kind);
    let empty = read().await.unwrap();
    let stage = |key: &str| {
        client.change_publication_draft(
            42,
            kind,
            empty.basis.clone(),
            DraftChange::Stage {
                handles: vec!["picker".into()],
                preparations: vec![key.into()],
            },
        )
    };
    assert!(matches!(stage("missing").await, Err(SendError::Conflict)));
    stage("prepared").await.unwrap();
    assert!(matches!(stage("prepared").await, Err(SendError::Conflict)));
    let staged = read().await.unwrap();
    assert_eq!(staged.snapshot.items[0].handle, "picker");
    assert!(!staged.snapshot.pending);
    assert!(calls.try_recv().is_err());
    client.close().await;
    host.close().await;
    drop(client);

    let (client, host, mut calls) = connect(open()).await;
    let reopened = client.local_publication_draft(42, kind).await.unwrap();
    assert_eq!(reopened.basis, staged.basis);
    assert_eq!(reopened.snapshot.items, staged.snapshot.items);
    assert!(client.local_publication_draft(43, kind).await.is_err());
    let remove = |basis| {
        client.change_publication_draft(
            42,
            kind,
            basis,
            DraftChange::Remove {
                handle: "picker".into(),
            },
        )
    };
    assert!(matches!(
        remove(empty.basis).await,
        Err(SendError::Conflict)
    ));
    assert!(remove(reopened.basis).await.unwrap().items.is_empty());
    assert!(calls.try_recv().is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn completed_photos_keep_selection_order_and_fence_replaced_attachment_actions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("media.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, host, mut calls) = connect(open()).await;
    let input = dir.path().join("input");
    let a = prepare_photo(&client, &mut calls, &input, "a", 11).await;
    let b = prepare_photo(&client, &mut calls, &input, "b", 22).await;
    let sending = client.sending();
    for bad_thumbnail in [true, false] {
        let mut edit = Box::pin(sending.retained_edit_media(42, 0, "b".into()));
        let mut thumbnail = b.thumbnail.clone().unwrap();
        if bad_thumbnail {
            thumbnail.sha256 = a.thumbnail.as_ref().unwrap().sha256.clone();
        }
        for file in [&b.file, &thumbnail] {
            let tx = held(
                &mut calls,
                &mut edit,
                files::GET_FILE_INFO,
                p::GetFileInfoRequest {
                    file_id: file.file_id,
                    file_access_context: None,
                },
            )
            .await;
            reply(
                tx,
                p::GetFileInfoResponse {
                    file: Some(file.clone()),
                    ..Default::default()
                },
            );
        }
        let result = timeout(WAIT, edit).await.unwrap();
        if bad_thumbnail {
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        } else {
            assert!(result.unwrap() == b.source);
        }
    }

    let chat = client.chat(ChatId::User(7)).unwrap();
    let selection = || vec!["b".into(), "a".into()];
    for keys in [
        vec![],
        vec!["a".into(), "a".into()],
        vec!["".into()],
        (0..11).map(|n| n.to_string()).collect(),
    ] {
        assert!(matches!(
            chat.send_attachments(keys).await,
            Err(SendError::InvalidRequest)
        ));
    }
    assert!(matches!(
        chat.send_attachments(vec!["a".into(), "missing".into()])
            .await,
        Err(SendError::Conflict)
    ));
    assert_eq!(chat.local_attachment(Lane::Media).await.unwrap(), None);
    let mut send = Box::pin(chat.send_attachments(selection()));
    let (req, tx) = tokio::select! {
        result = &mut send => panic!("early album completion: {:?}", result.err()),
        call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(req.method, rpc::SEND_ALBUM);
    let album = p::SendAlbumRequest::decode(req.payload.as_slice()).unwrap();
    assert_eq!(album.target, Some(canonical(KEY).unwrap()));
    assert_eq!(album.items.len(), 2);
    assert!(album.items[0].media.as_ref() == Some(&b.source));
    assert!(album.items[1].media.as_ref() == Some(&a.source));
    let keys = [
        album.items[0].idempotency_key,
        album.items[1].idempotency_key,
    ];
    assert!(!keys.contains(&0));
    assert_ne!(keys[0], keys[1]);
    reply(
        tx,
        p::SendAlbumResponse {
            send_status: Some(accepted(&keys)),
            ..Default::default()
        },
    );
    let sent = timeout(WAIT, send).await.unwrap().unwrap();
    assert_eq!(sent.state, State::ActionSucceeded);
    assert!(!sent.can_retry);
    assert!(calls.try_recv().is_err());
    let config = client.config().clone();
    client.close().await;
    host.close().await;
    drop((chat, client));

    let mut other = Enrollment::new([9; 32], [8; 8], 2).unwrap();
    other.active_user_id = Some(42);
    let replaced = Client::new_sqlite(
        config.clone(),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment: other,
        },
        open(),
    );
    replaced.set_principal_user_id(42).await;
    let foreign = replaced.chat(ChatId::User(7)).unwrap();
    assert_eq!(foreign.local_attachment(Lane::Media).await.unwrap(), None);
    assert!(matches!(
        foreign.send_attachments(selection()).await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        replaced
            .sending()
            .retained_edit_media(42, 0, "a".into())
            .await,
        Err(TinkleError::Codec(_))
    ));
    replaced.close().await;
    drop((foreign, replaced));

    let offline = Client::new_sqlite(config, source(), open());
    offline.set_principal_user_id(42).await;
    let chat = offline.chat(ChatId::User(7)).unwrap();
    assert_eq!(
        chat.local_attachment(Lane::Media).await.unwrap().as_ref(),
        Some(&sent)
    );
    let job = offline
        .sending()
        .get(sent.operation_id.clone())
        .await
        .unwrap();
    let receipt = p::SendAlbumResponse::decode(job.response.as_slice()).unwrap();
    assert_eq!(receipt.send_status, Some(accepted(&keys)));
    let next = chat.send_attachments(selection()).await.unwrap();
    assert_ne!(sent.operation_id, next.operation_id);
    assert_eq!(next.state, State::ActionPrepared);
    assert!(next.can_retry);
    assert!(matches!(
        chat.send_attachments(selection()).await,
        Err(SendError::Conflict)
    ));
    for (id, revision) in [
        (sent.operation_id, next.revision),
        (next.operation_id.clone(), next.revision + 1),
    ] {
        assert!(matches!(
            chat.attachment_action(Lane::Media, id, revision, Command::Cancel)
                .await,
            Err(SendError::Conflict)
        ));
    }
    assert_eq!(
        chat.local_attachment(Lane::Media).await.unwrap(),
        Some(next.clone())
    );
    let action = |command| {
        chat.attachment_action(
            Lane::Media,
            next.operation_id.clone(),
            next.revision,
            command,
        )
    };
    assert_eq!(action(Command::Query).await.unwrap(), next);
    let canceled = action(Command::Cancel).await.unwrap();
    assert_eq!(canceled.state, State::ActionCanceled);
    assert!(canceled.revision > next.revision);
    assert!(!canceled.can_retry);
    assert!(matches!(
        action(Command::Retry).await,
        Err(SendError::Conflict)
    ));
    assert_eq!(
        chat.local_attachment(Lane::Media).await.unwrap(),
        Some(canceled)
    );
    offline.close().await;
}

#[tokio::test]
async fn attachment_writer_requires_exact_origin_and_receipt_without_selector_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Storage::open(dir.path().join("selector.sqlite").to_str().unwrap()).unwrap());
    let database = db.authored_cache_identity().unwrap();
    let (client, host, mut calls) = connect_with_store(db, Some(4_102_444_800)).await;
    let trust = support::trust();
    let origin = ProfilePhotoOrigin {
        owner: 42,
        trust: &trust,
        endpoint: ("127.0.0.1", client.config().primary_port),
        wire_epoch: env!("TINKLE_SCHEMA_WIRE_ID"),
        database: &database,
        incarnation: 0,
    };
    let target = canonical(KEY).unwrap();
    let chat = client.chat(ChatId::User(7)).unwrap();
    let sending = client.sending();
    let id = "AAAAAAAA-1111-4111-8111-111111111111";
    // Canonical UUID and two unpacked selector keys.
    let record = format!("\x0a\x24{id}\x10\x07\x10\x09").into_bytes();
    let reordered = format!("\x0a\x24{id}\x10\x09\x10\x07").into_bytes();
    let duplicate = format!("\x0a\x24{id}\x10\x07\x10\x07").into_bytes();
    for bad in [
        ProfilePhotoOrigin {
            database: "other",
            ..origin
        },
        ProfilePhotoOrigin {
            incarnation: 1,
            ..origin
        },
        ProfilePhotoOrigin {
            wire_epoch: "other",
            ..origin
        },
    ] {
        assert!(matches!(
            sending
                .admit_attachment_writer(bad, target, Lane::Media, Some(&record), false)
                .await,
            Err(SendError::ScopeChanged)
        ));
    }
    let admit = |bytes, receipt| {
        sending.admit_attachment_writer(
            ProfilePhotoOrigin { ..origin },
            target,
            Lane::Media,
            bytes,
            receipt,
        )
    };
    admit(None, false).await.unwrap();
    assert!(matches!(admit(None, true).await, Err(SendError::Conflict)));
    assert!(matches!(
        admit(Some(&duplicate), false).await,
        Err(SendError::InvalidRequest)
    ));
    assert!(matches!(
        admit(Some(&record), true).await,
        Err(SendError::Conflict)
    ));
    assert_eq!(chat.local_attachment(Lane::Media).await.unwrap(), None);

    let media = p::MediaSource {
        media: Some(p::media_source::Media::Photo(p::PhotoSource {
            file_id: 1,
            ..Default::default()
        })),
    };
    let enqueue = |id: &str, keys: &[i64]| {
        sending.enqueue(
            id.into(),
            crate::OutgoingRequest::Album(p::SendAlbumRequest {
                target: Some(target),
                items: keys
                    .iter()
                    .map(|&idempotency_key| p::AlbumItem {
                        media: Some(media.clone()),
                        idempotency_key,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }),
        )
    };
    let other = enqueue("unclaimed-album", &[11, 13]).await.unwrap();
    assert!(matches!(
        admit(Some(&record), false).await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        sending.get(id.into()).await,
        Err(SendError::NotFound)
    ));
    let matching = enqueue(id, &[7, 9]).await.unwrap();
    assert!(matches!(
        admit(Some(&record), false).await,
        Err(SendError::Conflict)
    ));
    assert_eq!(sending.get(id.into()).await.unwrap(), matching);
    assert_eq!(chat.local_attachment(Lane::Media).await.unwrap(), None);
    assert!(sending.discard(id.into()).await.unwrap());
    assert!(sending.discard(other.job_id).await.unwrap());
    // A failed admission left neither a selector nor a receipt.
    assert!(matches!(
        admit(Some(&record), true).await,
        Err(SendError::Conflict)
    ));

    admit(Some(&record), false).await.unwrap();
    admit(Some(&record), true).await.unwrap();
    // A selector-only album cannot occupy or authorize the independent sticker lane.
    sending
        .admit_attachment_writer(
            ProfilePhotoOrigin { ..origin },
            target,
            Lane::Sticker,
            None,
            false,
        )
        .await
        .unwrap();
    assert_eq!(chat.local_attachment(Lane::Sticker).await.unwrap(), None);
    assert!(matches!(
        admit(Some(&reordered), true).await,
        Err(SendError::Conflict)
    ));
    let snapshot = chat.local_attachment(Lane::Media).await.unwrap().unwrap();
    assert_eq!(snapshot.operation_id, id);
    assert_eq!(snapshot.state, State::ActionUnconfirmed);
    assert!(!snapshot.can_retry);
    let action =
        |command| chat.attachment_action(Lane::Media, id.into(), snapshot.revision, command);
    assert!(matches!(
        timeout(WAIT, action(Command::Retry)).await.unwrap(),
        Err(SendError::Conflict)
    ));
    assert_eq!(action(Command::Inspect).await.unwrap(), snapshot);
    assert!(calls.try_recv().is_err());
    let mut query = Box::pin(action(Command::Query));
    let tx = held(
        &mut calls,
        &mut query,
        rpc::GET_SEND_STATUS,
        p::GetSendStatusRequest {
            target: Some(target),
            idempotency_key: 7,
        },
    )
    .await;
    reply(
        tx,
        p::GetSendStatusResponse {
            send_status: Some(accepted(&[7, 9])),
            ..Default::default()
        },
    );
    let settled = timeout(WAIT, query).await.unwrap().unwrap();
    assert_eq!(settled.state, State::ActionSucceeded);
    admit(Some(&record), true).await.unwrap();
    assert_eq!(
        chat.local_attachment(Lane::Media).await.unwrap(),
        Some(settled)
    );
    // The retained original is not a conflict once its lane claim and inventory
    // check are part of the same transaction.
    let retained_id = "BBBBBBBB-2222-4222-8222-222222222222";
    let retained_record = format!("\x0a\x24{retained_id}\x10\x0b\x10\x0d").into_bytes();
    let retained = enqueue(retained_id, &[11, 13]).await.unwrap();
    admit(Some(&retained_record), false).await.unwrap();
    let attached = chat.local_attachment(Lane::Media).await.unwrap().unwrap();
    assert_eq!(attached.operation_id, retained_id);
    assert_eq!(attached.revision, retained.revision + 1);
    assert!(attached.can_retry);
    assert!(calls.try_recv().is_err());
    client.close().await;
    host.close().await;
}
