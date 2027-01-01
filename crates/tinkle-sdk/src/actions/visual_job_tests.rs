use super::*;
use crate::{session_review_tests::support, Enrollment, Storage, TrustSource};
use prost::Message;

async fn installed(db: Storage) -> Client {
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let client = Client::new_sqlite(
        support::config("127.0.0.1:4777".parse().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        Arc::new(db),
    );
    client.set_principal_user_id(42).await;
    let (store, active) =
        crate::enrollment::review_tests::fixture_store(&client, 4_102_444_800).await;
    client.bind_enrollment_store(store.clone()).await.unwrap();
    client
        .retirement
        .bind(support::trust(), &active, store, false, false);
    client.arm_retirement_schedule().await;
    client
}

fn photo() -> Option<p::ChatPhotoSource> {
    Some(p::ChatPhotoSource {
        input: Some(p::chat_photo_source::Input::FileId(i64::MAX)),
    })
}

fn commands() -> [VisualAction; 4] {
    [
        VisualAction::EditChatPhoto(p::EditChatPhotoRequest {
            chat_id: 7,
            photo: photo(),
            ..Default::default()
        }),
        VisualAction::EditChannelPhoto(p::EditPhotoRequest {
            channel_id: 7,
            photo: photo(),
            ..Default::default()
        }),
        VisualAction::CreateStickerAsset(p::CreateStickerAssetRequest {
            kind: p::StickerKind::Sticker as i32,
            source: Some(p::StickerAssetSource {
                file_id: 9,
                metadata: Some(p::StickerMetadata {
                    width: 128,
                    height: 128,
                    emoji: "🌱".into(),
                    format: p::StickerFormat::Webp as i32,
                    animated: true,
                    duration_ms: Some(3000),
                    frame_count: Some(180),
                    validation: Some(p::MediaValidation {
                        profile: 1,
                        version: 1,
                    }),
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
        VisualAction::UpdateStickerAsset(p::UpdateStickerAssetRequest {
            asset_id: i64::MAX,
            expected_version: u64::MAX,
            fallback_text: Some(String::new()),
            ..Default::default()
        }),
    ]
}

#[tokio::test]
async fn visual_job_mirrors_require_exact_scope_bytes_and_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("visual.sqlite");
    let path = path.to_str().unwrap();
    let client = installed(Storage::open(path).unwrap()).await;
    let sending = client.sending();
    for command in commands() {
        let write = sending.prepare_visual_job(42, command).await.unwrap();
        let origin = write.origin().unwrap();
        let target = write.target();
        let slot = match target {
            VisualJobTarget::Room(id) => VisualSlot::Room(id),
            VisualJobTarget::Channel(id) => VisualSlot::Channel(id),
            _ => VisualSlot::Stickers,
        };
        let inventory = || sending.verify_empty_visual_slot(ProfilePhotoOrigin { ..origin }, slot);
        assert!(matches!(inventory().await, Err(SendError::Conflict)));
        let id = write.job_id().to_owned();
        let bytes = write.request().to_owned();
        match target {
            VisualJobTarget::CreateSticker => assert_eq!(
                p::CreateStickerAssetRequest::decode(bytes.as_slice())
                    .unwrap()
                    .request_id,
                id
            ),
            VisualJobTarget::UpdateSticker { .. } => assert_eq!(
                p::UpdateStickerAssetRequest::decode(bytes.as_slice())
                    .unwrap()
                    .request_id,
                id
            ),
            _ => {}
        }
        let restore = |mode| {
            sending.restore_visual_job(
                ProfilePhotoOrigin { ..origin },
                target,
                id.clone(),
                bytes.clone(),
                mode,
            )
        };
        let mirror = restore(None).await.unwrap();
        let dispatch = restore(None).await.unwrap().attempt();
        assert!(std::mem::size_of_val(&dispatch) < 16 * 1024);
        drop(dispatch);
        assert_eq!(
            (mirror.revision(), mirror.state()),
            (0, ProfilePhotoState::Prepared)
        );
        assert_eq!(
            mirror.snapshot().unwrap().token,
            restore(None).await.unwrap().snapshot().unwrap().token
        );
        assert!(restore(Some(ProfilePhotoProgress::Unconfirmed))
            .await
            .is_err());
        assert!(sending
            .restore_visual_job(
                ProfilePhotoOrigin {
                    database: "different",
                    ..origin
                },
                target,
                id.clone(),
                bytes.clone(),
                None
            )
            .await
            .is_err());
        let mut altered = bytes.clone();
        altered.extend([0, 0]);
        assert!(sending
            .restore_visual_job(
                ProfilePhotoOrigin { ..origin },
                target,
                id.clone(),
                altered,
                None
            )
            .await
            .is_err());
        assert!(matches!(mirror.check().await, Err(SendError::Conflict)));
        let stale = restore(None).await.unwrap();
        restore(None).await.unwrap().discard().await.unwrap();
        inventory().await.unwrap();
        assert!(stale.discard().await.is_err());
        assert!(restore(None).await.is_err());
        assert!(restore(Some(ProfilePhotoProgress::Unconfirmed))
            .await
            .is_err());
    }
    assert!(sending.jobs().await.unwrap().is_empty());
    client.close().await;
}

#[tokio::test]
async fn prepared_cancellation_survives_mirror_cleanup_without_a_remote_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("canceled.sqlite");
    let client = installed(Storage::open(path.to_str().unwrap()).unwrap()).await;
    let sending = client.sending();
    for command in commands() {
        let write = sending.prepare_visual_job(42, command).await.unwrap();
        let original = || {
            sending.restore_visual_job(
                write.origin().unwrap(),
                write.target(),
                write.job_id().to_owned(),
                write.request().to_vec(),
                None,
            )
        };
        let stale = original().await.unwrap();
        assert!(matches!(
            original().await.unwrap().dismiss().await,
            Err(SendError::Conflict)
        ));
        let token = stale.snapshot().unwrap().token;
        assert_eq!(
            original().await.unwrap().cancel().await.unwrap(),
            ProfilePhotoState::Canceled
        );
        assert!(matches!(stale.cancel().await, Err(SendError::Conflict)));
        let retained = original().await.unwrap();
        assert_eq!(retained.state(), ProfilePhotoState::Canceled);
        assert_eq!(retained.revision(), 1);
        assert_ne!(retained.snapshot().unwrap().token, token);
        assert!(matches!(retained.check().await, Err(SendError::Conflict)));
        assert!(matches!(
            original().await.unwrap().attempt().await,
            Err(SendError::Conflict)
        ));
        let stale = original().await.unwrap();
        original().await.unwrap().dismiss().await.unwrap();
        assert!(stale.dismiss().await.is_err());
        assert!(original().await.is_err());
        assert!(sending.jobs().await.unwrap().is_empty());
    }
    client.close().await;
}

#[tokio::test]
async fn visual_job_adoption_preserves_progress_without_submission_authority() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("visual.sqlite");
    let path = path.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let database = db.authored_cache_identity().unwrap();
    let trust = support::trust();
    let origin = ProfilePhotoOrigin {
        owner: 42,
        trust: &trust,
        endpoint: ("127.0.0.1", 4777),
        database: &database,
        incarnation: db.principal_cache_incarnation("user:42").unwrap(),
        wire_epoch: env!("TINKLE_SCHEMA_WIRE_ID"),
    };
    let id = "aaaa1111-1111-4111-8111-111111111111";
    let bytes = p::EditChatPhotoRequest {
        chat_id: 7,
        operation_id: i64::MAX,
        photo: photo(),
    }
    .encode_to_vec();
    for _ in 0..2 {
        let client = installed(Storage::open_existing(path, &database).unwrap()).await;
        let sending = client.sending();
        let adopt = |room, progress| {
            sending.restore_visual_job(
                ProfilePhotoOrigin { ..origin },
                VisualJobTarget::Room(room),
                id.into(),
                bytes.clone(),
                Some(progress),
            )
        };
        assert!(adopt(8, ProfilePhotoProgress::Pending(1)).await.is_err());
        assert!(adopt(7, ProfilePhotoProgress::Pending(0)).await.is_err());
        let intent = adopt(7, ProfilePhotoProgress::Processing(4)).await.unwrap();
        assert_eq!(intent.state(), ProfilePhotoState::Processing);
        assert!(matches!(intent.attempt().await, Err(SendError::Conflict)));
        assert!(adopt(7, ProfilePhotoProgress::Processing(5)).await.is_err());
        assert_eq!(sending.jobs().await.unwrap().len(), 1);
        client.close().await;
    }
}

#[tokio::test]
async fn visual_job_interrupted_write_stays_exclusive_and_wrong_version_cannot_adopt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("visual.sqlite");
    let path = path.to_str().unwrap();
    let client = installed(Storage::open(path).unwrap()).await;
    let sending = client.sending();
    let edit = || commands().into_iter().last().unwrap();
    let write = sending.prepare_visual_job(42, edit()).await.unwrap();
    let id = write.job_id().to_owned();
    let bytes = write.request().to_vec();
    let r = p::UpdateStickerAssetRequest::decode(bytes.as_slice()).unwrap();
    assert!(uuid(&r.request_id));
    assert_eq!(r.expected_version, u64::MAX);
    assert_eq!(r.fallback_text.as_deref(), Some(""));
    let origin = write.origin().unwrap();
    let target = write.target();
    let changed = VisualJobTarget::UpdateSticker {
        asset_id: r.asset_id,
        expected_version: 2,
    };
    assert!(sending
        .restore_visual_job(
            ProfilePhotoOrigin { ..origin },
            changed,
            write.job_id().to_owned(),
            bytes.clone(),
            None
        )
        .await
        .is_err());
    let db = origin.database.to_owned();
    drop(write);
    client.close().await;
    let client = installed(Storage::open_existing(path, &db).unwrap()).await;
    let sending = client.sending();
    assert!(matches!(
        sending.prepare_visual_job(42, edit()).await,
        Err(SendError::Conflict)
    ));
    assert_eq!(sending.jobs().await.unwrap().len(), 1);
    client.close().await;

    // Independently retained sticker on another installation, with that installation's
    // original scope. A different displayed version or a reused UUID cannot win.
    let other = Storage::open(dir.path().join("other.sqlite").to_str().unwrap()).unwrap();
    let database = other.authored_cache_identity().unwrap();
    let trust = support::trust();
    let origin = ProfilePhotoOrigin {
        owner: 42,
        trust: &trust,
        endpoint: ("127.0.0.1", 4777),
        database: &database,
        incarnation: other.principal_cache_incarnation("user:42").unwrap(),
        wire_epoch: env!("TINKLE_SCHEMA_WIRE_ID"),
    };
    let client = installed(other).await;
    let sending = client.sending();
    let adopt = |target, id| {
        sending.restore_visual_job(
            ProfilePhotoOrigin { ..origin },
            target,
            id,
            bytes.clone(),
            Some(ProfilePhotoProgress::Unconfirmed),
        )
    };
    assert!(adopt(changed, id.clone()).await.is_err());
    let restored = adopt(target, id).await.unwrap();
    assert_eq!(restored.state(), ProfilePhotoState::Unconfirmed);
    assert!(matches!(restored.discard().await, Err(SendError::Conflict)));
    assert!(adopt(target, "aaaa1111-1111-4111-8111-111111111111".into())
        .await
        .is_err());
    client.close().await;
}
