use super::*;
use crate::photo_replacement::{
    ChatPhotoInput, ProfilePhotoFormat, ProfilePhotoInput, StickerAssetFormat, StickerAssetInput,
    StickerAssetKind,
    VisualActionCommand::{self, *},
};
use crate::{FfiOutgoingState, FfiThumbnailSource};
use tinkle_sdk_schema::proto as p;

mod connected;
pub(crate) mod peer;

const ID: &str = "abcdefab-1111-4111-8111-111111111111";
const THUMB: FfiThumbnailSource = FfiThumbnailSource {
    file_id: 8,
    width: 32,
    height: 24,
};

async fn enrolled() -> Arc<TinkleClient> {
    returning(1, test_trust()).await
}

async fn returning(port: u16, trust: tinkle_sdk::ServerTrust) -> Arc<TinkleClient> {
    let client = sqlite_client(port, &trust);
    admit(client, trust).await
}

async fn admit(client: Arc<TinkleClient>, trust: tinkle_sdk::ServerTrust) -> Arc<TinkleClient> {
    let mut active = p::DeviceEnrollmentStatus {
        operation_id: ID.into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        account_auth_epoch: 1,
        user_id: 42,
        scope: p::DeviceKeyScope::Account as i32,
        state: p::DeviceEnrollmentState::Active as i32,
        expires_at: Some(Default::default()),
    };
    active.expires_at.as_mut().unwrap().seconds = 253_402_300_799;
    client
        .core_client()
        .replace_trust_source(tinkle_sdk::TrustSource::Returning {
            trust,
            enrollment: tinkle_sdk::Enrollment::from_active_status([9; 32], &active).unwrap(),
        })
        .await
        .unwrap();
    client.set_principal_user_id(42).await.unwrap();
    client
}

fn chat(chat_id: i64, operation_id: i64) -> VisualActionCommand {
    EditChatPhoto {
        chat_id,
        operation_id,
        photo: ChatPhotoInput::File { file_id: 9 },
    }
}

fn profile(expected_revision: u64) -> VisualActionCommand {
    SetProfilePhoto {
        request_id: ID.into(),
        expected_revision,
        source: ProfilePhotoInput {
            file_id: 9,
            width: 4096,
            height: 3072,
            format: ProfilePhotoFormat::Webp,
            thumbnail: Some(THUMB),
        },
    }
}

fn asset() -> StickerAssetInput {
    StickerAssetInput {
        file_id: 9,
        width: 128,
        height: 128,
        emoji: "🌱".into(),
        format: StickerAssetFormat::AnimatedWebp {
            duration_ms: 3000,
            frame_count: 180,
        },
        thumbnail: Some(THUMB),
    }
}

#[tokio::test]
async fn profile_write_refuses_bootstrap_and_unbound_returning() {
    use crate::photo_replacement::{prepare_photo_replacement, FfiPhotoReplacementTarget};
    let file = p::FileInfo {
        file_id: 9,
        size_bytes: 50,
        sha256: vec![3; 32].into(),
        mime_type: Some("image/png".into()),
        ..Default::default()
    };
    let media = p::MediaSource {
        media: Some(p::media_source::Media::Photo(p::PhotoSource {
            file_id: 9,
            metadata: Some(p::ImageMetadata {
                width: 2,
                height: 2,
                ..Default::default()
            }),
            ..Default::default()
        })),
    };
    let prepared = prepare_photo_replacement(
        FfiPhotoReplacementTarget::Profile,
        file.encode_to_vec(),
        media.encode_to_vec(),
        vec![3; 32],
    )
    .unwrap();
    let bootstrap = client();
    assert!(matches!(
        bootstrap
            .prepare_profile_photo_write(42, prepared.clone(), "1".into())
            .await,
        Err(FfiSendError::NoPrincipal)
    ));
    let client = enrolled().await;
    assert!(matches!(
        client
            .prepare_profile_photo_write(42, prepared, "1".into())
            .await,
        Err(FfiSendError::ScopeChanged)
    ));
    assert!(client.sending_jobs().await.unwrap().is_empty());
    client.core_client().close().await;
    bootstrap.core_client().close().await;
}

#[tokio::test]
async fn profile_intent_is_exact_and_consumed_once_across_native_references() {
    use crate::photo_replacement::PhotoOperationState;
    let client = enrolled().await;
    client
        .sending_enqueue_visual_action(42, ID.into(), profile(u64::MAX))
        .await
        .unwrap();
    let original = client.sending_get_job(ID.into()).await.unwrap().request;
    let intent = client
        .local_profile_photo_intent(42, ID.into(), original.clone())
        .await
        .unwrap();
    assert_eq!(intent.state().unwrap(), PhotoOperationState::Prepared);
    let second = intent.clone();
    assert!(matches!(intent.cancel().await, Err(FfiSendError::Conflict)));
    assert!(matches!(second.retry().await, Err(FfiSendError::Conflict)));
    assert!(matches!(second.state(), Err(FfiSendError::Conflict)));
    assert!(matches!(
        client
            .local_profile_photo_intent(43, ID.into(), original.clone())
            .await,
        Err(FfiSendError::ScopeChanged)
    ));
    assert!(client.sending_discard(ID.into()).await.unwrap());
    client
        .sending_enqueue_visual_action(42, ID.into(), profile(1))
        .await
        .unwrap();
    assert!(matches!(
        client
            .local_profile_photo_intent(42, ID.into(), original)
            .await,
        Err(FfiSendError::Conflict)
    ));
    client.core_client().close().await;
}

#[tokio::test]
async fn five_commands_preserve_keys_targets_and_original_versions() {
    let client = enrolled().await;
    let commands = [
        chat(i64::MAX, i64::MAX),
        EditChannelPhoto {
            channel_id: i64::MAX,
            request_id: ID.into(),
            photo: ChatPhotoInput::Photo {
                file_id: 9,
                thumbnail: Some(THUMB),
            },
        },
        profile(u64::MAX),
        CreateStickerAsset {
            request_id: ID.into(),
            kind: StickerAssetKind::CustomEmoji {
                fallback_text: "seed".into(),
            },
            source: asset(),
        },
        UpdateStickerAsset {
            request_id: "bbbbbbbb-2222-4222-8222-222222222222".into(),
            asset_id: i64::MAX,
            expected_version: u64::MAX - 1,
            source: None,
            fallback_text: Some(String::new()),
        },
    ];
    for (i, command) in commands.iter().enumerate() {
        let id = i.to_string();
        let summary = client
            .sending_enqueue_visual_action(42, id.clone(), command.clone())
            .await
            .unwrap();
        assert_eq!(summary.job_id, id);
        assert_eq!(summary.revision, 0);
        assert!(matches!(summary.state, FfiOutgoingState::ActionPrepared));
        assert!(matches!(
            client
                .sending_dispatch_visual_action(42, id.clone(), 0, command.clone())
                .await,
            Err(FfiSendError::Rpc {
                error: crate::FfiError::NotConnected
            })
        ));
        let job = client.sending_get_job(id).await.unwrap();
        assert!(matches!(job.state, FfiOutgoingState::ActionPrepared));
        if i < 2 {
            assert_eq!(job.target_key, format!("target:room:{}", i64::MAX));
        } else {
            assert_eq!(job.target_key, "target:user:42");
        }
        let bytes = job.request.as_slice();
        match i {
            0 => {
                let r = p::EditChatPhotoRequest::decode(bytes).unwrap();
                assert_eq!((r.chat_id, r.operation_id), (i64::MAX, i64::MAX));
                assert_eq!(
                    r.photo.unwrap().input,
                    Some(p::chat_photo_source::Input::FileId(9))
                );
            }
            1 => {
                let r = p::EditPhotoRequest::decode(bytes).unwrap();
                assert_eq!((r.channel_id, r.request_id.as_str()), (i64::MAX, ID));
                let Some(p::chat_photo_source::Input::Photo(s)) = r.photo.unwrap().input else {
                    panic!("missing full photo");
                };
                assert_eq!(s.thumbnail.unwrap().file_id, 8);
            }
            2 => {
                let r = p::SetProfilePhotoRequest::decode(bytes).unwrap();
                assert_eq!((r.request_id.as_str(), r.expected_revision), (ID, u64::MAX));
                assert_eq!(
                    r.source.unwrap().metadata.unwrap().format(),
                    p::ImageFormat::Webp
                );
            }
            3 => {
                let r = p::CreateStickerAssetRequest::decode(bytes).unwrap();
                assert_eq!(r.request_id, ID);
                assert_eq!(r.kind(), p::StickerKind::CustomEmoji);
                assert_eq!(r.fallback_text, "seed");
                let m = r.source.unwrap().metadata.unwrap();
                assert_eq!((m.duration_ms, m.frame_count), (Some(3000), Some(180)));
                assert_eq!(m.emoji, "🌱");
            }
            _ => {
                let r = p::UpdateStickerAssetRequest::decode(bytes).unwrap();
                assert_eq!(r.request_id, "bbbbbbbb-2222-4222-8222-222222222222");
                assert_eq!((r.asset_id, r.expected_version), (i64::MAX, u64::MAX - 1));
                assert_eq!(r.fallback_text.as_deref(), Some(""));
                assert!(r.source.is_none());
            }
        }
    }
    assert!(matches!(
        client
            .sending_enqueue_visual_action(42, "2".into(), profile(1))
            .await,
        Err(FfiSendError::Conflict)
    ));
    for (id, rev, command) in [
        (0, 0, commands[1].clone()),
        (0, 0, chat(7, i64::MAX)),
        (0, 0, chat(i64::MAX, 7)),
        (2, 0, profile(1)),
        (2, 1, profile(u64::MAX)),
        (3, 0, commands[4].clone()),
    ] {
        assert!(matches!(
            client
                .sending_dispatch_visual_action(42, id.to_string(), rev, command)
                .await,
            Err(FfiSendError::Conflict)
        ));
    }
    client.core_client().close().await;
}

#[tokio::test]
async fn wrong_owner_bootstrap_and_invalid_commands_do_not_create_work() {
    let bootstrap = client();
    bootstrap.set_principal_user_id(42).await.unwrap();
    assert!(matches!(
        bootstrap
            .sending_enqueue_visual_action(42, "a".into(), profile(1))
            .await,
        Err(FfiSendError::NoPrincipal)
    ));
    bootstrap.core_client().close().await;
    let client = enrolled().await;
    for command in [
        chat(1, 0),
        chat(-1, 2),
        EditChannelPhoto {
            channel_id: 2,
            request_id: ID.to_uppercase(),
            photo: ChatPhotoInput::File { file_id: 9 },
        },
        EditChannelPhoto {
            channel_id: 2,
            request_id: ID.into(),
            photo: ChatPhotoInput::Photo {
                file_id: THUMB.file_id,
                thumbnail: Some(THUMB),
            },
        },
        profile(0),
        CreateStickerAsset {
            request_id: ID.into(),
            kind: StickerAssetKind::CustomEmoji {
                fallback_text: "🌱".repeat(17),
            },
            source: asset(),
        },
        UpdateStickerAsset {
            request_id: ID.into(),
            asset_id: 5,
            expected_version: 7,
            source: None,
            fallback_text: None,
        },
        UpdateStickerAsset {
            request_id: ID.into(),
            asset_id: 5,
            expected_version: 7,
            source: Some(StickerAssetInput {
                width: 513,
                ..asset()
            }),
            fallback_text: Some("valid".into()),
        },
    ] {
        assert!(matches!(
            client
                .sending_enqueue_visual_action(42, "a".into(), command)
                .await,
            Err(FfiSendError::InvalidRequest
                | FfiSendError::Rpc {
                    error: crate::FfiError::Codec(_)
                })
        ));
    }
    for principal in [42, 43] {
        client.set_principal_user_id(principal).await.unwrap();
        assert!(matches!(
            client
                .sending_enqueue_visual_action(43, "a".into(), profile(1))
                .await,
            Err(FfiSendError::ScopeChanged)
        ));
        assert!(matches!(
            client
                .sending_dispatch_visual_action(43, "a".into(), 0, profile(1))
                .await,
            Err(FfiSendError::ScopeChanged)
        ));
        assert!(client.sending_jobs().await.unwrap().is_empty());
    }
    client.core_client().close().await;
}
