use super::*;
use peer::{bounded, failure, Case, Peer};
use syntra_core::{proto::rpc_result::Outcome, ErrorCode};
use tinkle_sdk_schema::methods::{
    accountservice as account, channelsservice as channels, messagesservice as messages,
    stickersservice as stickers,
};
use FfiOutgoingState::*;

const JOB: &str = "replacement";

fn commands() -> [(&'static str, VisualActionCommand); 5] {
    [
        (messages::EDIT_CHAT_PHOTO, chat(7, i64::MAX)),
        (
            channels::EDIT_PHOTO,
            EditChannelPhoto {
                channel_id: 7,
                request_id: ID.into(),
                photo: ChatPhotoInput::Photo {
                    file_id: 9,
                    thumbnail: Some(THUMB),
                },
            },
        ),
        (account::SET_PROFILE_PHOTO, profile(7)),
        (
            stickers::CREATE_STICKER_ASSET,
            CreateStickerAsset {
                request_id: ID.into(),
                kind: StickerAssetKind::CustomEmoji {
                    fallback_text: "seed".into(),
                },
                source: asset(),
            },
        ),
        (
            stickers::UPDATE_STICKER_ASSET,
            UpdateStickerAsset {
                request_id: ID.into(),
                asset_id: 31,
                expected_version: 5,
                source: Some(asset()),
                fallback_text: Some("seed".into()),
            },
        ),
    ]
}

// Cancellation returns a different envelope. SQLite retains the original method's receipt.
struct Decision {
    receipt: Vec<u8>,
    cancel_method: &'static str,
    selector: Vec<u8>,
    cancel_reply: Vec<u8>,
}

fn decision(method: &str, state: i32) -> Decision {
    let success = state == 3;
    let revision = state as u64;
    let photo_id = success.then_some(41);
    let reference_withheld = success.then_some(false);
    let mut timing = p::ChatPhotoUpdate::default();
    if state >= 3 {
        timing.retain_until.get_or_insert_default().seconds = 4_102_444_800;
    }
    let retain_until = timing.retain_until;
    let request_id = ID.to_string();
    match method {
        messages::EDIT_CHAT_PHOTO => {
            let photo_update = Some(p::ChatPhotoUpdate {
                chat_id: 7,
                operation_id: i64::MAX,
                state,
                revision,
                photo_id,
                reference_withheld,
                retain_until,
                failure: 0,
            });
            Decision {
                receipt: p::EditChatPhotoResponse {
                    success,
                    photo_update,
                    updates: vec![],
                }
                .encode_to_vec(),
                cancel_method: messages::CANCEL_CHAT_PHOTO_UPDATE,
                selector: p::CancelChatPhotoUpdateRequest {
                    chat_id: 7,
                    operation_id: i64::MAX,
                }
                .encode_to_vec(),
                cancel_reply: p::CancelChatPhotoUpdateResponse {
                    photo_update,
                    ..Default::default()
                }
                .encode_to_vec(),
            }
        }
        channels::EDIT_PHOTO => {
            let photo_update = Some(p::ChannelPhotoUpdate {
                channel_id: 7,
                request_id: request_id.clone(),
                state,
                revision,
                photo_id,
                reference_withheld,
                retain_until,
                failure: 0,
            });
            Decision {
                receipt: p::EditPhotoResponse {
                    success,
                    photo_update: photo_update.clone(),
                    updates: vec![],
                }
                .encode_to_vec(),
                cancel_method: channels::CANCEL_PHOTO_UPDATE,
                selector: p::CancelPhotoUpdateRequest {
                    channel_id: 7,
                    request_id,
                }
                .encode_to_vec(),
                cancel_reply: p::CancelPhotoUpdateResponse {
                    photo_update,
                    ..Default::default()
                }
                .encode_to_vec(),
            }
        }
        account::SET_PROFILE_PHOTO => {
            let gallery_revision = if success { 8 } else { 0 };
            let photo_update = Some(p::ProfilePhotoUpdate {
                request_id: request_id.clone(),
                state,
                revision,
                photo_id,
                gallery_revision,
                reference_withheld,
                retain_until,
                failure: 0,
            });
            Decision {
                receipt: p::SetProfilePhotoResponse {
                    gallery_revision,
                    photo_update: photo_update.clone(),
                    ..Default::default()
                }
                .encode_to_vec(),
                cancel_method: account::CANCEL_PROFILE_PHOTO_UPDATE,
                selector: p::CancelProfilePhotoUpdateRequest { request_id }.encode_to_vec(),
                cancel_reply: p::CancelProfilePhotoUpdateResponse {
                    photo_update,
                    ..Default::default()
                }
                .encode_to_vec(),
            }
        }
        stickers::CREATE_STICKER_ASSET | stickers::UPDATE_STICKER_ASSET => {
            let update = method == stickers::UPDATE_STICKER_ASSET;
            let asset_id = update.then_some(31);
            let asset_change = Some(p::AssetChange {
                request_id: request_id.clone(),
                asset_id,
                state,
                revision,
                accepted: success.then_some(p::AssetReference {
                    asset_id: 31,
                    asset_version: if update { 6 } else { 1 },
                }),
                reference_withheld,
                retain_until,
                failure: 0,
            });
            Decision {
                receipt: if update {
                    p::UpdateStickerAssetResponse {
                        asset_change: asset_change.clone(),
                        ..Default::default()
                    }
                    .encode_to_vec()
                } else {
                    p::CreateStickerAssetResponse {
                        asset_change: asset_change.clone(),
                        ..Default::default()
                    }
                    .encode_to_vec()
                },
                cancel_method: stickers::CANCEL_ASSET_CHANGE,
                selector: p::CancelAssetChangeRequest {
                    request_id,
                    asset_id,
                }
                .encode_to_vec(),
                cancel_reply: p::CancelAssetChangeResponse {
                    asset_change,
                    ..Default::default()
                }
                .encode_to_vec(),
            }
        }
        _ => unreachable!(),
    }
}

async fn cancel(client: &TinkleClient, method: &str) -> FfiOutgoingJob {
    let control = TransferControl::new();
    match method {
        messages::EDIT_CHAT_PHOTO => {
            client
                .sending_cancel_chat_photo_update(JOB.into(), control)
                .await
        }
        channels::EDIT_PHOTO => {
            client
                .sending_cancel_channel_photo_update(JOB.into(), control)
                .await
        }
        account::SET_PROFILE_PHOTO => {
            client
                .sending_cancel_profile_photo_update(JOB.into(), control)
                .await
        }
        _ => {
            client
                .sending_cancel_asset_change(JOB.into(), control)
                .await
        }
    }
    .unwrap()
}

async fn exchange(method: &str, command: VisualActionCommand, case: Case) {
    let (client, mut peer) = Peer::connect().await;
    let prepared = client
        .sending_enqueue_visual_action(42, JOB.into(), command.clone())
        .await
        .unwrap();
    assert!(matches!(prepared.state, ActionPrepared));
    let read = || client.sending_get_job(JOB.into());
    let original = read().await.unwrap();
    assert_eq!(original.method, method);
    let dispatch =
        |revision| client.sending_dispatch_visual_action(42, JOB.into(), revision, command.clone());
    let mut attempt = Box::pin(dispatch(prepared.revision));
    let (call, reply) = peer.hold(&mut attempt).await;
    assert_eq!(call.method, method);
    assert_eq!(call.payload, original.request);
    let held = read().await.unwrap();
    assert!(matches!(held.state, ActionDispatching));
    assert_eq!(held.revision, prepared.revision + 1);
    assert!(matches!(
        dispatch(prepared.revision).await,
        Err(FfiSendError::Busy)
    ));

    let expected = decision(
        method,
        if matches!(case, Case::CancelPending) {
            5
        } else {
            3
        },
    );
    match case {
        Case::Commit => {
            reply
                .send(Outcome::Payload(expected.receipt.clone()))
                .unwrap();
            let result = attempt.await.unwrap();
            assert!(matches!(result.state, ActionSucceeded));
            assert_eq!(result.job_id, JOB);
            assert_eq!(result.revision, held.revision + 1);
        }
        Case::Denied | Case::Unavailable => {
            let code = if matches!(case, Case::Denied) {
                ErrorCode::PermissionDenied
            } else {
                ErrorCode::Unavailable
            };
            reply.send(failure(code)).unwrap();
            let error = attempt.await.unwrap_err();
            assert!(!format!("{error:?}").contains("private diagnostic"));
            assert!(
                matches!(error, FfiSendError::Rpc { error: crate::FfiError::Rpc {code: got, ..} } if got == code as i32)
            );
        }
        Case::Malformed => {
            reply.send(Outcome::Payload(vec![])).unwrap();
            assert!(matches!(attempt.await, Err(FfiSendError::InvalidRequest)));
        }
        Case::DropWaiter | Case::CancelPending => {
            if matches!(case, Case::DropWaiter) {
                drop(attempt);
                let _ = reply.send(Outcome::Payload(expected.receipt.clone()));
                assert!(matches!(read().await.unwrap().state, ActionDispatching));
            } else {
                reply
                    .send(Outcome::Payload(decision(method, 1).receipt))
                    .unwrap();
                assert!(matches!(attempt.await.unwrap().state, ActionPending));
            }
            let mut cancellation = Box::pin(cancel(&client, method));
            let (call, reply) = peer.hold(&mut cancellation).await;
            assert_eq!(call.method, expected.cancel_method);
            assert_eq!(call.payload, expected.selector);
            reply.send(Outcome::Payload(expected.cancel_reply)).unwrap();
            assert!(matches!(
                (case, cancellation.await.state),
                (Case::DropWaiter, ActionSucceeded) | (Case::CancelPending, ActionCanceled)
            ));
        }
    }
    let job = read().await.unwrap();
    assert_eq!(job.request, original.request);
    assert!(job.revision > held.revision);
    match case {
        Case::Denied | Case::Unavailable | Case::Malformed => case.check_failure(&job),
        _ => {
            assert_eq!(job.response, expected.receipt);
            assert!(matches!(
                (case, job.state),
                (Case::Commit | Case::DropWaiter, ActionSucceeded)
                    | (Case::CancelPending, ActionCanceled)
            ));
        }
    }
    assert!(matches!(
        dispatch(job.revision).await,
        Err(FfiSendError::Conflict)
    ));
    peer.close(&client).await;
}

#[tokio::test]
async fn visual_first_dispatch_and_cancel_settle_the_original_job() {
    for (method, command) in commands() {
        for case in [Case::Commit, Case::CancelPending, Case::DropWaiter] {
            bounded(exchange(method, command.clone(), case)).await;
        }
    }
}

#[tokio::test]
async fn visual_first_dispatch_retains_unconfirmed_failures_without_replay() {
    for (method, command) in commands() {
        for case in [Case::Denied, Case::Unavailable, Case::Malformed] {
            bounded(exchange(method, command.clone(), case)).await;
        }
    }
}
