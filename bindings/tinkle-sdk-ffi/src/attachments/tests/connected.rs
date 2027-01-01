use super::*;
use crate::actions::tests::visual::peer::{bounded, failure, Case, Peer};
use syntra_core::{proto::rpc_result::Outcome, ErrorCode};
use tinkle_sdk_schema::methods::messagesservice as rpc;
use ChatAttachmentLane::Media;
use FfiOutgoingState::*;

fn room() -> TargetSub {
    TargetSub {
        target_kind: "room".into(),
        target_id: 7,
    }
}

fn receipt(keys: &[i64], state: i32) -> p::SendStatus {
    let mut status = p::SendStatus {
        target: Some(p::Target {
            kind: Some(p::target::Kind::ChatId(7)),
        }),
        idempotency_key: keys[0],
        state,
        revision: state as u64,
        ..Default::default()
    };
    if state >= 3 {
        status.retain_until.get_or_insert_default().seconds = 4_102_444_800;
    }
    if state == 3 {
        status.accepted = keys
            .iter()
            .map(|&idempotency_key| p::SendReceipt {
                idempotency_key,
                reference_withheld: Some(true),
                ..Default::default()
            })
            .collect();
    }
    status
}

fn submission(status: p::SendStatus) -> Outcome {
    Outcome::Payload(
        p::SendAlbumResponse {
            send_status: Some(status),
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

async fn exchange(case: Case) {
    let (client, mut peer) = Peer::connect().await;
    let video = Video {
        file_id: 8,
        thumbnail: Some(FfiThumbnailSource {
            file_id: 7,
            width: 320,
            height: 1,
        }),
    };
    let send = |items| client.send_album(42, AlbumTarget::Room { chat_id: 7 }, items);
    let mut attempt = Box::pin(send(vec![PHOTO, video, PHOTO]));
    let (call, reply) = peer.hold(&mut attempt).await;
    assert_eq!(call.method, rpc::SEND_ALBUM);
    let request = p::SendAlbumRequest::decode(call.payload.as_slice()).unwrap();
    assert_eq!(
        request.target.unwrap().kind,
        Some(p::target::Kind::ChatId(7))
    );
    assert_eq!(request.items.len(), 3);
    let mut keys = vec![];
    for (item, expected) in request.items.iter().zip([PHOTO, video, PHOTO]) {
        assert_eq!(item.media, Some(expected.try_into().unwrap()));
        assert_ne!(item.idempotency_key, 0);
        assert!(!keys.contains(&item.idempotency_key));
        keys.push(item.idempotency_key);
    }
    let jobs = client.sending_jobs().await.unwrap();
    assert_eq!(jobs.len(), 1);
    let read = || client.sending_get_job(jobs[0].job_id.clone());
    let held = read().await.unwrap();
    assert!(matches!(held.state, ActionDispatching));
    assert_eq!(held.request, call.payload);
    assert!(matches!(send(vec![video; 2]).await, Ok(ActionDispatching)));
    let mut decision = receipt(&keys, 3);
    match case {
        Case::Commit => {
            reply.send(submission(decision.clone())).unwrap();
            assert!(matches!(attempt.await.unwrap(), ActionSucceeded));
        }
        Case::Denied | Case::Unavailable => {
            reply
                .send(failure(if matches!(case, Case::Denied) {
                    ErrorCode::PermissionDenied
                } else {
                    ErrorCode::Unavailable
                }))
                .unwrap();
            assert!(matches!(attempt.await.unwrap(), ActionUnconfirmed));
            case.check_failure(&read().await.unwrap());
            peer.close(&client).await;
            return;
        }
        Case::Malformed => {
            decision.accepted.swap(1, 2);
            reply.send(submission(decision)).unwrap();
            assert!(matches!(attempt.await, Err(FfiSendError::InvalidRequest)));
            let job = read().await.unwrap();
            assert!(matches!(job.state, ActionDispatching));
            assert!(job.response.is_empty());
            peer.close(&client).await;
            return;
        }
        Case::DropWaiter | Case::CancelPending => {
            if matches!(case, Case::DropWaiter) {
                drop(attempt);
                let _ = reply.send(submission(decision.clone()));
                assert!(matches!(read().await.unwrap().state, ActionDispatching));
            } else {
                reply.send(submission(receipt(&keys, 1))).unwrap();
                assert!(matches!(attempt.await.unwrap(), ActionPending));
                decision = receipt(&keys, 5);
            }
            assert!(matches!(
                client.retry_attachment(42, room(), Media).await,
                Err(FfiSendError::Conflict)
            ));
            let mut cancel = Box::pin(client.cancel_attachment(42, room(), Media));
            let (call, reply) = peer.hold(&mut cancel).await;
            assert_eq!(call.method, rpc::CANCEL_SEND);
            assert_eq!(
                p::CancelSendRequest::decode(call.payload.as_slice()).unwrap(),
                p::CancelSendRequest {
                    target: request.target,
                    idempotency_key: keys[0],
                }
            );
            reply
                .send(Outcome::Payload(
                    p::CancelSendResponse {
                        send_status: Some(decision.clone()),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            assert!(matches!(
                (case, cancel.await.unwrap()),
                (Case::DropWaiter, Some(ActionSucceeded))
                    | (Case::CancelPending, Some(ActionCanceled))
            ));
        }
    }
    let job = read().await.unwrap();
    assert_eq!(job.request, held.request);
    assert!(job.revision > held.revision);
    let bytes = client
        .sending_retained_send_status(job.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p::SendStatus::decode(bytes.as_slice()).unwrap(), decision);
    assert!(matches!(
        (
            case,
            client.query_attachment(42, room(), Media).await.unwrap()
        ),
        (Case::CancelPending, Some(ActionCanceled))
            | (Case::Commit | Case::DropWaiter, Some(ActionSucceeded))
    ));
    peer.close(&client).await;
}

#[tokio::test]
async fn album_preserves_order_and_settles_commit_or_explicit_cancel() {
    for case in [Case::Commit, Case::CancelPending, Case::DropWaiter] {
        bounded(exchange(case)).await;
    }
}

#[tokio::test]
async fn album_denial_unavailability_and_reordered_receipts_never_confirm_delivery() {
    for case in [Case::Denied, Case::Unavailable, Case::Malformed] {
        bounded(exchange(case)).await;
    }
}
