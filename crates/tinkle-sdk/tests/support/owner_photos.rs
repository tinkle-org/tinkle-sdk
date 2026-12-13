use super::*;
use std::time::Duration;
use syntra_net::tcp::HostHandle;
use tinkle_sdk::{OwnerPhoto, OwnerPhotoGallery, TinkleError};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

type Replies = mpsc::Receiver<oneshot::Sender<Vec<u8>>>;

pub(super) async fn connected(
    source: TrustSource,
    principal: i64,
) -> (Client, HostHandle, Replies) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut security = support::server_security();
    if matches!(source, TrustSource::Returning { .. }) {
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
    }
    let client = Client::new(
        support::config(listener.local_addr().unwrap()),
        source,
        InMemoryCursorStore::new(),
    );
    let (send, replies) = mpsc::channel(1);
    let server = tokio::spawn(async move {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let send = send.clone();
                async move {
                    use rpc_result::Outcome::{Error, Payload};
                    let outcome = match req.method.as_str() {
                        "/tinkle.v1.AccountService/GetProfilePhotos" => {
                            let request =
                                p::GetProfilePhotosRequest::decode(req.payload.as_slice()).unwrap();
                            assert_eq!(request.user_id, None);
                            assert!(req.payload.is_empty());
                            let (reply, bytes) = oneshot::channel();
                            send.send(reply).await.unwrap();
                            Payload(bytes.await.unwrap())
                        }
                        methods::usersservice::GET_USER_COMPLETE => {
                            let request =
                                p::GetUserCompleteRequest::decode(req.payload.as_slice()).unwrap();
                            assert_eq!(request.user_id, 42);
                            let (reply, bytes) = oneshot::channel();
                            send.send(reply).await.unwrap();
                            match bytes.await {
                                Ok(bytes) => Payload(bytes),
                                Err(_) => Error(syntra_core::proto::RpcError {
                                    code: tinkle_sdk::ErrorCode::NotFound as i32,
                                    message: "private peer diagnostic".into(),
                                }),
                            }
                        }
                        methods::accountservice::GET_SESSIONS => Payload(vec![]),
                        methods::accountservice::GET_PRIVACY => {
                            Error(syntra_core::proto::RpcError {
                                code: tinkle_sdk::ErrorCode::PermissionDenied as i32,
                                message: "fixture denial".into(),
                            })
                        }
                        methods::connectionservice::KEEP_ALIVE => Payload(
                            p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                        ),
                        other => panic!("unexpected RPC {other}"),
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
    client.set_principal_user_id(principal).await;
    client.connect().await.unwrap();
    (client, server.await.unwrap(), replies)
}

#[tokio::test]
async fn self_profile_requires_returning_and_the_exact_enrolled_principal() {
    use tinkle_sdk::ErrorCode::{FailedPrecondition, Unavailable};
    for (source, principal, code) in [
        (support::source(), 42, Unavailable),
        (returning(), 43, FailedPrecondition),
        (returning(), 0, FailedPrecondition),
    ] {
        let (client, host, mut replies) = connected(source, principal).await;
        let error = timeout(Duration::from_secs(2), client.account().get_self_profile())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), code);
        assert!(replies.try_recv().is_err());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn self_profile_keeps_rpc_status_without_peer_diagnostics_or_replay() {
    let (client, host, mut replies) = connected(returning(), 42).await;
    let account = client.account();
    let (result, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(account.get_self_profile(), async {
            drop(replies.recv().await.unwrap());
        })
    })
    .await
    .unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.code(), tinkle_sdk::ErrorCode::NotFound);
    assert!(!error.to_string().contains("private peer diagnostic"));
    assert!(replies.try_recv().is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn self_profile_cannot_follow_same_user_enrollment_replacement() {
    let (client, host, mut replies) = connected(returning(), 42).await;
    let account = client.account();
    timeout(Duration::from_secs(3), async {
        let read = account.get_self_profile();
        tokio::pin!(read);
        let reply = tokio::select! {
            reply = replies.recv() => reply.unwrap(),
            _ = &mut read => panic!("profile completed before dispatch"),
        };
        client.replace_trust_source(returning()).await.unwrap();
        let _ = reply.send(
            p::GetUserCompleteResponse {
                id: 42,
                phone_number: Some("+12025550148".into()),
                ..Default::default()
            }
            .encode_to_vec(),
        );
        assert!(read.await.is_err());
        assert!(replies.try_recv().is_err());
    })
    .await
    .unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn self_profile_reads_fresh_and_discards_success_after_denial_on_open_socket() {
    let (client, host, mut replies) = connected(returning(), 42).await;
    let account = client.account();
    let response = p::GetUserCompleteResponse {
        id: 42,
        phone_number: Some("+12025550148".into()),
        name: Some("Owner".into()),
        ..Default::default()
    }
    .encode_to_vec();
    timeout(Duration::from_secs(2), async {
        let (first, ()) = tokio::join!(account.get_self_profile(), async {
            let reply = replies.recv().await.unwrap();
            reply.send(response.clone()).unwrap();
        });
        let profile = first.unwrap();
        assert_eq!(profile.user_id, 42);
        assert_eq!(profile.phone, "+12025550148");
        assert_eq!(profile.display_name, "Owner");

        let (held, ()) = tokio::join!(account.get_self_profile(), async {
            let reply = replies.recv().await.unwrap();
            let denial = account.get_privacy(Default::default()).await.unwrap_err();
            assert_eq!(denial.code(), tinkle_sdk::ErrorCode::PermissionDenied);
            reply.send(response).unwrap();
        });
        assert!(matches!(held, Err(TinkleError::NotConnected(_))));
        assert!(client.is_connected().await);
        assert!(matches!(
            account.get_self_profile().await,
            Err(TinkleError::NotConnected(_))
        ));
        assert!(replies.try_recv().is_err());
    })
    .await
    .unwrap();
    client.close().await;
    host.close().await;
}

fn empty_gallery() -> p::GetProfilePhotosResponse {
    p::GetProfilePhotosResponse {
        gallery_revision: Some(1),
        selected_photo_id: Some(0),
        photos: vec![],
    }
}

fn row(photo_id: i64, user_id: i64, file_id: i64) -> p::ProfilePhoto {
    p::ProfilePhoto {
        photo_id,
        user_id,
        file_id,
        ..Default::default()
    }
}

async fn read(
    client: &Client,
    replies: &mut Replies,
    bytes: Vec<u8>,
) -> Result<OwnerPhotoGallery, TinkleError> {
    let account = client.account();
    let (result, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(account.get_owner_photo_gallery(), async {
            replies.recv().await.unwrap().send(bytes).unwrap();
        })
    })
    .await
    .expect("one owner gallery request and reply");
    assert!(replies.try_recv().is_err(), "gallery read dispatched twice");
    result
}

#[tokio::test]
async fn owner_gallery_reads_one_self_snapshot_preserving_order_presence_and_width() {
    let (client, host, mut replies) = connected(returning(), 42).await;
    let mut response = p::GetProfilePhotosResponse {
        photos: vec![row(7, 42, i64::MAX), row(i64::MAX, 42, 9)],
        selected_photo_id: Some(i64::MAX),
        gallery_revision: Some(u64::MAX),
    };
    let expected = OwnerPhotoGallery {
        owner_id: 42,
        gallery_revision: u64::MAX,
        selected_photo_id: i64::MAX,
        photos: vec![
            OwnerPhoto {
                photo_id: 7,
                file_id: i64::MAX,
            },
            OwnerPhoto {
                photo_id: i64::MAX,
                file_id: 9,
            },
        ],
    };
    assert_eq!(
        read(&client, &mut replies, response.encode_to_vec())
            .await
            .unwrap(),
        expected
    );
    response.selected_photo_id = Some(0);
    assert_eq!(
        read(&client, &mut replies, response.encode_to_vec())
            .await
            .unwrap(),
        OwnerPhotoGallery {
            selected_photo_id: 0,
            ..expected
        },
    );
    assert_eq!(
        read(&client, &mut replies, empty_gallery().encode_to_vec())
            .await
            .unwrap(),
        OwnerPhotoGallery {
            owner_id: 42,
            gallery_revision: 1,
            selected_photo_id: 0,
            photos: vec![]
        },
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn owner_photo_open_rejects_foreign_owner_and_rereads_before_any_transfer() {
    let (client, host, mut replies) = connected(returning(), 42).await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("photo");
    let account = client.account();
    assert!(matches!(
        account
            .download_owner_photo(41, i64::MAX, &path, None)
            .await,
        Err(TinkleError::Configuration(_))
    ));
    assert!(replies.try_recv().is_err());

    let (result, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(
            account.download_owner_photo(42, i64::MAX, &path, None),
            async {
                replies
                    .recv()
                    .await
                    .unwrap()
                    .send(empty_gallery().encode_to_vec())
                    .unwrap();
            }
        )
    })
    .await
    .expect("opening a photo rereads the current gallery");
    assert!(matches!(result, Err(TinkleError::Configuration(_))));
    assert!(!path.exists());
    assert!(replies.try_recv().is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn owner_photo_open_cancels_while_gallery_reply_is_held() {
    let (client, host, mut replies) = connected(returning(), 42).await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("photo");
    let account = client.account();
    let cancel = tinkle_sdk::CancelToken::new();
    let mut open = std::pin::pin!(account.download_owner_photo(42, 7, &path, Some(cancel.clone())));
    let reply = timeout(Duration::from_secs(2), async {
        tokio::select! {
            reply = replies.recv() => reply.unwrap(),
            result = &mut open => panic!("gallery was not held: {result:?}"),
        }
    })
    .await
    .unwrap();
    cancel.cancel();
    assert!(matches!(
        timeout(Duration::from_secs(2), &mut open).await.unwrap(),
        Err(TinkleError::Syntra(syntra_core::SyntraError::Cancelled(_)))
    ));
    let _ = reply.send(empty_gallery().encode_to_vec());
    assert!(!path.exists());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn owner_gallery_rejects_invalid_snapshots_without_retrying() {
    let (client, host, mut replies) = connected(returning(), 42).await;
    let cases = [
        ("missing revision", None, Some(0), vec![]),
        ("zero revision", Some(0), Some(0), vec![]),
        ("missing selection", Some(1), None, vec![]),
        ("negative selection", Some(1), Some(-1), vec![]),
        (
            "selection outside gallery",
            Some(1),
            Some(99),
            vec![row(1, 42, 2)],
        ),
        (
            "duplicate entry",
            Some(1),
            Some(1),
            vec![row(1, 42, 2), row(1, 42, 3)],
        ),
        (
            "wrong owner",
            Some(1),
            Some(1),
            vec![row(1, 42, 2), row(2, 43, 3)],
        ),
        ("missing owner", Some(1), Some(0), vec![row(1, 0, 2)]),
        ("missing photo ID", Some(1), Some(0), vec![row(0, 42, 2)]),
        ("negative photo ID", Some(1), Some(0), vec![row(-1, 42, 2)]),
        ("missing file ID", Some(1), Some(0), vec![row(1, 42, 0)]),
        ("negative file ID", Some(1), Some(0), vec![row(1, 42, -2)]),
        (
            "too many entries",
            Some(1),
            Some(0),
            (1..=11).map(|id| row(id, 42, id + 20)).collect(),
        ),
    ];
    for (name, gallery_revision, selected_photo_id, photos) in cases {
        let response = p::GetProfilePhotosResponse {
            gallery_revision,
            selected_photo_id,
            photos,
        };
        assert!(
            matches!(
                read(&client, &mut replies, response.encode_to_vec()).await,
                Err(TinkleError::Codec(_))
            ),
            "{name}"
        );
    }
    // Truncated embedded photo message.
    assert!(matches!(
        read(&client, &mut replies, vec![0x0a, 0x04, 0x08, 0x01]).await,
        Err(TinkleError::Codec(_))
    ));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn owner_gallery_requires_active_returning_and_the_bound_principal() {
    use tinkle_sdk::ErrorCode::{FailedPrecondition, Unavailable};
    for (source, principal, code) in [
        (support::source(), 42, Unavailable),
        (returning(), 43, FailedPrecondition),
        (returning(), 0, FailedPrecondition),
    ] {
        let (client, host, mut replies) = connected(source, principal).await;
        let error = timeout(
            Duration::from_secs(2),
            client.account().get_owner_photo_gallery(),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.code(), code);
        assert!(
            replies.try_recv().is_err(),
            "unadmitted owner gallery dispatched"
        );
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn owner_gallery_discards_a_held_reply_after_account_or_source_change() {
    for replace_source in [false, true] {
        let (client, host, mut replies) = connected(returning(), 42).await;
        let account = client.account();
        let read = account.get_owner_photo_gallery();
        tokio::pin!(read);
        let reply = tokio::select! {
            reply = replies.recv() => reply.unwrap(),
            _ = &mut read => panic!("read completed before the peer received it"),
            _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("gallery request missing"),
        };
        if replace_source {
            client.replace_trust_source(returning()).await.unwrap();
        } else {
            client.set_principal_user_id(43).await;
        }
        let _ = reply.send(empty_gallery().encode_to_vec());
        assert!(timeout(Duration::from_secs(2), read)
            .await
            .unwrap()
            .is_err());
        assert!(
            replies.try_recv().is_err(),
            "read replayed after retirement"
        );
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn owner_gallery_does_not_publish_a_success_after_authorization_withdrawal() {
    let (client, host, mut replies) = connected(returning(), 42).await;
    // The first RPC owns InitConnect; finish it before testing concurrent ready RPCs.
    read(&client, &mut replies, empty_gallery().encode_to_vec())
        .await
        .unwrap();
    let account = client.account();
    let (result, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(account.get_owner_photo_gallery(), async {
            let reply = replies.recv().await.unwrap();
            let denial = account.get_privacy(Default::default()).await.unwrap_err();
            assert_eq!(denial.code(), tinkle_sdk::ErrorCode::PermissionDenied);
            // Deliver a valid snapshot over the still-open socket, not a transport error.
            assert!(client.is_connected().await);
            reply.send(empty_gallery().encode_to_vec()).unwrap();
        })
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(TinkleError::NotConnected(_))));
    assert!(client.is_connected().await);
    assert!(replies.try_recv().is_err());
    client.close().await;
    host.close().await;
}
