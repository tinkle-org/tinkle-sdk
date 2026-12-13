use super::*;
use tinkle_sdk::publications::{Command, Item, Kind};

#[tokio::test]
async fn publication_viewer_requires_returning_and_stops_on_removal_or_rpc_denial() {
    use tokio::time::{timeout, Duration};

    let (bootstrap, host, _) = owner_photos::connected(support::source(), 42).await;
    assert!(bootstrap
        .watch_publication_invalidation(42, Kind::Daily, 7)
        .is_err());
    bootstrap.close().await;
    host.close().await;

    let (client, host, _) = owner_photos::connected(returning(), 42).await;
    let watch = |kind| client.watch_publication_invalidation(42, kind, 7);
    let daily = watch(Kind::Daily).unwrap();
    let mut post = Box::pin(watch(Kind::Post).unwrap());
    let removal = prost_types::Any {
        type_url: "type.googleapis.com/tinkle.v1.DailyRemoved".into(),
        value: p::DailyRemoved {
            daily_id: 7,
            revision: 2,
        }
        .encode_to_vec(),
    };
    timeout(Duration::from_secs(3), async {
        host.host.notify(removal.encode_to_vec()).await.unwrap();
        let () = daily.await;
        assert!(futures_util::poll!(&mut post).is_pending());
        let denial = client
            .account()
            .get_privacy(Default::default())
            .await
            .unwrap_err();
        assert_eq!(denial.code(), tinkle_sdk::ErrorCode::PermissionDenied);
        let () = post.await;
        assert!(client.is_connected().await);
        assert!(watch(Kind::Post).is_err());
    })
    .await
    .unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn publication_loss_reopen_inspect_explicit_retry_and_receipt() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let sent = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let records = sent.clone();
    let accepted = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let interrupts = (accepted.clone(), release.clone());
    let server = tokio::spawn(async move {
        let mut hosts = Vec::new();
        for _ in 0..2 {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let records = records.clone();
            let interrupts = interrupts.clone();
            hosts.push(
                support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |req, _| {
                        let records = records.clone();
                        let interrupts = interrupts.clone();
                        async move {
                            let bytes = match req.method.as_str() {
                                methods::socialservice::PUBLISH_POST => {
                                    let first = {
                                        let mut r = records.lock().unwrap();
                                        r.push(req.payload.to_vec());
                                        r.len() == 1
                                    };
                                    if first {
                                        interrupts.0.notify_one();
                                        interrupts.1.notified().await;
                                        vec![255]
                                    } else {
                                        p::PublishPostResponse {
                                            post_id: 71,
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    }
                                }
                                methods::socialservice::PUBLISH_DAILY => {
                                    records.lock().unwrap().push(req.payload.to_vec());
                                    p::PublishDailyResponse {
                                        daily_id: 101,
                                        post_id: Some(102),
                                        ..Default::default()
                                    }
                                    .encode_to_vec()
                                }
                                methods::accountservice::GET_SESSIONS => vec![],
                                _ => panic!("unexpected fixture RPC"),
                            };
                            Frame {
                                version: 1,
                                request_id: 1,
                                body: Some(frame::Body::Result(RpcResult {
                                    outcome: Some(rpc_result::Outcome::Payload(bytes)),
                                })),
                            }
                        }
                    },
                )
                .await
                .unwrap(),
            );
        }
        hosts
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("account.db");
    let open = || {
        Client::new_sqlite(
            config.clone(),
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let a = open();
    a.set_principal_user_id(42).await;
    a.connect().await.unwrap();
    let photo = |h: &str, id| {
        Item::prepared(
            h.into(),
            p::MediaSource {
                media: Some(p::media_source::Media::Photo(p::PhotoSource {
                    file_id: id,
                    ..Default::default()
                })),
            },
        )
        .unwrap()
    };
    let audience = p::SocialAudience {
        mode: 2,
        user_ids: vec![9007199254740993, 8],
    };
    let post = Kind::Post;
    a.publication(
        42,
        post,
        Command::Stage(vec![photo("a", 21), photo("b", 22)]),
    )
    .await
    .unwrap();
    let submit = || Command::Submit {
        order: vec!["b".into(), "a".into()],
        caption: Some("caption".into()),
        audience: audience.clone(),
        also_post: false,
    };
    // Drop the actual foreground future after dispatch, before any receipt is delivered.
    tokio::select! {
        _ = accepted.notified() => (),
        _ = a.publication(42, post, submit()) => panic!("dispatch completed before fixture release"),
        _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => panic!("no dispatch"),
    }
    release.notify_one();
    a.close().await;
    drop(a);
    let b = open();
    b.set_principal_user_id(42).await;
    b.connect().await.unwrap();
    let _hosts = server.await.unwrap();
    assert!(b.publication(7, post, Command::Inspect).await.is_err());
    assert!(
        b.publication(42, post, Command::Inspect)
            .await
            .unwrap()
            .pending
    );
    assert!(b.publication(42, post, submit()).await.is_err());
    assert!(b
        .publication(42, post, Command::Remove("b".into()))
        .await
        .is_err());
    assert_eq!(sent.lock().unwrap().len(), 1);
    let receipt = b
        .publication(42, post, Command::Retry)
        .await
        .unwrap()
        .receipt
        .unwrap();
    assert_eq!(receipt.post_id, Some(71));
    assert_eq!(
        b.publication(42, post, Command::Retry)
            .await
            .unwrap()
            .receipt,
        Some(receipt.clone())
    );
    {
        let rows = sent.lock().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], rows[1]);
        let req = p::PublishPostRequest::decode(rows[0].as_slice()).unwrap();
        assert_eq!(req.request_id, receipt.request_id);
        assert_eq!(
            req.media,
            vec![
                photo("b", 22).source.unwrap(),
                photo("a", 21).source.unwrap()
            ]
        );
        assert_eq!(req.audience, Some(audience.clone()));
        assert_eq!(req.caption.unwrap().text, "caption");
    }
    let original = p::PublishDailyRequest {
        request_id: "ab120eab-efe3-4bed-afd6-c2928a7900cc".into(),
        media: photo("a", 21).source,
        audience: Some(audience),
        also_publish_post: true,
        ..Default::default()
    };
    // Legacy Swift wrote all the header fields first, followed by the media field(s).
    let mut reordered = original.clone();
    let media = reordered.media.take();
    let mut bytes = reordered.encode_to_vec();
    bytes.extend(
        p::PublishDailyRequest {
            media,
            ..Default::default()
        }
        .encode_to_vec(),
    );
    assert_ne!(bytes, original.encode_to_vec());
    let import = || Command::Import {
        items: vec![photo("a", 21)],
        original: Some(bytes.clone()),
    };
    for _ in 0..2 {
        assert!(
            b.publication(42, Kind::Daily, import())
                .await
                .unwrap()
                .pending
        );
    }
    assert!(b
        .publication(
            42,
            Kind::Daily,
            Command::Import {
                items: vec![],
                original: Some(vec![255])
            }
        )
        .await
        .is_err());
    assert_eq!(sent.lock().unwrap().len(), 2);
    let r = b
        .publication(42, Kind::Daily, Command::Retry)
        .await
        .unwrap()
        .receipt
        .unwrap();
    assert_eq!((r.daily_id, r.post_id), (Some(101), Some(102)));
    assert_eq!(sent.lock().unwrap()[2], bytes);
    b.sqlite_storage()
        .unwrap()
        .clear_principal("user:42")
        .unwrap();
    assert!(b
        .publication(42, post, Command::Inspect)
        .await
        .unwrap()
        .receipt
        .is_none());
    b.close().await;
}
