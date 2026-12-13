use super::*;
use tinkle_sdk::{
    sending::attachments::{Command, Lane, LegacySelector},
    OutgoingState as S,
};

fn media(id: i64) -> p::MediaSource {
    p::MediaSource {
        media: Some(p::media_source::Media::Photo(p::PhotoSource {
            file_id: id,
            ..Default::default()
        })),
    }
}

#[tokio::test]
async fn selector_only_rejects_reordered_receipts_and_accepts_withheld_cancel_decision() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("selector.db");
    let open = || {
        Client::new_sqlite(
            config.clone(),
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let t = target().unwrap();
    let keys = [i64::MIN, -5, 9];
    let selector = || LegacySelector {
        id: "AAAAAAAA-1111-4111-8111-111111111111".into(),
        keys: keys.into(),
        asset: None,
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let recorded = calls.clone();
    let server = tokio::spawn(async move {
        let mut sec = support::server_security();
        sec.mode = Mode::Returning;
        sec.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, sec, move |req, _| {
            use methods::messagesservice as m;
            let bytes = match req.method.as_str() {
                m::GET_SEND_STATUS | m::CANCEL_SEND => {
                    let cancel = req.method == m::CANCEL_SEND;
                    let q = p::GetSendStatusRequest::decode(req.payload.as_slice()).unwrap();
                    assert_eq!(q.target, Some(t));
                    assert_eq!(q.idempotency_key, keys[0]);
                    let mut order = keys;
                    if !cancel {
                        order.swap(1, 2);
                    }
                    let send_status = Some(p::SendStatus {
                        target: Some(t),
                        idempotency_key: keys[0],
                        state: 3,
                        revision: 2,
                        retain_until: Some(prost_types::Timestamp {
                            seconds: 2000000000,
                            nanos: 0,
                        }),
                        accepted: order
                            .iter()
                            .map(|k| p::SendReceipt {
                                idempotency_key: *k,
                                reference_withheld: Some(true),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    });
                    recorded.fetch_add(1, Ordering::SeqCst);
                    if cancel {
                        p::CancelSendResponse {
                            send_status,
                            ..Default::default()
                        }
                        .encode_to_vec()
                    } else {
                        p::GetSendStatusResponse {
                            send_status,
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                }
                methods::accountservice::GET_SESSIONS => vec![],
                _ => panic!("selector transmitted a mutation other than explicit cancel"),
            };
            async move {
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(rpc_result::Outcome::Payload(bytes)),
                    })),
                }
            }
        })
        .await
        .unwrap()
    });
    let a = open();
    a.set_principal_user_id(42).await;
    // Competing same-lane submissions cannot both win. Release that prepared slot locally.
    let s = a.sending();
    let (x, y) = tokio::join!(
        s.send_chat_media(42, t, vec![media(7)]),
        s.send_chat_media(42, t, vec![media(8)])
    );
    assert!(x.is_ok() || y.is_ok());
    assert_eq!(s.jobs().await.unwrap().len(), 1);
    assert_eq!(
        s.chat_attachment(42, t, Lane::Media, Command::Cancel)
            .await
            .unwrap(),
        Some(S::ActionCanceled)
    );
    s.adopt_chat_selector(42, t, Lane::Media, selector())
        .await
        .unwrap();
    drop(a);
    let b = open();
    b.set_principal_user_id(42).await;
    b.connect().await.unwrap();
    let _host = server.await.unwrap();
    let s = b.sending();
    s.adopt_chat_selector(42, t, Lane::Media, selector())
        .await
        .unwrap();
    assert!(s
        .chat_attachment(42, t, Lane::Media, Command::Retry)
        .await
        .is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(s
        .chat_attachment(42, t, Lane::Media, Command::Query)
        .await
        .is_err());
    assert_eq!(
        s.chat_attachment(42, t, Lane::Media, Command::Inspect)
            .await
            .unwrap(),
        Some(S::ActionUnconfirmed)
    );
    assert_eq!(
        s.chat_attachment(42, t, Lane::Media, Command::Cancel)
            .await
            .unwrap(),
        Some(S::ActionSucceeded)
    );
    drop(b);
    let c = open();
    c.set_principal_user_id(42).await;
    c.sending()
        .adopt_chat_selector(42, t, Lane::Media, selector())
        .await
        .unwrap();
    assert_eq!(
        c.sending()
            .chat_attachment(42, t, Lane::Media, Command::Inspect)
            .await
            .unwrap(),
        Some(S::ActionSucceeded)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn reopen_and_explicit_retry_send_the_frozen_album_only_once() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("account.db");
    let open = |trust| {
        Client::new_sqlite(
            config.clone(),
            trust,
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let t = target().unwrap();
    let a = open(returning());
    a.set_principal_user_id(42).await;
    assert_eq!(
        a.sending()
            .send_chat_media(42, t, vec![media(7), media(8)])
            .await
            .unwrap(),
        S::ActionPrepared
    );
    let jobs = a.sending().jobs().await.unwrap();
    assert_eq!(jobs.len(), 1);
    let payload = a
        .sending()
        .get(jobs[0].job_id.clone())
        .await
        .unwrap()
        .payload;
    let r = p::SendAlbumRequest::decode(payload.as_slice()).unwrap();
    assert_eq!(r.items[0].media, Some(media(7)));
    assert_eq!(r.items[1].media, Some(media(8)));
    let keys: Vec<_> = r.items.iter().map(|i| i.idempotency_key).collect();
    assert!(!keys.contains(&0));
    assert_ne!(keys[0], keys[1]);
    drop(a);
    let mut other = returning();
    if let TrustSource::Returning { trust, .. } = &mut other {
        trust.scope.push('2');
    }
    let wrong = open(other);
    wrong.set_principal_user_id(42).await;
    assert_eq!(
        wrong
            .sending()
            .chat_attachment(42, t, Lane::Media, Command::Inspect)
            .await
            .unwrap(),
        None
    );
    drop(wrong);
    let b = open(returning());
    b.set_principal_user_id(42).await;
    assert!(b
        .sending()
        .chat_attachment(43, t, Lane::Media, Command::Inspect)
        .await
        .is_err());
    assert_eq!(
        b.sending()
            .chat_attachment(42, t, Lane::Media, Command::Query)
            .await
            .unwrap(),
        Some(S::ActionPrepared)
    );
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let sends = count.clone();
    let server = tokio::spawn(async move {
        let mut sec = support::server_security();
        sec.mode = Mode::Returning;
        sec.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, sec, move |req, _| {
            let bytes = if req.method == methods::messagesservice::SEND_ALBUM {
                sends.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                assert_eq!(req.payload.as_slice(), payload);
                p::SendAlbumResponse {
                    send_status: Some(p::SendStatus {
                        target: Some(t),
                        idempotency_key: keys[0],
                        state: 3,
                        revision: 1,
                        retain_until: Some(prost_types::Timestamp {
                            seconds: 2000000000,
                            nanos: 0,
                        }),
                        accepted: keys
                            .iter()
                            .map(|k| p::SendReceipt {
                                idempotency_key: *k,
                                reference_withheld: Some(true),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            } else {
                assert_eq!(req.method, methods::accountservice::GET_SESSIONS);
                vec![]
            };
            async move {
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(rpc_result::Outcome::Payload(bytes)),
                    })),
                }
            }
        })
        .await
        .unwrap()
    });
    b.connect().await.unwrap();
    let _host = server.await.unwrap();
    assert_eq!(
        b.sending()
            .chat_attachment(42, t, Lane::Media, Command::Inspect)
            .await
            .unwrap(),
        Some(S::ActionPrepared)
    );
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
    for _ in 0..2 {
        assert_eq!(
            b.sending()
                .chat_attachment(42, t, Lane::Media, Command::Retry)
                .await
                .unwrap(),
            Some(S::ActionSucceeded)
        );
    }
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn adoption_is_atomic_and_selector_only_never_becomes_a_request() {
    let config = support::config("127.0.0.1:1".parse().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("disk.db");
    let open = || {
        Client::new_sqlite(
            config.clone(),
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let t = target().unwrap();
    let id = "11111111-AAAA-4111-8111-111111111111";
    let selector = |key| LegacySelector {
        id: id.into(),
        keys: vec![key],
        asset: None,
    };
    let a = open();
    a.set_principal_user_id(42).await;
    let req = p::SendMediaRequest {
        target: Some(t),
        media: Some(media(1)),
        idempotency_key: -3,
        ..Default::default()
    };
    a.sending()
        .enqueue(id.into(), tinkle_sdk::OutgoingRequest::Media(req.clone()))
        .await
        .unwrap();
    assert!(a
        .sending()
        .adopt_chat_selector(42, t, Lane::Media, selector(-2))
        .await
        .is_err());
    assert_eq!(
        a.sending()
            .chat_attachment(42, t, Lane::Media, Command::Inspect)
            .await
            .unwrap(),
        None
    );
    a.sending()
        .adopt_chat_selector(42, t, Lane::Media, selector(-3))
        .await
        .unwrap();
    drop(a);
    let b = open();
    b.set_principal_user_id(42).await;
    b.sending()
        .adopt_chat_selector(42, t, Lane::Media, selector(-3))
        .await
        .unwrap();
    assert_eq!(
        b.sending().get(id.into()).await.unwrap().payload,
        req.encode_to_vec()
    );
    assert_eq!(
        b.sending()
            .chat_attachment(42, t, Lane::Media, Command::Cancel)
            .await
            .unwrap(),
        Some(S::ActionCanceled)
    );
    let missing = "22222222-BBBB-4222-8222-222222222222";
    b.sending()
        .adopt_chat_selector(
            42,
            t,
            Lane::Media,
            LegacySelector {
                id: missing.into(),
                keys: vec![i64::MIN, 3],
                asset: None,
            },
        )
        .await
        .unwrap();
    // Late acknowledgement of an already superseded terminal UUID does not replace the current lane.
    b.sending()
        .adopt_chat_selector(42, t, Lane::Media, selector(-3))
        .await
        .unwrap();
    assert!(b
        .sending()
        .chat_attachment(42, t, Lane::Media, Command::Retry)
        .await
        .is_err());
    assert!(b
        .sending()
        .get(missing.into())
        .await
        .unwrap()
        .payload
        .is_empty());
    assert_eq!(
        b.sending()
            .chat_attachment(42, t, Lane::Media, Command::Inspect)
            .await
            .unwrap(),
        Some(S::ActionUnconfirmed)
    );
}

#[tokio::test]
async fn sticker_lost_reply_reopens_without_lookup_or_resend() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sticker.db");
    let open = || {
        Client::new_sqlite(
            config.clone(),
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let t = target().unwrap();
    let asset = 9007199254740993;
    let version = u64::MAX;
    let sent = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let wire = sent.clone();
    let arrived = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let gates = (arrived.clone(), release.clone());
    let server = tokio::spawn(async move {
        let mut sec = support::server_security();
        sec.mode = Mode::Returning;
        sec.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, sec, move |r, _| {
            let wire = wire.clone();
            let gates = gates.clone();
            async move {
                let bytes = match r.method.as_str() {
                    methods::stickersservice::GET_STICKER_ASSETS => {
                        let q = p::GetStickerAssetsRequest::decode(r.payload.as_slice()).unwrap();
                        assert_eq!(
                            q.references,
                            vec![p::AssetReference {
                                asset_id: asset,
                                asset_version: version
                            }]
                        );
                        assert!(q.asset_ids.is_empty());
                        p::GetStickerAssetsResponse {
                            assets: vec![p::StickerView {
                                id: asset,
                                asset_version: version,
                                kind: 1,
                                file_id: 51,
                                metadata: Some(p::StickerMetadata {
                                    format: 4,
                                    width: 32,
                                    height: 32,
                                    validation: Some(p::MediaValidation {
                                        profile: 1,
                                        version: 1,
                                    }),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                        }
                        .encode_to_vec()
                    }
                    methods::messagesservice::SEND_MEDIA => {
                        let req = p::SendMediaRequest::decode(r.payload.as_slice()).unwrap();
                        assert_eq!(req.target, Some(t));
                        assert_ne!(req.idempotency_key, 0);
                        let Some(p::media_source::Media::Sticker(source)) =
                            req.media.unwrap().media
                        else {
                            panic!("wrong source")
                        };
                        assert_eq!(
                            (source.file_id, source.asset_id, source.asset_version),
                            (51, Some(asset), Some(version))
                        );
                        wire.lock().unwrap().push(r.payload.to_vec());
                        gates.0.notify_one();
                        gates.1.notified().await;
                        vec![255]
                    }
                    methods::accountservice::GET_SESSIONS => vec![],
                    _ => panic!("unexpected sticker operation"),
                };
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(rpc_result::Outcome::Payload(bytes)),
                    })),
                }
            }
        })
        .await
        .unwrap()
    });
    let a = open();
    a.set_principal_user_id(42).await;
    a.connect().await.unwrap();
    let _host = server.await.unwrap();
    let s = a.sending();
    tokio::select! {_ = arrived.notified()=>(), r=s.send_chat_sticker(42,t,asset,version)=>panic!("ended before dispatch: {r:?}"), _=tokio::time::sleep(std::time::Duration::from_secs(5))=>panic!("no dispatch")};
    release.notify_one();
    a.close().await;
    drop(a);
    let b = open();
    b.set_principal_user_id(42).await;
    let s = b.sending();
    assert_eq!(
        s.chat_attachment(42, t, Lane::Sticker, Command::Inspect)
            .await
            .unwrap(),
        Some(S::ActionDispatching)
    );
    assert!(s
        .chat_attachment(42, t, Lane::Sticker, Command::Retry)
        .await
        .is_err());
    let id = s.jobs().await.unwrap().remove(0).job_id;
    let job = s.get(id).await.unwrap();
    assert_eq!(*sent.lock().unwrap(), vec![job.payload]);
}
