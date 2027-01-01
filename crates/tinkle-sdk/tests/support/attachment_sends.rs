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
                            updates: vec![p::Update {
                                change: Some(p::update::Change::MessageAdded(p::MessageAdded {
                                    message: Some(p::Message {
                                        target: Some(t),
                                        message_id: 77,
                                        from_id: 3,
                                        accept_seq: Some(7),
                                        body_revision: Some(1),
                                        message: "independent".into(),
                                        ..Default::default()
                                    }),
                                })),
                            }],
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
    let db = tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap();
    let snap = db.capture_search_snapshot("user:42").unwrap();
    assert!(db
        .search_reference(&snap, "target:room:42", 77)
        .unwrap()
        .is_some());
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

#[derive(Clone, Copy)]
enum StickerCase {
    LostReply,
    SendFailed,
    Saved,
    SaveInterrupted,
    SaveDenied,
}

#[tokio::test]
async fn sticker_lost_reply_reopens_without_lookup_or_resend() {
    let state = exercise_sticker(StickerCase::LostReply).await;
    assert_eq!(state, S::ActionDispatching);
}

#[tokio::test]
async fn save_recent_sticker_follows_committed_send_once() {
    let state = exercise_sticker(StickerCase::Saved).await;
    assert_eq!(state, S::ActionSucceeded);
}

#[tokio::test]
async fn save_recent_sticker_denial_preserves_send_success() {
    let state = exercise_sticker(StickerCase::SaveDenied).await;
    assert_eq!(state, S::ActionSucceeded);
}

#[tokio::test]
async fn save_recent_sticker_interruption_preserves_send_and_reads_back_once() {
    let state = exercise_sticker(StickerCase::SaveInterrupted).await;
    assert_eq!(state, S::ActionSucceeded);
}

#[tokio::test]
async fn failed_sticker_send_skips_save_recent_sticker() {
    let state = exercise_sticker(StickerCase::SendFailed).await;
    assert_eq!(state, S::ActionFailed);
}

async fn exercise_sticker(case: StickerCase) -> S {
    use methods::{
        messagesservice::SEND_MEDIA,
        stickersservice::{GET_RECENT_STICKERS, GET_STICKER_ASSETS, SAVE_RECENT_STICKER},
    };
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
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let arrived = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let gates = (arrived.clone(), release.clone());
    let reading = Arc::new(tokio::sync::Notify::new());
    let stale = Arc::new(tokio::sync::Notify::new());
    let reads = (reading.clone(), stale.clone());
    let saved = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server = tokio::spawn(async move {
        let mut sec = support::server_security();
        sec.mode = Mode::Returning;
        sec.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, sec, move |r, _| {
            let wire = wire.clone();
            let gates = gates.clone();
            let reads = reads.clone();
            let saved = saved.clone();
            if r.method != methods::accountservice::GET_SESSIONS {
                recorded.lock().unwrap().push(r.method.clone());
            }
            async move {
                use rpc_result::Outcome::{Error, Payload};
                let outcome = match r.method.as_str() {
                    GET_STICKER_ASSETS => {
                        let q = p::GetStickerAssetsRequest::decode(r.payload.as_slice()).unwrap();
                        assert_eq!(q.kind, 1);
                        assert_eq!(
                            q.references,
                            vec![p::AssetReference {
                                asset_id: asset,
                                asset_version: version
                            }]
                        );
                        assert!(q.asset_ids.is_empty());
                        let response = p::GetStickerAssetsResponse {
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
                        };
                        Payload(response.encode_to_vec())
                    }
                    SEND_MEDIA => {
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
                        if matches!(case, StickerCase::LostReply) {
                            gates.0.notify_one();
                            gates.1.notified().await;
                            Payload(vec![255])
                        } else {
                            Payload(sticker_receipt(t, req.idempotency_key, case).encode_to_vec())
                        }
                    }
                    GET_RECENT_STICKERS => {
                        assert!(r.payload.is_empty());
                        if saved.load(std::sync::atomic::Ordering::SeqCst) {
                            Payload(
                                p::GetRecentStickersResponse {
                                    stickers: vec![p::StickerView {
                                        id: asset,
                                        asset_version: version,
                                        owner_id: 42,
                                        kind: 1,
                                        file_id: 51,
                                        ..Default::default()
                                    }],
                                }
                                .encode_to_vec(),
                            )
                        } else {
                            assert!(matches!(case, StickerCase::Saved));
                            reads.0.notify_one();
                            reads.1.notified().await;
                            Payload(vec![])
                        }
                    }
                    SAVE_RECENT_STICKER => {
                        assert_eq!(
                            p::SaveRecentStickerRequest::decode(r.payload.as_slice()).unwrap(),
                            p::SaveRecentStickerRequest {
                                sticker_id: asset,
                                ..Default::default()
                            }
                        );
                        if matches!(case, StickerCase::SaveInterrupted) {
                            // The peer has applied the write but the caller has no receipt.
                            saved.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        if matches!(
                            case,
                            StickerCase::Saved
                                | StickerCase::SaveDenied
                                | StickerCase::SaveInterrupted
                        ) {
                            gates.0.notify_one();
                            gates.1.notified().await;
                        }
                        if matches!(case, StickerCase::SaveDenied) {
                            Error(syntra_core::proto::RpcError {
                                code: syntra_core::ErrorCode::PermissionDenied as i32,
                                message: String::new(),
                            })
                        } else {
                            saved.store(true, std::sync::atomic::Ordering::SeqCst);
                            Payload(
                                p::SaveRecentStickerResponse {
                                    success: true,
                                    updates: vec![p::Update {
                                        change: Some(p::update::Change::RecentStickersChanged(
                                            p::RecentStickersChanged {},
                                        )),
                                    }],
                                }
                                .encode_to_vec(),
                            )
                        }
                    }
                    methods::accountservice::GET_SESSIONS => Payload(vec![]),
                    _ => panic!("unexpected sticker operation"),
                };
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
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
    let host = server.await.unwrap();
    let expected = match case {
        StickerCase::LostReply => S::ActionDispatching,
        StickerCase::SendFailed => S::ActionFailed,
        StickerCase::Saved | StickerCase::SaveDenied | StickerCase::SaveInterrupted => {
            S::ActionSucceeded
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let s = a.sending();
        let mut send = Box::pin(s.send_chat_sticker(42, t, asset, version));
        if !matches!(case, StickerCase::SendFailed) {
            tokio::select! {
                _ = arrived.notified() => (),
                r = &mut send => panic!("ended before dispatch: {r:?}"),
            }
            // Inspect while SendMedia (lost reply) or SaveRecentSticker is still in flight.
            assert_eq!(
                s.chat_attachment(42, t, Lane::Sticker, Command::Inspect)
                    .await
                    .unwrap(),
                Some(expected)
            );
            if matches!(case, StickerCase::Saved) {
                // A held private read predating the managed save cannot return
                // obsolete membership. The SDK must not retry either call.
                let stickers = a.stickers();
                let read = stickers.get_recent_stickers(p::GetRecentStickersRequest {});
                tokio::pin!(read);
                tokio::select! {
                    _ = reading.notified() => (),
                    _ = &mut read => panic!("recents returned before release"),
                }
                release.notify_one();
                assert_eq!((&mut send).await.unwrap(), expected);
                stale.notify_one();
                assert!(matches!(read.await, Err(tinkle_sdk::TinkleError::Sync(_))));
            } else if matches!(case, StickerCase::SaveInterrupted) {
                drop(send);
                release.notify_one();
                return;
            } else {
                release.notify_one();
            }
        }
        if !matches!(case, StickerCase::LostReply) {
            if !matches!(case, StickerCase::Saved) {
                assert_eq!(send.await.unwrap(), expected);
            }
            assert_eq!(
                s.chat_attachment(42, t, Lane::Sticker, Command::Retry)
                    .await
                    .unwrap(),
                Some(expected)
            );
        }
    })
    .await
    .unwrap();
    if matches!(case, StickerCase::Saved | StickerCase::SaveInterrupted) {
        let recent = a
            .stickers()
            .get_recent_stickers(p::GetRecentStickersRequest {})
            .await
            .unwrap();
        assert_eq!(recent.stickers.len(), 1);
        assert_eq!(
            (recent.stickers[0].id, recent.stickers[0].asset_version),
            (asset, version)
        );
    }
    a.close().await;
    host.close().await;
    drop(a);
    let b = open();
    b.set_principal_user_id(42).await;
    let s = b.sending();
    assert_eq!(
        s.chat_attachment(42, t, Lane::Sticker, Command::Inspect)
            .await
            .unwrap(),
        Some(expected)
    );
    if matches!(case, StickerCase::LostReply) {
        assert!(matches!(
            s.chat_attachment(42, t, Lane::Sticker, Command::Retry)
                .await,
            Err(tinkle_sdk::SendError::Conflict)
        ));
    }
    let mut jobs = s.jobs().await.unwrap();
    assert_eq!(jobs.len(), 1);
    let job = s.get(jobs.remove(0).job_id).await.unwrap();
    assert!(
        *sent.lock().unwrap() == [job.payload],
        "unexpected send bytes or count"
    );
    let mut sequence = vec![GET_STICKER_ASSETS, SEND_MEDIA];
    if matches!(
        case,
        StickerCase::Saved | StickerCase::SaveDenied | StickerCase::SaveInterrupted
    ) {
        sequence.push(SAVE_RECENT_STICKER);
    }
    if matches!(case, StickerCase::Saved) {
        sequence.push(GET_RECENT_STICKERS);
    }
    if matches!(case, StickerCase::Saved | StickerCase::SaveInterrupted) {
        sequence.push(GET_RECENT_STICKERS);
    }
    assert_eq!(*calls.lock().unwrap(), sequence);
    job.state
}

fn sticker_receipt(t: p::Target, key: i64, case: StickerCase) -> p::SendMediaResponse {
    let failed = matches!(case, StickerCase::SendFailed);
    p::SendMediaResponse {
        send_status: Some(p::SendStatus {
            target: Some(t),
            idempotency_key: key,
            state: if failed { 4 } else { 3 },
            failure: i32::from(failed),
            revision: 1,
            retain_until: Some(prost_types::Timestamp {
                seconds: 4_000_000_000,
                nanos: 0,
            }),
            accepted: if failed {
                vec![]
            } else {
                vec![p::SendReceipt {
                    idempotency_key: key,
                    reference_withheld: Some(true),
                    ..Default::default()
                }]
            },
        }),
        ..Default::default()
    }
}
