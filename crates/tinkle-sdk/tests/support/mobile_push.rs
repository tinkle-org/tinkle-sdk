use super::*;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tinkle_sdk::{
    mobile_push::{Hint, PushPlatform},
    TinkleError,
};

#[derive(Default)]
struct Platform {
    grant: Mutex<Option<f64>>,
    device: Mutex<Option<Vec<u8>>>,
    dispatched: tokio::sync::Notify,
    release: tokio::sync::Notify,
    refusal: Mutex<Option<syntra_core::ErrorCode>>,
}
#[async_trait::async_trait]
impl PushPlatform for Platform {
    async fn consent(&self, owner: i64) -> Result<Option<f64>, TinkleError> {
        Ok(if owner == 42 {
            *self.grant.lock().unwrap()
        } else {
            None
        })
    }
    fn token(&self, owner: i64) -> Result<Option<Vec<u8>>, TinkleError> {
        assert_eq!(owner, 42);
        Ok(self.device.lock().unwrap().clone())
    }
    fn store_token(&self, owner: i64, t: Option<Vec<u8>>) -> Result<(), TinkleError> {
        assert_eq!(owner, 42);
        *self.device.lock().unwrap() = t;
        Ok(())
    }
}

#[tokio::test]
async fn mobile_push_cold_receipt_requires_live_access_and_unchanged_consent() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let platform = Arc::new(Platform::default());
    let remote = platform.clone();
    let revoke = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let toggle = revoke.clone();
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts = reads.clone();
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let remote = remote.clone();
                let toggle = toggle.clone();
                let attempts = attempts.clone();
                async move {
                    let bytes = match req.method.as_str() {
                        methods::messagesservice::GET_DIALOGS => {
                            attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            let r = p::GetDialogsRequest::decode(req.payload.as_slice()).unwrap();
                            if let Some(cursor) = r.cursor {
                                assert_eq!(cursor, "next");
                                if toggle.load(std::sync::atomic::Ordering::SeqCst) {
                                    *remote.grant.lock().unwrap() = None;
                                }
                                p::GetDialogsResponse {
                                    dialogs: vec![p::Dialog {
                                        target: target(),
                                        ..Default::default()
                                    }],
                                    chats: vec![p::Chat {
                                        chat_id: 42,
                                        title: "From gateway".into(),
                                        chat_type: p::ChatType::Channel as i32,
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                }
                                .encode_to_vec()
                            } else {
                                p::GetDialogsResponse {
                                    next_cursor: Some("next".into()),
                                    ..Default::default()
                                }
                                .encode_to_vec()
                            }
                        }
                        methods::accountservice::REGISTER_PUSH => {
                            let r = p::RegisterPushRequest::decode(req.payload.as_slice()).unwrap();
                            assert!(
                                r.token == "ab01"
                                    && r.r#type == 1
                                    && remote.device.lock().unwrap().as_deref() == Some(&[0xab, 1])
                            );
                            if r.lang_code == "late" {
                                *remote.grant.lock().unwrap() = None;
                            }
                            if r.lang_code == "held" {
                                remote.dispatched.notify_one();
                                remote.release.notified().await;
                            }
                            p::RegisterPushResponse {
                                device: (r.lang_code != "missing").then(|| p::PushDevice {
                                    token: if r.lang_code == "wrong" {
                                        "00".into()
                                    } else {
                                        r.token
                                    },
                                    r#type: if r.lang_code == "kind" { 3 } else { r.r#type },
                                    lang_code: if r.lang_code == "language" {
                                        "fr".into()
                                    } else {
                                        r.lang_code
                                    },
                                    registered_at: None,
                                }),
                            }
                            .encode_to_vec()
                        }
                        methods::accountservice::UNREGISTER_PUSH => {
                            let r =
                                p::UnregisterPushRequest::decode(req.payload.as_slice()).unwrap();
                            assert!(matches!(r.token.as_str(), "00" | "ab01"));
                            p::UnregisterPushResponse {
                                removed: !toggle.load(std::sync::atomic::Ordering::SeqCst),
                            }
                            .encode_to_vec()
                        }
                        methods::messagesservice::GET_HISTORY
                        | methods::messagesservice::GET_MESSAGES
                        | methods::messagesservice::LIST_MESSAGE_CHANGES
                        | methods::accountservice::GET_SESSIONS => vec![],
                        _ => panic!("unexpected push RPC"),
                    };
                    let outcome = if matches!(
                        req.method.as_str(),
                        methods::accountservice::REGISTER_PUSH
                            | methods::accountservice::UNREGISTER_PUSH
                    ) {
                        remote.refusal.lock().unwrap().take()
                    } else {
                        None
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(match outcome {
                                Some(code) => {
                                    rpc_result::Outcome::Error(syntra_core::proto::RpcError {
                                        code: code as i32,
                                        message: "unconfirmed".into(),
                                    })
                                }
                                None => rpc_result::Outcome::Payload(bytes),
                            }),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    });
    let cold = Client::new_sqlite(
        cfg.clone(),
        support::source(),
        Arc::new(tinkle_sdk::Storage::open_in_memory().unwrap()),
    );
    let dir = tempfile::tempdir().unwrap();
    let c = Client::new_sqlite(
        cfg,
        support::source(),
        Arc::new(tinkle_sdk::Storage::open(dir.path().join("push.db").to_str().unwrap()).unwrap()),
    );
    let payload =
        br#"{"v":1,"account_id":"42","target_id":"42","target_kind":"room","title":"Ignored"}"#;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let os = platform.as_ref();
    assert!(Hint::capture(&cold, payload, now, None, os)
        .await
        .unwrap()
        .is_none());
    *platform.grant.lock().unwrap() = Some(now - 100000.);
    for invalid in [
        r#"{"account_id":"42","target_id":42,"target_kind":"room","targetKind":"user"}"#,
        r#"{"account_id":"42","target_id":42,"target_kind":"room","message_ids":[-1]}"#,
        r#"{"account_id":"42","target_id":42,"target_kind":"room","message_ids":[1,1]}"#,
        r#"{"account_id":"42","target_id":42,"target_kind":"unknown"}"#,
        r#"{"account_id":"42","target_id":42,"target_kind":"room","event_id":""}"#,
    ] {
        assert!(Hint::capture(&cold, invalid.as_bytes(), now, None, os)
            .await
            .unwrap()
            .is_none());
    }
    for date in [now - 86401., now + 100., f64::NAN] {
        assert!(Hint::capture(&cold, payload, date, None, os)
            .await
            .unwrap()
            .is_none());
    }
    assert!(Hint::capture(&cold, payload, now, Some(43), os)
        .await
        .unwrap()
        .is_none());
    let hint = Hint::capture(&cold, payload, now, None, os)
        .await
        .unwrap()
        .unwrap();
    cold.set_principal_user_id(42).await;
    assert!(cold.mobile_open(42, &hint, os).await.is_err()); // a plausible ID without Returning is not a login
    push_enrollment::restore(&c, &support::trust(), 42).await;
    let host = server.await.unwrap();
    let mut foreign_trust = support::trust();
    foreign_trust.scope.push_str("-other");
    let foreign = Client::new(
        c.config().clone(),
        TrustSource::Bootstrap(foreign_trust),
        InMemoryCursorStore::new(),
    );
    let foreign_hint = Hint::capture(&foreign, payload, now, None, os)
        .await
        .unwrap()
        .unwrap();
    assert!(c
        .mobile_open(42, &foreign_hint, os)
        .await
        .unwrap()
        .is_none());
    assert!(!c
        .mobile_wake(42, &foreign_hint, os, Duration::from_secs(1))
        .await
        .unwrap());
    assert!(!c
        .mobile_wake(43, &hint, os, Duration::from_secs(1))
        .await
        .unwrap());
    assert!(c.mobile_open(42, &hint, os).await.unwrap().is_none());
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    c.load_dialogs(p::GetDialogsRequest {
        cursor: Some("next".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let r = c.mobile_open(42, &hint, os).await.unwrap().unwrap();
    assert_eq!(
        (r.kind.as_str(), r.title.as_str(), r.id.as_str()),
        ("channel", "From gateway", "room:42")
    );
    assert!(!c
        .mobile_wake(42, &hint, os, Duration::from_secs(4))
        .await
        .unwrap());
    let missing = Hint::capture(
        &c,
        br#"{"account_id":"42","target_kind":"room","target_id":"99"}"#,
        now,
        Some(42),
        os,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(c.mobile_open(42, &missing, os).await.unwrap().is_none());
    let wrong = Hint::capture(
        &c,
        br#"{"v":1,"account_id":"42","target_kind":"user","target_id":"42"}"#,
        now,
        Some(42),
        os,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(c.mobile_open(42, &wrong, os).await.unwrap().is_none());
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    *platform.grant.lock().unwrap() = Some(now - 2.);
    assert!(c.mobile_open(42, &hint, os).await.unwrap().is_none()); // replacement consent isn't the original receipt
    *platform.grant.lock().unwrap() = Some(now - 100000.);
    *platform.device.lock().unwrap() = Some(vec![0]);
    c.mobile_apns(42, Some(vec![0xab, 1]), "en".into(), os)
        .await
        .unwrap();
    {
        let mut attempt = Box::pin(c.mobile_apns(42, Some(vec![0xab, 1]), "held".into(), os));
        tokio::select! {
            entered = tokio::time::timeout(Duration::from_secs(3), platform.dispatched.notified()) => entered.unwrap(),
            _ = &mut attempt => panic!("registration completed before reply"),
        }
        assert!(matches!(
            c.mobile_apns(42, None, String::new(), os).await,
            Err(TinkleError::SecureStore)
        ));
    }
    platform.release.notify_one();
    assert_eq!(os.token(42).unwrap(), Some(vec![0xab, 1]));
    revoke.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(c.mobile_apns(42, None, String::new(), os).await.is_err());
    assert_eq!(os.token(42).unwrap(), Some(vec![0xab, 1]));
    revoke.store(false, std::sync::atomic::Ordering::SeqCst);
    *platform.refusal.lock().unwrap() = Some(syntra_core::ErrorCode::NotFound);
    assert_eq!(
        c.mobile_apns(42, None, String::new(), os)
            .await
            .unwrap_err()
            .code(),
        syntra_core::ErrorCode::NotFound
    );
    assert_eq!(os.token(42).unwrap(), Some(vec![0xab, 1]));
    for language in ["missing", "wrong", "kind", "language", "late"] {
        let error = c
            .mobile_apns(42, Some(vec![0xab, 1]), language.into(), os)
            .await
            .unwrap_err();
        if language == "late" {
            assert!(matches!(error, TinkleError::SignedOut));
            assert!(platform.grant.lock().unwrap().is_none());
        } else {
            assert!(matches!(error, TinkleError::Codec(_)));
        }
        assert_eq!(os.token(42).unwrap(), Some(vec![0xab, 1]));
    }
    assert!(c.mobile_open(42, &hint, os).await.unwrap().is_none());
    assert!(c
        .mobile_apns(42, Some(vec![1]), "en".into(), os)
        .await
        .is_err());
    c.mobile_apns(42, None, String::new(), os).await.unwrap();
    assert!(platform.device.lock().unwrap().is_none());
    *platform.grant.lock().unwrap() = Some(now - 100000.);
    let warm = Hint::capture(&c, payload, now, Some(42), os)
        .await
        .unwrap()
        .unwrap();
    c.sqlite_storage()
        .unwrap()
        .clear_principal("user:42")
        .unwrap();
    assert!(c.mobile_open(42, &hint, os).await.unwrap().is_none());
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Permission denial withdraws the live generation, not just this call.
    *platform.refusal.lock().unwrap() = Some(syntra_core::ErrorCode::PermissionDenied);
    assert_eq!(
        c.mobile_apns(42, Some(vec![0xab, 1]), "en".into(), os)
            .await
            .unwrap_err()
            .code(),
        syntra_core::ErrorCode::PermissionDenied
    );
    assert_eq!(os.token(42).unwrap(), Some(vec![0xab, 1]));
    assert!(c.check_push_owner(42).await.is_err());
    assert!(!matches!(c.mobile_open(42, &warm, os).await, Ok(Some(_))));
    c.set_principal_user_id(43).await;
    c.set_principal_user_id(42).await;
    assert!(c.mobile_open(42, &warm, os).await.unwrap().is_none());
    c.close().await;
    host.close().await;
}
