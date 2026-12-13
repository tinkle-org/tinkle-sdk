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
                async move {
                    let bytes = match req.method.as_str() {
                        methods::messagesservice::GET_DIALOGS => {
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
                            vec![]
                        }
                        methods::accountservice::UNREGISTER_PUSH => {
                            let r =
                                p::UnregisterPushRequest::decode(req.payload.as_slice()).unwrap();
                            assert!(matches!(r.token.as_str(), "00" | "ab01"));
                            vec![]
                        }
                        methods::messagesservice::GET_HISTORY
                        | methods::messagesservice::GET_MESSAGES
                        | methods::messagesservice::LIST_MESSAGE_CHANGES
                        | methods::accountservice::GET_SESSIONS => vec![],
                        _ => panic!("unexpected push RPC"),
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
    let r = c.mobile_open(42, &hint, os).await.unwrap().unwrap();
    assert_eq!(
        (r.kind.as_str(), r.title.as_str(), r.id.as_str()),
        ("channel", "From gateway", "room:42")
    );
    assert!(c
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
    *platform.grant.lock().unwrap() = Some(now - 2.);
    assert!(c.mobile_open(42, &hint, os).await.unwrap().is_none()); // replacement consent isn't the original receipt
    *platform.grant.lock().unwrap() = Some(now - 100000.);
    *platform.device.lock().unwrap() = Some(vec![0]);
    c.mobile_apns(42, Some(vec![0xab, 1]), "en".into(), os)
        .await
        .unwrap();
    revoke.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(c.mobile_open(42, &hint, os).await.unwrap().is_none()); // revoked on final dialog page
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
    c.set_principal_user_id(43).await;
    c.set_principal_user_id(42).await;
    assert!(c.mobile_open(42, &warm, os).await.unwrap().is_none());
    c.close().await;
    host.close().await;
}
