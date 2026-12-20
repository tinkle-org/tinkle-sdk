use super::*;
use tokio::{
    sync::{mpsc, oneshot},
    time::{sleep, timeout, Duration},
};

// Drive actual socket installation/notification/retirement without a Help read or push registration.
#[tokio::test]
async fn startup_hint_ttl_and_reconnect_use_only_the_current_owners_durable_body() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.sqlite");
    let open = || {
        Client::new_sqlite(
            support::config(addr),
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let (peers, mut connected) = mpsc::channel(2);
    let (asks, mut requests) = mpsc::channel(8);
    let listener_task = tokio::spawn(async move {
        for serial in 0..3 {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let asks = asks.clone();
            let host = support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |req, _| {
                    let asks = asks.clone();
                    async move {
                        let bytes = match req.method.as_str() {
                            methods::helpservice::GET_CONFIG => p::GetConfigResponse {
                                expires: if serial == 0 { 300 } else { 1 },
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            methods::helpservice::GET_APP_CONFIG => {
                                let hash = p::GetAppConfigRequest::decode(req.payload.as_slice())
                                    .unwrap()
                                    .hash;
                                let (tx, rx) = oneshot::channel::<p::GetAppConfigResponse>();
                                asks.send((hash, tx)).await.unwrap();
                                rx.await.unwrap_or_default().encode_to_vec()
                            }
                            methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                            _ => vec![],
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
            .unwrap();
            peers.send(host).await.unwrap();
        }
    });
    let wait_fresh = |client: Client| async move {
        timeout(Duration::from_secs(3), async {
            loop {
                if let Some(s) = client.cloud_config(42).await.unwrap() {
                    if s.fresh {
                        assert_eq!(s.enabled_features, 1);
                        return;
                    }
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    };
    let first = open();
    first.set_principal_user_id(42).await;
    first.connect().await.unwrap();
    first.start_foreground_sync().await.unwrap();
    let host = connected.recv().await.unwrap();
    let (hash, reply) = timeout(Duration::from_secs(3), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hash, None);
    assert!(first.cloud_config(42).await.unwrap().is_none());
    let body = p::GetAppConfigResponse {
        hash: 0,
        config: Some(p::AppConfigData {
            features: vec![p::FeatureFlag {
                name: "fixture".into(),
                enabled: true,
                ..Default::default()
            }],
            settings: vec![],
        }),
    };
    reply.send(body.clone()).unwrap();
    wait_fresh(first.clone()).await;
    host.host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.ConfigurationChanged".into(),
                value: vec![],
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    let (hash, reply) = timeout(Duration::from_secs(3), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hash, Some(0));
    assert!(!first.cloud_config(42).await.unwrap().unwrap().fresh);
    reply
        .send(p::GetAppConfigResponse {
            hash: 1,
            config: None,
        })
        .unwrap();
    let (hash, reply) = timeout(Duration::from_secs(5), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hash, None);
    assert!(!first.cloud_config(42).await.unwrap().unwrap().fresh);
    reply.send(body).unwrap();
    wait_fresh(first.clone()).await;
    first.reconnect().await.unwrap();
    let replacement = connected.recv().await.unwrap();
    let (hash, reply) = timeout(Duration::from_secs(3), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hash, Some(0));
    assert!(!first.cloud_config(42).await.unwrap().unwrap().fresh);
    reply.send(Default::default()).unwrap();
    wait_fresh(first.clone()).await;
    first.close().await;
    replacement.close().await;
    host.close().await;
    drop(first);
    let second = open();
    second.set_principal_user_id(42).await;
    assert!(!second.cloud_config(42).await.unwrap().unwrap().fresh);
    second.connect().await.unwrap();
    second.start_foreground_sync().await.unwrap();
    let host = connected.recv().await.unwrap();
    let (hash, reply) = timeout(Duration::from_secs(3), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hash, Some(0));
    reply.send(Default::default()).unwrap();
    wait_fresh(second.clone()).await;
    let (hash, reply) = timeout(Duration::from_secs(3), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hash, Some(0));
    second.set_principal_user_id(43).await;
    let _ = reply.send(Default::default());
    assert!(second.cloud_config(42).await.is_err());
    second.set_principal_user_id(42).await;
    assert!(second.cloud_config(42).await.unwrap().is_none());
    second.close().await;
    host.close().await;
    listener_task.await.unwrap();
}
