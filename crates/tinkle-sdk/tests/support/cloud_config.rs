use super::*;
use tokio::{
    sync::{mpsc, oneshot},
    time::{sleep, timeout, Duration},
};

#[tokio::test]
async fn boost_inventory_follows_owner_hints_and_expires_offline() {
    use p::{room_query_target::Room, update::Change};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tinkle_sdk::chats::{BoostInventoryState::*, BoostRoom};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inventory.sqlite");
    let open = || {
        Client::new_sqlite(
            support::config(addr),
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let client = open();
    client.set_principal_user_id(42).await;
    let (tx, mut requests) = mpsc::channel(8);
    let accept = async {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            async move {
                let bytes = match r.method.as_str() {
                    methods::paymentsservice::GET_MY_ENTITLEMENTS
                    | methods::boostsservice::GET_MY_BOOSTS => {
                        assert!(r.payload.is_empty());
                        let (send, reply) = oneshot::channel::<Vec<u8>>();
                        tx.send((r.method, send)).await.unwrap();
                        reply.await.unwrap_or_default()
                    }
                    methods::helpservice::GET_CONFIG => p::GetConfigResponse {
                        expires: 300,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                    methods::helpservice::GET_APP_CONFIG => p::GetAppConfigResponse {
                        hash: 1,
                        config: Some(Default::default()),
                    }
                    .encode_to_vec(),
                    methods::boostsservice::GET_BOOST_CONFIGURATION => {
                        p::GetBoostConfigurationResponse {
                            extra_shared_pins: 2,
                        }
                        .encode_to_vec()
                    }
                    other if other.starts_with("/tinkle.v1.BoostsService/") => {
                        panic!("unexpected assignment or room read: {other}")
                    }
                    _ => vec![],
                };
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(rpc_result::Outcome::Payload(bytes)),
                    })),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap()
    };
    let (connected, host) = tokio::join!(client.connect(), accept);
    connected.unwrap();
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let initial = changes.next().await.unwrap().unwrap();
    assert_eq!(client.local_boost_inventory().await.unwrap().state, Unknown);
    assert!(requests.is_empty());
    let wait = Duration::from_secs(6);
    let mut next = async |expected: &str| {
        let (method, send) = timeout(wait, requests.recv()).await.unwrap().unwrap();
        assert_eq!(method, expected);
        send
    };
    let coverage = |revision, until: Option<i64>| {
        p::GetMyEntitlementsResponse {
            entitlements: Some(p::MyEntitlements {
                revision,
                environment: p::PaymentEnvironment::Lab as i32,
                premium_until: until,
                billing_sources: until
                    .into_iter()
                    .map(|end| p::PremiumBillingSource {
                        billing_source_id: "source".into(),
                        product_id: "product".into(),
                        origin: p::PaymentOrigin::Apple as i32,
                        state: p::PremiumSourceState::Covered as i32,
                        covered_until: Some(end),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec()
    };
    let inventory = |revision, slot| {
        p::GetMyBoostsResponse {
            my_boosts: Some(p::MyBoosts { revision, slot }),
        }
        .encode_to_vec()
    };
    let hint = |revision| {
        host.host.notify(
            prost_types::Any {
                type_url: tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.into(),
                value: p::Update {
                    change: Some(Change::MyBoostsChanged(p::MyBoostsChanged { revision })),
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        )
    };
    let observe = async |expected| {
        timeout(wait, async {
            loop {
                let rev = changes.next().await.unwrap().unwrap();
                if let Ok(row) = client.local_boost_inventory().await {
                    if row.revision == rev.revision && row.state == expected {
                        return rev.revision;
                    }
                }
            }
        })
        .await
        .unwrap()
    };
    let entitlement = methods::paymentsservice::GET_MY_ENTITLEMENTS;
    let mine = methods::boostsservice::GET_MY_BOOSTS;
    client.start_foreground_sync().await.unwrap();
    next(entitlement).await.send(coverage(1, None)).unwrap();
    next(mine).await.send(inventory(7, None)).unwrap();
    assert!(observe(Ineligible { owner_revision: 7 }).await > initial.revision);
    hint(8).await.unwrap();
    next(entitlement)
        .await
        .send(coverage(2, Some(4_000_000_000)))
        .unwrap();
    let held = next(mine).await;
    observe(Unknown).await;
    hint(9).await.unwrap();
    let fresh = next(entitlement).await;
    let _ = held.send(inventory(
        8,
        Some(p::BoostSlot {
            expires_at: 4_000_000_000,
            target: None,
        }),
    ));
    assert_eq!(client.local_boost_inventory().await.unwrap().state, Unknown);
    let expires_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        + 4;
    fresh.send(coverage(3, Some(expires_at))).unwrap();
    let mut slot = p::BoostSlot {
        expires_at,
        target: None,
    };
    next(mine).await.send(inventory(9, Some(slot))).unwrap();
    observe(Available {
        owner_revision: 9,
        expires_at,
    })
    .await;
    hint(10).await.unwrap();
    next(entitlement)
        .await
        .send(coverage(3, Some(expires_at)))
        .unwrap();
    slot.target = Some(p::RoomQueryTarget {
        room: Some(Room::ChannelId(i64::MAX)),
    });
    next(mine).await.send(inventory(10, Some(slot))).unwrap();
    let state = Assigned {
        owner_revision: 10,
        expires_at,
        room: BoostRoom::Channel(i64::MAX),
    };
    observe(state).await;
    changes.stop();
    client.close().await;
    host.close().await;
    drop(client);
    let offline = open();
    offline.set_principal_user_id(42).await;
    let changes = offline.subscribe_chat_revisions(42).await.unwrap();
    let initial = changes.next().await.unwrap().unwrap();
    assert_eq!(offline.local_boost_inventory().await.unwrap().state, state);
    let expired = timeout(wait, changes.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(expired.revision > initial.revision);
    assert_eq!(
        offline.local_boost_inventory().await.unwrap().state,
        Unknown
    );
    assert!(!offline.is_connected().await);
    offline.close().await;
}

#[tokio::test]
async fn boost_policy_is_observed_after_commit_and_reopens_without_retrieval() {
    use tinkle_sdk::TinkleError;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("policy.sqlite");
    let open = || {
        Client::new_sqlite(
            support::config(addr),
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let client = open();
    client.set_principal_user_id(42).await;
    let (requests, mut policies) = mpsc::channel(4);
    let accept = async {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let requests = requests.clone();
                async move {
                    let bytes = match req.method.as_str() {
                        methods::helpservice::GET_CONFIG => p::GetConfigResponse {
                            expires: 300,
                            ..Default::default()
                        }
                        .encode_to_vec(),
                        methods::helpservice::GET_APP_CONFIG => p::GetAppConfigResponse {
                            hash: 1,
                            config: Some(Default::default()),
                        }
                        .encode_to_vec(),
                        methods::boostsservice::GET_BOOST_CONFIGURATION => {
                            assert!(req.payload.is_empty());
                            let (tx, rx) = oneshot::channel::<u32>();
                            requests.send(tx).await.unwrap();
                            p::GetBoostConfigurationResponse {
                                extra_shared_pins: rx.await.unwrap_or_default(),
                            }
                            .encode_to_vec()
                        }
                        methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                .unwrap()
                                .sequence,
                        }
                        .encode_to_vec(),
                        other if other.starts_with("/tinkle.v1.BoostsService/") => {
                            panic!("unexpected policy request: {other}")
                        }
                        // Session review and ordinary foreground discovery are independent.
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
        .unwrap()
    };
    let (connected, host) = tokio::join!(client.connect(), accept);
    connected.unwrap();
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let detached = client.subscribe_chat_revisions(42).await.unwrap();
    let initial = changes.next().await.unwrap().unwrap();
    assert_eq!(detached.next().await.unwrap(), Some(initial));
    detached.stop();
    let unknown = client.local_boost_policy().await.unwrap();
    assert_eq!(unknown.revision, initial.revision);
    assert_eq!(unknown.extra_shared_pins, None);
    assert!(policies.is_empty());
    client.start_foreground_sync().await.unwrap();
    let wait = Duration::from_secs(4);
    let first = timeout(wait, policies.recv()).await.unwrap().unwrap();
    // Dialog discovery can advance the shared chat revision even with the
    // policy reply held. Retry only a rejected snapshot, never a wrong value.
    let pending_policy = async || {
        timeout(wait, async {
            loop {
                match client.local_boost_policy().await {
                    Err(TinkleError::Sync(reason)) if reason == "read scope changed" => {
                        changes.next().await.unwrap().unwrap();
                    }
                    result => return result.unwrap().extra_shared_pins,
                }
            }
        })
        .await
        .unwrap()
    };
    assert_eq!(pending_policy().await, None);
    assert!(policies.is_empty());
    first.send(2).unwrap();
    let observed = async |expected| {
        timeout(wait, async {
            loop {
                let revision = changes.next().await.unwrap().unwrap().revision;
                let local = match client.local_boost_policy().await {
                    Err(TinkleError::Sync(reason)) if reason == "read scope changed" => continue,
                    result => result.unwrap(),
                };
                if local.revision == revision && local.extra_shared_pins == expected {
                    return local;
                }
            }
        })
        .await
        .unwrap()
    };
    let known = observed(Some(2)).await;
    assert!(known.revision > initial.revision);
    assert!(detached.next().await.unwrap().is_none());
    assert!(policies.is_empty());
    let invalidate = || {
        host.host.notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.ConfigurationChanged".into(),
                value: vec![],
            }
            .encode_to_vec(),
        )
    };
    invalidate().await.unwrap();
    let held = timeout(wait, policies.recv()).await.unwrap().unwrap();
    let withdrawn = observed(None).await;
    assert!(withdrawn.revision > known.revision);
    invalidate().await.unwrap();
    let next = timeout(wait, policies.recv()).await.unwrap().unwrap();
    let _ = held.send(4);
    assert_eq!(pending_policy().await, None);
    next.send(5).unwrap();
    let latest = observed(Some(5)).await;
    changes.stop();
    client.close().await;
    host.close().await;
    drop(client);
    let offline = open();
    offline.set_principal_user_id(42).await;
    let read = offline.local_boost_policy().await.unwrap();
    assert_eq!(read.extra_shared_pins, latest.extra_shared_pins);
    let observer = offline.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(
        observer.next().await.unwrap().unwrap().revision,
        read.revision
    );
    offline.set_principal_user_id(43).await;
    assert!(offline.local_boost_policy().await.is_err());
    assert!(observer.next().await.unwrap().is_none());
    offline.set_principal_user_id(42).await;
    assert_eq!(
        offline
            .local_boost_policy()
            .await
            .unwrap()
            .extra_shared_pins,
        None
    );
    assert!(timeout(Duration::from_millis(40), listener.accept())
        .await
        .is_err());
    offline.close().await;
}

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
