use super::*;
use tokio::{
    sync::{mpsc, oneshot},
    time::{sleep, timeout, Duration},
};

#[tokio::test]
async fn help_reference_is_maintained_without_readers_and_withdrawn_after_revalidation() {
    use methods::helpservice as h;
    use std::sync::atomic::{AtomicBool, Ordering};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("help.sqlite");
    let open = || {
        let mut config = support::config(addr);
        config.client_info = tinkle_sdk::ClientInfo::new(
            "test".into(),
            "iOS".into(),
            "1".into(),
            "1".into(),
            "1".into(),
            tinkle_sdk::ClientOptions {
                accept_language: "en-US,zh".into(),
                ..Default::default()
            },
        )
        .unwrap();
        Client::new_sqlite(
            config,
            returning(),
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let client = open();
    client.set_principal_user_id(42).await;
    let hits = Arc::new(Mutex::new(Vec::new()));
    let withdraw = Arc::new(AtomicBool::new(false));
    let refuse = Arc::new(AtomicBool::new(false));
    let accept = async {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let hits = hits.clone();
        let withdraw = withdraw.clone();
        let refuse = refuse.clone();
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let denied = withdraw.load(Ordering::SeqCst);
            let permission_lost = refuse.load(Ordering::SeqCst);
            if r.method.starts_with("/tinkle.v1.HelpService/") {
                hits.lock().unwrap().push(r.method.clone())
            }
            async move {
                let input = r.payload.as_slice();
                let bytes = match r.method.as_str() {
                    h::GET_CONFIG => p::GetConfigResponse {
                        expires: 300,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                    h::GET_APP_CONFIG => {
                        let req = p::GetAppConfigRequest::decode(input).unwrap();
                        assert_eq!(req.hash, denied.then_some(0));
                        p::GetAppConfigResponse {
                            hash: 0,
                            config: (!denied).then(|| p::AppConfigData {
                                features: vec![p::FeatureFlag {
                                    name: "dark_mode".into(),
                                    enabled: false,
                                    value: "not exposed".into(),
                                }],
                                settings: vec![p::AppSetting {
                                    key: "default_language".into(),
                                    value: "en".into(),
                                }],
                            }),
                        }
                        .encode_to_vec()
                    }
                    h::GET_UPDATE_INFO => {
                        assert_eq!(
                            p::GetUpdateInfoRequest::decode(input).unwrap().source,
                            "ios"
                        );
                        p::GetUpdateInfoResponse {
                            version: "2.0.0".into(),
                            url: if denied {
                                "https://bad@store.invalid"
                            } else {
                                "https://store.invalid"
                            }
                            .into(),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                    h::GET_SUPPORT => {
                        assert!(input.is_empty());
                        if denied {
                            vec![0xff]
                        } else {
                            p::GetSupportResponse {
                                url: "https://help.invalid".into(),
                                email: "contact@help.invalid".into(),
                                phone: String::new(),
                            }
                            .encode_to_vec()
                        }
                    }
                    h::GET_INVITE_TEXT => {
                        assert!(input.is_empty());
                        p::GetInviteTextResponse {
                            message: if denied { "" } else { "Join us" }.into(),
                        }
                        .encode_to_vec()
                    }
                    h::GET_TERMS_OF_SERVICE_UPDATE => {
                        assert!(input.is_empty());
                        p::GetTermsOfServiceUpdateResponse {
                            pending: (!denied).then(|| p::TermsOfService {
                                id: "v1".into(),
                                url: "https://terms.invalid".into(),
                                effective_date: "2026-02-20T12:00:00.000Z".into(),
                            }),
                        }
                        .encode_to_vec()
                    }
                    h::GET_COUNTRY_LIST => {
                        let req = p::GetCountryListRequest::decode(input).unwrap();
                        assert!(
                            req.hash.is_none() && matches!(req.lang_code.as_str(), "en" | "zh")
                        );
                        let c = p::Country {
                            iso2: "GB".into(),
                            name: req.lang_code.clone(),
                            phone_code: "+44".into(),
                            ..Default::default()
                        };
                        let countries = if denied && req.lang_code == "en" {
                            vec![c.clone(), c]
                        } else {
                            vec![c]
                        };
                        p::GetCountryListResponse {
                            countries,
                            text_direction: "ltr".into(),
                            hash: 0,
                        }
                        .encode_to_vec()
                    }
                    h::GET_TIMEZONE_LIST => {
                        let req = p::GetTimezoneListRequest::decode(input).unwrap();
                        assert!(
                            req.hash.is_none() && matches!(req.lang_code.as_str(), "en" | "zh")
                        );
                        p::GetTimezoneListResponse {
                            timezones: vec![p::Timezone {
                                id: "Europe/London".into(),
                                country: "GB".into(),
                                name: req.lang_code,
                            }],
                            text_direction: "ltr".into(),
                            hash: 0,
                        }
                        .encode_to_vec()
                    }
                    other if other.starts_with("/tinkle.v1.HelpService/") => {
                        panic!("unexpected Help request")
                    }
                    _ => vec![],
                };
                let outcome = if (denied && r.method == h::GET_UPDATE_INFO)
                    || (permission_lost && r.method == h::GET_INVITE_TEXT)
                {
                    rpc_result::Outcome::Error(syntra_core::proto::RpcError {
                        code: if r.method == h::GET_INVITE_TEXT {
                            syntra_core::ErrorCode::PermissionDenied
                        } else {
                            syntra_core::ErrorCode::Unavailable
                        } as i32,
                        message: String::new(),
                    })
                } else {
                    rpc_result::Outcome::Payload(bytes)
                };
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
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
    let a = client.subscribe_help_revisions(42).await.unwrap();
    let b = client.subscribe_help_revisions(42).await.unwrap();
    assert_eq!(a.next().await.unwrap(), Some(0));
    assert_eq!(b.next().await.unwrap(), Some(0));
    assert!(client.local_help(42, "en").await.unwrap().terms.is_none());
    assert!(client.local_help(43, "en").await.is_err());
    assert!(hits.lock().unwrap().is_empty());
    assert!(timeout(Duration::from_millis(20), b.next()).await.is_err());
    a.stop();
    assert_eq!(a.next().await.unwrap(), None);
    client.start_foreground_sync().await.unwrap();
    timeout(Duration::from_secs(6), async {
        loop {
            b.next().await.unwrap().unwrap();
            if client
                .local_help(42, "zh-Hant")
                .await
                .unwrap()
                .countries
                .is_some()
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    let before = hits.lock().unwrap().clone();
    assert_eq!(before.len(), 10);
    let row = client.local_help(42, "en").await.unwrap();
    let config = row.configuration.unwrap();
    assert!(config.fresh && config.dark_mode == Some(false) && config.new_onboarding.is_none());
    assert_eq!(config.default_language.as_deref(), Some("en"));
    assert_eq!(row.update.unwrap().version, "2.0.0");
    assert!(row.support.unwrap().phone.is_none());
    assert_eq!(row.invitation.as_deref(), Some("Join us"));
    assert_eq!(row.terms.unwrap().pending.unwrap().id, "v1");
    assert_eq!(row.countries.unwrap()[0].name, "en");
    assert_eq!(row.timezones.unwrap()[0].id, "Europe/London");
    assert_eq!(
        client
            .local_help(42, "zh")
            .await
            .unwrap()
            .countries
            .unwrap()[0]
            .name,
        "zh"
    );
    assert_eq!(*hits.lock().unwrap(), before);
    withdraw.store(true, Ordering::SeqCst);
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
    timeout(Duration::from_secs(6), async {
        loop {
            b.next().await.unwrap().unwrap();
            let row = client.local_help(42, "en").await.unwrap();
            if row.terms.is_some_and(|t| t.pending.is_none()) {
                assert!(
                    row.update.is_none()
                        && row.invitation.is_none()
                        && row.countries.is_none()
                        && row.support.is_none()
                );
                break;
            }
        }
    })
    .await
    .unwrap();
    // Permission denial withdraws the session, not just one directory field.
    refuse.store(true, Ordering::SeqCst);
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
    timeout(Duration::from_secs(6), async {
        while b.next().await.unwrap().is_some() {}
    })
    .await
    .unwrap();
    assert!(client.local_help(42, "en").await.is_err());
    assert!(client.subscribe_help_revisions(42).await.is_err());
    b.stop();
    client.close().await;
    host.close().await;
    let restarted = open();
    restarted.set_principal_user_id(42).await;
    let row = restarted.local_help(42, "zh").await.unwrap();
    assert!(!row.configuration.unwrap().fresh && row.terms.unwrap().pending.is_none());
    assert_eq!(row.countries.unwrap()[0].name, "zh");
    let old = restarted.subscribe_help_revisions(42).await.unwrap();
    old.next().await.unwrap().unwrap();
    restarted.set_principal_user_id(43).await;
    assert!(old.next().await.unwrap().is_none());
    assert!(restarted.local_help(42, "zh").await.is_err());
    restarted.set_principal_user_id(42).await;
    assert!(restarted
        .local_help(42, "zh")
        .await
        .unwrap()
        .terms
        .is_none());
}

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
    let revisions = first.subscribe_help_revisions(42).await.unwrap();
    let committed = revisions.next().await.unwrap().unwrap();
    assert!(committed > 0);
    assert!(
        first
            .local_help(42, "en")
            .await
            .unwrap()
            .configuration
            .unwrap()
            .fresh
    );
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
    assert!(
        timeout(Duration::from_secs(2), revisions.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            >= committed
    );
    assert!(
        !first
            .local_help(42, "en")
            .await
            .unwrap()
            .configuration
            .unwrap()
            .fresh
    );
    revisions.stop();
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
    let restored = second.local_help(42, "en").await.unwrap();
    assert!(!restored.configuration.unwrap().fresh && restored.revision >= committed);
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
    let changes = second.subscribe_help_revisions(42).await.unwrap();
    let fresh = changes.next().await.unwrap().unwrap();
    let expired = timeout(Duration::from_secs(3), async {
        loop {
            let revision = changes.next().await.unwrap().unwrap();
            if !second
                .local_help(42, "en")
                .await
                .unwrap()
                .configuration
                .unwrap()
                .fresh
            {
                break revision;
            }
        }
    })
    .await
    .unwrap();
    assert!(expired >= fresh);
    let (hash, reply) = timeout(Duration::from_secs(3), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hash, Some(0));
    assert!(
        !second
            .local_help(42, "en")
            .await
            .unwrap()
            .configuration
            .unwrap()
            .fresh
    );
    second.set_principal_user_id(43).await;
    assert!(timeout(Duration::from_secs(2), changes.next())
        .await
        .unwrap()
        .unwrap()
        .is_none());
    let _ = reply.send(Default::default());
    assert!(second.cloud_config(42).await.is_err());
    second.set_principal_user_id(42).await;
    assert!(second.cloud_config(42).await.unwrap().is_none());
    second.close().await;
    host.close().await;
    listener_task.await.unwrap();
}
