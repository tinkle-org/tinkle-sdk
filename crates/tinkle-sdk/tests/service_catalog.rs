//! Binding coverage, not backend semantics: send every newly exposed request once
//! over an encrypted Returning connection to a recording loopback gateway.
#[path = "support/cloud_config.rs"]
mod cloud_config;
#[path = "support/live_dialog_list.rs"]
mod live_dialog_list;
#[path = "support/local_reads.rs"]
mod local_reads;
#[allow(dead_code)]
mod support;
use prost::Message;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};
use syntra_core::{
    proto::{frame, rpc_result, Frame, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk::{Client, Enrollment, InMemoryCursorStore, TrustSource};
use tinkle_sdk_schema::{
    methods::{self, Route},
    proto as p,
};

struct Keys;
#[cfg(tinkle_async_actions)]
#[path = "support/attachment_sends.rs"]
mod attachment_sends;
#[path = "support/community.rs"]
mod community;
#[path = "support/direct_calls.rs"]
mod direct_calls;
#[path = "support/group_management.rs"]
mod group_management;
#[path = "support/group_membership.rs"]
mod group_membership;
#[path = "support/mobile_push.rs"]
mod mobile_push;
#[path = "support/own_dialog.rs"]
mod own_dialog;
#[path = "support/owner_photos.rs"]
mod owner_photos;
#[path = "support/publications.rs"]
mod publications;
#[path = "support/push_enrollment.rs"]
mod push_enrollment;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, ctx: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        if ctx.epoch == 1 && ctx.handle == [8; 8] {
            Ok(Secret32::new([9; 32]))
        } else {
            Err(secure_channel::Error::Authentication)
        }
    }
}

fn returning() -> TrustSource {
    let status = p::DeviceEnrollmentStatus {
        operation_id: "11111111-1111-4111-8111-111111111111".into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        scope: 1,
        state: 2,
        user_id: 42,
        account_auth_epoch: 1,
        expires_at: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
    };
    TrustSource::Returning {
        trust: support::trust(),
        enrollment: Enrollment::from_active_status([9; 32], &status).unwrap(),
    }
}

fn target() -> Option<p::Target> {
    Some(p::Target {
        kind: Some(p::target::Kind::ChatId(42)),
    })
}

#[tokio::test]
async fn encrypted_call_push_and_response_share_one_scoped_inbox() {
    use std::time::Duration;
    use tinkle_sdk_schema::proto::update::Change;
    let update = |revision| p::Update {
        change: Some(Change::GroupCallParticipantsChanged(
            p::GroupCallParticipantsChanged {
                group_call_id: 17,
                participants_revision: revision,
            },
        )),
    };
    let envelope = |url: &str, revision| {
        prost_types::Any {
            type_url: url.into(),
            value: update(revision).encode_to_vec(),
        }
        .encode_to_vec()
    };
    let url = tinkle_sdk_schema::sync::CALL_UPDATE_URL;
    for (source, owner, mode, allowed) in [
        (returning(), 42, Mode::Returning, true),
        (returning(), 43, Mode::Returning, false),
        (support::source(), 42, Mode::Bootstrap, false),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::new(
            support::config(listener.local_addr().unwrap()),
            source,
            InMemoryCursorStore::new(),
        );
        client.set_principal_user_id(owner).await;
        let server = tokio::spawn(async move {
            let mut security = support::server_security();
            security.mode = mode;
            security.store = Some(Arc::new(Keys));
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |req, _| async move {
                    let bytes = match req.method.as_str() {
                        methods::callsservice::END_CALL => p::EndCallResponse {
                            updates: vec![update(1), update(2), update(2)],
                        }
                        .encode_to_vec(),
                        methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                .unwrap()
                                .sequence,
                        }
                        .encode_to_vec(),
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
                },
            )
            .await
            .unwrap()
        });
        client.connect().await.unwrap();
        let host = server.await.unwrap();
        let cursor = client.target_cursor("target:room:17").await;
        let next = || tokio::time::timeout(Duration::from_secs(2), client.next_event());
        let quiet = || tokio::time::timeout(Duration::from_millis(100), client.next_event());
        host.host
            .notify(envelope("type.googleapis.com/tinkle.v1.Update", 1))
            .await
            .unwrap();
        assert!(quiet().await.is_err());
        host.host
            .notify(envelope(
                "type.tinkle.org/syntra/call-updates/v1/tinkle.v1.Update",
                1,
            ))
            .await
            .unwrap();
        assert!(quiet().await.is_err());
        host.host.notify(envelope(url, 1)).await.unwrap();
        if allowed {
            assert!(matches!(
                next().await.unwrap(),
                Some(tinkle_sdk::SyncEvent::CallsChanged)
            ));
            let response = client
                .calls()
                .end_call(p::EndCallRequest { call_id: 17 })
                .await
                .unwrap();
            assert_eq!(response.updates.len(), 3);
            assert!(matches!(
                next().await.unwrap(),
                Some(tinkle_sdk::SyncEvent::CallsChanged)
            ));
            host.host.notify(envelope(url, 2)).await.unwrap();
            assert!(quiet().await.is_err());
            // A pending call wake cannot escape through the retired manager drain.
            host.host.notify(envelope(url, 3)).await.unwrap();
            client.set_principal_user_id(99).await;
            assert!(!matches!(
                next().await.unwrap(),
                Some(tinkle_sdk::SyncEvent::CallsChanged)
            ));
        } else {
            assert!(quiet().await.is_err());
        }
        assert_eq!(client.target_cursor("target:room:17").await, cursor);
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn encrypted_reconnect_without_push_invalidates_once_for_fresh_visibility() {
    use tokio::time::{timeout, Duration};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::new(
        support::config(listener.local_addr().unwrap()),
        returning(),
        InMemoryCursorStore::new(),
    );
    client.set_principal_user_id(42).await;
    let server = tokio::spawn(async move {
        let mut handles = vec![];
        for generation in 1..=2 {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            handles.push(
                support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |req, _| async move {
                        let bytes = match req.method.as_str() {
                            methods::callsservice::LIST_ACTIVE_CALLS => {
                                p::ListActiveCallsResponse {
                                    calls: if generation == 1 {
                                        vec![p::Call {
                                            call_id: 17,
                                            ..Default::default()
                                        }]
                                    } else {
                                        vec![]
                                    },
                                }
                                .encode_to_vec()
                            }
                            methods::accountservice::GET_SESSIONS => vec![],
                            methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                            _ => panic!("unexpected fixture RPC"),
                        };
                        Frame {
                            version: 1,
                            request_id: 1,
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(rpc_result::Outcome::Payload(bytes)),
                            })),
                        }
                    },
                )
                .await
                .unwrap(),
            );
        }
        handles
    });
    client.connect().await.unwrap();
    assert_eq!(
        client
            .calls()
            .list_active_calls(Default::default())
            .await
            .unwrap()
            .calls
            .len(),
        1
    );
    let quiet = || timeout(Duration::from_millis(300), client.next_event());
    assert!(
        quiet().await.is_err(),
        "first installation is not a replacement"
    );
    timeout(Duration::from_secs(5), client.reconnect())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(2), client.next_event())
            .await
            .unwrap(),
        Some(tinkle_sdk::SyncEvent::CallsChanged)
    ));
    assert!(client
        .calls()
        .list_active_calls(Default::default())
        .await
        .unwrap()
        .calls
        .is_empty());
    client.connect().await.unwrap(); // Already active; neither reads nor idempotent connect rearm.
    assert!(
        quiet().await.is_err(),
        "consuming the wake must not produce another"
    );
    client.close().await;
    for handle in server.await.unwrap() {
        handle.close().await;
    }
}

#[derive(Default)]
struct Store(std::sync::atomic::AtomicUsize);
#[async_trait::async_trait]
impl tinkle_sdk::SecureEnrollmentStore for Store {
    async fn clear(&self) -> Result<(), tinkle_sdk::SecureStoreError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    async fn load_active(
        &self,
    ) -> Result<Option<tinkle_sdk::SecretBlob>, tinkle_sdk::SecureStoreError> {
        Ok(None)
    }
    async fn load_operation(
        &self,
        _: &str,
    ) -> Result<Option<tinkle_sdk::SecretBlob>, tinkle_sdk::SecureStoreError> {
        Ok(None)
    }
    async fn commit(
        &self,
        _: tinkle_sdk::SecureWrite,
        _: &str,
        _: &tinkle_sdk::SecretBlob,
    ) -> Result<(), tinkle_sdk::SecureStoreError> {
        Err(tinkle_sdk::SecureStoreError)
    }
}

#[tokio::test]
async fn deletion_confirmation_and_ambiguity_do_not_issue_logout_or_replay() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tinkle_sdk::DeleteAccountOutcome::*;
    for (expected, owner, drop_waiter, race_logout) in [
        (Deleted, 42, false, false),
        (NotDeleted, 42, false, false),
        (Unconfirmed, 42, false, false),
        (Deleted, 42, true, false),
        (Deleted, 43, false, false),
        (Unconfirmed, 42, false, true),
    ] {
        let raw_first = expected == NotDeleted;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::new(
            support::config(listener.local_addr().unwrap()),
            returning(),
            InMemoryCursorStore::new(),
        );
        client.set_principal_user_id(owner).await;
        let store = Arc::new(Store::default());
        client.bind_enrollment_store(store.clone()).await.unwrap();
        let deletes = Arc::new(AtomicUsize::new(0));
        let logouts = Arc::new(AtomicUsize::new(0));
        let (d, l) = (deletes.clone(), logouts.clone());
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let (started, proceed) = (entered.clone(), release.clone());
        let server = tokio::spawn(async move {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |req, _| {
                    let pause = ((drop_waiter || race_logout)
                        && req.method == methods::accountservice::DELETE_ACCOUNT)
                        || (raw_first && req.method == methods::accountservice::LOGOUT);
                    let (started, proceed) = (started.clone(), proceed.clone());
                    let payload = match req.method.as_str() {
                        methods::accountservice::DELETE_ACCOUNT => {
                            d.fetch_add(1, Ordering::SeqCst);
                            assert!(req.payload.is_empty());
                            match expected {
                                Unconfirmed => vec![0xff],
                                _ => p::DeleteAccountResponse {
                                    deleted: expected == Deleted,
                                }
                                .encode_to_vec(),
                            }
                        }
                        methods::accountservice::LOGOUT => {
                            l.fetch_add(1, Ordering::SeqCst);
                            vec![]
                        }
                        methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                .unwrap()
                                .sequence,
                        }
                        .encode_to_vec(),
                        _ => vec![],
                    };
                    async move {
                        if pause {
                            started.notify_one();
                            proceed.notified().await;
                        }
                        Frame {
                            version: 1,
                            request_id: 1,
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(rpc_result::Outcome::Payload(payload)),
                            })),
                        }
                    }
                },
            )
            .await
            .unwrap()
        });
        client.connect().await.unwrap();
        let host = server.await.unwrap();
        assert!(client
            .call_raw(methods::accountservice::DELETE_ACCOUNT, vec![], 1000)
            .await
            .is_err());
        if owner != 42 {
            assert!(client.account().delete_account().await.is_err());
            assert!(!client.is_signed_out());
            assert_eq!(deletes.load(Ordering::SeqCst), 0);
            client.close().await;
            host.close().await;
            continue;
        }
        if raw_first {
            let raw = client.call_raw(methods::accountservice::LOGOUT, vec![], 2_000);
            tokio::pin!(raw);
            tokio::select! {
                result = &mut raw => panic!("raw Logout completed before release: {result:?}"),
                result = tokio::time::timeout(std::time::Duration::from_secs(1), entered.notified()) => {
                    result.unwrap();
                    assert_eq!(logouts.load(Ordering::SeqCst), 1);
                }
            }
            assert!(matches!(
                client.account().delete_account().await,
                Err(tinkle_sdk::TinkleError::Configuration(_))
            ));
            assert_eq!(deletes.load(Ordering::SeqCst), 0);
            release.notify_one();
            raw.await.unwrap();
        }
        if drop_waiter || race_logout {
            let waiter = client.clone();
            let waiter = tokio::spawn(async move { waiter.account().delete_account().await });
            tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
                .await
                .unwrap();
            if race_logout {
                assert!(matches!(
                    client
                        .call_raw(methods::accountservice::LOGOUT, vec![], 1_000)
                        .await,
                    Err(tinkle_sdk::TinkleError::Configuration(_))
                ));
                assert!(!client.logout().await.unwrap());
                assert_eq!(waiter.await.unwrap().unwrap(), Unconfirmed);
                assert_eq!(store.0.load(Ordering::SeqCst), 1);
                assert_eq!(deletes.load(Ordering::SeqCst), 1);
                assert_eq!(logouts.load(Ordering::SeqCst), 0);
                client.close().await;
                host.close().await;
                continue;
            }
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
            assert!(client.account().delete_account().await.is_err());
            release.notify_one();
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while store.0.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        } else {
            assert_eq!(client.account().delete_account().await.unwrap(), expected);
        }
        assert_eq!(client.is_signed_out(), expected == Deleted);
        assert_eq!(
            store.0.load(Ordering::SeqCst),
            usize::from(expected == Deleted)
        );
        if expected != NotDeleted {
            assert!(client.account().delete_account().await.is_err());
            assert!(!client.logout().await.unwrap());
            assert_eq!(store.0.load(Ordering::SeqCst), 1);
        }
        assert_eq!(deletes.load(Ordering::SeqCst), 1);
        assert_eq!(logouts.load(Ordering::SeqCst), usize::from(raw_first));
        client.close().await;
        host.close().await;
    }
}
macro_rules! request {
    (SetDraftRequest) => {
        p::SetDraftRequest {
            target: target(),
            expected_dialog_id: Some(3),
            expected_draft_revision: Some(0),
            ..Default::default()
        }
    };
    (MoveDialogToSpaceRequest) => {
        p::MoveDialogToSpaceRequest {
            target: target(),
            space_id: 1,
        }
    };
    (SetDialogPinRequest) => {
        p::SetDialogPinRequest {
            target: target(),
            pinned: true,
        }
    };
    ($other:ident) => {
        p::$other::default()
    };
}

#[tokio::test]
async fn named_unaries_cross_returning_once_each() {
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(socket.local_addr().unwrap());
    let client = Client::new(config, returning(), InMemoryCursorStore::new());
    let seen = Arc::new(Mutex::new(BTreeSet::new()));
    let log = seen.clone();
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let (stream, _) = socket.accept().await.unwrap();
        support::accept_with_security(stream, security, move |req, _| {
            let payload = match req.method.as_str() {
                methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                    sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                        .unwrap()
                        .sequence,
                }
                .encode_to_vec(),
                methods::accountservice::GET_SESSIONS => Vec::new(),
                path => {
                    assert_eq!(methods::route(path), Some(Route::Unary));
                    assert!(
                        log.lock().unwrap().insert(path.to_owned()),
                        "unexpected replay of {path}"
                    );
                    if path == methods::messagesservice::SET_DRAFT {
                        assert_eq!(
                            p::SetDraftRequest::decode(req.payload.as_slice()).unwrap(),
                            request!(SetDraftRequest)
                        );
                    }
                    Vec::new()
                }
            };
            async move {
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(rpc_result::Outcome::Payload(payload)),
                    })),
                }
            }
        })
        .await
        .unwrap()
    });
    client.connect().await.unwrap();
    let host = server.await.unwrap();
    macro_rules! exercise {
        ($( $service:ident $module:ident $family:ident $get:ident {
            $( $constant:ident $wire:ident $req:ident $resp:ident $route:ident $(($name:ident $ffi:ident))?; )*
        })*) => { $($($(
            let result = Box::pin(client.$get().$name(request!($req))).await;
            if methods::$module::$constant == methods::channelsservice::GET_CHANNEL_MESSAGES {
                assert!(matches!(result, Err(tinkle_sdk::TinkleError::Configuration(_))));
            } else {
                let _: p::$resp = result.unwrap();
            }
        )?)*)* };
    }
    tinkle_sdk_schema::tinkle_rpc_catalog!(exercise);
    let mut expected = methods::ALL_METHODS
        .iter()
        .filter(|(path, _, _)| methods::route(path) == Some(Route::Unary))
        .map(|(path, _, _)| path.to_string())
        .collect::<BTreeSet<_>>();
    assert_eq!(expected.len(), 164);
    assert!(expected.remove(methods::channelsservice::GET_CHANNEL_MESSAGES));
    assert_eq!(*seen.lock().unwrap(), expected);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn local_identity_is_not_a_returning_generation() {
    let c = Client::new(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        InMemoryCursorStore::new(),
    );
    c.set_principal_user_id(42).await;
    assert!(matches!(
        c.payments().get_my_entitlements(Default::default()).await,
        Err(tinkle_sdk::TinkleError::NotConnected(_))
    ));
    assert!(matches!(
        c.messages()
            .set_draft(p::SetDraftRequest {
                target: target(),
                expected_draft_revision: Some(0),
                ..Default::default()
            })
            .await,
        Err(tinkle_sdk::TinkleError::Codec(_))
    ));
}

#[tokio::test]
async fn raw_retired_and_unimplemented_routes_are_rejected_before_transport() {
    let c = Client::new(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        InMemoryCursorStore::new(),
    );
    for path in [
        "/tinkle.v1.BotApiService/GetMe",
        "/tinkle.v1.BotsService/SendCustomRequest",
        "/tinkle.v1.BotsService/AnswerWebhookQuery",
        "/tinkle.v1.BotsService/GetOwnedBots",
        "/tinkle.v1.BotsService/ToggleUsername",
        "/tinkle.v1.BotsService/ReorderUsernames",
        "/tinkle.v1.BotsService/ResetCommands",
        "/tinkle.v1.BotsService/GetMenuButton",
        "/tinkle.v1.BotsService/SetMenuButton",
        "/tinkle.v1.BotsService/GetInfo",
        "/tinkle.v1.BotsService/SetInfo",
        "/tinkle.v1.BotsService/SetGroupDefaultAdminScopes",
        "/tinkle.v1.BotsService/SetBroadcastDefaultAdminScopes",
        "/tinkle.v1.BotsService/CanSendMessage",
        "/tinkle.v1.BotsService/AllowSendMessage",
        "/tinkle.v1.ContactsService/GetPresences",
        "/tinkle.v1.UpdatesService/ObserveConnectivity",
        methods::authservice::SIGN_IN_BOT,
        methods::callsservice::END_GROUP_CALL,
        methods::channelsservice::GET_CHANNEL_MESSAGES,
        methods::helpservice::ACCEPT_TERMS_OF_SERVICE,
        methods::botsservice::GET_BOT_SESSIONS,
        methods::botsservice::REVOKE_BOT_SESSION,
        methods::updatesservice::GET_UPDATE_STATE,
        methods::updatesservice::LIST_UPDATES,
    ] {
        assert!(
            matches!(
                c.call_raw(path, vec![], 3000).await,
                Err(tinkle_sdk::TinkleError::Configuration(_))
            ),
            "{path}"
        );
        assert!(
            matches!(
                c.call_raw_cancellable(path, vec![], 3000, &syntra_runtime::CancelToken::new())
                    .await,
                Err(tinkle_sdk::TinkleError::Configuration(_))
            ),
            "{path}"
        );
    }
}
