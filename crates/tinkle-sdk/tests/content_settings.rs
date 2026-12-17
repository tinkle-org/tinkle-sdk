//! Encrypted Returning gateway tests. Inspect every content request after InitConnect.
#[path = "support/mutation_response.rs"]
mod mutation_response;
#[allow(dead_code)]
mod support;

use prost::Message;
use std::{future::Future, sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use syntra_net::tcp::HostHandle;
use tinkle_sdk::{
    Client, Enrollment, ErrorCode, InMemoryCursorStore,
    SensitiveContentOutcome::{AlreadySet, Confirmed, Unconfirmed},
    SensitiveContentPreference::{Disabled, Enabled},
    TinkleError, TrustSource,
};
use tinkle_sdk_schema::{
    methods::{accountservice as rpc, connectionservice::KEEP_ALIVE},
    proto as p,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(4);
const SENSITIVE: i32 = p::ContentScope::Sensitive as i32;

#[tokio::test]
async fn duplicate_nested_hint_identity_requires_readback_not_toggle_replay() {
    use mutation_response::{joined, message, scalar};
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let malformed = joined([
            message(
                1,
                p::ContentSettings {
                    scopes: vec![SENSITIVE],
                }
                .encode_to_vec(),
            ),
            message(2, message(28, joined([scalar(1, 43), scalar(1, 42)]))),
        ]);
        let account = client.account();
        tokio::join!(
            async {
                assert_eq!(
                    account.set_sensitive_content(42, Enabled).await.unwrap(),
                    Unconfirmed {
                        observed: Some(Enabled)
                    }
                );
            },
            script(
                &mut calls,
                [
                    (rpc::GET_CONTENT_SETTINGS, read(&[])),
                    (rpc::SET_CONTENT_SETTING, Outcome::Payload(malformed)),
                    (rpc::GET_CONTENT_SETTINGS, read(&[SENSITIVE])),
                ]
            )
        );
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

struct Keys;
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
        scope: p::DeviceKeyScope::Account as i32,
        state: p::DeviceEnrollmentState::Active as i32,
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

type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

async fn connect(
    dial: impl Future<Output = Result<(), TinkleError>>,
    listener: &TcpListener,
    mode: Mode,
) -> (HostHandle, Calls) {
    let mut security = support::server_security();
    if mode == Mode::Returning {
        security.mode = mode;
        security.store = Some(Arc::new(Keys));
    }
    let (tx, calls) = mpsc::channel(4);
    let (connected, host) = tokio::join!(dial, async {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                async move {
                    let outcome = match req.method.as_str() {
                        rpc::GET_SESSIONS => Outcome::Payload(vec![]),
                        KEEP_ALIVE => payload(p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                .unwrap()
                                .sequence,
                        }),
                        _ => {
                            let (reply, rx) = oneshot::channel();
                            tx.send((req, reply)).await.unwrap();
                            rx.await.unwrap_or_else(|_| error(ErrorCode::Cancelled))
                        }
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
    connected.unwrap();
    (host, calls)
}

async fn fixture(source: TrustSource, principal: i64) -> (Client, HostHandle, Calls, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mode = if matches!(source, TrustSource::Returning { .. }) {
        Mode::Returning
    } else {
        Mode::Bootstrap
    };
    let client = Client::new(
        support::config(listener.local_addr().unwrap()),
        source,
        InMemoryCursorStore::new(),
    );
    client.set_principal_user_id(principal).await;
    let (host, calls) = connect(client.connect(), &listener, mode).await;
    (client, host, calls, listener)
}

fn error(code: ErrorCode) -> Outcome {
    Outcome::Error(RpcError {
        code: code as i32,
        message: "private diagnostic".into(),
    })
}

fn payload(message: impl Message) -> Outcome {
    Outcome::Payload(message.encode_to_vec())
}

fn read(scopes: &[i32]) -> Outcome {
    payload(p::GetContentSettingsResponse {
        settings: Some(p::ContentSettings {
            scopes: scopes.to_vec(),
        }),
    })
}

fn changed(scopes: &[i32]) -> Outcome {
    payload(p::SetContentSettingResponse {
        settings: Some(p::ContentSettings {
            scopes: scopes.to_vec(),
        }),
        updates: vec![p::Update {
            change: Some(p::update::Change::ContentSettingsChanged(
                p::ContentSettingsChanged {},
            )),
        }],
    })
}

async fn expect(calls: &mut Calls, method: &str) -> oneshot::Sender<Outcome> {
    let (req, reply) = calls.recv().await.unwrap();
    assert_eq!(req.method, method);
    if method == rpc::SET_CONTENT_SETTING {
        assert_eq!(
            req.payload,
            p::SetContentSettingRequest {
                scopes: vec![SENSITIVE]
            }
            .encode_to_vec()
        );
    } else {
        assert!(req.payload.is_empty());
    }
    reply
}

async fn script(calls: &mut Calls, steps: impl IntoIterator<Item = (&'static str, Outcome)>) {
    for (method, outcome) in steps {
        expect(calls, method).await.send(outcome).unwrap();
    }
}

#[tokio::test]
async fn reads_fresh_skips_matches_and_toggles_only_sensitive_in_both_directions() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let account = client.account();
        tokio::join!(
            async {
                assert_eq!(account.load_sensitive_content(42).await.unwrap(), Disabled);
                assert_eq!(
                    account.set_sensitive_content(42, Enabled).await.unwrap(),
                    Confirmed
                );
                assert_eq!(
                    account.set_sensitive_content(42, Enabled).await.unwrap(),
                    AlreadySet
                );
                assert_eq!(
                    account.set_sensitive_content(42, Disabled).await.unwrap(),
                    Confirmed
                );
                assert_eq!(
                    account.set_sensitive_content(42, Disabled).await.unwrap(),
                    AlreadySet
                );
            },
            script(
                &mut calls,
                [
                    (rpc::GET_CONTENT_SETTINGS, read(&[])),
                    (rpc::GET_CONTENT_SETTINGS, read(&[])),
                    (rpc::SET_CONTENT_SETTING, changed(&[SENSITIVE])),
                    (rpc::GET_CONTENT_SETTINGS, read(&[SENSITIVE])),
                    (rpc::GET_CONTENT_SETTINGS, read(&[SENSITIVE])),
                    (rpc::SET_CONTENT_SETTING, changed(&[])),
                    (rpc::GET_CONTENT_SETTINGS, read(&[])),
                ]
            )
        );
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn requires_returning_and_matching_owner_before_io() {
    timeout(WAIT, async {
        for (source, principal, owner) in [
            (support::source(), 42, 42),
            (returning(), 43, 42),
            (returning(), 43, 43),
            (returning(), 42, 43),
            (returning(), 42, 0),
        ] {
            let (client, host, calls, _) = fixture(source, principal).await;
            assert!(client
                .account()
                .load_sensitive_content(owner)
                .await
                .is_err());
            assert!(client
                .account()
                .set_sensitive_content(owner, Enabled)
                .await
                .is_err());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_preflight_never_authorizes_a_toggle() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let account = client.account();
        for reply in [
            payload(p::GetContentSettingsResponse { settings: None }),
            read(&[0]),
            read(&[77]),
            read(&[SENSITIVE, SENSITIVE]),
            Outcome::Payload(vec![10, 0, 10, 0]), // duplicate settings
            Outcome::Payload(vec![10, 3, 10, 1]), // truncated scope
            Outcome::Payload(vec![10, 6, 8, 129, 128, 128, 128, 16]), // 2^32 + 1
        ] {
            let (result, ()) = tokio::join!(
                account.set_sensitive_content(42, Enabled),
                script(&mut calls, [(rpc::GET_CONTENT_SETTINGS, reply)])
            );
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn repeated_and_future_updates_do_not_override_the_method_result() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let account = client.account();
        let hint = p::Update {
            change: Some(p::update::Change::ContentSettingsChanged(
                p::ContentSettingsChanged {},
            )),
        };
        let sibling = p::Update {
            change: Some(p::update::Change::UserChanged(p::UserChanged {
                user_id: 42,
            })),
        };
        // A future case (field 100) between known siblings, before the result.
        let mut updates = p::SetContentSettingResponse {
            settings: None,
            updates: vec![hint.clone(), sibling],
        }
        .encode_to_vec();
        updates.extend_from_slice(&[0x12, 3, 0xa2, 6, 0]);
        updates.extend(
            p::SetContentSettingResponse {
                settings: None,
                updates: vec![hint],
            }
            .encode_to_vec(),
        );

        for (scopes, expected) in [
            (Some(vec![SENSITIVE]), Confirmed),
            (
                Some(vec![]),
                Unconfirmed {
                    observed: Some(Disabled),
                },
            ),
            (
                None,
                Unconfirmed {
                    observed: Some(Disabled),
                },
            ),
        ] {
            let mut wire = updates.clone();
            wire.extend(
                p::SetContentSettingResponse {
                    settings: scopes.map(|scopes| p::ContentSettings { scopes }),
                    updates: vec![],
                }
                .encode_to_vec(),
            );
            let mut steps = vec![
                (rpc::GET_CONTENT_SETTINGS, read(&[])),
                (rpc::SET_CONTENT_SETTING, Outcome::Payload(wire)),
            ];
            if expected != Confirmed {
                steps.push((rpc::GET_CONTENT_SETTINGS, read(&[])));
            }
            let (result, ()) = tokio::join!(
                account.set_sensitive_content(42, Enabled),
                script(&mut calls, steps)
            );
            assert_eq!(result.unwrap(), expected);
            assert!(calls.is_empty());
        }
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn malformed_update_after_valid_result_requires_readback() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let account = client.account();
        for bad in [
            &[0x12, 3, 0xa2, 6, 1][..],         // truncated future case
            &[0x12, 4, 0x8a, 2, 1, 0],          // invalid nested ContentSettingsChanged
            &[0x12, 6, 0x8a, 2, 0, 0xa2, 6, 0], // two cases in one Update
        ] {
            let Outcome::Payload(mut wire) = changed(&[SENSITIVE]) else {
                unreachable!()
            };
            wire.extend_from_slice(bad);
            let (result, ()) = tokio::join!(
                account.set_sensitive_content(42, Enabled),
                script(
                    &mut calls,
                    [
                        (rpc::GET_CONTENT_SETTINGS, read(&[])),
                        (rpc::SET_CONTENT_SETTING, Outcome::Payload(wire)),
                        (rpc::GET_CONTENT_SETTINGS, read(&[SENSITIVE])),
                    ]
                )
            );
            assert_eq!(
                result.unwrap(),
                Unconfirmed {
                    observed: Some(Enabled)
                }
            );
            assert!(calls.is_empty());
        }
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ambiguous_or_inconsistent_toggle_only_reconciles_by_read() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let account = client.account();
        for (reply, recovery, observed) in [
            (
                error(ErrorCode::Unavailable),
                read(&[SENSITIVE]),
                Some(Enabled),
            ),
            (changed(&[]), read(&[]), Some(Disabled)),
            (changed(&[SENSITIVE, SENSITIVE]), read(&[]), Some(Disabled)),
            (Outcome::Payload(vec![]), error(ErrorCode::Internal), None),
            (
                payload(p::SetContentSettingResponse {
                    settings: Some(p::ContentSettings {
                        scopes: vec![SENSITIVE],
                    }),
                    updates: vec![p::Update { change: None }],
                }),
                read(&[0]),
                None,
            ),
        ] {
            let (result, ()) = tokio::join!(
                account.set_sensitive_content(42, Enabled),
                script(
                    &mut calls,
                    [
                        (rpc::GET_CONTENT_SETTINGS, read(&[])),
                        (rpc::SET_CONTENT_SETTING, reply),
                        (rpc::GET_CONTENT_SETTINGS, recovery),
                    ]
                )
            );
            assert_eq!(result.unwrap(), Unconfirmed { observed });
            assert!(calls.is_empty());
        }
        let (result, ()) = tokio::join!(
            account.set_sensitive_content(42, Enabled),
            script(
                &mut calls,
                [
                    (rpc::GET_CONTENT_SETTINGS, read(&[])),
                    (rpc::SET_CONTENT_SETTING, error(ErrorCode::InvalidArgument)),
                ]
            )
        );
        let failure = result.unwrap_err();
        assert_eq!(failure.code(), ErrorCode::InvalidArgument);
        assert!(!failure.to_string().contains("private diagnostic"));
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn overlapping_clone_cannot_start_another_read_modify_write() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let other = client.clone();
        let account = client.account();
        let (result, ()) = tokio::join!(account.set_sensitive_content(42, Enabled), async {
            let preflight = expect(&mut calls, rpc::GET_CONTENT_SETTINGS).await;
            assert!(matches!(
                other.account().set_sensitive_content(42, Enabled).await,
                Err(TinkleError::Sync(_))
            ));
            let request = p::SetContentSettingRequest {
                scopes: vec![SENSITIVE],
            };
            assert!(matches!(
                other.account().set_content_setting(request.clone()).await,
                Err(TinkleError::Sync(_))
            ));
            assert!(matches!(
                other
                    .call_raw(rpc::SET_CONTENT_SETTING, request.encode_to_vec(), 3_000)
                    .await,
                Err(TinkleError::Sync(_))
            ));
            assert!(calls.is_empty());
            preflight.send(read(&[])).unwrap();
            expect(&mut calls, rpc::SET_CONTENT_SETTING)
                .await
                .send(changed(&[SENSITIVE]))
                .unwrap();
        });
        assert_eq!(result.unwrap(), Confirmed);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn generated_and_raw_toggles_hold_the_writer_until_reply() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let other = client.clone();
        for generated in [true, false] {
            let request = p::SetContentSettingRequest {
                scopes: vec![SENSITIVE],
            };
            tokio::join!(
                async {
                    if generated {
                        client.account().set_content_setting(request).await.unwrap();
                    } else {
                        client
                            .call_raw(rpc::SET_CONTENT_SETTING, request.encode_to_vec(), 3_000)
                            .await
                            .unwrap();
                    }
                },
                async {
                    let pending = expect(&mut calls, rpc::SET_CONTENT_SETTING).await;
                    assert!(matches!(
                        other.account().set_sensitive_content(42, Enabled).await,
                        Err(TinkleError::Sync(_))
                    ));
                    assert!(calls.is_empty());
                    pending
                        .send(changed(if generated { &[SENSITIVE] } else { &[] }))
                        .unwrap();
                }
            );
        }
        let account = client.account();
        let (result, ()) = tokio::join!(
            account.set_sensitive_content(42, Disabled),
            script(&mut calls, [(rpc::GET_CONTENT_SETTINGS, read(&[]))])
        );
        assert_eq!(result.unwrap(), AlreadySet);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn denial_on_open_channel_fences_preflight_and_post_dispatch_reply() {
    timeout(WAIT, async {
        for dispatched in [false, true] {
            let (client, host, mut calls, _) = fixture(returning(), 42).await;
            let account = client.account();
            // Finish InitConnect before holding a reply so the denial can run concurrently.
            account.get_sessions().await.unwrap();
            let (result, ()) = tokio::join!(account.set_sensitive_content(42, Enabled), async {
                let mut pending = expect(&mut calls, rpc::GET_CONTENT_SETTINGS).await;
                if dispatched {
                    pending.send(read(&[])).unwrap();
                    pending = expect(&mut calls, rpc::SET_CONTENT_SETTING).await;
                }
                let (denied, ()) = tokio::join!(
                    account.load_sensitive_content(42),
                    script(
                        &mut calls,
                        [(
                            rpc::GET_CONTENT_SETTINGS,
                            error(ErrorCode::PermissionDenied)
                        )]
                    )
                );
                assert_eq!(denied.unwrap_err().code(), ErrorCode::PermissionDenied);
                pending
                    .send(if dispatched {
                        changed(&[SENSITIVE])
                    } else {
                        read(&[])
                    })
                    .unwrap();
            });
            if dispatched {
                assert_eq!(result.unwrap(), Unconfirmed { observed: None });
            } else {
                assert!(result.is_err());
            }
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn same_owner_replacement_cannot_inherit_a_pending_change() {
    timeout(WAIT, async {
        for dispatched in [false, true] {
            let (client, host, mut calls, _) = fixture(returning(), 42).await;
            let account = client.account();
            let (result, ()) = tokio::join!(account.set_sensitive_content(42, Enabled), async {
                let mut preflight = expect(&mut calls, rpc::GET_CONTENT_SETTINGS).await;
                if dispatched {
                    preflight.send(read(&[])).unwrap();
                    preflight = expect(&mut calls, rpc::SET_CONTENT_SETTING).await;
                }
                client.replace_trust_source(returning()).await.unwrap();
                let _ = preflight.send(if dispatched {
                    changed(&[SENSITIVE])
                } else {
                    read(&[])
                });
            });
            if dispatched {
                assert_eq!(result.unwrap(), Unconfirmed { observed: None });
            } else {
                assert!(result.is_err());
            }
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_toggle_releases_writer_and_next_decision_reads_first() {
    timeout(WAIT, async {
        let (client, host, mut calls, _) = fixture(returning(), 42).await;
        let account = client.account();
        let mut command = Box::pin(account.set_sensitive_content(42, Enabled));
        let late = tokio::select! {
            _ = &mut command => panic!("toggle completed before reply"),
            reply = async {
                expect(&mut calls, rpc::GET_CONTENT_SETTINGS).await.send(read(&[])).unwrap();
                expect(&mut calls, rpc::SET_CONTENT_SETTING).await
            } => reply,
        };
        assert!(matches!(
            account.set_sensitive_content(42, Enabled).await,
            Err(TinkleError::Sync(_))
        ));
        drop(command);
        late.send(changed(&[SENSITIVE])).unwrap();
        let (result, ()) = tokio::join!(
            account.set_sensitive_content(42, Enabled),
            script(
                &mut calls,
                [(rpc::GET_CONTENT_SETTINGS, read(&[SENSITIVE]))]
            )
        );
        assert_eq!(result.unwrap(), AlreadySet);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lost_reply_does_not_replay_on_reconnect() {
    timeout(WAIT, async {
        let (client, host, mut calls, listener) = fixture(returning(), 42).await;
        let account = client.account();
        let (result, ()) = tokio::join!(account.set_sensitive_content(42, Enabled), async {
            expect(&mut calls, rpc::GET_CONTENT_SETTINGS)
                .await
                .send(read(&[]))
                .unwrap();
            let _lost = expect(&mut calls, rpc::SET_CONTENT_SETTING).await;
            host.close().await;
        });
        assert_eq!(result.unwrap(), Unconfirmed { observed: None });
        let (host, mut calls) = connect(client.reconnect(), &listener, Mode::Returning).await;
        let (state, ()) = tokio::join!(
            account.load_sensitive_content(42),
            script(
                &mut calls,
                [(rpc::GET_CONTENT_SETTINGS, read(&[SENSITIVE]))]
            )
        );
        assert_eq!(state.unwrap(), Enabled);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}
