use super::*;
use crate::{
    chats::{BotAudience, BotLaunchKind, BotSettingKey, BotSettingSection},
    session_review_tests::support,
};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcResult},
    secure_channel,
};
use tinkle_sdk_schema::methods::accountservice;
use tokio::sync::{mpsc, oneshot};

fn participant() -> BotSettingKey {
    BotSettingKey {
        bot_id: 72,
        section: BotSettingSection::Commands,
        language_tag: Some("".into()),
        scope: Some(BotAudience::ChatParticipant),
        chat_id: Some(19),
        user_id: Some(i64::MAX),
    }
}

#[test]
fn exact_selection_requires_presence_and_rejects_hidden_subjects() {
    let key = participant();
    let read = Read::try_from(key.clone()).unwrap();
    assert!(
        matches!(read,Read::Commands(q) if q.language_tag.is_empty() && q.scope==key.commands().unwrap().scope)
    );
    assert!(Read::try_from(BotSettingKey {
        language_tag: None,
        ..key.clone()
    })
    .is_err());
    assert!(Read::try_from(BotSettingKey {
        scope: Some(BotAudience::Chat),
        ..key
    })
    .is_err());
    let launch = |user_id| {
        Read::try_from(BotSettingKey {
            user_id,
            ..BotSettingKey::new(72, BotSettingSection::LaunchTarget)
        })
    };
    assert!(launch(None).is_err());
    assert!(launch(Some(0)).unwrap() != launch(Some(i64::MAX)).unwrap());
}

#[test]
fn hint_bursts_keep_distinct_overrides_and_never_silently_claim_complete_coverage() {
    let demand = crate::chats::BotDemand::default();
    let limit = tinkle_sdk_storage::bot_settings::MAX_WATCHES;
    let hint = |user_id| p::Update {
        change: Some(Change::BotLaunchTargetChanged(p::BotLaunchTargetChanged {
            bot_id: 72,
            user_id,
        })),
    };
    for user in 0..limit {
        demand.hints(&[hint(user as i64), hint(user as i64)]);
    }
    let batch = demand.pending.lock().unwrap().clone();
    assert_eq!(batch.len(), limit);
    assert_eq!(batch[128], hint(128));
    assert!(!demand.incomplete.load(Ordering::SeqCst));
    demand.hints(&[hint(i64::MAX)]);
    assert!(demand.incomplete.load(Ordering::SeqCst));
    assert_eq!(*demand.pending.lock().unwrap(), batch);
}

#[tokio::test]
async fn polled_bot_hint_fences_reads_before_a_sibling_waits_for_sqlite() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, mut server) = own_dialog_tests::connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        principal: "user:42".into(),
        id: 23,
        incarnation: db.principal_cache_incarnation("user:42").unwrap(),
    };
    pass.begin(&db).unwrap();
    for transition in [Transition::Cut(b"cut"), Transition::Scanned] {
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(&db, transition, || true)
            .unwrap();
    }
    let g = c.session_generation().unwrap();
    let serial = g.bot_demand.serial.load(Ordering::SeqCst);
    let revision = g.bot_settings.load(Ordering::SeqCst);
    let hint = p::Update {
        change: Some(Change::BotLaunchTargetChanged(p::BotLaunchTargetChanged {
            bot_id: 72,
            user_id: i64::MAX,
        })),
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        let reply = server
            .request(
                LIST_UPDATES,
                p::ListUpdatesRequest {
                    after_checkpoint: b"cut".as_slice().into(),
                    limit: LIMIT,
                },
            )
            .await;
        let _gate = c.checkpoint_save.lock().await;
        reply
            .send(Outcome::Payload(
                p::ListUpdatesResponse {
                    result: Some(p::list_updates_response::Result::Complete(p::UpdateBatch {
                        updates: vec![
                            hint.clone(),
                            p::Update {
                                change: Some(Change::ConversationAccessChanged(
                                    p::ConversationAccessChanged {
                                        target: Some(parse_target_key("target:room:7").unwrap()),
                                    },
                                )),
                            },
                        ],
                        // Reject the page after independent withdrawals, without private readback.
                        next_state: Some(p::UpdateState {
                            checkpoint: b"cut".as_slice().into(),
                        }),
                    })),
                }
                .encode_to_vec(),
            ))
            .unwrap();
        timeout(PAGE_TIME, async {
            while g.bot_demand.serial.load(Ordering::SeqCst) == serial {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(g.bot_writers.load(Ordering::SeqCst), 1);
        assert_eq!(g.bot_settings.load(Ordering::SeqCst), revision + 1);
        assert_eq!(*g.bot_demand.pending.lock().unwrap(), [hint]);
    });
    assert!(step.is_err());
    assert_eq!(g.bot_writers.load(Ordering::SeqCst), 0);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    server.close(c).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_bot_settings_readback_and_revision_never_replay_grant() {
    timeout(Duration::from_secs(10), async {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let c = own_dialog_tests::client(
            support::config(listener.local_addr().unwrap()),
            db.clone(),
            8,
        );
        c.set_principal_user_id(42).await;
        let (store, status) =
            crate::enrollment::review_tests::fixture_store(&c, 4_102_444_800).await;
        c.bind_enrollment_store(store.clone()).await.unwrap();
        c.retirement
            .bind(support::trust(), &status, store, false, false);
        c.arm_retirement_schedule().await;
        let (tx, mut calls) = mpsc::channel(4);
        let mut security = support::server_security();
        security.mode = secure_channel::Mode::Returning;
        security.store = Some(Arc::new(own_dialog_tests::Keys));
        let server = async {
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |r, _| {
                    let tx = tx.clone();
                    async move {
                        let outcome = match r.method.as_str() {
                            accountservice::GET_SESSIONS => Outcome::Payload(
                                p::GetSessionsResponse {
                                    sessions: vec![p::Session {
                                        id: "12345678-1234-4234-8234-123456789abc".into(),
                                        current: true,
                                        active_date: 1,
                                        ..Default::default()
                                    }],
                                }
                                .encode_to_vec(),
                            ),
                            method if tinkle_sdk_schema::methods::is_bot_setting(method) => {
                                let (reply, wait) = oneshot::channel::<Outcome>();
                                tx.send((r, reply)).await.unwrap();
                                wait.await.unwrap_or(Outcome::Payload(vec![255]))
                            }
                            method => Outcome::Payload(
                                empty_foreground_reply(method, &r.payload).unwrap_or_default(),
                            ),
                        };
                        Frame {
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(outcome),
                            })),
                            ..Default::default()
                        }
                    }
                },
            )
            .await
            .unwrap()
        };
        let (connected, host) = tokio::join!(c.connect(), server);
        connected.unwrap();
        let startup = c.subscribe_session_state().await.unwrap();
        crate::session_review_tests::review(&startup).await;
        startup.stop();
        let g = c.session_generation().unwrap();
        let caller = c.for_session_generation(g.clone());
        let pass = Pass {
            principal: "user:42".into(),
            id: 23,
            incarnation: db.principal_cache_incarnation("user:42").unwrap(),
        };
        pass.begin(&db).unwrap();
        let mut sweep = BotSweep::default();
        let sub = c.subscribe_chat_revisions(42).await.unwrap();
        let before = sub.next().await.unwrap().unwrap().revision;
        assert!(c.local_owned_bots().await.unwrap().bots.is_none());
        assert!(c
            .local_bot_settings(participant())
            .await
            .unwrap()
            .commands
            .is_none());
        assert!(calls.is_empty());
        let list = p::ListOwnedBotsResponse {
            bots: vec![p::OwnedBot {
                bot_id: 72,
                name: "Private".into(),
                username: "beta".into(),
                active_usernames: vec!["beta".into(), "alpha".into()],
            }],
        };
        macro_rules! exchange {
            ($future:expr,$method:expr,$req:expr,$bytes:expr) => {{
                let (result, ()) = tokio::join!($future, async {
                    let (r, reply) = calls.recv().await.unwrap();
                    assert_eq!(r.method, $method);
                    assert_eq!(r.payload, $req.encode_to_vec());
                    reply.send(Outcome::Payload($bytes)).unwrap();
                });
                result
            }};
        }
        macro_rules! directory {
            () => {
                exchange!(
                    sweep.turn(&caller, &pass),
                    rpc::LIST_OWNED_BOTS,
                    p::ListOwnedBotsRequest {},
                    list.encode_to_vec()
                )
                .unwrap()
            };
        }
        directory!();
        assert!(sub.next().await.unwrap().unwrap().revision > before);
        assert_eq!(
            c.local_owned_bots().await.unwrap().bots.unwrap()[0].active_usernames,
            ["beta", "alpha"]
        );
        let permission = || BotSettingKey::new(72, BotSettingSection::Permission);
        // A failed exact read must not delay an unrelated eligible selector.
        let failed = exchange!(
            sweep.turn(&caller, &pass),
            rpc::CAN_MESSAGE_ME,
            p::CanMessageMeRequest { bot_id: 72 },
            vec![255]
        )
        .unwrap();
        assert_eq!(failed, Status::CatchingUp);
        assert_eq!(
            c.local_bot_settings(permission()).await.unwrap().can_send,
            None
        );
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::GET_BOT_PROFILE,
            p::GetBotProfileRequest {
                bot_id: 72,
                language_tag: String::new()
            },
            p::GetBotProfileResponse {
                profile: Some(p::LocalizedBotProfile {
                    display_name: "current".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec()
        )
        .unwrap();
        // Supersession during a directory read leaves another turn pending;
        // it cannot publish that directory or fail the surrounding scan.
        g.bot_demand.invalidate_all();
        let (result, ()) = tokio::join!(sweep.turn(&caller, &pass), async {
            let (r, reply) = calls.recv().await.unwrap();
            assert_eq!(r.method, rpc::LIST_OWNED_BOTS);
            g.profile_hint(&[p::Update {
                change: Some(Change::BotChanged(p::BotChanged {
                    bot_id: 72,
                    language_tag: None,
                })),
            }]);
            reply.send(Outcome::Payload(list.encode_to_vec())).unwrap();
        });
        assert_eq!(result.unwrap(), Status::CatchingUp);
        assert!(c.local_owned_bots().await.unwrap().bots.is_none());
        directory!();
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::CAN_MESSAGE_ME,
            p::CanMessageMeRequest { bot_id: 72 },
            vec![]
        )
        .unwrap();
        assert_eq!(
            c.local_bot_settings(permission()).await.unwrap().can_send,
            Some(false)
        );
        let profile = p::GetBotProfileResponse {
            profile: Some(p::LocalizedBotProfile {
                display_name: "Private".into(),
                ..Default::default()
            }),
            requested_group_scopes: Some(p::ChatAdminScopes {
                pin_messages: true,
                ..Default::default()
            }),
            requested_broadcast_scopes: None,
        };
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::GET_BOT_PROFILE,
            p::GetBotProfileRequest {
                bot_id: 72,
                language_tag: String::new()
            },
            profile.encode_to_vec()
        )
        .unwrap();
        let rights = c
            .local_bot_settings(BotSettingKey::new(72, BotSettingSection::Rights))
            .await
            .unwrap();
        assert!(rights.group.unwrap().pin_messages);
        assert!(rights.broadcast.is_none());
        assert!(rights.profile.is_none());
        let target = p::GetLaunchTargetResponse {
            launch_target: Some(p::BotLaunchTarget {
                target: Some(p::bot_launch_target::Target::CommandList(Default::default())),
            }),
        };
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::GET_LAUNCH_TARGET,
            p::GetLaunchTargetRequest {
                bot_id: 72,
                user_id: 0
            },
            target.encode_to_vec()
        )
        .unwrap();
        let launch = |user_id| BotSettingKey {
            user_id: Some(user_id),
            ..BotSettingKey::new(72, BotSettingSection::LaunchTarget)
        };
        assert_eq!(
            c.local_bot_settings(launch(0))
                .await
                .unwrap()
                .launch
                .unwrap()
                .kind,
            BotLaunchKind::CommandList
        );
        assert!(c
            .local_bot_settings(launch(1))
            .await
            .unwrap()
            .launch
            .is_none());
        let req = participant().commands().unwrap();
        let revision = g.bot_settings.load(Ordering::SeqCst);
        host.host
            .notify(
                prost_types::Any {
                    type_url: "type.googleapis.com/tinkle.v1.BotCommandsChanged".into(),
                    value: p::BotCommandsChanged {
                        bot_id: 72,
                        scope: req.scope,
                        language_tag: String::new(),
                    }
                    .encode_to_vec(),
                }
                .encode_to_vec(),
            )
            .await
            .unwrap();
        while g.bot_settings.load(Ordering::SeqCst) == revision {
            tokio::task::yield_now().await;
        }
        directory!();
        exchange!(sweep.turn(&caller, &pass), rpc::GET_COMMANDS, req, vec![]).unwrap();
        assert!(c
            .local_bot_settings(participant())
            .await
            .unwrap()
            .commands
            .unwrap()
            .is_empty());
        assert!(c
            .local_bot_settings(BotSettingKey {
                language_tag: Some("es".into()),
                ..participant()
            })
            .await
            .unwrap()
            .commands
            .is_none());
        assert!(exchange!(
            c.allow_bot_messages(72),
            rpc::ALLOW_MESSAGES_FROM,
            p::AllowMessagesFromRequest { bot_id: 72 },
            vec![255]
        )
        .is_err());
        assert_eq!(
            c.local_bot_settings(permission()).await.unwrap().can_send,
            None
        );
        directory!();
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::CAN_MESSAGE_ME,
            p::CanMessageMeRequest { bot_id: 72 },
            vec![8, 1]
        )
        .unwrap();
        assert_eq!(
            c.local_bot_settings(permission()).await.unwrap().can_send,
            Some(true)
        );
        g.bot_demand.invalidate_all();
        assert_eq!(
            c.local_bot_settings(permission()).await.unwrap().can_send,
            None
        );
        assert!(calls.is_empty());
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::LIST_OWNED_BOTS,
            p::ListOwnedBotsRequest {},
            vec![255]
        )
        .unwrap();
        assert!(c.local_owned_bots().await.unwrap().bots.is_none());
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::CAN_MESSAGE_ME,
            p::CanMessageMeRequest { bot_id: 72 },
            vec![]
        )
        .unwrap();
        assert_eq!(
            c.local_bot_settings(permission()).await.unwrap().can_send,
            Some(false)
        );
        assert!(c.local_owned_bots().await.unwrap().bots.is_none());
        assert!(c
            .local_bot_settings(participant())
            .await
            .unwrap()
            .commands
            .is_none());
        assert_eq!(sweep.turn(&caller, &pass).await.unwrap(), Status::Failed);
        // Expedite the next directory turn without resending the exact commands hint.
        g.bot_demand.invalidate_all();
        directory!();
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::CAN_MESSAGE_ME,
            p::CanMessageMeRequest { bot_id: 72 },
            vec![]
        )
        .unwrap();
        exchange!(sweep.turn(&caller, &pass), rpc::GET_COMMANDS, req, vec![]).unwrap();
        assert!(c
            .local_bot_settings(participant())
            .await
            .unwrap()
            .commands
            .unwrap()
            .is_empty());
        // A recipient need not own the bot. A localized profile and an
        // override remain separate from the default and the global target.
        let revision = g.bot_settings.load(Ordering::SeqCst);
        let localized = p::BotChanged {
            bot_id: 72,
            language_tag: Some("es".into()),
        };
        let mut hints = vec![
            prost_types::Any {
                type_url: tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.into(),
                value: p::Update {
                    change: Some(Change::BotChanged(localized)),
                }
                .encode_to_vec(),
            },
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.BotLaunchTargetChanged".into(),
                value: p::BotLaunchTargetChanged {
                    bot_id: 72,
                    user_id: i64::MAX,
                }
                .encode_to_vec(),
            },
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.BotPermissionsChanged".into(),
                value: p::BotPermissionsChanged { bot_id: 99 }.encode_to_vec(),
            },
        ];
        hints.insert(
            0,
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.BotLaunchTargetChanged".into(),
                value: vec![8, 72, 16, 4, 16, 5],
            },
        );
        for hint in hints {
            for _ in 0..2 {
                host.host.notify(hint.encode_to_vec()).await.unwrap();
            }
        }
        while g.bot_settings.load(Ordering::SeqCst) < revision + 6 {
            tokio::task::yield_now().await;
        }
        assert_eq!(g.bot_settings.load(Ordering::SeqCst), revision + 6);
        assert_eq!(g.bot_demand.pending.lock().unwrap().len(), 3);
        assert_eq!(
            c.local_bot_settings(permission()).await.unwrap().can_send,
            None
        );
        assert!(calls.is_empty());
        directory!();
        for bot_id in [99, 72] {
            exchange!(
                sweep.turn(&caller, &pass),
                rpc::CAN_MESSAGE_ME,
                p::CanMessageMeRequest { bot_id },
                vec![8, 1]
            )
            .unwrap();
        }
        assert_eq!(
            c.local_bot_settings(BotSettingKey::new(99, BotSettingSection::Permission))
                .await
                .unwrap()
                .can_send,
            Some(true)
        );
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::GET_LAUNCH_TARGET,
            p::GetLaunchTargetRequest {
                bot_id: 72,
                user_id: i64::MAX
            },
            target.encode_to_vec()
        )
        .unwrap();
        exchange!(
            sweep.turn(&caller, &pass),
            rpc::GET_BOT_PROFILE,
            p::GetBotProfileRequest {
                bot_id: 72,
                language_tag: "es".into()
            },
            profile.encode_to_vec()
        )
        .unwrap();
        assert!(c
            .local_bot_settings(launch(i64::MAX))
            .await
            .unwrap()
            .launch
            .is_some());
        assert!(c
            .local_bot_settings(launch(0))
            .await
            .unwrap()
            .launch
            .is_none());
        let profile_key = |language: &str| BotSettingKey {
            language_tag: Some(language.into()),
            ..BotSettingKey::new(72, BotSettingSection::Profile)
        };
        assert_eq!(
            c.local_bot_settings(profile_key("es"))
                .await
                .unwrap()
                .profile
                .unwrap()
                .display_name,
            "Private"
        );
        assert!(c
            .local_bot_settings(profile_key(""))
            .await
            .unwrap()
            .profile
            .is_none());
        let revision = g.bot_settings.load(Ordering::SeqCst);
        host.host
            .notify(
                prost_types::Any {
                    type_url: "type.googleapis.com/tinkle.v1.ReconciliationRequired".into(),
                    value: vec![],
                }
                .encode_to_vec(),
            )
            .await
            .unwrap();
        while g.bot_settings.load(Ordering::SeqCst) == revision {
            tokio::task::yield_now().await;
        }
        assert!(c.local_owned_bots().await.unwrap().bots.is_none());
        assert!(c
            .local_bot_settings(launch(i64::MAX))
            .await
            .unwrap()
            .launch
            .is_none());
        let prior_session = c.session_state.preference_epoch(&g).unwrap().0;
        let (held, ()) = tokio::join!(sweep.turn(&caller, &pass), async {
            let (r, reply) = calls.recv().await.unwrap();
            assert_eq!(r.method, rpc::LIST_OWNED_BOTS);
            // Keep the transport and cache incarnation while replacing the display lease.
            c.session_state.network(g.clone(), true);
            c.session_state.authentication(true);
            let successor = c.subscribe_session_state().await.unwrap();
            crate::session_review_tests::review(&successor).await;
            successor.stop();
            assert_ne!(
                c.session_state.preference_epoch(&g).unwrap().0,
                prior_session
            );
            reply.send(Outcome::Payload(list.encode_to_vec())).unwrap();
        });
        assert_eq!(held.unwrap(), Status::Failed);
        assert!(c.local_owned_bots().await.unwrap().bots.is_none());
        assert!(calls.is_empty());
        sub.stop();
        c.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}
