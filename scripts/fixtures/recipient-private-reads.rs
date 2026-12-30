mod private_reads {
    use super::*;
    use rpc::{boostsservice as boosts, botsservice as bots, paymentsservice as ledger};

    const BOT: i64 = 8;
    const PAYMENT: &str = "payment";
    const REFUND: &str = "refund";
    const LAB: i32 = p::PaymentEnvironment::Lab as i32;
    const END: i64 = 4_000_000_000;

    pub(super) fn changes() -> Vec<Change> {
        (48..=51)
            .chain(74..=78)
            .map(crate::client::cloud::fixture_change)
            .collect()
    }

    fn room() -> Option<p::RoomQueryTarget> {
        Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChatId(7)),
        })
    }

    pub(super) fn answer(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
        // Match the entire canonical request, including oneof choice and scope.
        let check =
            |request: Vec<u8>| assert!(bytes == request.as_slice(), "unexpected {method} selector");
        Some(match method {
            bots::LIST_OWNED_BOTS => {
                check(p::ListOwnedBotsRequest {}.encode_to_vec());
                p::ListOwnedBotsResponse {
                    bots: vec![p::OwnedBot {
                        bot_id: BOT,
                        name: "Assistant".into(),
                        username: "first_bot".into(),
                        active_usernames: vec!["first_bot".into()],
                    }],
                }
                .encode_to_vec()
            }
            bots::GET_BOT_PROFILE
                if bytes
                    == (p::GetBotProfileRequest {
                        bot_id: BOT,
                        language_tag: String::new(),
                    })
                    .encode_to_vec() =>
            {
                p::GetBotProfileResponse {
                    profile: Some(p::LocalizedBotProfile {
                        display_name: "Default".into(),
                        ..Default::default()
                    }),
                    requested_group_scopes: Some(Default::default()),
                    requested_broadcast_scopes: Some(Default::default()),
                }
                .encode_to_vec()
            }
            bots::GET_BOT_PROFILE => {
                check(
                    p::GetBotProfileRequest {
                        bot_id: BOT,
                        language_tag: "en".into(),
                    }
                    .encode_to_vec(),
                );
                p::GetBotProfileResponse {
                    profile: Some(p::LocalizedBotProfile {
                        display_name: "Assistant".into(),
                        ..Default::default()
                    }),
                    requested_group_scopes: Some(Default::default()),
                    requested_broadcast_scopes: Some(Default::default()),
                }
                .encode_to_vec()
            }
            bots::GET_COMMANDS
                if bytes
                    == (p::GetCommandsRequest {
                        bot_id: BOT,
                        scope: Some(p::BotCommandScope {
                            scope: Some(p::bot_command_scope::Scope::Fallback(Default::default())),
                        }),
                        language_tag: String::new(),
                    })
                    .encode_to_vec() =>
            {
                p::GetCommandsResponse::default().encode_to_vec()
            }
            bots::GET_COMMANDS => {
                check(
                    p::GetCommandsRequest {
                        bot_id: BOT,
                        scope: Some(p::BotCommandScope {
                            scope: Some(p::bot_command_scope::Scope::Fallback(Default::default())),
                        }),
                        language_tag: "en".into(),
                    }
                    .encode_to_vec(),
                );
                p::GetCommandsResponse {
                    commands: vec![p::BotCommand {
                        name: "help".into(),
                        description: "Show help".into(),
                    }],
                }
                .encode_to_vec()
            }
            bots::GET_LAUNCH_TARGET
                if bytes
                    == (p::GetLaunchTargetRequest {
                        bot_id: BOT,
                        user_id: 0,
                    })
                    .encode_to_vec() =>
            {
                p::GetLaunchTargetResponse {
                    launch_target: Some(p::BotLaunchTarget {
                        target: Some(p::bot_launch_target::Target::CommandList(Default::default())),
                    }),
                }
                .encode_to_vec()
            }
            bots::GET_LAUNCH_TARGET => {
                check(
                    p::GetLaunchTargetRequest {
                        bot_id: BOT,
                        user_id: OWNER,
                    }
                    .encode_to_vec(),
                );
                p::GetLaunchTargetResponse {
                    launch_target: Some(p::BotLaunchTarget {
                        target: Some(p::bot_launch_target::Target::MiniApp(
                            p::BotLaunchTargetMiniApp {
                                label: "Help".into(),
                                url: "https://example.org/help".into(),
                            },
                        )),
                    }),
                }
                .encode_to_vec()
            }
            bots::CAN_MESSAGE_ME => {
                check(p::CanMessageMeRequest { bot_id: BOT }.encode_to_vec());
                p::CanMessageMeResponse { can_send: false }.encode_to_vec()
            }
            ledger::GET_REFUND => {
                check(
                    p::GetRefundRequest {
                        lookup: Some(p::get_refund_request::Lookup::RefundId(REFUND.into())),
                    }
                    .encode_to_vec(),
                );
                p::GetRefundResponse {
                    refund: Some(p::Refund {
                        refund_id: REFUND.into(),
                        payment_id: PAYMENT.into(),
                        state: p::RefundState::Pending as i32,
                        revision: 2,
                    }),
                }
                .encode_to_vec()
            }
            ledger::GET_PAYMENT => {
                check(
                    p::GetPaymentRequest {
                        lookup: Some(p::get_payment_request::Lookup::PaymentId(PAYMENT.into())),
                    }
                    .encode_to_vec(),
                );
                p::GetPaymentResponse {
                    outcome: Some(p::get_payment_response::Outcome::Payment(p::Payment {
                        payment_id: PAYMENT.into(),
                        refund_id: Some(REFUND.into()),
                        environment: LAB,
                        revision: 2,
                        origin: p::PaymentOrigin::OtherInvoice as i32,
                        product_id: "fixture-product".into(),
                        invoice_id: Some("fixture-invoice".into()),
                        state: p::PaymentState::Succeeded as i32,
                        ..Default::default()
                    })),
                    entitlements: None,
                }
                .encode_to_vec()
            }
            ledger::GET_MY_ENTITLEMENTS => {
                check(p::GetMyEntitlementsRequest {}.encode_to_vec());
                p::GetMyEntitlementsResponse {
                    entitlements: Some(p::MyEntitlements {
                        environment: LAB,
                        revision: 2,
                        premium_until: Some(END),
                        billing_sources: vec![p::PremiumBillingSource {
                            billing_source_id: "fixture-source".into(),
                            product_id: "fixture-premium".into(),
                            origin: p::PaymentOrigin::Play as i32,
                            state: p::PremiumSourceState::Covered as i32,
                            covered_until: Some(END),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            boosts::GET_MY_BOOSTS => {
                check(p::GetMyBoostsRequest {}.encode_to_vec());
                p::GetMyBoostsResponse {
                    my_boosts: Some(p::MyBoosts {
                        revision: 2,
                        slot: Some(p::BoostSlot {
                            target: room(),
                            expires_at: END,
                        }),
                    }),
                }
                .encode_to_vec()
            }
            boosts::GET_BOOST_STATUS => {
                check(p::GetBoostStatusRequest { target: room() }.encode_to_vec());
                p::GetBoostStatusResponse {
                    revision: 2,
                    active_boost_count: 1,
                    shared_pin_limit: 7,
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    }

    pub(super) async fn verify(client: &Client, db: &rusqlite::Connection, reads: &[String]) {
        use crate::chats::{BoostInventoryState, BoostRoom};
        use crate::chats::{
            BotAudience, BotLaunchKind, BotSettingKey, BotSettingSection as Section,
        };
        let commands = |language: &str| BotSettingKey {
            language_tag: Some(language.into()),
            scope: Some(BotAudience::Fallback),
            ..BotSettingKey::new(BOT, Section::Commands)
        };
        let launch = |user_id| BotSettingKey {
            user_id: Some(user_id),
            ..BotSettingKey::new(BOT, Section::LaunchTarget)
        };
        until(async || {
            client
                .local_bot_settings(commands("en"))
                .await
                .is_ok_and(|v| {
                    v.commands
                        .is_some_and(|c| c.len() == 1 && c[0].name == "help")
                })
                && client
                    .local_bot_settings(commands(""))
                    .await
                    .is_ok_and(|v| v.commands.is_some_and(|c| c.is_empty()))
                && client
                    .local_bot_settings(launch(OWNER))
                    .await
                    .is_ok_and(|v| v.launch.is_some_and(|t| t.kind == BotLaunchKind::MiniApp))
                && client.local_bot_settings(launch(0)).await.is_ok_and(|v| {
                    v.launch
                        .is_some_and(|t| t.kind == BotLaunchKind::CommandList)
                })
        })
        .await;
        for method in [
            bots::LIST_OWNED_BOTS,
            bots::GET_COMMANDS,
            bots::GET_LAUNCH_TARGET,
            bots::GET_BOT_PROFILE,
            bots::CAN_MESSAGE_ME,
            ledger::GET_PAYMENT,
            ledger::GET_REFUND,
            ledger::GET_MY_ENTITLEMENTS,
            boosts::GET_MY_BOOSTS,
            boosts::GET_BOOST_STATUS,
        ] {
            assert!(reads.iter().any(|read| read == method), "missing {method}");
        }

        // Returning sessions retain sealed selectors, not authority to use old bot values.
        let counts: (i64, i64, i64, i64) = db
            .query_row(
                "SELECT (SELECT count(*) FROM recipient_bot_keys_v1
                     WHERE principal=?1 AND bot=8 AND length(sealed)=156),
                    (SELECT count(*) FROM recipient_benefits_v1
                     WHERE principal=?1 AND confirmed=1 AND length(floor)=8),
                    (SELECT count(*) FROM recipient_benefit_reads_v1
                     WHERE principal=?1 AND length(request)>0 AND state IS NOT NULL),
                    (SELECT count(*) FROM recipient_refund_links_v1
                     WHERE principal=?1 AND length(payment)=32 AND length(refund)=32)",
                ["user:42"],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(counts, (5, 5, 3, 1));
        assert!(matches!(
            client.local_boost_inventory().await.unwrap().state,
            BoostInventoryState::Assigned {
                owner_revision: 2,
                expires_at: END,
                room: BoostRoom::Group(7),
            }
        ));
    }
}
