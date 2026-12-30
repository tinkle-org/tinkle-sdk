use super::*;
use tinkle_sdk_schema::methods::botsservice as b;

const BOT: i64 = 72;

fn scope() -> Option<p::BotCommandScope> {
    Some(p::BotCommandScope {
        scope: Some(p::bot_command_scope::Scope::ChatParticipant(
            p::BotCommandScopeChatParticipant {
                chat_id: 17,
                user_id: i64::MAX,
            },
        )),
    })
}

fn launch() -> Option<p::BotLaunchTarget> {
    Some(p::BotLaunchTarget {
        target: Some(p::bot_launch_target::Target::MiniApp(
            p::BotLaunchTargetMiniApp {
                url: "https://bot.example/launch".into(),
                label: "Private".into(),
            },
        )),
    })
}

fn commands() -> [(&'static str, Vec<u8>); 9] {
    [
        (
            b::SET_COMMANDS,
            p::SetCommandsRequest {
                bot_id: BOT,
                scope: scope(),
                language_tag: "zh-Hant-TW".into(),
                commands: vec![p::BotCommand {
                    name: "help".into(),
                    description: "Help me".into(),
                }],
            }
            .encode_to_vec(),
        ),
        (
            b::CLEAR_COMMANDS,
            p::ClearCommandsRequest {
                bot_id: BOT,
                scope: scope(),
                language_tag: String::new(),
            }
            .encode_to_vec(),
        ),
        (
            b::SET_LAUNCH_TARGET,
            p::SetLaunchTargetRequest {
                bot_id: BOT,
                user_id: i64::MAX,
                launch_target: launch(),
            }
            .encode_to_vec(),
        ),
        (
            b::SET_REQUESTED_GROUP_SCOPES,
            p::SetRequestedGroupScopesRequest {
                bot_id: BOT,
                admin_scopes: Some(p::ChatAdminScopes {
                    change_info: true,
                    ..Default::default()
                }),
            }
            .encode_to_vec(),
        ),
        (
            b::SET_REQUESTED_BROADCAST_SCOPES,
            p::SetRequestedBroadcastScopesRequest {
                bot_id: BOT,
                admin_scopes: Some(Default::default()),
            }
            .encode_to_vec(),
        ),
        (
            b::UPDATE_BOT_PROFILE,
            p::UpdateBotProfileRequest {
                bot_id: BOT,
                profile_summary: Some(String::new()),
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        (
            b::SET_USERNAME_ACTIVE,
            p::SetUsernameActiveRequest {
                bot_id: BOT,
                username: "first_bot".into(),
                active: false,
            }
            .encode_to_vec(),
        ),
        (
            b::SET_USERNAME_ORDER,
            p::SetUsernameOrderRequest {
                bot_id: BOT,
                usernames: vec!["second_bot".into(), "first_bot".into()],
            }
            .encode_to_vec(),
        ),
        (
            b::ALLOW_MESSAGES_FROM,
            p::AllowMessagesFromRequest { bot_id: BOT }.encode_to_vec(),
        ),
    ]
}

#[tokio::test]
async fn bot_receipts_bind_original_wire_and_never_echo_private_siblings() {
    let (client, host, mut calls) = connected(None).await;
    let mut cases = commands().into_iter();
    macro_rules! run {
        ($method:ident, $call:ident, $req:ident) => {{
            let (method, payload) = cases.next().unwrap();
            assert_eq!(method, b::$method);
            let request = p::$req::decode(&*payload).unwrap();
            let private = sibling(
                2,
                Change::BotLaunchTargetChanged(p::BotLaunchTargetChanged {
                    bot_id: BOT + 1,
                    user_id: i64::MAX,
                }),
            );
            let mixed = wire::joined([
                private.clone(),
                wire::message(2, [255]),
                vec![8, 1],
                sibling(
                    2,
                    Change::BotPermissionsChanged(p::BotPermissionsChanged { bot_id: BOT }),
                ),
                private.clone(),
                wire::message(2, wire::message(999, [])),
            ]);
            let result = exchange(&mut calls, method, &payload, mixed, async {
                let reply = client.bots().$call(request).await?;
                assert!(reply.success && reply.updates.is_empty());
                Ok(reply.encode_to_vec())
            })
            .await
            .unwrap();
            assert_eq!(result, [8, 1]);
            let raw = || client.call_raw(method, payload.clone(), 3000);
            assert!(exchange(&mut calls, method, &payload, private, raw())
                .await
                .unwrap()
                .is_empty());
            for invalid in [vec![8, 1, 8, 0], vec![8, 2], vec![24, 1]] {
                assert!(matches!(
                    exchange(&mut calls, method, &payload, invalid, raw()).await,
                    Err(TinkleError::Codec(_))
                ));
            }
        }};
    }
    run!(SET_COMMANDS, set_commands, SetCommandsRequest);
    run!(CLEAR_COMMANDS, clear_commands, ClearCommandsRequest);
    run!(SET_LAUNCH_TARGET, set_launch_target, SetLaunchTargetRequest);
    run!(
        SET_REQUESTED_GROUP_SCOPES,
        set_requested_group_scopes,
        SetRequestedGroupScopesRequest
    );
    run!(
        SET_REQUESTED_BROADCAST_SCOPES,
        set_requested_broadcast_scopes,
        SetRequestedBroadcastScopesRequest
    );
    run!(
        UPDATE_BOT_PROFILE,
        update_bot_profile,
        UpdateBotProfileRequest
    );
    run!(
        SET_USERNAME_ACTIVE,
        set_username_active,
        SetUsernameActiveRequest
    );
    run!(
        SET_USERNAME_ORDER,
        set_username_order,
        SetUsernameOrderRequest
    );
    run!(
        ALLOW_MESSAGES_FROM,
        allow_messages_from,
        AllowMessagesFromRequest
    );
    assert!(cases.next().is_none());
    // Explicit default first, followed by the rest of the original request.
    let mut original = vec![24, 0];
    original.extend(commands()[6].1.iter());
    exchange(
        &mut calls,
        b::SET_USERNAME_ACTIVE,
        &original,
        vec![8, 1],
        client.call_raw(b::SET_USERNAME_ACTIVE, original.clone(), 3000),
    )
    .await
    .unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn bot_refusal_loss_and_cancellation_never_replay_or_undo_withdrawal() {
    for (method, request) in commands() {
        let (client, host, mut calls) = connected(None).await;
        let token = crate::CancelToken::new();
        token.cancel();
        assert_eq!(
            client
                .call_raw_cancellable(method, request.clone(), 3000, &token)
                .await
                .unwrap_err()
                .code(),
            crate::ErrorCode::Cancelled
        );
        assert!(calls.is_empty());
        for denial in [true, false] {
            let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
            let (sent, reply) = tokio::select! {
                e = &mut work => panic!("missing {method}: {e:?}"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.method, method);
            assert_eq!(sent.payload, request);
            if denial {
                reply
                    .send(Outcome::Error(syntra_core::proto::RpcError {
                        code: crate::ErrorCode::Aborted as i32,
                        message: "private".into(),
                    }))
                    .unwrap();
            } else {
                host.suspend();
            }
            let error = tokio::time::timeout(WAIT, work).await.unwrap().unwrap_err();
            if denial {
                assert_eq!(error.code(), crate::ErrorCode::Aborted);
                assert!(!error.to_string().contains("private"));
                assert!(!error.is_unknown_outcome());
            } else {
                assert!(error.is_unknown_outcome(), "{method}: {error}");
            }
            assert!(calls.is_empty());
        }
        client.close().await;
        host.close().await;
        tokio::time::timeout(WAIT, sticker_command_tests::interrupted(method, request))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn bot_rejects_merged_and_unscoped_requests_before_transport() {
    let (client, host, calls) = connected(None).await;
    for (method, mut payload) in commands() {
        payload.extend([8, 72]);
        assert!(matches!(
            client.call_raw(method, payload, 250).await,
            Err(TinkleError::Codec(_))
        ));
    }
    for (method, payload) in [
        (b::SET_COMMANDS, vec![8, 72, 18, 4, 10, 0, 18, 0]),
        (b::CLEAR_COMMANDS, vec![8, 72]),
        (b::SET_LAUNCH_TARGET, vec![8, 72, 26, 4, 10, 0, 18, 0]),
        (b::SET_REQUESTED_GROUP_SCOPES, vec![8, 72]),
        (b::SET_REQUESTED_BROADCAST_SCOPES, vec![8, 72, 18, 2, 8, 2]),
        (b::UPDATE_BOT_PROFILE, vec![8, 72, 18, 2, 101, 110]),
        (b::SET_USERNAME_ACTIVE, vec![8, 72, 18, 1, 64]),
        (b::SET_USERNAME_ORDER, vec![8, 72, 18, 1, 65, 18, 1, 97]),
        (b::ALLOW_MESSAGES_FROM, vec![8, 42]),
        (b::CAN_MESSAGE_ME, vec![]),
        (b::GET_BOT_PROFILE, vec![8, 72, 18, 1, 45]),
        (b::GET_COMMANDS, vec![8, 72, 18, 2, 42, 0]),
        (b::GET_LAUNCH_TARGET, vec![8, 72, 16, 0, 16, 9]),
        (b::LIST_OWNED_BOTS, vec![8, 72]),
    ] {
        assert!(
            matches!(
                client.call_raw(method, payload, 250).await,
                Err(TinkleError::Codec(_))
            ),
            "{method}"
        );
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn bot_reads_preserve_exact_selectors_order_and_unknown_scopes() {
    let (client, host, mut calls) = connected(None).await;
    macro_rules! read {
        ($method:ident, $call:ident, $req:expr, $reply:expr, $bad:expr) => {{
            let request = $req;
            let payload = request.encode_to_vec();
            let expected = $reply.encode_to_vec();
            let result = exchange(&mut calls, b::$method, &payload, expected.clone(), async {
                Ok(client.bots().$call(request).await?.encode_to_vec())
            })
            .await
            .unwrap();
            assert_eq!(result, expected);
            assert!(matches!(
                exchange(
                    &mut calls,
                    b::$method,
                    &payload,
                    $bad,
                    client.call_raw(b::$method, payload.clone(), 3000)
                )
                .await,
                Err(TinkleError::Codec(_))
            ));
        }};
    }
    let bot = p::OwnedBot {
        bot_id: BOT,
        username: "second".into(),
        active_usernames: vec!["second".into(), "first".into()],
        ..Default::default()
    };
    read!(
        LIST_OWNED_BOTS,
        list_owned_bots,
        p::ListOwnedBotsRequest {},
        p::ListOwnedBotsResponse {
            bots: vec![bot.clone()]
        },
        p::ListOwnedBotsResponse {
            bots: vec![bot.clone(), bot]
        }
        .encode_to_vec()
    );
    read!(
        GET_COMMANDS,
        get_commands,
        p::GetCommandsRequest {
            bot_id: BOT,
            scope: scope(),
            language_tag: "zh-Hant-TW".into(),
        },
        p::GetCommandsResponse::default(),
        vec![10, 0]
    );
    read!(
        GET_LAUNCH_TARGET,
        get_launch_target,
        p::GetLaunchTargetRequest {
            bot_id: BOT,
            user_id: i64::MAX,
        },
        p::GetLaunchTargetResponse {
            launch_target: launch()
        },
        vec![10, 0]
    );
    read!(
        GET_BOT_PROFILE,
        get_bot_profile,
        p::GetBotProfileRequest {
            bot_id: BOT,
            language_tag: "".into(),
        },
        p::GetBotProfileResponse {
            profile: Some(Default::default()),
            requested_group_scopes: Some(Default::default()),
            requested_broadcast_scopes: None,
        },
        vec![18, 0, 18, 0]
    );
    read!(
        CAN_MESSAGE_ME,
        can_message_me,
        p::CanMessageMeRequest { bot_id: BOT },
        p::CanMessageMeResponse { can_send: false },
        vec![8, 0, 8, 1]
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn block_without_bot_hints_invalidates_a_held_permission_read() {
    let (client, host, mut calls) = connected(None).await;
    let read = || client.call_raw(b::CAN_MESSAGE_ME, vec![8, 72], 3000);
    exchange(&mut calls, b::CAN_MESSAGE_ME, &[8, 72], vec![], read())
        .await
        .unwrap();
    let mut older = Box::pin(read());
    let (_, held) = tokio::select! {
        _ = &mut older => panic!("missing consent read"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    let (outcome, ()) = tokio::join!(client.block_user(42, BOT), async {
        let (sent, reply) = tokio::time::timeout(WAIT, calls.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            sent.method,
            tinkle_sdk_schema::methods::contactsservice::BLOCK
        );
        assert_eq!(
            p::BlockRequest::decode(&*sent.payload)
                .unwrap()
                .target
                .unwrap()
                .kind,
            Some(p::target::Kind::UserId(BOT))
        );
        assert!(matches!(read().await, Err(TinkleError::Sync(_))));
        reply.send(Outcome::Payload(vec![8, 1])).unwrap();
    });
    assert_eq!(
        outcome.unwrap(),
        crate::contact_reads::ContactBlockOutcome::Confirmed
    );
    held.send(Outcome::Payload(vec![8, 1])).unwrap();
    assert!(matches!(older.await, Err(TinkleError::Sync(_))));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn consent_ack_is_not_a_grant_and_fences_an_older_read() {
    let (client, host, mut calls) = connected(None).await;
    let payload = vec![8, 72];
    let read = || client.call_raw(b::CAN_MESSAGE_ME, payload.clone(), 3000);
    exchange(&mut calls, b::CAN_MESSAGE_ME, &payload, vec![], read())
        .await
        .unwrap();
    let mut older = Box::pin(read());
    let (_, held) = tokio::select! {
        _ = &mut older => panic!("missing consent read"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    exchange(
        &mut calls,
        b::ALLOW_MESSAGES_FROM,
        &payload,
        vec![8, 1],
        client.call_raw(b::ALLOW_MESSAGES_FROM, payload.clone(), 3000),
    )
    .await
    .unwrap();
    held.send(Outcome::Payload(vec![8, 1])).unwrap();
    assert!(matches!(older.await, Err(TinkleError::Sync(_))));
    assert!(
        exchange(&mut calls, b::CAN_MESSAGE_ME, &payload, vec![], read())
            .await
            .unwrap()
            .is_empty()
    );
    client.close().await;
    host.close().await;
}
