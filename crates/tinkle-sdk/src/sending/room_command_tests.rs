use super::*;

fn create() -> p::CreateChatRequest {
    p::CreateChatRequest {
        title: "group".into(),
        user_ids: vec![7, 8],
        ttl_period: Some(60),
        operation_id: i64::MAX,
    }
}

fn created() -> p::CreateChatResponse {
    p::CreateChatResponse {
        chat: Some(p::Chat {
            chat_id: 7,
            owner_id: 42,
            title: "group".into(),
            chat_type: p::ChatType::Group as i32,
            ..Default::default()
        }),
        users: vec![user()],
        missing: vec![p::MissingInvitee {
            user_id: 8,
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn start() -> p::StartBotRequest {
    p::StartBotRequest {
        bot: Some(p::Target {
            kind: Some(p::target::Kind::UserId(7)),
        }),
        target: TARGET,
        idempotency_key: i64::MIN,
        ..Default::default()
    }
}

fn started() -> p::StartBotResponse {
    p::StartBotResponse {
        message: Some(p::Message {
            message: "/start".into(),
            ..body(rpc::SEND_MESSAGE, 0)
        }),
        users: vec![user()],
        ..Default::default()
    }
}

async fn raw(
    client: &Client,
    calls: &mut Calls,
    method: &str,
    request: &[u8],
    reply: Vec<u8>,
) -> Result<Vec<u8>, TinkleError> {
    exchange(
        calls,
        method,
        request,
        reply,
        client.call_raw(method, request.to_vec(), 3000),
    )
    .await
}

#[tokio::test]
async fn group_and_bot_commands_bind_actor_target_and_original_wire() {
    let (client, host, mut calls) = connected(None).await;
    for (method, payload) in [
        (
            rpc::CREATE_CHAT,
            wire::joined([create().encode_to_vec(), wire::scalar(4, 1)]),
        ),
        (
            rpc::CREATE_CHAT,
            p::CreateChatRequest {
                operation_id: 0,
                ..create()
            }
            .encode_to_vec(),
        ),
        (
            rpc::CREATE_CHAT,
            p::CreateChatRequest {
                user_ids: vec![7, 42],
                ..create()
            }
            .encode_to_vec(),
        ),
        (
            rpc::ADD_CHAT_PARTICIPANT,
            p::AddChatParticipantRequest {
                chat_id: 7,
                user_id: 8,
                forward_limit: 1,
                operation_id: 0,
            }
            .encode_to_vec(),
        ),
        (
            rpc::START_BOT,
            p::StartBotRequest {
                bot: TARGET,
                ..start()
            }
            .encode_to_vec(),
        ),
        (
            rpc::START_BOT,
            p::StartBotRequest {
                bot: Some(p::Target {
                    kind: Some(p::target::Kind::UserId(42)),
                }),
                ..start()
            }
            .encode_to_vec(),
        ),
        (
            rpc::START_BOT,
            p::StartBotRequest {
                target: Some(p::Target {
                    kind: Some(p::target::Kind::UserId(8)),
                }),
                ..start()
            }
            .encode_to_vec(),
        ),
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
    for (method, request, reply) in [
        (
            rpc::CREATE_CHAT,
            create().encode_to_vec(),
            created().encode_to_vec(),
        ),
        (
            rpc::START_BOT,
            start().encode_to_vec(),
            started().encode_to_vec(),
        ),
    ] {
        let result = raw(&client, &mut calls, method, &request, reply.clone())
            .await
            .unwrap();
        let expected = if method == rpc::CREATE_CHAT {
            p::CreateChatResponse {
                users: vec![],
                ..created()
            }
            .encode_to_vec()
        } else {
            p::StartBotResponse {
                users: vec![],
                ..started()
            }
            .encode_to_vec()
        };
        assert_eq!(result, expected);
        for bad in [
            vec![],
            wire::joined([reply.clone(), wire::message(1, [])]),
            wire::joined([reply.clone(), wire::message(2, user().encode_to_vec())]),
        ] {
            assert!(matches!(
                raw(&client, &mut calls, method, &request, bad).await,
                Err(TinkleError::Codec(_))
            ));
        }
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn room_acknowledgments_never_merge_or_forward_update_frames() {
    let (client, host, mut calls) = connected(None).await;
    let mgr = client.live_mgr().await.unwrap();
    let mut revision = mgr.action_hint_revision();
    let hint = sibling(
        2,
        Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
            target: TARGET,
            message_ids: vec![8],
        }),
    );
    macro_rules! ack {
        ($method:ident, $call:ident, $req:expr) => {{
            let request = $req;
            let payload = request.encode_to_vec();
            let reply = wire::joined([
                wire::scalar(1, 1),
                hint.clone(),
                wire::message(2, [0xff]),
                hint.clone(),
            ]);
            let result = exchange(&mut calls, rpc::$method, &payload, reply, async {
                Ok(client.messages().$call(request).await?.encode_to_vec())
            })
            .await
            .unwrap();
            assert_eq!(result, wire::scalar(1, 1));
            revision += 1;
            assert_eq!(mgr.action_hint_revision(), revision);
            for bad in [vec![8, 2], vec![8, 0, 8, 1], vec![8, 1, 8, 1]] {
                assert!(matches!(
                    raw(&client, &mut calls, rpc::$method, &payload, bad).await,
                    Err(TinkleError::Codec(_))
                ));
            }
            assert!(raw(&client, &mut calls, rpc::$method, &payload, vec![])
                .await
                .unwrap()
                .is_empty());
        }};
    }
    ack!(
        EDIT_CHAT_TITLE,
        edit_chat_title,
        p::EditChatTitleRequest {
            chat_id: 7,
            title: "new".into()
        }
    );
    ack!(
        UPDATE_CHAT_DESCRIPTION,
        update_chat_description,
        p::UpdateChatDescriptionRequest {
            chat_id: 7,
            description: String::new()
        }
    );
    ack!(
        EDIT_CHAT_ADMIN,
        edit_chat_admin,
        p::EditChatAdminRequest {
            chat_id: 7,
            user_id: 8,
            is_admin: true
        }
    );
    ack!(
        EDIT_CHAT_RESTRICTED_SCOPES,
        edit_chat_restricted_scopes,
        p::EditChatRestrictedScopesRequest {
            chat_id: 7,
            user_id: 8,
            restricted_scopes: vec![11, 12],
            until_date: None
        }
    );
    ack!(
        REMOVE_CHAT_PARTICIPANT,
        remove_chat_participant,
        p::RemoveChatParticipantRequest {
            chat_id: 7,
            user_id: 8
        }
    );
    ack!(
        SET_HISTORY_TTL,
        set_history_ttl,
        p::SetHistoryTtlRequest {
            target: TARGET,
            period: 0
        }
    );
    client.close().await;
    host.close().await;
}

fn add() -> p::AddChatParticipantRequest {
    p::AddChatParticipantRequest {
        chat_id: 7,
        user_id: 7,
        forward_limit: 100,
        operation_id: i64::MAX,
    }
}

#[tokio::test]
async fn invite_receipts_are_disjoint_and_bound_across_generic_and_raw_calls() {
    let (client, host, mut calls) = connected(None).await;
    let req = add();
    let method = rpc::ADD_CHAT_PARTICIPANT;
    let missing = |id| p::MissingInvitee {
        user_id: id,
        ..Default::default()
    };
    for (users, missing, valid) in [
        (vec![], vec![missing(7)], true),
        (vec![user()], vec![], true),
        (vec![], vec![missing(8)], false),
        (vec![user()], vec![missing(7)], false),
        (vec![], vec![missing(7), missing(7)], false),
    ] {
        let expected = p::AddChatParticipantResponse {
            missing: missing.clone(),
            ..Default::default()
        }
        .encode_to_vec();
        let response = p::AddChatParticipantResponse {
            users,
            missing,
            updates: vec![],
        }
        .encode_to_vec();
        let result = exchange(
            &mut calls,
            method,
            &req.encode_to_vec(),
            response.clone(),
            async {
                let r: p::AddChatParticipantResponse =
                    client.files().call(method, &req, 3000).await?;
                Ok(r.encode_to_vec())
            },
        )
        .await;
        if valid {
            assert_eq!(result.unwrap(), expected);
        } else {
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
    }
    let reordered = wire::joined([
        wire::scalar(4, 71),
        wire::scalar(3, 5),
        wire::scalar(2, 7),
        wire::scalar(1, 7),
    ]);
    let result = raw(&client, &mut calls, method, &reordered, vec![])
        .await
        .unwrap();
    assert!(result.is_empty());
    let request = start();
    let mut wrong = started();
    wrong.message.as_mut().unwrap().from_id = 71;
    let result = exchange(
        &mut calls,
        rpc::START_BOT,
        &request.encode_to_vec(),
        wrong.encode_to_vec(),
        async {
            let r: p::StartBotResponse = client
                .messages()
                .call(rpc::START_BOT, &request, 3000)
                .await?;
            Ok(r.encode_to_vec())
        },
    )
    .await;
    assert!(matches!(result, Err(TinkleError::Codec(_))));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn bot_start_binds_original_parameter_but_allows_a_current_edit() {
    let (client, host, mut calls) = connected(None).await;
    let request = p::StartBotRequest {
        start_param: "entry".into(),
        ..start()
    };
    for (text, edit, revision, valid) in [
        ("/start", None, 1, false),
        ("/start other", None, 1, false),
        ("/start entry", None, 0, false),
        ("/start entry", None, 1, true),
        ("edited", Some(0), 2, false),
        ("edited", Some(11), 2, true),
    ] {
        let mut response = started();
        let message = response.message.as_mut().unwrap();
        message.message = text.into();
        message.edit_date = edit.map(|seconds| prost_types::Timestamp { seconds, nanos: 0 });
        message.body_revision = Some(revision);
        let result = raw(
            &client,
            &mut calls,
            rpc::START_BOT,
            &request.encode_to_vec(),
            response.encode_to_vec(),
        )
        .await;
        assert_eq!(result.is_ok(), valid, "{text} {edit:?}");
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_room_disclosures_lose_to_an_independent_entity_withdrawal() {
    for (method, request, response) in [
        (
            rpc::CREATE_CHAT,
            create().encode_to_vec(),
            created().encode_to_vec(),
        ),
        (
            rpc::START_BOT,
            start().encode_to_vec(),
            started().encode_to_vec(),
        ),
        (
            rpc::ADD_CHAT_PARTICIPANT,
            add().encode_to_vec(),
            wire::message(2, user().encode_to_vec()),
        ),
    ] {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        seed(&db, 7);
        let mut work = Box::pin(client.call_raw(method, request, 3000));
        let (sent, reply) = tokio::select! {
            _ = &mut work => panic!("missing dispatch"),
            received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
        };
        assert_eq!(sent.method, method);
        db.capture_dialog_scope(OWNER)
            .unwrap()
            .withdraw_reply_chats(&db, &[7], || true)
            .unwrap();
        reply.send(Outcome::Payload(response)).unwrap();
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert!(db.get_chat(OWNER, 7).unwrap().is_none());
        assert!(!matches!(
            client.local_users(42, vec![7]).await.as_deref(),
            Ok([crate::LocalUser::Visible { .. }])
        ));
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

fn seed(db: &crate::Storage, id: i64) {
    let mut chat = created().chat.unwrap();
    chat.chat_id = id;
    db.upsert_chat(
        OWNER,
        &crate::cache_projector::encode_chat_row(&chat).unwrap(),
    )
    .unwrap();
}

fn commands() -> impl Iterator<Item = (&'static str, Vec<u8>, u32)> {
    [
        (rpc::CREATE_CHAT, create().encode_to_vec(), 4),
        (rpc::ADD_CHAT_PARTICIPANT, add().encode_to_vec(), 3),
        (rpc::START_BOT, start().encode_to_vec(), 4),
        (rpc::EDIT_CHAT_TITLE, vec![8, 7, 18, 1, 120], 2),
        (rpc::UPDATE_CHAT_DESCRIPTION, vec![8, 7], 2),
        (rpc::REMOVE_CHAT_PARTICIPANT, vec![8, 7, 16, 8], 2),
        (rpc::EDIT_CHAT_ADMIN, vec![8, 7, 16, 8], 2),
        (rpc::EDIT_CHAT_RESTRICTED_SCOPES, vec![8, 7, 16, 8], 2),
        (rpc::SET_HISTORY_TTL, vec![10, 2, 16, 7], 2),
    ]
    .into_iter()
    .chain(channel_command_tests::commands())
}

#[tokio::test]
async fn rename_rechecks_current_room_once_and_never_restores_a_withdrawal() {
    for withdrawn in [false, true] {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        seed(&db, 7);
        let request = p::EditChatTitleRequest {
            chat_id: 7,
            title: "requested".into(),
        };
        let messages = client.messages();
        let change = p::Update {
            change: Some(Change::ChatChanged(p::ChatChanged { chat_id: 7 })),
        };
        let (result, ()) = tokio::time::timeout(WAIT, async {
            tokio::join!(messages.edit_chat_title(request.clone()), async {
                let (sent, reply) = calls.recv().await.unwrap();
                assert_eq!(sent.method, rpc::EDIT_CHAT_TITLE);
                assert_eq!(sent.payload, request.encode_to_vec());
                reply
                    .send(Outcome::Payload(
                        p::EditChatTitleResponse {
                            success: true,
                            updates: vec![change.clone(), change],
                        }
                        .encode_to_vec(),
                    ))
                    .unwrap();
                let (read, reply) = calls.recv().await.unwrap();
                assert_eq!(read.method, rpc::GET_CHATS);
                assert_eq!(
                    read.payload,
                    p::GetChatsRequest { chat_ids: vec![7] }.encode_to_vec()
                );
                let cached = db.get_chat(OWNER, 7).unwrap().unwrap();
                assert_eq!(p::Chat::decode(&*cached.proto).unwrap().title, "group");
                if withdrawn {
                    db.capture_dialog_scope(OWNER)
                        .unwrap()
                        .withdraw_reply_chats(&db, &[7], || true)
                        .unwrap();
                }
                let chat = p::Chat {
                    title: "current".into(),
                    ..created().chat.unwrap()
                };
                reply
                    .send(Outcome::Payload(
                        p::GetChatsResponse { chats: vec![chat] }.encode_to_vec(),
                    ))
                    .unwrap();
            })
        })
        .await
        .unwrap();
        let ack = result.unwrap();
        assert!(ack.success && ack.updates.is_empty());
        let title = db
            .get_chat(OWNER, 7)
            .unwrap()
            .map(|row| p::Chat::decode(&*row.proto).unwrap().title);
        assert_eq!(title.as_deref(), (!withdrawn).then_some("current"));
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn room_command_cancellation_cannot_abandon_admitted_withdrawals() {
    for (method, request, tag) in commands() {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        if tinkle_sdk_schema::methods::is_channel_command(method) {
            channel_command_tests::seed(&db);
        } else {
            seed(&db, 7);
        }
        let row = crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0))
            .unwrap();
        db.apply_journal_page_fenced(OWNER, ROOM, &row, 21, 0)
            .unwrap();
        let before = crate::CancelToken::new();
        before.cancel();
        assert_eq!(
            client
                .call_raw_cancellable(method, request.clone(), 3000, &before)
                .await
                .unwrap_err()
                .code(),
            crate::ErrorCode::Cancelled
        );
        assert!(calls.is_empty());
        let token = crate::CancelToken::new();
        let mut work = Box::pin(client.call_raw_cancellable(method, request.clone(), 3000, &token));
        let (sent, reply) = tokio::select! {
            _ = &mut work => panic!("missing {method}"),
            received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
        };
        assert_eq!(sent.method, method);
        assert_eq!(sent.payload, request);
        let held = client.checkpoint_save.lock().await;
        let bytes = wire::joined([
            removal(tag, 100),
            sibling(tag, Change::ChatRemoved(p::ChatRemoved { chat_id: 7 })),
            addition(tag),
            vec![8, 1, 8, 0],
        ]);
        reply.send(Outcome::Payload(bytes)).unwrap();
        tokio::select! {
            _ = &mut work => panic!("premature {method}"),
            wait = tokio::time::timeout(WAIT, async {
                while client.pending_message_withdrawals.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            }) => wait.unwrap(),
        }
        token.cancel();
        assert_eq!(work.await.unwrap_err().code(), crate::ErrorCode::Cancelled);
        assert!(client.cache_read_admission(method, OWNER).is_err());
        drop(held);
        tokio::time::timeout(WAIT, async {
            while client.pending_message_withdrawals.load(Ordering::SeqCst) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(db.get_chat(OWNER, 7).unwrap().is_none());
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(21));
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn room_commands_never_retry_denied_or_lost_requests() {
    for (method, request, _) in commands() {
        for denied in [true, false] {
            let (client, host, mut calls) = connected(None).await;
            let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
            let (sent, reply) = tokio::select! {
                _ = &mut work => panic!("missing {method}"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.method, method);
            assert_eq!(sent.payload, request);
            if denied {
                reply
                    .send(Outcome::Error(syntra_core::proto::RpcError {
                        code: crate::ErrorCode::PermissionDenied as i32,
                        message: "private".into(),
                    }))
                    .unwrap();
                let error = work.await.unwrap_err();
                assert_eq!(error.code(), crate::ErrorCode::PermissionDenied);
                assert!(!error.to_string().contains("private"));
            } else {
                host.suspend();
                let error = tokio::time::timeout(WAIT, work).await.unwrap().unwrap_err();
                assert!(error.is_unknown_outcome(), "{method}: {error}");
            }
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn rejected_room_replies_keep_independent_withdrawals_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rooms.sqlite");
    let open = || Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    seed(&db, 8);
    for (method, request, tag, bad) in [
        (
            rpc::CREATE_CHAT,
            create().encode_to_vec(),
            4,
            created().encode_to_vec().repeat(2),
        ),
        (
            rpc::ADD_CHAT_PARTICIPANT,
            add().encode_to_vec(),
            3,
            wire::message(1, wire::scalar(1, 8)),
        ),
        (
            rpc::START_BOT,
            start().encode_to_vec(),
            4,
            started().encode_to_vec(),
        ),
        (rpc::EDIT_CHAT_ADMIN, vec![8, 7, 16, 8], 2, vec![8, 0, 8, 1]),
    ] {
        seed(&db, 7);
        let removed = sibling(tag, Change::ChatRemoved(p::ChatRemoved { chat_id: 7 }));
        let ambiguous = wire::message(tag, wire::message(22, [8, 7, 8, 8]));
        let reply = wire::joined([bad, addition(tag), ambiguous, removed.clone(), removed]);
        assert!(
            matches!(
                raw(&client, &mut calls, method, &request, reply).await,
                Err(TinkleError::Codec(_))
            ),
            "{method}"
        );
        assert!(db.get_chat(OWNER, 7).unwrap().is_none());
        assert!(db.get_chat(OWNER, 8).unwrap().is_some());
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert!(!matches!(
            client.local_users(42, vec![7]).await.as_deref(),
            Ok([crate::LocalUser::Visible { .. }])
        ));
    }
    client.close().await;
    host.close().await;
    drop(client);
    drop(db);
    let reopened = open();
    assert!(reopened.get_chat(OWNER, 7).unwrap().is_none());
    assert!(reopened.get_chat(OWNER, 8).unwrap().is_some());
    assert_eq!(reopened.load_journal(OWNER, ROOM).unwrap(), None);
}

#[tokio::test]
async fn held_room_commands_cannot_cross_a_same_owner_wipe() {
    for (method, request, bytes) in [
        (
            rpc::CREATE_CHAT,
            create().encode_to_vec(),
            created().encode_to_vec(),
        ),
        (
            rpc::START_BOT,
            start().encode_to_vec(),
            started().encode_to_vec(),
        ),
        (rpc::SET_HISTORY_TTL, vec![10, 2, 16, 7], vec![8, 1]),
    ] {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let mut work = Box::pin(client.call_raw(method, request, 3000));
        let (sent, reply) = tokio::select! {
            _ = &mut work => panic!("missing dispatch"),
            received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
        };
        assert_eq!(sent.method, method);
        db.clear_principal(OWNER).unwrap();
        reply.send(Outcome::Payload(bytes)).unwrap();
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}
