use super::*;
use tinkle_sdk_schema::methods::channelsservice as ch;

fn create() -> p::CreateChannelRequest {
    p::CreateChannelRequest {
        title: "channel".into(),
        about: "description".into(),
        broadcast: true,
        ttl_period: Some(60),
    }
}

fn chat() -> p::Chat {
    p::Chat {
        chat_id: 7,
        owner_id: 42,
        title: create().title,
        about: create().about,
        chat_type: p::ChatType::Broadcast as i32,
        ..Default::default()
    }
}

fn created(chat: p::Chat) -> Vec<u8> {
    p::CreateChannelResponse {
        chat: Some(chat),
        updates: vec![],
    }
    .encode_to_vec()
}

fn rename() -> p::EditTitleRequest {
    p::EditTitleRequest {
        channel_id: 7,
        title: "requested".into(),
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
async fn creation_binds_original_actor_kind_and_fields_before_delivery() {
    let (client, host, mut calls) = connect_as(None, None).await;
    let req = create().encode_to_vec();
    let bytes = created(chat());
    for bad in [
        vec![],
        bytes.repeat(2),
        created(p::Chat {
            chat_id: 0,
            ..chat()
        }),
        created(p::Chat {
            owner_id: 7,
            ..chat()
        }),
        created(p::Chat {
            chat_type: 2,
            ..chat()
        }),
        created(p::Chat {
            title: "other".into(),
            ..chat()
        }),
        created(p::Chat {
            about: String::new(),
            ..chat()
        }),
        created(p::Chat {
            participants_count: -1,
            ..chat()
        }),
        wire::joined([
            bytes.clone(),
            sibling(2, Change::ChatRemoved(p::ChatRemoved { chat_id: 7 })),
        ]),
    ] {
        assert!(matches!(
            raw(&client, &mut calls, ch::CREATE_CHANNEL, &req, bad).await,
            Err(TinkleError::Codec(_))
        ));
    }
    let mgr = client.live_mgr().await.unwrap();
    let revision = mgr.action_hint_revision();
    let hint = sibling(
        2,
        Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
            target: TARGET,
            message_ids: vec![8],
        }),
    );
    let mixed = wire::joined([
        hint.clone(),
        wire::message(2, [0xff]),
        wire::message(2, wire::message(999, [])),
        bytes.clone(),
        hint,
    ]);
    let result = exchange(&mut calls, ch::CREATE_CHANNEL, &req, mixed, async {
        Ok(client
            .channels()
            .create_channel(create())
            .await?
            .encode_to_vec())
    })
    .await
    .unwrap();
    assert_eq!(result, bytes);
    assert_eq!(mgr.action_hint_revision(), revision + 1);
    assert_eq!(client.principal().await, crate::sync::UNKNOWN_PRINCIPAL);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn creation_receipt_does_not_install_or_prove_current_visibility() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let original = created(chat());
    let receipt = exchange(
        &mut calls,
        ch::CREATE_CHANNEL,
        &create().encode_to_vec(),
        wire::joined([
            original.clone(),
            sibling(2, Change::ChatAdded(p::ChatAdded { chat: Some(chat()) })),
            addition(2),
        ]),
        async {
            Ok(client
                .channels()
                .create_channel(create())
                .await?
                .encode_to_vec())
        },
    )
    .await
    .unwrap();
    assert_eq!(receipt, original);
    let id = p::CreateChannelResponse::decode(&*receipt)
        .unwrap()
        .chat
        .unwrap()
        .chat_id;
    let request = p::GetChannelsRequest {
        channel_ids: vec![id],
    };
    let read = exchange(
        &mut calls,
        ch::GET_CHANNELS,
        &request.encode_to_vec(),
        vec![],
        async {
            Ok(client
                .channels()
                .get_channels(request)
                .await?
                .encode_to_vec())
        },
    )
    .await
    .unwrap();
    assert!(p::GetChannelsResponse::decode(&*read)
        .unwrap()
        .chats
        .is_empty());
    assert!(db.get_chat(OWNER, id).unwrap().is_none());
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    client.close().await;
    host.close().await;
}

pub(super) fn seed(db: &crate::Storage) {
    db.upsert_chat(
        OWNER,
        &crate::cache_projector::encode_chat_row(&chat()).unwrap(),
    )
    .unwrap();
}

fn assign() -> p::ChannelsServiceUpdateUsernameRequest {
    p::ChannelsServiceUpdateUsernameRequest {
        channel_id: 7,
        username: "fixture_alias".into(),
    }
}

fn toggle(active: bool) -> p::ChannelsServiceToggleUsernameRequest {
    p::ChannelsServiceToggleUsernameRequest {
        channel_id: 7,
        username: assign().username,
        active,
    }
}

pub(super) fn commands() -> [(&'static str, Vec<u8>, u32); 17] {
    [
        (ch::CREATE_CHANNEL, create().encode_to_vec(), 2),
        (ch::EDIT_TITLE, rename().encode_to_vec(), 2),
        (ch::UPDATE_USERNAME, assign().encode_to_vec(), 2),
        (ch::TOGGLE_USERNAME, toggle(false).encode_to_vec(), 2),
        (ch::DELETE_CHANNEL, vec![8, 7], 2),
        (ch::JOIN_CHANNEL, vec![8, 7], 2),
        (ch::LEAVE_CHANNEL, vec![8, 7], 2),
        (ch::INVITE_TO_CHANNEL, vec![8, 7, 16, 8], 2),
        (ch::EDIT_ADMIN, vec![8, 7, 16, 8], 2),
        (ch::EDIT_BANNED, vec![8, 7, 16, 8], 2),
        (ch::DELETE_PARTICIPANT_HISTORY, vec![8, 7, 16, 8], 2),
        (ch::TOGGLE_PARTICIPANTS_HIDDEN, vec![8, 7], 2),
        (ch::TOGGLE_PRE_HISTORY_HIDDEN, vec![8, 7], 2),
        (ch::TOGGLE_SLOW_MODE, vec![8, 7], 2),
        (ch::TOGGLE_JOIN_REQUEST, vec![8, 7], 2),
        (ch::HIDE_JOIN_REQUEST, vec![8, 7, 16, 8], 2),
        (ch::HIDE_ALL_JOIN_REQUESTS, vec![8, 7], 2),
    ]
}

#[tokio::test]
async fn channel_receipts_survive_only_their_own_unrelated_withdrawals() {
    for (method, request) in [
        (ch::CREATE_CHANNEL, create().encode_to_vec()),
        (ch::JOIN_CHANNEL, vec![8, 7]),
    ] {
        for competing in [false, true] {
            let db = Arc::new(crate::Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(Some(db.clone())).await;
            let other = p::Chat {
                chat_id: 8,
                ..chat()
            };
            db.upsert_chat(
                OWNER,
                &crate::cache_projector::encode_chat_row(&other).unwrap(),
            )
            .unwrap();
            let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
            let (sent, reply) = tokio::select! {
                _ = &mut work => panic!("missing dispatch"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.method, method);
            if competing {
                // An absent row still has readers. Do not recapture after this write.
                db.capture_dialog_scope(OWNER)
                    .unwrap()
                    .withdraw_reply_chats(&db, &[7], || true)
                    .unwrap();
            }
            let removed = sibling(2, Change::ChatRemoved(p::ChatRemoved { chat_id: 8 }));
            reply
                .send(Outcome::Payload(wire::joined([
                    removed.clone(),
                    created(chat()),
                    removed,
                ])))
                .unwrap();
            let result = tokio::time::timeout(WAIT, work).await.unwrap();
            if competing {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap(), created(chat()));
            }
            assert!(db.get_chat(OWNER, 8).unwrap().is_none());
            assert!(db.get_chat(OWNER, 7).unwrap().is_none());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn title_ack_survives_invalid_readback_without_installing_metadata() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    seed(&db);
    for bad in [
        p::Chat {
            title: "  ".into(),
            ..chat()
        },
        p::Chat {
            title: "title\0".into(),
            ..chat()
        },
        p::Chat {
            title: "界".repeat(256),
            ..chat()
        },
        p::Chat {
            about: "bad\0".into(),
            ..chat()
        },
        p::Chat {
            about: "界".repeat(1001),
            ..chat()
        },
        p::Chat {
            owner_id: 0,
            ..chat()
        },
    ] {
        let api = client.channels();
        let (ack, ()) = tokio::time::timeout(WAIT, async {
            tokio::join!(api.edit_title(rename()), async {
                let (sent, reply) = calls.recv().await.unwrap();
                assert_eq!(sent.method, ch::EDIT_TITLE);
                reply.send(Outcome::Payload(vec![8, 1])).unwrap();
                let (read, reply) = calls.recv().await.unwrap();
                assert_eq!(read.method, ch::GET_CHANNELS);
                reply
                    .send(Outcome::Payload(
                        p::GetChannelsResponse { chats: vec![bad] }.encode_to_vec(),
                    ))
                    .unwrap();
            })
        })
        .await
        .unwrap();
        assert!(ack.unwrap().success);
        assert_eq!(
            db.get_chat(OWNER, 7).unwrap().unwrap().proto,
            chat().encode_to_vec()
        );
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn title_rechecks_original_channel_without_using_the_requested_value() {
    for (hints, withdrawn) in [(false, false), (true, false), (true, true)] {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        seed(&db);
        let api = client.channels();
        let change = p::Update {
            change: Some(Change::ChatChanged(p::ChatChanged { chat_id: 7 })),
        };
        let (result, ()) = tokio::time::timeout(WAIT, async {
            tokio::join!(api.edit_title(rename()), async {
                let (sent, reply) = calls.recv().await.unwrap();
                assert_eq!(sent.method, ch::EDIT_TITLE);
                assert_eq!(sent.payload, rename().encode_to_vec());
                reply
                    .send(Outcome::Payload(
                        p::EditTitleResponse {
                            success: true,
                            updates: if hints {
                                vec![change.clone(), change]
                            } else {
                                vec![]
                            },
                        }
                        .encode_to_vec(),
                    ))
                    .unwrap();
                let (read, reply) = calls.recv().await.unwrap();
                assert_eq!(read.method, ch::GET_CHANNELS);
                assert_eq!(
                    read.payload,
                    p::GetChannelsRequest {
                        channel_ids: vec![7]
                    }
                    .encode_to_vec()
                );
                if withdrawn {
                    db.capture_dialog_scope(OWNER)
                        .unwrap()
                        .withdraw_reply_chats(&db, &[7], || true)
                        .unwrap();
                }
                reply
                    .send(Outcome::Payload(
                        p::GetChannelsResponse {
                            chats: vec![p::Chat {
                                title: "current".into(),
                                ..chat()
                            }],
                        }
                        .encode_to_vec(),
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
        assert!(calls.is_empty());
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn channel_acks_are_singular_even_with_duplicate_or_unknown_siblings() {
    let (client, host, mut calls) = connected(None).await;
    let mgr = client.live_mgr().await.unwrap();
    let hint = sibling(
        2,
        Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
            target: TARGET,
            message_ids: vec![8],
        }),
    );
    macro_rules! ack {
        ($method:ident, $call:ident, $request:expr) => {{
            let request = $request;
            let payload = request.encode_to_vec();
            let before = mgr.action_hint_revision();
            let mixed = wire::joined([
                hint.clone(),
                wire::message(2, [0xff]),
                wire::scalar(1, 1),
                wire::message(2, wire::message(999, [])),
                hint.clone(),
            ]);
            let ack = exchange(&mut calls, ch::$method, &payload, mixed, async {
                Ok(client.channels().$call(request).await?.encode_to_vec())
            })
            .await
            .unwrap();
            assert_eq!(ack, wire::scalar(1, 1));
            assert_eq!(mgr.action_hint_revision(), before + 1);
            for bad in [vec![8, 2], vec![8, 0, 8, 1], vec![8, 1, 8, 1]] {
                assert!(matches!(
                    raw(&client, &mut calls, ch::$method, &payload, bad).await,
                    Err(TinkleError::Codec(_))
                ));
            }
            let refusal = raw(&client, &mut calls, ch::$method, &payload, addition(2))
                .await
                .unwrap();
            assert!(refusal.is_empty());
        }};
    }
    ack!(EDIT_TITLE, edit_title, rename());
    ack!(UPDATE_USERNAME, update_username, assign());
    ack!(TOGGLE_USERNAME, toggle_username, toggle(false));
    ack!(TOGGLE_USERNAME, toggle_username, toggle(true));
    ack!(
        DELETE_CHANNEL,
        delete_channel,
        p::DeleteChannelRequest { channel_id: 7 }
    );
    ack!(
        LEAVE_CHANNEL,
        leave_channel,
        p::LeaveChannelRequest { channel_id: 7 }
    );
    ack!(
        EDIT_ADMIN,
        edit_admin,
        p::EditAdminRequest {
            channel_id: 7,
            user_id: 8,
            ..Default::default()
        }
    );
    ack!(
        EDIT_BANNED,
        edit_banned,
        p::EditBannedRequest {
            channel_id: 7,
            user_id: 8,
            ..Default::default()
        }
    );
    ack!(
        TOGGLE_PARTICIPANTS_HIDDEN,
        toggle_participants_hidden,
        p::ToggleParticipantsHiddenRequest {
            channel_id: 7,
            enabled: true
        }
    );
    ack!(
        TOGGLE_PRE_HISTORY_HIDDEN,
        toggle_pre_history_hidden,
        p::TogglePreHistoryHiddenRequest {
            channel_id: 7,
            enabled: false
        }
    );
    ack!(
        TOGGLE_SLOW_MODE,
        toggle_slow_mode,
        p::ToggleSlowModeRequest {
            channel_id: 7,
            seconds: 86400
        }
    );
    ack!(
        TOGGLE_JOIN_REQUEST,
        toggle_join_request,
        p::ToggleJoinRequestRequest {
            channel_id: 7,
            enabled: true
        }
    );
    ack!(
        HIDE_JOIN_REQUEST,
        hide_join_request,
        p::HideJoinRequestRequest {
            channel_id: 7,
            user_id: 8,
            approved: true
        }
    );
    ack!(
        HIDE_ALL_JOIN_REQUESTS,
        hide_all_join_requests,
        p::HideAllJoinRequestsRequest {
            channel_id: 7,
            approved: false
        }
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_names_bind_one_selector_before_dispatch() {
    let (client, host, calls) = connected(None).await;
    for (method, body) in [
        (ch::TOGGLE_USERNAME, toggle(false).encode_to_vec().repeat(2)),
        (ch::UPDATE_USERNAME, assign().encode_to_vec().repeat(2)),
        (
            ch::TOGGLE_USERNAME,
            p::ChannelsServiceToggleUsernameRequest {
                channel_id: 0,
                ..toggle(true)
            }
            .encode_to_vec(),
        ),
        (
            ch::UPDATE_USERNAME,
            p::ChannelsServiceUpdateUsernameRequest {
                username: "@invalid".into(),
                ..assign()
            }
            .encode_to_vec(),
        ),
        (
            ch::UPDATE_USERNAME,
            p::UpdateUsernameRequest {
                username: assign().username,
            }
            .encode_to_vec(),
        ),
    ] {
        assert!(matches!(
            client.call_raw(method, body, 150).await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

fn settings(channel_id: i64, can_manage: bool) -> p::GetFullChannelResponse {
    p::GetFullChannelResponse {
        full_channel: Some(p::ChannelFull {
            chat: Some(p::Chat {
                chat_id: channel_id,
                ..chat()
            }),
            can_set_username: can_manage,
            ..Default::default()
        }),
    }
}

#[tokio::test]
async fn channel_settings_bind_the_response_to_the_requested_channel() {
    let (client, host, mut calls) = connected(None).await;
    let req = p::GetFullChannelRequest { channel_id: 7 };
    let full = settings(7, true).encode_to_vec();
    for wrong in [vec![], full.repeat(2), settings(8, true).encode_to_vec()] {
        let result = exchange(
            &mut calls,
            ch::GET_FULL_CHANNEL,
            &req.encode_to_vec(),
            wrong,
            async {
                Ok(client
                    .channels()
                    .get_full_channel(req)
                    .await?
                    .encode_to_vec())
            },
        )
        .await;
        assert!(matches!(result, Err(TinkleError::Codec(_))));
    }
    for permitted in [true, false] {
        let data = settings(7, permitted).encode_to_vec();
        assert_eq!(
            raw(
                &client,
                &mut calls,
                ch::GET_FULL_CHANNEL,
                &req.encode_to_vec(),
                data.clone()
            )
            .await
            .unwrap(),
            data
        );
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

// Assignment snapshots have an independent scope. An expired read grant,
// including a concurrently observed denial, must defeat a delayed snapshot.
#[tokio::test]
async fn denied_management_prevents_late_channel_readback() {
    for withheld in [true, false] {
        let (client, host, mut calls) = connected(None).await;
        let request = p::GetFullChannelRequest { channel_id: 7 }.encode_to_vec();
        // Finish the serialized first request before holding two reads.
        raw(
            &client,
            &mut calls,
            ch::GET_FULL_CHANNEL,
            &request,
            settings(7, true).encode_to_vec(),
        )
        .await
        .unwrap();
        let mut first = Box::pin(client.call_raw(ch::GET_FULL_CHANNEL, request.clone(), 3000));
        let (req, held) = tokio::select! {
            _=&mut first=>panic!("snapshot not requested"),
            sent=tokio::time::timeout(WAIT,calls.recv())=>sent.unwrap().unwrap(),
        };
        assert_eq!(req.method, ch::GET_FULL_CHANNEL);
        assert_eq!(req.payload, request);
        let (denial, ()) = tokio::join!(
            client.call_raw(ch::GET_FULL_CHANNEL, request.clone(), 3000),
            async {
                let (req, reply) = tokio::time::timeout(WAIT, calls.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(req.payload, request);
                if withheld {
                    reply
                        .send(Outcome::Payload(settings(7, false).encode_to_vec()))
                        .unwrap();
                    return;
                }
                reply
                    .send(Outcome::Error(syntra_core::proto::RpcError {
                        code: crate::ErrorCode::PermissionDenied as i32,
                        message: "private".into(),
                    }))
                    .unwrap();
            }
        );
        if withheld {
            assert_eq!(denial.unwrap(), settings(7, false).encode_to_vec());
        } else {
            assert_eq!(
                denial.unwrap_err().code(),
                crate::ErrorCode::PermissionDenied
            );
        }
        let previous = settings(7, true);
        #[cfg(tinkle_channel_usernames)]
        let previous = {
            let mut view = previous;
            view.full_channel.as_mut().unwrap().usernames = Some(p::ChannelUsernames {
                revision: 2,
                assignments: vec![p::ChannelUsername {
                    username: assign().username,
                    active: Some(true),
                }],
            });
            view
        };
        held.send(Outcome::Payload(previous.encode_to_vec()))
            .unwrap();
        assert!(matches!(first.await, Err(TinkleError::Sync(_))));
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[cfg(tinkle_channel_usernames)]
#[tokio::test]
async fn channel_names_are_current_only_on_the_exact_management_read() {
    let (client, host, mut calls) = connected(None).await;
    let read = |id| p::GetFullChannelRequest { channel_id: id }.encode_to_vec();
    let alias = |active| p::ChannelUsername {
        username: assign().username,
        active,
    };
    let snapshot = |id, permit, revision, assignments| {
        let mut reply = settings(id, permit);
        reply.full_channel.as_mut().unwrap().usernames = Some(p::ChannelUsernames {
            revision,
            assignments,
        });
        reply.encode_to_vec()
    };
    for bad in [
        snapshot(7, true, 0, vec![]),
        snapshot(7, false, 1, vec![alias(Some(true))]),
        snapshot(7, true, 1, vec![alias(None)]),
        snapshot(7, true, 1, vec![alias(Some(true)), alias(Some(false))]),
        snapshot(8, true, 1, vec![alias(Some(true))]),
        snapshot(
            7,
            true,
            1,
            vec![p::ChannelUsername {
                username: "@bad".into(),
                active: Some(true),
            }],
        ),
    ] {
        assert!(matches!(
            raw(&client, &mut calls, ch::GET_FULL_CHANNEL, &read(7), bad).await,
            Err(TinkleError::Codec(_))
        ));
    }
    for (revision, active) in [(2, true), (3, false), (4, true)] {
        let (method, request) = if revision == 2 {
            (ch::UPDATE_USERNAME, assign().encode_to_vec())
        } else {
            (ch::TOGGLE_USERNAME, toggle(active).encode_to_vec())
        };
        let receipt = wire::scalar(1, 1);
        assert_eq!(
            raw(&client, &mut calls, method, &request, receipt.clone())
                .await
                .unwrap(),
            receipt
        );
        for id in [7, 8] {
            let expected = snapshot(
                id,
                true,
                if id == 7 { revision } else { 1 },
                if id == 7 {
                    vec![alias(Some(active))]
                } else {
                    vec![]
                },
            );
            assert_eq!(
                raw(
                    &client,
                    &mut calls,
                    ch::GET_FULL_CHANNEL,
                    &read(id),
                    expected.clone()
                )
                .await
                .unwrap(),
                expected
            );
        }
    }
    let withheld = settings(7, false).encode_to_vec();
    assert_eq!(
        raw(
            &client,
            &mut calls,
            ch::GET_FULL_CHANNEL,
            &read(7),
            withheld.clone()
        )
        .await
        .unwrap(),
        withheld
    );
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_requests_preserve_original_bytes_and_reject_merged_or_foreign_selectors() {
    let (client, host, mut calls) = connected(None).await;
    for (method, bytes) in [
        (
            ch::CREATE_CHANNEL,
            p::CreateChannelRequest {
                title: " ".into(),
                ..create()
            }
            .encode_to_vec(),
        ),
        (
            ch::EDIT_TITLE,
            wire::joined([rename().encode_to_vec(), wire::scalar(1, 8)]),
        ),
        (
            ch::EDIT_TITLE,
            p::EditTitleRequest {
                title: "x".repeat(256),
                ..rename()
            }
            .encode_to_vec(),
        ),
        (ch::EDIT_ADMIN, vec![8, 7, 16, 8, 16, 9]),
        (ch::EDIT_BANNED, vec![8, 7]),
        (
            ch::TOGGLE_SLOW_MODE,
            p::ToggleSlowModeRequest {
                channel_id: 7,
                seconds: 86401,
            }
            .encode_to_vec(),
        ),
        (ch::INVITE_TO_CHANNEL, vec![8, 7, 16, 8, 16, 8]),
        (ch::INVITE_TO_CHANNEL, vec![8, 7, 16, 42]),
        (ch::HIDE_JOIN_REQUEST, vec![8, 7, 16, 8, 24, 2]),
    ] {
        assert!(
            matches!(
                client.call_raw(method, bytes, 250).await,
                Err(TinkleError::Codec(_))
            ),
            "{method}"
        );
        assert!(calls.is_empty());
    }
    let original = [18, 1, 97, 8, 7];
    assert_eq!(
        raw(&client, &mut calls, ch::EDIT_TITLE, &original, vec![8, 1])
            .await
            .unwrap(),
        [8, 1]
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn join_and_invite_bind_requested_channel_and_disjoint_participants() {
    let (client, host, mut calls) = connected(None).await;
    let join = p::JoinChannelRequest { channel_id: 7 };
    for bad in [
        vec![],
        created(p::Chat {
            owner_id: 0,
            ..chat()
        }),
        created(p::Chat {
            chat_id: 8,
            ..chat()
        }),
        created(p::Chat {
            chat_type: 1,
            ..chat()
        }),
    ] {
        assert!(matches!(
            raw(
                &client,
                &mut calls,
                ch::JOIN_CHANNEL,
                &join.encode_to_vec(),
                bad
            )
            .await,
            Err(TinkleError::Codec(_))
        ));
    }
    let joined = exchange(
        &mut calls,
        ch::JOIN_CHANNEL,
        &join.encode_to_vec(),
        created(chat()),
        async { Ok(client.channels().join_channel(join).await?.encode_to_vec()) },
    )
    .await
    .unwrap();
    assert_eq!(joined, created(chat()));
    let invite = p::InviteToChannelRequest {
        channel_id: 7,
        user_ids: vec![7, 8, 9],
    };
    for (id, valid) in [(7, false), (10, false), (8, true)] {
        let missing = p::MissingInvitee {
            user_id: id,
            ..Default::default()
        };
        let response = p::InviteToChannelResponse {
            invited_users: Some(p::InvitedUsers {
                users: vec![user()],
                missing_invitees: vec![missing.clone()],
            }),
            updates: vec![],
        };
        let result = exchange(
            &mut calls,
            ch::INVITE_TO_CHANNEL,
            &invite.encode_to_vec(),
            response.encode_to_vec(),
            async {
                let r: p::InviteToChannelResponse = client
                    .files()
                    .call(ch::INVITE_TO_CHANNEL, &invite, 3000)
                    .await?;
                Ok(r.encode_to_vec())
            },
        )
        .await;
        if valid {
            let receipt = p::InviteToChannelResponse::decode(&*result.unwrap())
                .unwrap()
                .invited_users
                .unwrap();
            assert_eq!(receipt.missing_invitees, [missing]);
            assert_eq!(receipt.users, [invited_id()]);
        } else {
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
    }
    client.close().await;
    host.close().await;
}

fn invited_id() -> p::User {
    p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id: 7,
            ..Default::default()
        })),
    }
}

#[tokio::test]
async fn mixed_roster_hints_do_not_erase_successful_invitation_identities() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let request = p::InviteToChannelRequest {
        channel_id: 9,
        user_ids: vec![7, 8],
    }
    .encode_to_vec();
    let active = |id, name: Option<&str>| p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id,
            name: name.map(str::to_owned),
            ..Default::default()
        })),
    };
    let response = |users| {
        p::InviteToChannelResponse {
            invited_users: Some(p::InvitedUsers {
                users,
                missing_invitees: vec![],
            }),
            updates: vec![],
        }
        .encode_to_vec()
    };
    for (chat_id, user_id) in [(11, 7), (9, 10), (9, 7)] {
        let members = sibling(
            2,
            Change::ChatMembersChanged(p::ChatMembersChanged {
                chat_id,
                user_ids: vec![user_id],
            }),
        );
        let permissions = sibling(
            2,
            Change::ChatMemberPermissionsChanged(p::ChatMemberPermissionsChanged {
                chat_id,
                user_id,
            }),
        );
        let bytes = wire::joined([
            members.clone(),
            response(vec![active(7, Some("private")), active(8, Some("another"))]),
            permissions,
            sibling(2, Change::UserChanged(p::UserChanged { user_id: 8 })),
            members,
        ]);
        let delivered = raw(&client, &mut calls, ch::INVITE_TO_CHANNEL, &request, bytes)
            .await
            .unwrap();
        assert_eq!(delivered, response(vec![active(7, None)]));
        assert!(!matches!(
            client.local_users(42, vec![7]).await.as_deref(),
            Ok([crate::LocalUser::Visible { .. }])
        ));
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn invitation_wire_only_discloses_a_confirmed_active_identity() {
    let (client, host, mut calls) = connected(None).await;
    let request = p::InviteToChannelRequest {
        channel_id: 9,
        user_ids: vec![7],
    }
    .encode_to_vec();
    let response = |user: p::User| {
        p::InviteToChannelResponse {
            invited_users: Some(p::InvitedUsers {
                users: vec![user],
                missing_invitees: vec![],
            }),
            updates: vec![],
        }
        .encode_to_vec()
    };
    let mut full = user();
    let Some(p::user::UserType::Data(data)) = full.user_type.as_mut() else {
        unreachable!()
    };
    data.phone_number = Some("private".into());
    data.verified = Some(true);
    data.username = Some("private".into());
    let result = raw(
        &client,
        &mut calls,
        ch::INVITE_TO_CHANNEL,
        &request,
        response(full),
    )
    .await
    .unwrap();
    assert_eq!(result, response(invited_id()));
    for denied in [
        Change::ChatRemoved(p::ChatRemoved { chat_id: 9 }),
        Change::ConversationAccessChanged(p::ConversationAccessChanged {
            target: Some(p::Target {
                kind: Some(p::target::Kind::ChatId(9)),
            }),
        }),
        Change::PeerBlockChanged(p::PeerBlockChanged {
            user_id: 7,
            blocked: true,
        }),
        Change::UserChanged(p::UserChanged { user_id: 7 }),
    ] {
        let bytes = wire::joined([
            response(user()),
            sibling(2, denied),
            sibling(
                2,
                Change::ChatMembersChanged(p::ChatMembersChanged {
                    chat_id: 9,
                    user_ids: vec![7],
                }),
            ),
        ]);
        let result = raw(&client, &mut calls, ch::INVITE_TO_CHANNEL, &request, bytes)
            .await
            .unwrap();
        assert_eq!(result, wire::message(1, []));
    }
    for inactive in [
        p::user::UserType::Empty(p::user::Empty { id: 7 }),
        p::user::UserType::Data(p::user::UserData {
            id: 7,
            deleted: Some(true),
            ..Default::default()
        }),
    ] {
        let bytes = response(p::User {
            user_type: Some(inactive),
        });
        assert!(
            raw(&client, &mut calls, ch::INVITE_TO_CHANNEL, &request, bytes)
                .await
                .is_err()
        );
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn wrapped_history_selects_one_hint_list_and_preserves_independent_withdrawals() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let request = p::DeleteParticipantHistoryRequest {
        channel_id: 7,
        user_id: 8,
    }
    .encode_to_vec();
    let method = ch::DELETE_PARTICIPANT_HISTORY;
    let mgr = client.live_mgr().await.unwrap();
    let initial = mgr.action_hint_revision();
    let progress = p::DeleteHistoryResponse {
        success: true,
        completed: Some(true),
        processed_count: u64::MAX,
        ..Default::default()
    };
    let hint = Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
        target: TARGET,
        message_ids: vec![8],
    });
    let removed = Change::ChatRemoved(p::ChatRemoved { chat_id: 7 });
    let nested = wire::message(
        1,
        wire::joined([
            progress.encode_to_vec(),
            sibling(6, hint.clone()),
            sibling(6, removed.clone()),
        ]),
    );
    seed(&db);
    let bytes = wire::joined([
        sibling(2, Change::ConfigurationChanged(Default::default())),
        nested,
    ]);
    let answer = raw(&client, &mut calls, method, &request, bytes)
        .await
        .unwrap();
    let receipt = p::DeleteParticipantHistoryResponse::decode(answer.as_slice()).unwrap();
    assert_eq!(receipt.affected, Some(progress.clone()));
    assert!(receipt.updates.is_empty());
    assert!(db.get_chat(OWNER, 7).unwrap().is_none());
    assert_eq!(mgr.action_hint_revision(), initial);
    let inner = wire::message(
        1,
        wire::joined([progress.encode_to_vec(), sibling(6, hint)]),
    );
    raw(&client, &mut calls, method, &request, inner.clone())
        .await
        .unwrap();
    assert_eq!(mgr.action_hint_revision(), initial + 1);
    let missing = p::DeleteHistoryResponse {
        completed: None,
        ..progress
    };
    for bad in [inner.repeat(2), wire::message(1, missing.encode_to_vec())] {
        seed(&db);
        let answer = raw(
            &client,
            &mut calls,
            method,
            &request,
            wire::joined([bad, sibling(2, removed.clone())]),
        )
        .await;
        assert!(matches!(answer, Err(TinkleError::Codec(_))));
        assert!(db.get_chat(OWNER, 7).unwrap().is_none());
    }
    let refused = raw(&client, &mut calls, method, &request, wire::message(1, []))
        .await
        .unwrap();
    let affected = p::DeleteParticipantHistoryResponse::decode(refused.as_slice())
        .unwrap()
        .affected
        .unwrap();
    assert!(!affected.success && affected.completed.is_none());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn participant_history_separates_nested_updates_from_progress() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let req = p::DeleteParticipantHistoryRequest {
        channel_id: 7,
        user_id: 8,
    };
    let mgr = client.live_mgr().await.unwrap();
    let before = mgr.action_hint_revision();
    let hint = Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
        target: TARGET,
        message_ids: vec![8],
    });
    let affected = p::DeleteHistoryResponse {
        success: true,
        completed: Some(false),
        processed_count: 2,
        ..Default::default()
    };
    let bytes = wire::joined([
        sibling(2, hint.clone()),
        wire::message(
            1,
            wire::joined([
                affected.encode_to_vec(),
                sibling(6, hint),
                wire::message(6, [0xff]),
            ]),
        ),
    ]);
    let result = exchange(
        &mut calls,
        ch::DELETE_PARTICIPANT_HISTORY,
        &req.encode_to_vec(),
        bytes,
        async {
            Ok(client
                .channels()
                .delete_participant_history(req)
                .await?
                .encode_to_vec())
        },
    )
    .await
    .unwrap();
    let reply = p::DeleteParticipantHistoryResponse::decode(&*result).unwrap();
    assert_eq!(reply.affected, Some(affected));
    assert!(reply.updates.is_empty());
    assert_eq!(mgr.action_hint_revision(), before + 1);
    seed(&db);
    let bad = wire::message(
        1,
        wire::joined([
            vec![8, 0, 8, 1],
            sibling(6, Change::ChatRemoved(p::ChatRemoved { chat_id: 7 })),
        ]),
    );
    assert!(matches!(
        raw(
            &client,
            &mut calls,
            ch::DELETE_PARTICIPANT_HISTORY,
            &req.encode_to_vec(),
            bad
        )
        .await,
        Err(TinkleError::Codec(_))
    ));
    assert!(db.get_chat(OWNER, 7).unwrap().is_none());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_channel_replies_cannot_cross_a_wipe_or_sign_out() {
    for (method, request, receipt) in [
        (
            ch::CREATE_CHANNEL,
            create().encode_to_vec(),
            created(chat()),
        ),
        (ch::EDIT_TITLE, rename().encode_to_vec(), vec![8, 1]),
        (ch::JOIN_CHANNEL, vec![8, 7], created(chat())),
    ] {
        for logout in [false, true] {
            let db = Arc::new(crate::Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(Some(db.clone())).await;
            let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
            let (sent, reply) = tokio::select! {
                _ = &mut work => panic!("missing dispatch"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.method, method);
            if logout {
                client.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
            } else {
                db.clear_principal(OWNER).unwrap();
            }
            seed(&db);
            let _ = reply.send(Outcome::Payload(receipt.clone()));
            assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
            assert!(db.get_chat(OWNER, 7).unwrap().is_some());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn contradictory_cached_kind_cannot_authorize_dispatch_or_disclosure() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    seed(&db);
    let wrong_kind = created(p::Chat {
        chat_type: p::ChatType::Channel as i32,
        ..chat()
    });
    assert!(
        raw(&client, &mut calls, ch::JOIN_CHANNEL, &[8, 7], wrong_kind)
            .await
            .is_err()
    );
    let group = p::Chat {
        chat_type: p::ChatType::Group as i32,
        ..chat()
    };
    db.upsert_chat(
        OWNER,
        &crate::cache_projector::encode_chat_row(&group).unwrap(),
    )
    .unwrap();
    assert!(client.channels().edit_title(rename()).await.is_err());
    assert!(calls.is_empty());
    assert!(raw(
        &client,
        &mut calls,
        ch::CREATE_CHANNEL,
        &create().encode_to_vec(),
        created(chat())
    )
    .await
    .is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn lost_title_reopens_for_an_independent_exact_read_not_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("title.sqlite");
    let open = || Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    seed(&db);
    let api = client.channels();
    let mut work = Box::pin(api.edit_title(rename()));
    let (sent, _held) = tokio::select! {
        _ = &mut work => panic!("missing dispatch"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, ch::EDIT_TITLE);
    assert_eq!(sent.payload, rename().encode_to_vec());
    host.suspend();
    let error = tokio::time::timeout(WAIT, work).await.unwrap().unwrap_err();
    assert!(error.is_unknown_outcome(), "{error:?}");
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    drop(client);
    drop(db);
    let db = open();
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let req = p::GetChannelsRequest {
        channel_ids: vec![rename().channel_id],
    };
    let current = p::GetChannelsResponse {
        chats: vec![p::Chat {
            title: rename().title,
            ..chat()
        }],
    };
    let result = exchange(
        &mut calls,
        ch::GET_CHANNELS,
        &req.encode_to_vec(),
        current.encode_to_vec(),
        async { Ok(client.channels().get_channels(req).await?.encode_to_vec()) },
    )
    .await
    .unwrap();
    assert_eq!(result, current.encode_to_vec());
    assert!(client.sending().jobs().await.unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn creation_and_title_withdrawals_survive_reopen_without_installing_siblings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("channels.sqlite");
    let open = || Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    for (method, request, receipt) in [
        (
            ch::CREATE_CHANNEL,
            create().encode_to_vec(),
            created(chat()).repeat(2),
        ),
        (ch::EDIT_TITLE, rename().encode_to_vec(), vec![8, 0, 8, 1]),
    ] {
        let db = open();
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        seed(&db);
        let other = p::Chat {
            chat_id: 8,
            ..chat()
        };
        db.upsert_chat(
            OWNER,
            &crate::cache_projector::encode_chat_row(&other).unwrap(),
        )
        .unwrap();
        let removed = sibling(2, Change::ChatRemoved(p::ChatRemoved { chat_id: 7 }));
        let ambiguous = wire::message(2, wire::message(22, [8, 7, 8, 8]));
        let bytes = wire::joined([removed.clone(), addition(2), receipt, ambiguous, removed]);
        assert!(matches!(
            raw(&client, &mut calls, method, &request, bytes).await,
            Err(TinkleError::Codec(_))
        ));
        client.close().await;
        host.close().await;
        drop(client);
        drop(db);
        let reopened = open();
        assert!(reopened.get_chat(OWNER, 7).unwrap().is_none());
        assert!(reopened.get_chat(OWNER, 8).unwrap().is_some());
        assert!(reopened.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert_eq!(reopened.load_journal(OWNER, ROOM).unwrap(), None);
    }
}
