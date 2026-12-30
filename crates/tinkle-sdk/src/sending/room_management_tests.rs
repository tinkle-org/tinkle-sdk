//! Seed the display separately so the peer sees only the command and any receipt repair.
use super::*;
use crate::{
    chats::{
        ChannelRestrictions, GroupRestriction, GroupRestrictions, RoomAdminRights, RoomProjection,
        RoomRow,
    },
    ChatId, Storage,
};
use p::ChannelParticipantRole as Role;
use prost::Message;
use tinkle_sdk_schema::methods::channelsservice as ch;

const MEMBER: i64 = 9_007_199_254_740_993;

fn room(kind: p::ChatType, owner: i64) -> p::Chat {
    p::Chat {
        chat_id: 7,
        owner_id: owner,
        chat_type: kind as i32,
        title: "Harbour".into(),
        ..Default::default()
    }
}

async fn display(client: &Client, kind: p::ChatType, role: Role) {
    let rights = (role == Role::Admin).then_some(p::ChatAdminScopes {
        invite_users: true,
        promote_participants: true,
        ..Default::default()
    });
    display_with_rights(client, kind, role, rights).await;
}

async fn display_with_rights(
    client: &Client,
    kind: p::ChatType,
    role: Role,
    rights: Option<p::ChatAdminScopes>,
) {
    client.session_generation().unwrap().room_demand.changed(7);
    RoomProjection {
        chat: room(kind, if role == Role::Owner { 42 } else { 17 }),
        ttl: (kind == p::ChatType::Group).then_some(0),
        settings: (kind != p::ChatType::Group).then_some(p::ChannelFull {
            can_view_participants: true,
            can_set_username: role == Role::Owner,
            ..Default::default()
        }),
        exact: vec![RoomRow {
            id: 42,
            role: role as i32,
            rights,
            ..Default::default()
        }],
        ..Default::default()
    }
    .seed(client)
    .await;
}

async fn attempt<T>(
    calls: &mut Calls,
    work: impl std::future::Future<Output = Result<T, TinkleError>>,
    path: &str,
    body: impl Message,
    response: Outcome,
) -> Result<T, TinkleError> {
    let mut work = Box::pin(work);
    let (request, reply) = tokio::select! {
        result = &mut work => panic!("unexpected early completion: {:?}", result.err()),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(request.method, path);
    assert_eq!(request.payload, body.encode_to_vec());
    reply.send(response).unwrap();
    let result = tokio::time::timeout(WAIT, work).await.unwrap();
    assert!(calls.is_empty());
    result
}

fn response(message: impl Message) -> Outcome {
    Outcome::Payload(message.encode_to_vec())
}

fn approval() -> Outcome {
    response(p::EditChatTitleResponse {
        success: true,
        updates: vec![],
    })
}

async fn unavailable(
    calls: &mut Calls,
    work: impl std::future::Future<Output = Result<(), TinkleError>>,
) {
    tokio::select! {
        result = tokio::time::timeout(WAIT, work) => {
            assert!(matches!(result.unwrap(), Err(TinkleError::Configuration(_))));
        }
        _ = calls.recv() => panic!("unavailable command reached peer"),
    }
    assert!(calls.is_empty());
}

#[tokio::test]
async fn group_metadata_and_demotion_require_current_ownership_and_confirmation() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(Storage::open_in_memory().unwrap()))).await;
    let chat = client.chat(ChatId::Room(7)).unwrap();
    let owner = || display(&client, p::ChatType::Group, Role::Owner);
    display(&client, p::ChatType::Group, Role::Admin).await;
    unavailable(&mut calls, chat.rename_room("Pier".into())).await;
    unavailable(&mut calls, chat.set_group_description("Quay".into())).await;
    unavailable(&mut calls, chat.set_history_ttl(86400)).await;
    unavailable(&mut calls, chat.set_group_admin(MEMBER, false)).await;

    owner().await;
    attempt(
        &mut calls,
        chat.rename_room("Pier".into()),
        rpc::EDIT_CHAT_TITLE,
        p::EditChatTitleRequest {
            chat_id: 7,
            title: "Pier".into(),
        },
        approval(),
    )
    .await
    .unwrap();
    unavailable(&mut calls, chat.set_history_ttl(86400)).await;

    owner().await;
    let result = attempt(
        &mut calls,
        chat.set_group_description("Quay".into()),
        rpc::UPDATE_CHAT_DESCRIPTION,
        p::UpdateChatDescriptionRequest {
            chat_id: 7,
            description: "Quay".into(),
        },
        response(p::UpdateChatDescriptionResponse::default()),
    )
    .await;
    assert!(matches!(result, Err(TinkleError::Sync(_))));
    unavailable(&mut calls, chat.set_group_description("Quay".into())).await;

    owner().await;
    attempt(
        &mut calls,
        chat.set_history_ttl(31_536_000),
        rpc::SET_HISTORY_TTL,
        p::SetHistoryTtlRequest {
            target: TARGET,
            period: 31_536_000,
        },
        response(p::SetHistoryTtlResponse {
            success: true,
            updates: vec![],
        }),
    )
    .await
    .unwrap();

    owner().await;
    assert!(matches!(
        chat.set_group_admin(42, false).await,
        Err(TinkleError::Codec(_))
    ));
    attempt(
        &mut calls,
        chat.set_group_admin(MEMBER, false),
        rpc::EDIT_CHAT_ADMIN,
        p::EditChatAdminRequest {
            chat_id: 7,
            user_id: MEMBER,
            is_admin: false,
        },
        response(p::EditChatAdminResponse {
            success: true,
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_settings_use_change_info_not_invitation_rights() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(Storage::open_in_memory().unwrap()))).await;
    let chat = client.chat(ChatId::Room(7)).unwrap();
    let editor = || {
        display_with_rights(
            &client,
            p::ChatType::Channel,
            Role::Admin,
            Some(p::ChatAdminScopes {
                change_info: true,
                ..Default::default()
            }),
        )
    };
    display(&client, p::ChatType::Channel, Role::Admin).await;
    unavailable(&mut calls, chat.rename_room("Pier".into())).await;
    unavailable(&mut calls, chat.set_participants_hidden(true)).await;
    unavailable(&mut calls, chat.set_pre_history_hidden(false)).await;
    unavailable(&mut calls, chat.set_slow_mode(60)).await;

    editor().await;
    unavailable(&mut calls, chat.review_join_request(MEMBER, true)).await;
    unavailable(&mut calls, chat.review_all_join_requests(true)).await;
    unavailable(&mut calls, chat.set_group_description("Quay".into())).await;
    // Unlike a group rename, a channel acknowledgment triggers an exact metadata read.
    let (renamed, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(chat.rename_room("Pier".into()), async {
            let (sent, reply) = calls.recv().await.unwrap();
            assert_eq!(sent.method, ch::EDIT_TITLE);
            assert_eq!(
                sent.payload,
                p::EditTitleRequest {
                    channel_id: 7,
                    title: "Pier".into(),
                }
                .encode_to_vec()
            );
            reply
                .send(response(p::EditTitleResponse {
                    success: true,
                    updates: vec![],
                }))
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
            reply
                .send(response(p::GetChannelsResponse {
                    chats: vec![room(p::ChatType::Channel, 17)],
                }))
                .unwrap();
        })
    })
    .await
    .unwrap();
    renamed.unwrap();
    unavailable(&mut calls, chat.set_participants_hidden(true)).await;
    editor().await;
    attempt(
        &mut calls,
        chat.set_participants_hidden(true),
        ch::TOGGLE_PARTICIPANTS_HIDDEN,
        p::ToggleParticipantsHiddenRequest {
            channel_id: 7,
            enabled: true,
        },
        response(p::ToggleParticipantsHiddenResponse {
            success: true,
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    editor().await;
    attempt(
        &mut calls,
        chat.set_pre_history_hidden(false),
        ch::TOGGLE_PRE_HISTORY_HIDDEN,
        p::TogglePreHistoryHiddenRequest {
            channel_id: 7,
            enabled: false,
        },
        response(p::TogglePreHistoryHiddenResponse {
            success: true,
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    editor().await;
    attempt(
        &mut calls,
        chat.set_join_approval(true),
        ch::TOGGLE_JOIN_REQUEST,
        p::ToggleJoinRequestRequest {
            channel_id: 7,
            enabled: true,
        },
        response(p::ToggleJoinRequestResponse {
            success: true,
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    for seconds in [86400, 0] {
        editor().await;
        attempt(
            &mut calls,
            chat.set_slow_mode(seconds),
            ch::TOGGLE_SLOW_MODE,
            p::ToggleSlowModeRequest {
                channel_id: 7,
                seconds,
            },
            response(p::ToggleSlowModeResponse {
                success: true,
                updates: vec![],
            }),
        )
        .await
        .unwrap();
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn join_receipts_do_not_authorize_leaving_or_deleting() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(Storage::open_in_memory().unwrap()))).await;
    let chat = client.chat(ChatId::Room(7)).unwrap();
    assert!(matches!(
        client.join_channel(0).await,
        Err(TinkleError::Codec(_))
    ));
    display(&client, p::ChatType::Broadcast, Role::Member).await;
    let result = attempt(
        &mut calls,
        client.join_channel(7),
        ch::JOIN_CHANNEL,
        p::JoinChannelRequest { channel_id: 7 },
        response(p::JoinChannelResponse {
            chat: Some(p::Chat {
                chat_id: 8,
                ..room(p::ChatType::Broadcast, 17)
            }),
            updates: vec![],
        }),
    )
    .await;
    assert!(matches!(result, Err(TinkleError::Codec(_))));
    unavailable(&mut calls, chat.leave_channel()).await;

    let joined = attempt(
        &mut calls,
        client.join_channel(7),
        ch::JOIN_CHANNEL,
        p::JoinChannelRequest { channel_id: 7 },
        response(p::JoinChannelResponse {
            chat: Some(room(p::ChatType::Broadcast, 17)),
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    assert_eq!(joined.id, 7);
    assert!(joined.broadcast);
    unavailable(&mut calls, chat.leave_channel()).await;
    display(&client, p::ChatType::Broadcast, Role::Member).await;
    unavailable(&mut calls, chat.delete_channel()).await;
    attempt(
        &mut calls,
        chat.leave_channel(),
        ch::LEAVE_CHANNEL,
        p::LeaveChannelRequest { channel_id: 7 },
        response(p::LeaveChannelResponse {
            success: true,
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    unavailable(&mut calls, chat.leave_channel()).await;

    for success in [false, true] {
        display(&client, p::ChatType::Channel, Role::Owner).await;
        let result = attempt(
            &mut calls,
            chat.delete_channel(),
            ch::DELETE_CHANNEL,
            p::DeleteChannelRequest { channel_id: 7 },
            response(p::DeleteChannelResponse {
                success,
                updates: vec![],
            }),
        )
        .await;
        if success {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(TinkleError::Sync(_))));
        }
        unavailable(&mut calls, chat.delete_channel()).await;
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn reviewers_can_approve_or_decline_one_or_all_without_reusing_authority() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(Storage::open_in_memory().unwrap()))).await;
    let chat = client.chat(ChatId::Room(7)).unwrap();
    let reviewer = || display(&client, p::ChatType::Channel, Role::Admin);
    for approved in [false, true] {
        reviewer().await;
        for invalid in [0, 17, 42] {
            assert!(matches!(
                chat.review_join_request(invalid, approved).await,
                Err(TinkleError::Codec(_))
            ));
        }
        attempt(
            &mut calls,
            chat.review_join_request(MEMBER, approved),
            ch::HIDE_JOIN_REQUEST,
            p::HideJoinRequestRequest {
                channel_id: 7,
                user_id: MEMBER,
                approved,
            },
            response(p::HideJoinRequestResponse {
                success: true,
                updates: vec![],
            }),
        )
        .await
        .unwrap();
        unavailable(&mut calls, chat.review_all_join_requests(approved)).await;
        reviewer().await;
        attempt(
            &mut calls,
            chat.review_all_join_requests(approved),
            ch::HIDE_ALL_JOIN_REQUESTS,
            p::HideAllJoinRequestsRequest {
                channel_id: 7,
                approved,
            },
            response(p::HideAllJoinRequestsResponse {
                success: true,
                updates: vec![],
            }),
        )
        .await
        .unwrap();
        unavailable(&mut calls, chat.review_join_request(MEMBER, approved)).await;
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_username_check_only_uses_the_selected_channel_and_current_rights() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db)).await;
    let channel = client.chat(ChatId::Room(7)).unwrap();
    let request = p::CheckUsernameRequest {
        channel_id: 7,
        username: "Town_Crier".into(),
    };
    let check = || channel.check_channel_username(request.username.clone());
    assert!(check().await.is_err());
    display(&client, p::ChatType::Broadcast, Role::Member).await;
    assert!(check().await.is_err());
    display(&client, p::ChatType::Broadcast, Role::Owner).await;
    for invalid in ["", "@news", "street view", "123news", "long_name_"] {
        assert!(channel
            .check_channel_username(invalid.into())
            .await
            .is_err());
    }
    assert!(calls.is_empty());
    for available in [false, true] {
        let got = attempt(
            &mut calls,
            check(),
            ch::CHECK_USERNAME,
            request.clone(),
            response(p::CheckUsernameResponse { available }),
        )
        .await
        .unwrap();
        assert_eq!(got, available);
    }
    for malformed in [vec![8, 2], vec![8, 1, 8, 0], vec![0xff]] {
        assert!(attempt(
            &mut calls,
            check(),
            ch::CHECK_USERNAME,
            request.clone(),
            Outcome::Payload(malformed)
        )
        .await
        .is_err());
    }
    let mut held = Box::pin(check());
    let (sent, reply) = tokio::select! {
        _ = &mut held => panic!("missing explicit check"),
        request = tokio::time::timeout(WAIT, calls.recv()) => request.unwrap().unwrap(),
    };
    assert_eq!(sent.method, ch::CHECK_USERNAME);
    client
        .session_generation()
        .unwrap()
        .profile_hint(&[p::Update {
            change: Some(Change::ChatMemberPermissionsChanged(
                p::ChatMemberPermissionsChanged {
                    chat_id: 7,
                    user_id: 42,
                },
            )),
        }]);
    reply
        .send(response(p::CheckUsernameResponse { available: true }))
        .unwrap();
    assert!(held.await.is_err());
    display(&client, p::ChatType::Channel, Role::Owner).await;
    let error = attempt(
        &mut calls,
        check(),
        ch::CHECK_USERNAME,
        request.clone(),
        Outcome::Error(syntra_core::proto::RpcError {
            code: crate::ErrorCode::PermissionDenied as i32,
            message: "private".into(),
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), crate::ErrorCode::PermissionDenied);
    assert!(!error.to_string().contains("private"));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn typed_group_actions_preserve_omission_deadlines_and_partial_invitations() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(Storage::open_in_memory().unwrap()))).await;
    let chat = client.chat(ChatId::Room(7)).unwrap();
    display(&client, p::ChatType::Group, Role::Owner).await;
    assert!(chat.delete_channel().await.is_err());
    assert!(chat.remove_group_member(42).await.is_err());
    let mut restrictions = GroupRestrictions {
        scopes: vec![GroupRestriction::SendMedia, GroupRestriction::SendText],
        until_seconds: Some(4_102_444_800),
        until_nanos: None,
    };
    assert!(chat
        .set_group_restrictions(MEMBER, restrictions.clone())
        .await
        .is_err());
    assert!(calls.is_empty());
    restrictions.until_nanos = Some(123);
    attempt(
        &mut calls,
        chat.set_group_restrictions(MEMBER, restrictions),
        rpc::EDIT_CHAT_RESTRICTED_SCOPES,
        p::EditChatRestrictedScopesRequest {
            chat_id: 7,
            user_id: MEMBER,
            restricted_scopes: vec![3, 13],
            until_date: Some(prost_types::Timestamp {
                seconds: 4_102_444_800,
                nanos: 123,
            }),
        },
        approval(),
    )
    .await
    .unwrap();
    // Even an acknowledgment without an update requires a fresh observation.
    assert!(chat.remove_group_member(MEMBER).await.is_err());
    display(&client, p::ChatType::Group, Role::Owner).await;
    let invite = attempt(
        &mut calls,
        chat.add_group_member(MEMBER),
        rpc::ADD_CHAT_PARTICIPANT,
        p::AddChatParticipantRequest {
            chat_id: 7,
            user_id: MEMBER,
            ..Default::default()
        },
        response(p::AddChatParticipantResponse {
            missing: vec![p::MissingInvitee {
                user_id: MEMBER,
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(invite.missing, [MEMBER]);
    assert!(invite.invited.is_empty());
    display(&client, p::ChatType::Group, Role::Owner).await;
    attempt(
        &mut calls,
        chat.set_group_description(String::new()),
        rpc::UPDATE_CHAT_DESCRIPTION,
        p::UpdateChatDescriptionRequest {
            chat_id: 7,
            description: String::new(),
        },
        approval(),
    )
    .await
    .unwrap();
    display(&client, p::ChatType::Group, Role::Owner).await;
    attempt(
        &mut calls,
        chat.set_history_ttl(0),
        rpc::SET_HISTORY_TTL,
        p::SetHistoryTtlRequest {
            target: TARGET,
            period: 0,
        },
        approval(),
    )
    .await
    .unwrap();
    display(&client, p::ChatType::Group, Role::Owner).await;
    attempt(
        &mut calls,
        chat.set_group_admin(MEMBER, true),
        rpc::EDIT_CHAT_ADMIN,
        p::EditChatAdminRequest {
            chat_id: 7,
            user_id: MEMBER,
            is_admin: true,
        },
        approval(),
    )
    .await
    .unwrap();
    display(&client, p::ChatType::Group, Role::Owner).await;
    attempt(
        &mut calls,
        chat.remove_group_member(MEMBER),
        rpc::REMOVE_CHAT_PARTICIPANT,
        p::RemoveChatParticipantRequest {
            chat_id: 7,
            user_id: MEMBER,
        },
        approval(),
    )
    .await
    .unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_rights_are_per_action_and_deletion_counts_are_not_message_ids() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(Storage::open_in_memory().unwrap()))).await;
    let chat = client.chat(ChatId::Room(7)).unwrap();
    display(&client, p::ChatType::Channel, Role::Admin).await;
    assert!(chat.delete_channel().await.is_err());
    assert!(chat.set_join_approval(false).await.is_err());
    assert!(chat
        .set_channel_restrictions(MEMBER, ChannelRestrictions::default())
        .await
        .is_err());
    assert!(chat
        .set_channel_admin(
            MEMBER,
            RoomAdminRights {
                change_info: true,
                ..Default::default()
            },
            String::new()
        )
        .await
        .is_err());
    assert!(chat.set_group_admin(MEMBER, true).await.is_err());
    assert!(calls.is_empty());
    let scope = RoomAdminRights {
        invite_users: true,
        ..Default::default()
    };
    // The actor (42) and room owner (17) are distinct for this admin.
    for subject in [42, 17] {
        assert!(matches!(
            chat.set_channel_admin(subject, scope, "Host".into()).await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert!(calls.is_empty());
    attempt(
        &mut calls,
        chat.set_channel_admin(MEMBER, scope, "Host".into()),
        ch::EDIT_ADMIN,
        p::EditAdminRequest {
            channel_id: 7,
            user_id: MEMBER,
            rank: "Host".into(),
            admin_scopes: Some(p::ChatAdminScopes {
                invite_users: true,
                ..Default::default()
            }),
        },
        approval(),
    )
    .await
    .unwrap();
    display(&client, p::ChatType::Channel, Role::Owner).await;
    assert!(chat.leave_channel().await.is_err());
    assert!(matches!(
        chat.set_slow_mode(86401).await,
        Err(TinkleError::Codec(_))
    ));
    assert!(calls.is_empty());
    attempt(
        &mut calls,
        chat.set_channel_restrictions(MEMBER, ChannelRestrictions::default()),
        ch::EDIT_BANNED,
        p::EditBannedRequest {
            channel_id: 7,
            user_id: MEMBER,
            banned_rights: Some(p::ChatBannedRights::default()),
        },
        approval(),
    )
    .await
    .unwrap();
    display(&client, p::ChatType::Channel, Role::Owner).await;
    let progress = attempt(
        &mut calls,
        chat.delete_participant_history(MEMBER),
        ch::DELETE_PARTICIPANT_HISTORY,
        p::DeleteParticipantHistoryRequest {
            channel_id: 7,
            user_id: MEMBER,
        },
        response(p::DeleteParticipantHistoryResponse {
            affected: Some(p::DeleteHistoryResponse {
                success: true,
                completed: Some(false),
                processed_count: u64::MAX,
                ..Default::default()
            }),
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    assert_eq!(progress.processed_count, u64::MAX);
    assert!(!progress.completed);
    display(&client, p::ChatType::Channel, Role::Owner).await;
    let invitation = attempt(
        &mut calls,
        chat.invite_to_channel(vec![MEMBER, 8]),
        ch::INVITE_TO_CHANNEL,
        p::InviteToChannelRequest {
            channel_id: 7,
            user_ids: vec![MEMBER, 8],
        },
        response(p::InviteToChannelResponse {
            invited_users: Some(p::InvitedUsers {
                users: vec![p::User {
                    user_type: Some(p::user::UserType::Data(p::user::UserData {
                        id: MEMBER,
                        ..Default::default()
                    })),
                }],
                missing_invitees: vec![p::MissingInvitee {
                    user_id: 8,
                    ..Default::default()
                }],
            }),
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    assert_eq!(invitation.invited, [MEMBER]);
    assert_eq!(invitation.missing, [8]);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_management_never_repeats_a_cancelled_or_uncertain_action() {
    let (client, host, mut calls) =
        connected(Some(Arc::new(Storage::open_in_memory().unwrap()))).await;
    let chat = client.chat(ChatId::Room(7)).unwrap();
    let result = attempt(
        &mut calls,
        client.create_channel("Harbour".into(), String::new(), true),
        ch::CREATE_CHANNEL,
        p::CreateChannelRequest {
            title: "Harbour".into(),
            broadcast: true,
            ..Default::default()
        },
        response(p::CreateChannelResponse {
            chat: Some(room(p::ChatType::Broadcast, 42)),
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    assert_eq!(result.id, 7);
    assert!(result.broadcast);
    assert!(chat.delete_channel().await.is_err());
    let joined = attempt(
        &mut calls,
        client.join_channel(7),
        ch::JOIN_CHANNEL,
        p::JoinChannelRequest { channel_id: 7 },
        response(p::JoinChannelResponse {
            chat: Some(room(p::ChatType::Channel, 19)),
            updates: vec![],
        }),
    )
    .await
    .unwrap();
    assert_eq!(joined.title, "Harbour");
    assert!(!joined.broadcast);
    display(&client, p::ChatType::Channel, Role::Owner).await;
    let mut approve = Box::pin(chat.review_join_request(MEMBER, true));
    let (sent, reply) = tokio::select! {
        result = &mut approve => panic!("unexpected early outcome: {result:?}"),
        request = tokio::time::timeout(WAIT, calls.recv()) => request.unwrap().unwrap(),
    };
    assert_eq!(sent.method, ch::HIDE_JOIN_REQUEST);
    assert_eq!(
        sent.payload,
        p::HideJoinRequestRequest {
            channel_id: 7,
            user_id: MEMBER,
            approved: true
        }
        .encode_to_vec()
    );
    drop(approve);
    let _ = reply.send(approval());
    assert!(chat.review_all_join_requests(true).await.is_err());
    display(&client, p::ChatType::Channel, Role::Owner).await;
    let result = attempt(
        &mut calls,
        chat.review_all_join_requests(false),
        ch::HIDE_ALL_JOIN_REQUESTS,
        p::HideAllJoinRequestsRequest {
            channel_id: 7,
            approved: false,
        },
        Outcome::Payload(vec![]),
    )
    .await;
    assert!(matches!(result, Err(TinkleError::Sync(_))));
    assert!(chat.review_all_join_requests(false).await.is_err());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}
