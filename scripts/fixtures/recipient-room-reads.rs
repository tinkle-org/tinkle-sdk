mod room_reads {
    use super::*;
    use rpc::{channelsservice as channels, messagesservice as messages};

    const GROUP: i64 = 71;
    const CHANNEL: i64 = 82;
    const DIALOG: i64 = 7;

    fn current(chat_id: i64) -> p::Chat {
        p::Chat {
            chat_id,
            chat_type: match chat_id {
                GROUP | DIALOG => p::ChatType::Group,
                CHANNEL => p::ChatType::Channel,
                _ => unreachable!(),
            } as i32,
            owner_id: OWNER,
            title: if chat_id == DIALOG { "Room" } else { "current" }.into(),
            ..Default::default()
        }
    }

    pub(super) fn changes() -> Vec<Change> {
        let added = |id| {
            Change::ChatAdded(p::ChatAdded {
                chat: Some(p::Chat {
                    title: "stale".into(),
                    ..current(id)
                }),
            })
        };
        vec![
            added(GROUP),
            added(CHANNEL),
            Change::ChatChanged(p::ChatChanged { chat_id: CHANNEL }),
            Change::ChatMembersChanged(p::ChatMembersChanged {
                chat_id: GROUP,
                user_ids: vec![8],
            }),
            Change::ChatMemberPermissionsChanged(p::ChatMemberPermissionsChanged {
                chat_id: GROUP,
                user_id: PEER,
            }),
            Change::ChatSettingsChanged(p::ChatSettingsChanged { chat_id: GROUP }),
            Change::JoinRequestsChanged(p::JoinRequestsChanged { chat_id: CHANNEL }),
            // The current channel has no photo. The hint cannot install one.
            Change::ChatPhotoRepresentationChanged(p::ChatPhotoRepresentationChanged {
                chat_id: CHANNEL,
                photo_id: 8,
                main_file_id: 10,
                representation_revision: 2,
            }),
        ]
    }

    fn members() -> Vec<p::Participant> {
        [OWNER, PEER]
            .into_iter()
            .map(|user_id| p::Participant {
                user_id,
                is_admin: user_id == OWNER,
                ..Default::default()
            })
            .collect()
    }

    pub(super) fn answer(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
        fn reply(bytes: &[u8], request: impl Message, response: impl Message) -> Vec<u8> {
            assert!(bytes == request.encode_to_vec());
            response.encode_to_vec()
        }
        let group_id = match method {
            messages::GET_CHAT_DETAILS => p::GetChatDetailsRequest::decode(bytes).unwrap().chat_id,
            messages::GET_ROOM_MEMBERS => match p::GetRoomMembersRequest::decode(bytes)
                .unwrap()
                .target
                .unwrap()
                .room
            {
                Some(p::room_query_target::Room::ChatId(id)) => id,
                _ => panic!("unexpected roster selector"),
            },
            _ => GROUP,
        };
        assert!(matches!(group_id, GROUP | DIALOG));
        Some(match method {
            messages::GET_CHATS => reply(
                bytes,
                p::GetChatsRequest {
                    chat_ids: vec![GROUP],
                },
                p::GetChatsResponse {
                    chats: vec![current(GROUP)],
                },
            ),
            messages::GET_ROOM_MEMBERS => reply(
                bytes,
                p::GetRoomMembersRequest {
                    target: Some(p::RoomQueryTarget {
                        room: Some(p::room_query_target::Room::ChatId(group_id)),
                    }),
                    after_user_id: 0,
                    limit: 100,
                },
                p::GetRoomMembersResponse {
                    members: members(),
                    next_after_user_id: 0,
                },
            ),
            messages::GET_CHAT_DETAILS => reply(
                bytes,
                p::GetChatDetailsRequest { chat_id: group_id },
                p::GetChatDetailsResponse {
                    chat_details: Some(p::ChatDetails {
                        chat: Some(current(group_id)),
                        participants: members(),
                        ttl_period: 60,
                        ..Default::default()
                    }),
                },
            ),
            channels::GET_CHANNELS => reply(
                bytes,
                p::GetChannelsRequest {
                    channel_ids: vec![CHANNEL],
                },
                p::GetChannelsResponse {
                    chats: vec![current(CHANNEL)],
                },
            ),
            channels::GET_FULL_CHANNEL => reply(
                bytes,
                p::GetFullChannelRequest {
                    channel_id: CHANNEL,
                },
                p::GetFullChannelResponse {
                    full_channel: Some(p::ChannelFull {
                        chat: Some(current(CHANNEL)),
                        can_view_participants: true,
                        ..Default::default()
                    }),
                },
            ),
            channels::GET_PARTICIPANT => reply(
                bytes,
                p::GetParticipantRequest {
                    channel_id: CHANNEL,
                    user_id: OWNER,
                },
                p::GetParticipantResponse {
                    participant: Some(p::ChannelParticipant {
                        user: Some(p::User {
                            user_type: Some(p::user::UserType::Data(p::user::UserData {
                                id: OWNER,
                                ..Default::default()
                            })),
                        }),
                        role: p::ChannelParticipantRole::Owner as i32,
                        ..Default::default()
                    }),
                },
            ),
            channels::GET_PARTICIPANTS => {
                use p::ChannelParticipantFilter::{All, Banned};
                let filter = p::GetParticipantsRequest::decode(bytes).unwrap().filter();
                assert!(matches!(filter, All | Banned));
                reply(
                    bytes,
                    p::GetParticipantsRequest {
                        channel_id: CHANNEL,
                        filter: filter as i32,
                        limit: 100,
                        ..Default::default()
                    },
                    p::GetParticipantsResponse::default(),
                )
            }
            channels::GET_JOIN_REQUESTS => reply(
                bytes,
                p::GetJoinRequestsRequest {
                    channel_id: CHANNEL,
                    offset: 0,
                    limit: 100,
                },
                p::GetJoinRequestsResponse::default(),
            ),
            _ => return None,
        })
    }

    pub(super) fn verify_repair_counts(reads: &[String]) {
        for (method, count) in [
            (messages::GET_CHATS, 1),
            (messages::GET_ROOM_MEMBERS, 1),
            (messages::GET_CHAT_DETAILS, 1), // permissions and settings share a read
            (channels::GET_CHANNELS, 2),     // representation and basic metadata
            (channels::GET_JOIN_REQUESTS, 1),
        ] {
            assert_eq!(reads.iter().filter(|m| m.as_str() == method).count(), count);
        }
    }

    pub(super) async fn verify(client: &Client, db: &rusqlite::Connection, reads: &[String]) {
        for method in reads {
            if method.starts_with("/tinkle.v1.MessagesService/")
                || method.starts_with("/tinkle.v1.ChannelsService/")
            {
                let name = method.rsplit('/').next().unwrap();
                assert!(
                    name.starts_with("Get")
                        || name.starts_with("List")
                        || name.starts_with("BatchGet")
                );
            }
        }
        let channel = client.chat(crate::ChatId::Room(CHANNEL)).unwrap();
        let group = client.chat(crate::ChatId::Room(GROUP)).unwrap();
        until(async || {
            channel.local_join_requests(None, 10).await.is_ok_and(|v| {
                v.coverage == crate::chats::LocalCoverage::Complete && v.requests.is_empty()
            }) && group
                .local_room_details()
                .await
                .is_ok_and(|v| v.details.is_some_and(|d| d.ttl_seconds == Some(60)))
        })
        .await;

        let storage = client.sqlite_storage().unwrap();
        for id in [GROUP, CHANNEL] {
            let row = storage.get_chat("user:42", id).unwrap().unwrap();
            assert!(row.proto == current(id).encode_to_vec());
        }
        let facts: Vec<(i64, i32, i32)> = db
            .prepare(
                "SELECT room,domain,items FROM recipient_room_reads_v1
                 JOIN recipient_room_values_v1 USING(principal,deployment,room,domain,selector)
                 WHERE principal='user:42' AND room IN (?,?) ORDER BY room,domain",
            )
            .unwrap()
            .query_map([GROUP, CHANNEL], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            facts
                == [
                    (GROUP, 1, 1),
                    (GROUP, 2, 2),
                    (GROUP, 3, 1),
                    (GROUP, 4, 1),
                    (CHANNEL, 1, 1),
                    (CHANNEL, 5, 0),
                ]
        );
    }
}
