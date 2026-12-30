mod room_reads {
    use super::*;
    use rpc::{channelsservice as channels, messagesservice as messages};

    const GROUP: i64 = 71;
    const CHANNEL: i64 = 82;

    fn current(chat_id: i64) -> p::Chat {
        p::Chat {
            chat_id,
            chat_type: match chat_id {
                GROUP => p::ChatType::Group,
                CHANNEL => p::ChatType::Channel,
                _ => unreachable!(),
            } as i32,
            owner_id: OWNER,
            title: "current".into(),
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
                        room: Some(p::room_query_target::Room::ChatId(GROUP)),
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
                p::GetChatDetailsRequest { chat_id: GROUP },
                p::GetChatDetailsResponse {
                    chat_details: Some(p::ChatDetails {
                        chat: Some(current(GROUP)),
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
        for (method, count) in [
            (messages::GET_CHATS, 1),
            (messages::GET_ROOM_MEMBERS, 1),
            (messages::GET_CHAT_DETAILS, 1), // permissions and settings share a read
            (channels::GET_CHANNELS, 2),     // representation and basic metadata
            (channels::GET_JOIN_REQUESTS, 1),
        ] {
            assert_eq!(reads.iter().filter(|m| m.as_str() == method).count(), count);
        }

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
