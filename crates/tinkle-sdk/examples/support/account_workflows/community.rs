//! The admitted human's group, channel and bot. Receipts carry no display rows.
use super::{payload, HandlerOutcome, Wire, OWNER};
use tinkle_sdk_schema::{
    methods::{botsservice as bots, channelsservice as channels, messagesservice as messages},
    proto::*,
};

const BOT: i64 = 9_007_199_254_740_993;
const CHANNEL: i64 = 9_007_199_254_740_995;

#[derive(Default)]
pub(super) struct Observations {
    ttl: i32,
    commands_changed: bool,
    channel_visible: bool,
    reviewed: bool,
}

fn channel() -> Chat {
    Chat {
        chat_id: CHANNEL,
        chat_type: ChatType::Channel as i32,
        title: "Announcements".into(),
        owner_id: OWNER,
        participants_count: 2,
        ..Default::default()
    }
}

fn user(id: i64) -> Option<User> {
    Some(User {
        user_type: Some(user::UserType::Data(user::UserData {
            id,
            ..Default::default()
        })),
    })
}

fn viewer() -> ChannelParticipant {
    ChannelParticipant {
        user: user(OWNER),
        role: ChannelParticipantRole::Owner as i32,
        ..Default::default()
    }
}

pub(super) fn group() -> Chat {
    Chat {
        chat_id: 7,
        chat_type: ChatType::Group as i32,
        title: "Fixture room".into(),
        about: "Team notes".into(),
        owner_id: OWNER,
        participants_count: 3,
        ..Default::default()
    }
}

fn fallback() -> BotCommandScope {
    BotCommandScope {
        scope: Some(bot_command_scope::Scope::Fallback(Default::default())),
    }
}

fn command(changed: bool) -> BotCommand {
    let (name, description) = if changed {
        ("status", "Show status")
    } else {
        ("help", "Show help")
    };
    BotCommand {
        name: name.into(),
        description: description.into(),
    }
}

impl Observations {
    pub(super) fn channel_change(&self, visible: bool) -> Option<update::Change> {
        if self.channel_visible == visible {
            return None;
        }
        Some(if visible {
            update::Change::ChatAdded(ChatAdded {
                chat: Some(Chat {
                    title: "Unverified".into(),
                    ..channel()
                }),
            })
        } else {
            update::Change::ChatRemoved(ChatRemoved { chat_id: CHANNEL })
        })
    }

    pub(super) fn commit_channel_visibility(&mut self, visible: bool) {
        self.channel_visible = visible;
    }

    pub(super) fn reply(&mut self, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
        // Compare the complete SDK-produced request, including absent versus default selectors.
        macro_rules! expect {
            ($request:expr) => {
                if bytes != $request.encode_to_vec() {
                    return None;
                }
            };
        }
        Some(match method {
            channels::GET_CHANNELS if self.channel_visible => {
                expect!(GetChannelsRequest {
                    channel_ids: vec![CHANNEL]
                });
                payload(GetChannelsResponse {
                    chats: vec![channel()],
                })
            }
            channels::GET_FULL_CHANNEL if self.channel_visible => {
                expect!(GetFullChannelRequest {
                    channel_id: CHANNEL
                });
                payload(GetFullChannelResponse {
                    full_channel: Some(ChannelFull {
                        chat: Some(channel()),
                        about: "Events".into(),
                        participants_count: 2,
                        admins_count: 1,
                        can_view_participants: true,
                        can_set_username: true,
                        slow_mode_seconds: 60,
                        join_request_enabled: true,
                        ..Default::default()
                    }),
                })
            }
            channels::GET_PARTICIPANT if self.channel_visible => {
                expect!(GetParticipantRequest {
                    channel_id: CHANNEL,
                    user_id: OWNER
                });
                payload(GetParticipantResponse {
                    participant: Some(viewer()),
                })
            }
            channels::GET_PARTICIPANTS if self.channel_visible => {
                let filter = GetParticipantsRequest::decode(bytes).ok()?.filter();
                expect!(GetParticipantsRequest {
                    channel_id: CHANNEL,
                    filter: filter as i32,
                    limit: 100,
                    ..Default::default()
                });
                let participants = match filter {
                    ChannelParticipantFilter::All => vec![
                        viewer(),
                        ChannelParticipant {
                            user: user(51),
                            role: ChannelParticipantRole::Member as i32,
                            ..Default::default()
                        },
                    ],
                    ChannelParticipantFilter::Banned => vec![],
                    _ => return None,
                };
                payload(GetParticipantsResponse {
                    count: participants.len() as i32,
                    participants,
                })
            }
            channels::GET_JOIN_REQUESTS if self.channel_visible => {
                expect!(GetJoinRequestsRequest {
                    channel_id: CHANNEL,
                    offset: 0,
                    limit: 100
                });
                let requests = if self.reviewed {
                    vec![]
                } else {
                    vec![ChannelJoinRequest {
                        user: user(i64::MAX),
                        date: None,
                    }]
                };
                payload(GetJoinRequestsResponse {
                    count: requests.len() as i32,
                    requests,
                })
            }
            channels::CHECK_USERNAME if self.channel_visible => {
                expect!(CheckUsernameRequest {
                    channel_id: CHANNEL,
                    username: "event_news".into()
                });
                payload(CheckUsernameResponse { available: true })
            }
            channels::HIDE_JOIN_REQUEST if self.channel_visible && !self.reviewed => {
                expect!(HideJoinRequestRequest {
                    channel_id: CHANNEL,
                    user_id: i64::MAX,
                    approved: false
                });
                self.reviewed = true;
                payload(HideJoinRequestResponse {
                    success: true,
                    updates: vec![],
                })
            }
            messages::GET_CHAT_DETAILS => {
                expect!(GetChatDetailsRequest { chat_id: 7 });
                payload(GetChatDetailsResponse {
                    chat_details: Some(ChatDetails {
                        chat: Some(group()),
                        ttl_period: self.ttl,
                        restricted_users: vec![RestrictedUser {
                            user_id: i64::MAX,
                            restricted_scopes: vec![ChatRestrictedScope::SendVoice as i32],
                            until_date: None,
                        }],
                        ..Default::default()
                    }),
                })
            }
            messages::GET_ROOM_MEMBERS => {
                expect!(GetRoomMembersRequest {
                    target: Some(RoomQueryTarget {
                        room: Some(room_query_target::Room::ChatId(7)),
                    }),
                    after_user_id: 0,
                    limit: 100,
                });
                payload(GetRoomMembersResponse {
                    members: [OWNER, 51, i64::MAX]
                        .into_iter()
                        .map(|user_id| Participant {
                            user_id,
                            is_admin: user_id == 51,
                            joined_at: None,
                        })
                        .collect(),
                    next_after_user_id: 0,
                })
            }
            messages::SET_HISTORY_TTL if self.ttl == 0 => {
                expect!(SetHistoryTtlRequest {
                    target: Some(Target {
                        kind: Some(target::Kind::ChatId(7)),
                    }),
                    period: 86_400,
                });
                self.ttl = 86_400;
                payload(SetHistoryTtlResponse {
                    success: true,
                    updates: vec![],
                })
            }
            bots::LIST_OWNED_BOTS if bytes.is_empty() => payload(ListOwnedBotsResponse {
                bots: vec![OwnedBot {
                    bot_id: BOT,
                    name: "Helper".into(),
                    username: "team_bot".into(),
                    active_usernames: vec!["team_bot".into(), "alias_bot".into()],
                }],
            }),
            bots::CAN_MESSAGE_ME => {
                expect!(CanMessageMeRequest { bot_id: BOT });
                payload(CanMessageMeResponse { can_send: false })
            }
            bots::GET_BOT_PROFILE => {
                expect!(GetBotProfileRequest {
                    bot_id: BOT,
                    language_tag: String::new(),
                });
                payload(GetBotProfileResponse {
                    profile: Some(LocalizedBotProfile {
                        display_name: "Helper".into(),
                        profile_summary: "Team helper".into(),
                        start_screen_description: "Choose a command".into(),
                    }),
                    requested_group_scopes: Some(ChatAdminScopes {
                        invite_users: true,
                        ..Default::default()
                    }),
                    requested_broadcast_scopes: None,
                })
            }
            bots::GET_LAUNCH_TARGET => {
                expect!(GetLaunchTargetRequest {
                    bot_id: BOT,
                    user_id: 0,
                });
                payload(GetLaunchTargetResponse {
                    launch_target: Some(BotLaunchTarget {
                        target: Some(bot_launch_target::Target::CommandList(Default::default())),
                    }),
                })
            }
            bots::GET_COMMANDS
                if bytes
                    == (GetCommandsRequest {
                        bot_id: BOT,
                        scope: Some(BotCommandScope {
                            scope: Some(bot_command_scope::Scope::ChatParticipant(
                                BotCommandScopeChatParticipant {
                                    chat_id: 7,
                                    user_id: i64::MAX,
                                },
                            )),
                        }),
                        language_tag: "es".into(),
                    })
                    .encode_to_vec() =>
            {
                payload(GetCommandsResponse {
                    commands: vec![BotCommand {
                        name: "ayuda".into(),
                        description: "Mostrar ayuda".into(),
                    }],
                })
            }
            bots::GET_COMMANDS => {
                expect!(GetCommandsRequest {
                    bot_id: BOT,
                    scope: Some(fallback()),
                    language_tag: String::new(),
                });
                payload(GetCommandsResponse {
                    commands: vec![command(self.commands_changed)],
                })
            }
            bots::SET_COMMANDS if !self.commands_changed => {
                expect!(SetCommandsRequest {
                    bot_id: BOT,
                    scope: Some(fallback()),
                    language_tag: String::new(),
                    commands: vec![command(true)],
                });
                self.commands_changed = true;
                payload(SetCommandsResponse {
                    success: true,
                    updates: vec![],
                })
            }
            _ => return None,
        })
    }
}
