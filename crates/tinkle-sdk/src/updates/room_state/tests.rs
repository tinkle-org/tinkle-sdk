use super::*;
use crate::{
    chats::{ChatId, LocalCoverage, RoomMemberFilter as Members, RoomRole},
    session_review_tests::support,
};
use std::sync::OnceLock;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel, ErrorCode,
};
use tinkle_sdk_schema::methods::{accountservice, connectionservice};
use tokio::sync::{mpsc, oneshot};

const USER: &str = "user:42";
type Replies = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

struct FixtureHost {
    gateway: syntra_net::tcp::HostHandle,
    unexpected: Arc<OnceLock<String>>,
}

impl FixtureHost {
    async fn close(self, mut calls: Replies) {
        self.gateway.close().await;
        assert!(
            self.unexpected.get().is_none(),
            "unexpected fixture RPC: {:?}",
            self.unexpected.get()
        );
        if let Ok((req, _)) = calls.try_recv() {
            panic!("unchecked room fixture RPC: {}", req.method);
        }
    }
}

async fn start(kind: i32) -> (Client, Client, Pass, FixtureHost, Replies) {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c = own_dialog_tests::client(
        support::config(listener.local_addr().unwrap()),
        db.clone(),
        8,
    );
    c.set_principal_user_id(42).await;
    let (store, status) = crate::enrollment::review_tests::fixture_store(&c, 4_102_444_800).await;
    c.bind_enrollment_store(store.clone()).await.unwrap();
    c.retirement
        .bind(support::trust(), &status, store, false, false);
    c.arm_retirement_schedule().await;
    let (tx, rx) = mpsc::channel(1);
    let mut security = support::server_security();
    security.mode = secure_channel::Mode::Returning;
    security.store = Some(Arc::new(own_dialog_tests::Keys));
    let unexpected = Arc::new(OnceLock::new());
    let unexpected_rpc = unexpected.clone();
    let server = async {
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            let unexpected = unexpected_rpc.clone();
            async move {
                let outcome = match r.method.as_str() {
                    accountservice::GET_SESSIONS => {
                        assert!(r.payload.is_empty());
                        Outcome::Payload(
                            p::GetSessionsResponse {
                                sessions: vec![p::Session {
                                    id: "12345678-1234-4234-8234-123456789abc".into(),
                                    current: true,
                                    active_date: 1,
                                    ..Default::default()
                                }],
                            }
                            .encode_to_vec(),
                        )
                    }
                    connectionservice::KEEP_ALIVE => {
                        let probe = p::KeepAliveRequest::decode(r.payload.as_slice()).unwrap();
                        Outcome::Payload(
                            p::KeepAliveResponse {
                                sequence: probe.sequence,
                            }
                            .encode_to_vec(),
                        )
                    }
                    messages::GET_CHATS
                    | messages::GET_CHAT_DETAILS
                    | messages::GET_ROOM_MEMBERS
                    | messages::SET_HISTORY_TTL
                    | channels::GET_CHANNELS
                    | channels::GET_FULL_CHANNEL
                    | channels::GET_PARTICIPANT
                    | channels::GET_PARTICIPANTS
                    | channels::GET_JOIN_REQUESTS => {
                        let (reply, wait) = oneshot::channel();
                        tx.send((r, reply)).await.unwrap();
                        wait.await.expect("room fixture dropped an expected reply")
                    }
                    method => {
                        // A worker panic or a swallowed client error alone need
                        // not fail the test. Check the first unexpected RPC at teardown.
                        unexpected.get_or_init(|| method.to_owned());
                        Outcome::Error(RpcError {
                            code: ErrorCode::Unimplemented as i32,
                            message: "unexpected room fixture RPC".into(),
                        })
                    }
                };
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap()
    };
    let (connected, gateway) = tokio::join!(c.connect(), server);
    connected.unwrap();
    let startup = c.subscribe_session_state().await.unwrap();
    crate::session_review_tests::review(&startup).await;
    startup.stop();
    let reader = c.for_session_generation(c.session_generation().unwrap());
    let pass = Pass {
        principal: USER.into(),
        id: 23,
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
    };
    pass.begin(&db).unwrap();
    cache_room(&db, &chat(kind));
    (
        c,
        reader,
        pass,
        FixtureHost {
            gateway,
            unexpected,
        },
        rx,
    )
}

fn cache_room(db: &Storage, chat: &p::Chat) {
    let id = chat.chat_id;
    db.upsert_chat(
        USER,
        &crate::cache_projector::encode_chat_row(chat).unwrap(),
    )
    .unwrap();
    db.upsert_dialog(
        USER,
        &tinkle_sdk_storage::DialogRow {
            peer_kind: "room".into(),
            peer_id: id,
            top_message: 0,
            unread_count: 0,
            read_inbox_max_id: 0,
            read_outbox_max_id: 0,
            pinned: false,
            proto: p::Dialog {
                target: Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(id)),
                }),
                ..Default::default()
            }
            .encode_to_vec(),
            origin_stream: String::new(),
            read_state_pending: false,
        },
    )
    .unwrap();
}

fn chat(chat_type: i32) -> p::Chat {
    p::Chat {
        chat_id: 7,
        title: "current".into(),
        owner_id: 42,
        chat_type,
        about: "group description".into(),
        participants_count: 501,
        ..Default::default()
    }
}

async fn request(
    rx: &mut Replies,
    method: &str,
    expected: impl Message,
) -> oneshot::Sender<Outcome> {
    let (req, reply) = timeout(PAGE_TIME, rx.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, method);
    assert_eq!(req.payload, expected.encode_to_vec());
    reply
}

fn send(reply: oneshot::Sender<Outcome>, v: impl Message) {
    reply.send(Outcome::Payload(v.encode_to_vec())).unwrap();
}

#[tokio::test]
async fn room_state_fixture_rejects_and_records_an_unexpected_rpc() {
    let (_client, reader, _pass, host, _calls) = start(1).await;
    let error = reader
        .update_rpc(
            messages::GET_HISTORY,
            &p::GetHistoryRequest {
                target: Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(7)),
                }),
                limit: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Unimplemented);
    assert_eq!(
        host.unexpected.get().map(String::as_str),
        Some(messages::GET_HISTORY)
    );
    host.gateway.close().await;
}

fn group() -> p::GetChatDetailsResponse {
    p::GetChatDetailsResponse {
        chat_details: Some(p::ChatDetails {
            chat: Some(chat(1)),
            ttl_period: 300,
            restricted_users: vec![p::RestrictedUser {
                user_id: 3,
                restricted_scopes: vec![p::ChatRestrictedScope::SendVoice as i32],
                until_date: None,
            }],
            ..Default::default()
        }),
    }
}

#[tokio::test]
async fn room_live_leaves_and_envelopes_withdraw_before_authorized_repair() {
    use p::update::Change;
    let (client, reader, pass, host, mut calls) = start(1).await;
    let g = reader.call_generation.as_ref().unwrap();
    let room = client.chat(ChatId::Room(7)).unwrap();
    let mut sweep = RoomSweep::default();
    let send_hint = |name: &str, value: Vec<u8>| {
        let type_url = if name == "Update" {
            tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.to_owned()
        } else {
            format!("type.googleapis.com/tinkle.v1.{name}")
        };
        host.gateway
            .host
            .notify(prost_types::Any { type_url, value }.encode_to_vec())
    };
    let changed = |change| {
        p::Update {
            change: Some(change),
        }
        .encode_to_vec()
    };
    for (name, payload) in [
        (
            "ChatAdded",
            p::ChatAdded {
                chat: Some(p::Chat {
                    title: "unverified".into(),
                    ..chat(1)
                }),
            }
            .encode_to_vec(),
        ),
        ("ChatChanged", p::ChatChanged { chat_id: 7 }.encode_to_vec()),
        (
            "Update",
            changed(Change::ChatMembersChanged(p::ChatMembersChanged {
                chat_id: 7,
                user_ids: vec![3],
            })),
        ),
        (
            "ChatMemberPermissionsChanged",
            p::ChatMemberPermissionsChanged {
                chat_id: 7,
                user_id: 42,
            }
            .encode_to_vec(),
        ),
        (
            "ChatSettingsChanged",
            p::ChatSettingsChanged { chat_id: 7 }.encode_to_vec(),
        ),
        (
            "JoinRequestsChanged",
            p::JoinRequestsChanged { chat_id: 7 }.encode_to_vec(),
        ),
        (
            "Update",
            changed(Change::ChatRemoved(p::ChatRemoved { chat_id: 7 })),
        ),
        (
            "ConversationAccessChanged",
            p::ConversationAccessChanged {
                target: Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(7)),
                }),
            }
            .encode_to_vec(),
        ),
    ] {
        RoomProjection {
            chat: chat(1),
            ttl: Some(0),
            ..Default::default()
        }
        .seed(&client)
        .await;
        assert_eq!(
            room.local_room_details()
                .await
                .unwrap()
                .details
                .unwrap()
                .title,
            "current"
        );
        let serial = g.room_demand.batch().unwrap().epoch;
        for _ in 0..2 {
            send_hint(name, payload.clone()).await.unwrap();
        }
        timeout(PAGE_TIME, async {
            while g.room_demand.batch().unwrap().epoch < serial + 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(g.room_demand.pending().unwrap().1, Some(vec![7]));
        if name == "Update" && g.room_demand.batch().unwrap().routes.get(&7) == Some(&0) {
            // Cross the notification queue after both database withdrawals.
            send_hint(
                "ChatSettingsChanged",
                p::ChatSettingsChanged { chat_id: 7 }.encode_to_vec(),
            )
            .await
            .unwrap();
            timeout(PAGE_TIME, async {
                while g.room_demand.batch().unwrap().epoch < serial + 3 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(client
                .sqlite_storage()
                .unwrap()
                .get_chat(USER, 7)
                .unwrap()
                .is_none());
        }
        assert!(room.local_room_details().await.unwrap().details.is_none());
        assert!(calls.try_recv().is_err());
    }
    // Withdrawal outranks a delayed addition. The merged selector is not
    // allowed to address either room.
    let serial = g.room_demand.batch().unwrap().epoch;
    send_hint(
        "ChatAdded",
        p::ChatAdded {
            chat: Some(chat(1)),
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
    send_hint("ChatChanged", vec![8, 7, 8, 8]).await.unwrap();
    send_hint(
        "ChatSettingsChanged",
        p::ChatSettingsChanged { chat_id: 7 }.encode_to_vec(),
    )
    .await
    .unwrap();
    timeout(PAGE_TIME, async {
        while g.room_demand.batch().unwrap().epoch < serial + 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(g.room_demand.batch().unwrap().routes.get(&7), Some(&0));
    assert_eq!(g.room_demand.pending().unwrap().1, Some(vec![7]));
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::CaughtUp);
    assert!(room.local_room_details().await.unwrap().details.is_none());
    assert!(calls.try_recv().is_err());
    host.close(calls).await;
}

#[tokio::test]
async fn room_changed_refreshes_only_the_matching_basic_row_before_private_details() {
    let (client, reader, pass, host, mut calls) = start(1).await;
    let g = reader.call_generation.as_ref().unwrap();
    let mut sweep = RoomSweep::default();
    let mut renamed = chat(1);
    renamed.title = "Renamed".into();
    host.gateway
        .host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.ChatChanged".into(),
                value: p::ChatChanged { chat_id: 7 }.encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    timeout(PAGE_TIME, async {
        while g.room_demand.visible(7).is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (status, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
        let reply = request(
            &mut calls,
            messages::GET_CHATS,
            p::GetChatsRequest { chat_ids: vec![7] },
        )
        .await;
        send(
            reply,
            p::GetChatsResponse {
                chats: vec![renamed.clone()],
            },
        );
    });
    assert_eq!(status.unwrap(), Status::CatchingUp);
    let db = client.sqlite_storage().unwrap();
    assert_eq!(
        db.get_chat(USER, 7).unwrap().unwrap().proto,
        renamed.encode_to_vec()
    );
    let room = client.chat(ChatId::Room(7)).unwrap();
    assert!(room.local_room_details().await.unwrap().details.is_none());
    let (status, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
        let reply = request(
            &mut calls,
            messages::GET_CHAT_DETAILS,
            p::GetChatDetailsRequest { chat_id: 7 },
        )
        .await;
        let mut details = group();
        let mut current = renamed;
        current.photo = Some(p::ChatPhoto {
            photo_id: i64::MAX,
            file_id: 15,
            ..Default::default()
        });
        details.chat_details.as_mut().unwrap().chat = Some(current);
        send(reply, details);
        let reply = request(
            &mut calls,
            messages::GET_ROOM_MEMBERS,
            p::GetRoomMembersRequest {
                target: Some(p::RoomQueryTarget {
                    room: Some(p::room_query_target::Room::ChatId(7)),
                }),
                limit: 100,
                after_user_id: 0,
            },
        )
        .await;
        send(reply, p::GetRoomMembersResponse::default());
    });
    assert_eq!(status.unwrap(), Status::CatchingUp);
    let details = room.local_room_details().await.unwrap().details.unwrap();
    assert_eq!(details.title, "Renamed");
    let photo = details.photo.unwrap();
    assert_eq!((photo.photo_id, photo.main_id), (i64::MAX, 15));
    assert!(calls.try_recv().is_err());
    host.close(calls).await;
}

#[tokio::test]
async fn room_state_group_live_pages_past_400_stay_partial_and_queries_are_local() {
    let (c, reader, pass, host, mut rx) = start(1).await;
    cache_room(
        &c.sqlite_storage().unwrap(),
        &p::Chat {
            chat_id: 8,
            ..chat(1)
        },
    );
    let room = c.chat(ChatId::Room(7)).unwrap();
    let mut sweep = RoomSweep::default();
    assert!(room.local_room_details().await.unwrap().details.is_none());
    // Serve the higher room before wrapping to the lower room's next page.
    for (id, after) in [
        (7, 0),
        (8, 0),
        (7, 100),
        (7, 200),
        (7, 300),
        (7, 400),
        (7, 500),
    ] {
        let (status, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
            if after == 0 {
                let mut details = group();
                details.chat_details.as_mut().unwrap().chat = Some(p::Chat {
                    chat_id: id,
                    ..chat(1)
                });
                send(
                    request(
                        &mut rx,
                        messages::GET_CHAT_DETAILS,
                        p::GetChatDetailsRequest { chat_id: id },
                    )
                    .await,
                    details,
                );
            }
            let reply = request(
                &mut rx,
                messages::GET_ROOM_MEMBERS,
                p::GetRoomMembersRequest {
                    target: Some(p::RoomQueryTarget {
                        room: Some(p::room_query_target::Room::ChatId(id)),
                    }),
                    after_user_id: after,
                    limit: 100,
                },
            )
            .await;
            if id == 8 {
                send(reply, p::GetRoomMembersResponse::default());
                return;
            }
            send(
                reply,
                p::GetRoomMembersResponse {
                    members: (after + 1..=(after + 100).min(501))
                        .map(|user_id| p::Participant {
                            user_id,
                            is_admin: user_id == 4,
                            joined_at: None,
                        })
                        .collect(),
                    next_after_user_id: if after == 500 { 0 } else { after + 100 },
                },
            );
        });
        assert!(matches!(status, Ok(Status::CatchingUp)));
    }
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::CaughtUp);
    let detail = room.local_room_details().await.unwrap().details.unwrap();
    assert_eq!(detail.viewer.unwrap().role, RoomRole::Owner);
    assert_eq!(detail.ttl_seconds, Some(300));
    assert_eq!(detail.about.as_deref(), Some("group description"));
    assert_eq!(
        room.local_room_member(3)
            .await
            .unwrap()
            .member
            .unwrap()
            .role,
        RoomRole::Restricted
    );
    let mut next = None;
    let mut count = 0;
    loop {
        let page = room
            .local_room_members(Members::All, next, 100)
            .await
            .unwrap();
        assert_eq!(page.coverage, LocalCoverage::Partial);
        count += page.members.len();
        next = page.next;
        if next.is_none() {
            break;
        }
        assert!(room
            .local_room_members(Members::Admins, next.clone(), 100)
            .await
            .is_err());
    }
    assert_eq!(count, 501);
    reader
        .call_generation
        .as_ref()
        .unwrap()
        .room_demand
        .changed(7);
    assert!(room.local_room_details().await.unwrap().details.is_none());
    assert!(rx.try_recv().is_err());
    host.close(rx).await;
}

fn user(id: i64) -> Option<p::User> {
    Some(p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id,
            name: Some("untrusted sidecar".into()),
            ..Default::default()
        })),
    })
}

#[tokio::test]
async fn room_state_channel_exact_viewer_restricted_filter_and_join_requests() {
    async fn channel_pages(rx: &mut Replies, offset: i32) {
        // Banned finishes in one page. Later turns must not query it again while
        // continuing the All and join-request selectors independently.
        let filters: &[_] = if offset == 0 {
            &[Filter::All, Filter::Banned]
        } else {
            &[Filter::All]
        };
        for &filter in filters {
            let (count, row) = if filter == Filter::All {
                (
                    2,
                    p::ChannelParticipant {
                        user: user(8 + i64::from(offset)),
                        role: Role::Member as i32,
                        ..Default::default()
                    },
                )
            } else {
                (
                    1,
                    p::ChannelParticipant {
                        user: user(10),
                        role: Role::Banned as i32,
                        banned_rights: Some(p::ChatBannedRights {
                            send_media: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
            };
            send(
                request(
                    rx,
                    channels::GET_PARTICIPANTS,
                    p::GetParticipantsRequest {
                        channel_id: 7,
                        filter: filter as i32,
                        query: None,
                        offset,
                        limit: 100,
                    },
                )
                .await,
                p::GetParticipantsResponse {
                    participants: vec![row],
                    count,
                },
            );
        }
        send(
            request(
                rx,
                channels::GET_JOIN_REQUESTS,
                p::GetJoinRequestsRequest {
                    channel_id: 7,
                    offset,
                    limit: 100,
                },
            )
            .await,
            p::GetJoinRequestsResponse {
                requests: vec![p::ChannelJoinRequest {
                    user: user(88 + i64::from(offset)),
                    date: None,
                }],
                count: 2,
            },
        );
    }

    let (c, reader, pass, host, mut rx) = start(2).await;
    let room = c.chat(ChatId::Room(7)).unwrap();
    let mut sweep = RoomSweep::default();
    let subject = p::Update {
        change: Some(p::update::Change::ChatMemberPermissionsChanged(
            p::ChatMemberPermissionsChanged {
                chat_id: 7,
                user_id: 19,
            },
        )),
    };
    reader
        .call_generation
        .as_ref()
        .unwrap()
        .profile_hint(&[subject.clone(), subject]);
    let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
        send(
            request(
                &mut rx,
                channels::GET_FULL_CHANNEL,
                p::GetFullChannelRequest { channel_id: 7 },
            )
            .await,
            p::GetFullChannelResponse {
                full_channel: Some(p::ChannelFull {
                    chat: Some(chat(2)),
                    about: "channel description".into(),
                    can_view_participants: true,
                    join_request_enabled: true,
                    ..Default::default()
                }),
            },
        );
        send(
            request(
                &mut rx,
                channels::GET_PARTICIPANT,
                p::GetParticipantRequest {
                    channel_id: 7,
                    user_id: 42,
                },
            )
            .await,
            p::GetParticipantResponse {
                participant: Some(p::ChannelParticipant {
                    user: user(42),
                    role: Role::Owner as i32,
                    admin_scopes: Some(p::ChatAdminScopes {
                        manage_participants: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            },
        );
        send(
            request(
                &mut rx,
                channels::GET_PARTICIPANT,
                p::GetParticipantRequest {
                    channel_id: 7,
                    user_id: 19,
                },
            )
            .await,
            p::GetParticipantResponse {
                participant: Some(p::ChannelParticipant {
                    user: user(19),
                    role: Role::Admin as i32,
                    rank: "Moderator".into(),
                    admin_scopes: Some(p::ChatAdminScopes {
                        manage_participants: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            },
        );
        channel_pages(&mut rx, 0).await;
    });
    assert!(matches!(result, Ok(Status::CatchingUp)));
    let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), channel_pages(&mut rx, 1));
    assert_eq!(result.unwrap(), Status::CatchingUp);
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::CaughtUp);
    let d = room.local_room_details().await.unwrap().details.unwrap();
    assert_eq!(d.about.as_deref(), Some("channel description"));
    assert!(d.viewer.unwrap().admin_rights.unwrap().manage_participants);
    let member = room.local_room_member(19).await.unwrap().member.unwrap();
    assert_eq!(member.rank.as_deref(), Some("Moderator"));
    assert!(member.admin_rights.unwrap().manage_participants);
    assert!(member.name.is_none());
    let banned = room
        .local_room_members(Members::Restricted, None, 5)
        .await
        .unwrap();
    assert_eq!(banned.coverage, LocalCoverage::Complete);
    assert!(banned.members[0].channel_restrictions.unwrap().send_media);
    let all = room
        .local_room_members(Members::All, None, 5)
        .await
        .unwrap();
    assert_eq!(all.coverage, LocalCoverage::Partial);
    assert!(all.next.is_none());
    assert_eq!(
        all.members
            .iter()
            .map(|row| row.user_id)
            .collect::<Vec<_>>(),
        [8, 9]
    );
    let page = room.local_join_requests(None, 5).await.unwrap();
    assert_eq!(page.coverage, LocalCoverage::Partial);
    assert!(page.next.is_none());
    let request_ids: Vec<_> = page.requests.iter().map(|row| row.user_id).collect();
    assert_eq!(request_ids, [88, 89]);
    assert!(page.requests.iter().all(|row| row.name.is_none()));
    reader
        .call_generation
        .as_ref()
        .unwrap()
        .room_demand
        .hints(&[p::Update {
            change: Some(p::update::Change::JoinRequestsChanged(
                p::JoinRequestsChanged { chat_id: 7 },
            )),
        }]);
    assert_eq!(
        room.local_join_requests(None, 5).await.unwrap().coverage,
        LocalCoverage::Unknown
    );
    assert!(rx.try_recv().is_err());
    host.close(rx).await;
}

#[tokio::test]
async fn room_state_rejects_wrong_kind_and_withdrawal_during_read() {
    let (c, reader, pass, host, mut rx) = start(1).await;
    let room = c.chat(ChatId::Room(7)).unwrap();
    let mut sweep = RoomSweep::default();
    for held in [true, false] {
        let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
            let reply = request(
                &mut rx,
                messages::GET_CHAT_DETAILS,
                p::GetChatDetailsRequest { chat_id: 7 },
            )
            .await;
            let mut value = group();
            if held {
                reader
                    .call_generation
                    .as_ref()
                    .unwrap()
                    .room_demand
                    .invalidate_all();
            } else {
                value.chat_details.as_mut().unwrap().chat = Some(chat(3));
            }
            send(reply, value);
        });
        assert!(result.is_ok());
        assert!(room.local_room_details().await.unwrap().details.is_none());
    }
    host.close(rx).await;
}

#[tokio::test]
async fn room_state_cancelled_claim_and_denied_roster_never_prove_empty() {
    let (c, reader, pass, host, mut rx) = start(1).await;
    let room = c.chat(ChatId::Room(7)).unwrap();
    let mut sweep = RoomSweep::default();
    let details = p::GetChatDetailsRequest { chat_id: 7 };
    let held = tokio::select! {
        _ = sweep.turn(&reader, &pass) => panic!("read completed without reply"),
        reply = request(&mut rx, messages::GET_CHAT_DETAILS, details) => reply,
    };
    let _ = held.send(Outcome::Payload(group().encode_to_vec()));
    assert!(room.local_room_details().await.unwrap().details.is_none());
    let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
        send(
            request(&mut rx, messages::GET_CHAT_DETAILS, details).await,
            group(),
        );
        let reply = request(
            &mut rx,
            messages::GET_ROOM_MEMBERS,
            p::GetRoomMembersRequest {
                target: Some(p::RoomQueryTarget {
                    room: Some(p::room_query_target::Room::ChatId(7)),
                }),
                after_user_id: 0,
                limit: 100,
            },
        )
        .await;
        reply
            .send(Outcome::Error(syntra_core::proto::RpcError {
                code: syntra_core::ErrorCode::NotFound as i32,
                message: "room not found".into(),
            }))
            .unwrap();
    });
    assert!(matches!(result, Ok(Status::Failed)));
    assert_eq!(
        room.local_room_members(Members::All, None, 10)
            .await
            .unwrap()
            .coverage,
        LocalCoverage::Unknown
    );
    assert!(room.local_room_member(3).await.unwrap().member.is_none());
    assert!(room
        .local_room_details()
        .await
        .unwrap()
        .details
        .unwrap()
        .viewer
        .is_none());
    assert!(room.set_history_ttl(0).await.is_err());
    assert!(rx.try_recv().is_err());
    host.close(rx).await;
}

#[tokio::test]
async fn room_state_ordinary_viewer_skips_both_privileged_channel_reads() {
    let (c, reader, pass, host, mut rx) = start(2).await;
    let room = c.chat(ChatId::Room(7)).unwrap();
    let mut sweep = RoomSweep::default();
    let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
        let reply = request(
            &mut rx,
            channels::GET_FULL_CHANNEL,
            p::GetFullChannelRequest { channel_id: 7 },
        )
        .await;
        send(
            reply,
            p::GetFullChannelResponse {
                full_channel: Some(p::ChannelFull {
                    chat: Some(p::Chat {
                        owner_id: 8,
                        ..chat(2)
                    }),
                    can_view_participants: true,
                    ..Default::default()
                }),
            },
        );
        let reply = request(
            &mut rx,
            channels::GET_PARTICIPANT,
            p::GetParticipantRequest {
                channel_id: 7,
                user_id: 42,
            },
        )
        .await;
        send(
            reply,
            p::GetParticipantResponse {
                participant: Some(p::ChannelParticipant {
                    user: user(42),
                    role: Role::Member as i32,
                    ..Default::default()
                }),
            },
        );
        let reply = request(
            &mut rx,
            channels::GET_PARTICIPANTS,
            p::GetParticipantsRequest {
                channel_id: 7,
                filter: Filter::All as i32,
                query: None,
                offset: 0,
                limit: 100,
            },
        )
        .await;
        // Explicit default count is valid even though a re-encode omits it.
        reply.send(Outcome::Payload(vec![16, 0])).unwrap();
    });
    assert!(matches!(result, Ok(Status::CatchingUp)));
    assert_eq!(
        room.local_room_members(Members::All, None, 1)
            .await
            .unwrap()
            .coverage,
        LocalCoverage::Complete
    );
    assert_eq!(
        room.local_room_members(Members::Restricted, None, 1)
            .await
            .unwrap()
            .coverage,
        LocalCoverage::Unknown
    );
    assert_eq!(
        room.local_join_requests(None, 1).await.unwrap().coverage,
        LocalCoverage::Unknown
    );
    assert!(rx.try_recv().is_err());
    host.close(rx).await;
}

#[tokio::test]
async fn channel_denial_malformed_pages_and_conflicting_actor_never_prove_membership() {
    let (client, reader, pass, host, mut calls) = start(2).await;
    let room = client.chat(ChatId::Room(7)).unwrap();
    let mut sweep = RoomSweep::default();
    for case in ["wrong-viewer", "bad-pages", "role-changed"] {
        client.session_generation().unwrap().room_demand.changed(7);
        let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
            let reply = request(
                &mut calls,
                channels::GET_FULL_CHANNEL,
                p::GetFullChannelRequest { channel_id: 7 },
            )
            .await;
            send(
                reply,
                p::GetFullChannelResponse {
                    full_channel: Some(p::ChannelFull {
                        chat: Some(p::Chat {
                            owner_id: 8,
                            ..chat(2)
                        }),
                        can_view_participants: true,
                        ..Default::default()
                    }),
                },
            );
            let reply = request(
                &mut calls,
                channels::GET_PARTICIPANT,
                p::GetParticipantRequest {
                    channel_id: 7,
                    user_id: 42,
                },
            )
            .await;
            send(
                reply,
                p::GetParticipantResponse {
                    participant: Some(p::ChannelParticipant {
                        user: user(if case == "wrong-viewer" { 11 } else { 42 }),
                        role: Role::Admin as i32,
                        admin_scopes: Some(p::ChatAdminScopes {
                            invite_users: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                },
            );
            if case == "wrong-viewer" {
                return;
            }
            let reply = request(
                &mut calls,
                channels::GET_PARTICIPANTS,
                p::GetParticipantsRequest {
                    channel_id: 7,
                    filter: Filter::All as i32,
                    query: None,
                    offset: 0,
                    limit: 100,
                },
            )
            .await;
            let ids: &[i64] = if case == "bad-pages" {
                &[51, 51]
            } else {
                &[42]
            };
            send(
                reply,
                p::GetParticipantsResponse {
                    count: ids.len() as i32,
                    participants: ids
                        .iter()
                        .map(|&id| p::ChannelParticipant {
                            user: user(id),
                            role: Role::Member as i32,
                            ..Default::default()
                        })
                        .collect(),
                },
            );
            let reply = request(
                &mut calls,
                channels::GET_JOIN_REQUESTS,
                p::GetJoinRequestsRequest {
                    channel_id: 7,
                    offset: 0,
                    limit: 100,
                },
            )
            .await;
            if case == "bad-pages" {
                send(
                    reply,
                    p::GetJoinRequestsResponse {
                        count: 1,
                        requests: vec![],
                    },
                );
            } else {
                reply
                    .send(Outcome::Error(syntra_core::proto::RpcError {
                        code: syntra_core::ErrorCode::NotFound as i32,
                        message: "not found".into(),
                    }))
                    .unwrap();
            }
        });
        assert_eq!(result.unwrap(), Status::Failed);
        assert_eq!(
            room.local_room_members(Members::All, None, 10)
                .await
                .unwrap()
                .coverage,
            LocalCoverage::Unknown
        );
        assert_eq!(
            room.local_join_requests(None, 10).await.unwrap().coverage,
            LocalCoverage::Unknown
        );
        if case != "bad-pages" {
            assert!(room
                .local_room_details()
                .await
                .unwrap()
                .details
                .and_then(|v| v.viewer)
                .is_none());
        }
        assert!(calls.try_recv().is_err());
    }
    host.close(calls).await;
}

#[tokio::test]
async fn room_state_replacement_retires_a_local_cursor() {
    let (c, _reader, _pass, host, rx) = start(1).await;
    let seed = || RoomProjection {
        chat: chat(1),
        ttl: Some(0),
        members: Some(RoomList {
            rows: vec![
                RoomRow {
                    id: 1,
                    role: Role::Member as i32,
                    ..Default::default()
                },
                RoomRow {
                    id: 2,
                    role: Role::Member as i32,
                    ..Default::default()
                },
            ],
            complete: true,
            next: 0,
        }),
        ..Default::default()
    };
    seed().seed(&c).await;
    let room = c.chat(ChatId::Room(7)).unwrap();
    let next = room
        .local_room_members(Members::All, None, 1)
        .await
        .unwrap()
        .next
        .unwrap();
    c.session_generation().unwrap().room_demand.changed(7);
    seed().seed(&c).await;
    assert!(room
        .local_room_members(Members::All, Some(next), 1)
        .await
        .is_err());
    c.session_state
        .network(c.session_generation().unwrap(), false);
    let offline = c.chat(ChatId::Room(7)).unwrap();
    let details = offline.local_room_details().await.unwrap().details.unwrap();
    assert_eq!(details.title, "current");
    assert!(details.viewer.is_none() && details.ttl_seconds.is_none());
    assert!(details.owner_id.is_none() && details.about.is_none());
    assert_eq!(
        offline
            .local_room_members(Members::All, None, 2)
            .await
            .unwrap()
            .coverage,
        LocalCoverage::Unknown
    );
    host.close(rx).await;
}

#[tokio::test]
async fn room_state_added_without_dialog_requires_exact_read_and_removal_vetoes_repair() {
    use p::update::Change;
    let (c, reader, pass, host, mut rx) = start(1).await;
    let g = reader.call_generation.as_ref().unwrap();
    let mut sweep = RoomSweep::default();
    let room = c.chat(ChatId::Room(6)).unwrap();
    let current = p::Chat {
        chat_id: 6,
        about: "a".repeat(2000),
        ..chat(1)
    };
    g.room_demand.hints(&[
        p::Update {
            change: Some(Change::ChatRemoved(p::ChatRemoved { chat_id: 7 })),
        },
        p::Update {
            change: Some(Change::ChatAdded(p::ChatAdded {
                chat: Some(p::Chat {
                    title: "stale".into(),
                    ..current.clone()
                }),
            })),
        },
    ]);
    // A reset between receipt and flush cannot erase either route.
    g.room_demand.invalidate_all();
    let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
        send(
            request(
                &mut rx,
                messages::GET_CHATS,
                p::GetChatsRequest { chat_ids: vec![6] },
            )
            .await,
            p::GetChatsResponse {
                chats: vec![current.clone()],
            },
        );
        let mut v = group();
        v.chat_details.as_mut().unwrap().chat = Some(current);
        send(
            request(
                &mut rx,
                messages::GET_CHAT_DETAILS,
                p::GetChatDetailsRequest { chat_id: 6 },
            )
            .await,
            v,
        );
        send(
            request(
                &mut rx,
                messages::GET_ROOM_MEMBERS,
                p::GetRoomMembersRequest {
                    target: Some(p::RoomQueryTarget {
                        room: Some(p::room_query_target::Room::ChatId(6)),
                    }),
                    limit: 100,
                    after_user_id: 0,
                },
            )
            .await,
            p::GetRoomMembersResponse::default(),
        );
    });
    assert!(matches!(result, Ok(Status::CatchingUp)));
    let details = room.local_room_details().await.unwrap().details.unwrap();
    assert_eq!(details.title, "current");
    assert_eq!(details.about.unwrap().len(), 2000);
    g.room_demand.hints(&[p::Update {
        change: Some(Change::ChatRemoved(p::ChatRemoved { chat_id: 6 })),
    }]);
    assert!(room.local_room_details().await.unwrap().details.is_none());
    assert!(matches!(
        sweep.turn(&reader, &pass).await,
        Ok(Status::CaughtUp)
    ));
    assert!(rx.try_recv().is_err());
    host.close(rx).await;
}

#[tokio::test]
async fn room_state_committed_withdrawal_fences_selected_row_and_wakes_observer() {
    use crate::client::self_profile::ACCOUNT_SCOPE_HOLD;
    let (c, _reader, pass, host, rx) = start(1).await;
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let before = observer.next().await.unwrap().unwrap().revision;
    RoomProjection {
        chat: chat(1),
        ttl: Some(300),
        exact: vec![RoomRow {
            id: 42,
            role: Role::Owner as i32,
            ..Default::default()
        }],
        ..Default::default()
    }
    .seed(&c)
    .await;
    let room = c.chat(ChatId::Room(7)).unwrap();
    let visible = timeout(PAGE_TIME, observer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .revision;
    assert!(visible > before);
    let gates = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let selected = ACCOUNT_SCOPE_HOLD.scope(gates.clone(), room.local_room_details());
    let (read, ()) = tokio::join!(selected, async {
        timeout(PAGE_TIME, gates.0.notified()).await.unwrap();
        c.sqlite_storage()
            .unwrap()
            .withdraw_room_state(&pass, Some(&[7]), || true)
            .unwrap();
        gates.1.notify_one();
    });
    assert!(read.is_err());
    let next = timeout(PAGE_TIME, observer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .revision;
    let hidden = room.local_room_details().await.unwrap();
    assert!(next > visible && hidden.revision == next && hidden.details.is_none());
    observer.stop();
    host.close(rx).await;
}

#[tokio::test]
async fn room_action_rechecks_the_selected_actor_after_initialization() {
    let (client, _, pass, host, mut rx) = start(1).await;
    let room = client.chat(ChatId::Room(7)).unwrap();
    for withdrawn in [true, false] {
        RoomProjection {
            chat: chat(1),
            ttl: Some(0),
            exact: vec![RoomRow {
                id: 42,
                role: Role::Owner as i32,
                ..Default::default()
            }],
            ..Default::default()
        }
        .seed(&client)
        .await;
        let (_, init) = client.live_conn().await.unwrap();
        let gate = init.lock().await;
        let initial = Arc::strong_count(&init);
        let action = room.set_history_ttl(60);
        tokio::pin!(action);
        tokio::select! {
            result = &mut action => panic!("completed before admission: {result:?}"),
            r = timeout(PAGE_TIME, async {
                while Arc::strong_count(&init) == initial { tokio::task::yield_now().await; }
            }) => r.unwrap(),
        }
        if withdrawn {
            client
                .sqlite_storage()
                .unwrap()
                .withdraw_room_state(&pass, Some(&[7]), || true)
                .unwrap();
        } else {
            client
                .session_generation()
                .unwrap()
                .profile_hint(&[p::Update {
                    change: Some(p::update::Change::ChatMembersChanged(
                        p::ChatMembersChanged {
                            chat_id: 8,
                            user_ids: vec![42],
                        },
                    )),
                }]);
        }
        drop(gate);
        if withdrawn {
            tokio::select! {
                result = timeout(PAGE_TIME, action) => assert!(result.unwrap().is_err()),
                _ = rx.recv() => panic!("withdrawn actor dispatched"),
            }
        } else {
            let (result, ()) = tokio::join!(action, async {
                let reply = request(
                    &mut rx,
                    messages::SET_HISTORY_TTL,
                    p::SetHistoryTtlRequest {
                        target: Some(p::Target {
                            kind: Some(p::target::Kind::ChatId(7)),
                        }),
                        period: 60,
                    },
                )
                .await;
                send(
                    reply,
                    p::SetHistoryTtlResponse {
                        success: true,
                        updates: vec![],
                    },
                );
            });
            result.unwrap();
        }
    }
    assert!(rx.try_recv().is_err());
    host.close(rx).await;
}

#[tokio::test]
async fn room_state_pagination_and_held_results_ignore_another_room_commit() {
    use crate::client::self_profile::ACCOUNT_SCOPE_HOLD;
    let (c, _reader, _pass, host, rx) = start(1).await;
    let seed = |chat_id| RoomProjection {
        chat: p::Chat { chat_id, ..chat(1) },
        ttl: Some(0),
        members: Some(RoomList {
            rows: (1..=2)
                .map(|id| RoomRow {
                    id,
                    role: Role::Member as i32,
                    ..Default::default()
                })
                .collect(),
            complete: true,
            next: 0,
        }),
        ..Default::default()
    };
    seed(7).seed(&c).await;
    let room = c.chat(ChatId::Room(7)).unwrap();
    let other = c.chat(ChatId::Room(8)).unwrap();
    let first = room
        .local_room_members(Members::All, None, 1)
        .await
        .unwrap();
    let next = first.next.unwrap();
    let gates = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let selected = ACCOUNT_SCOPE_HOLD.scope(gates.clone(), room.local_room_member(1));
    let (held, ()) = tokio::join!(selected, async {
        timeout(PAGE_TIME, gates.0.notified()).await.unwrap();
        c.session_generation().unwrap().room_demand.changed(8);
        seed(8).seed(&c).await;
        gates.1.notify_one();
    });
    assert_eq!(held.unwrap().member.unwrap().user_id, 1);
    assert!(other
        .local_room_members(Members::All, Some(next.clone()), 1)
        .await
        .is_err());
    let second = room
        .local_room_members(Members::All, Some(next.clone()), 1)
        .await
        .unwrap();
    assert!(second.revision > first.revision);
    assert_eq!(second.members[0].user_id, 2);
    c.session_generation().unwrap().room_demand.changed(7);
    assert!(room
        .local_room_members(Members::All, Some(next), 1)
        .await
        .is_err());
    host.close(rx).await;
}

#[test]
fn room_state_global_invalidation_drops_stale_reads_but_keeps_routes() {
    use p::update::Change;

    let hint = |change| p::Update {
        change: Some(change),
    };
    let demand = crate::chats::RoomDemand::default();
    let subject = |user_id| {
        hint(Change::ChatMemberPermissionsChanged(
            p::ChatMemberPermissionsChanged {
                chat_id: 7,
                user_id,
            },
        ))
    };
    demand.hints(&[
        hint(Change::ChatChanged(p::ChatChanged { chat_id: 7 })),
        subject(19),
    ]);
    assert!(demand.flushed(demand.batch().unwrap().epoch));
    let old = demand.reads(7).unwrap();
    assert!(old.basic && old.subjects.contains(&19));

    demand.hints(&[
        hint(Change::ChatRemoved(p::ChatRemoved { chat_id: 6 })),
        hint(Change::ChatAdded(p::ChatAdded {
            chat: Some(p::Chat {
                chat_id: 8,
                ..chat(1)
            }),
        })),
    ]);
    let stale_epoch = demand.batch().unwrap().epoch;
    demand.invalidate_all();
    assert!(!demand.flushed(stale_epoch));
    assert!(demand.visible(7).is_none());
    demand.hints(&[subject(20)]);
    let reset = demand.batch().unwrap();
    assert!(reset.ids().is_none() && !reset.overflow);
    assert_eq!(reset.routes, [(6, 0), (8, 1)].into_iter().collect());
    assert!(demand.flushed(reset.epoch));
    let fresh = demand.reads(7).unwrap();
    assert!(!fresh.basic);
    assert_eq!(fresh.subjects.into_iter().collect::<Vec<_>>(), [20]);
}

#[tokio::test]
async fn room_state_capacity_counts_distinct_changes_and_overflow_starts_discovery() {
    let (c, reader, pass, host, mut rx) = start(1).await;
    let g = c.session_generation().unwrap();
    let demand = &g.room_demand;
    for id in 1..=256 {
        demand.changed(id);
    }
    demand.hints(&[p::Update {
        change: Some(p::update::Change::ChatRemoved(p::ChatRemoved {
            chat_id: 7,
        })),
    }]);
    let full = demand.batch().unwrap();
    assert_eq!(full.ids().unwrap().len(), 256);
    assert!(!full.overflow);
    assert_eq!(full.routes.get(&7), Some(&0));
    demand.invalidate_all();
    demand.hints(&[p::Update {
        change: Some(p::update::Change::ChatAdded(p::ChatAdded {
            chat: Some(p::Chat {
                chat_id: 8,
                ..chat(1)
            }),
        })),
    }]);
    let reset = demand.batch().unwrap();
    assert!(reset.ids().is_none() && !reset.overflow && demand.visible(700).is_none());
    assert_eq!(reset.routes.get(&7), Some(&0));
    assert_eq!(reset.routes.get(&8), Some(&1));
    demand.changed(257);
    assert!(demand.batch().unwrap().overflow);
    let before = g.dialogs.revision();
    let mut sweep = RoomSweep::default();
    assert!(matches!(
        sweep.turn(&reader, &pass).await,
        Ok(Status::CatchingUp)
    ));
    assert_ne!(g.dialogs.revision(), before);
    assert!(matches!(
        sweep.turn(&reader, &pass).await,
        Ok(Status::CaughtUp)
    ));
    assert!(rx.try_recv().is_err());
    host.close(rx).await;
}

#[tokio::test]
async fn room_state_rejects_out_of_range_group_ttl_and_invalid_photo_identities() {
    let (c, reader, pass, host, mut rx) = start(1).await;
    let mut sweep = RoomSweep::default();
    let room = c.chat(ChatId::Room(7)).unwrap();
    for (ttl, photo_id, file_id) in [
        (-1, 1, 2),
        (31_536_001, 1, 2),
        (0, 1, 1),
        (0, 0, 0),
        (0, 0, 2),
        (0, 1, 0),
    ] {
        c.session_generation().unwrap().room_demand.changed(7);
        let (status, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
            let reply = request(
                &mut rx,
                messages::GET_CHAT_DETAILS,
                p::GetChatDetailsRequest { chat_id: 7 },
            )
            .await;
            let mut response = group();
            let details = response.chat_details.as_mut().unwrap();
            details.ttl_period = ttl;
            details.chat.as_mut().unwrap().photo = Some(p::ChatPhoto {
                photo_id,
                file_id,
                ..Default::default()
            });
            send(reply, response);
        });
        assert!(matches!(status, Ok(Status::Failed)));
        assert!(room.local_room_details().await.unwrap().details.is_none());
        assert!(rx.try_recv().is_err());
    }
    host.close(rx).await;
}
