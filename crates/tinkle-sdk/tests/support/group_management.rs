use super::*;
use methods::callsservice as m;
use p::group_call::State;
use tinkle_sdk::group_membership::management::{Command, LegacyCheck, Outcome};

pub(super) fn time(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 0 }
}

#[path = "group_management_end.rs"]
mod end;

#[derive(Default)]
struct Peer {
    reminder: bool,
    title: String,
    settings: p::GroupCallSettings,
    declined: bool,
    creates: Vec<p::CreateGroupCallRequest>,
    invites: Vec<p::InviteGroupCallParticipantsRequest>,
    cancels: usize,
    miss_lookup: bool,
    start_wins_race: bool,
    refusal: Option<(&'static str, syntra_core::ErrorCode)>,
    unchanged: bool,
    terminal_hint: bool,
    creator: Option<i64>,
    manager: Option<p::ChannelParticipant>,
    malformed_grant: Option<Vec<u8>>,
    owner: Option<i64>,
    release: Option<Arc<tokio::sync::Notify>>,
    transition: Option<State>,
    methods: Vec<String>,
}
impl Peer {
    fn terminal_updates(&self) -> Vec<p::Update> {
        if !self.terminal_hint {
            return vec![];
        }
        vec![p::Update {
            change: Some(p::update::Change::GroupCallChanged(p::GroupCallChanged {
                group_call: Some(p::GroupCall {
                    group_call_id: 17,
                    target: Some(p::RoomQueryTarget {
                        room: Some(p::room_query_target::Room::ChatId(19)),
                    }),
                    creator_user_id: 42,
                    created_at: Some(time(100)),
                    state: self.transition,
                    revision: 2,
                    participants_revision: 1,
                    media_kind: 2,
                    settings: Some(Default::default()),
                    ..Default::default()
                }),
            })),
        }]
    }

    fn response(&mut self, method: &str, body: &[u8]) -> Vec<u8> {
        if method != methods::accountservice::GET_SESSIONS {
            self.methods.push(method.into());
        }
        if matches!(
            method,
            methods::messagesservice::GET_CHATS | methods::channelsservice::GET_PARTICIPANT
        ) {
            if let Some(bytes) = &self.malformed_grant {
                return bytes.clone();
            }
        }
        match method {
            methods::messagesservice::GET_CHATS => {
                assert_eq!(p::GetChatsRequest::decode(body).unwrap().chat_ids, [19]);
                p::GetChatsResponse {
                    chats: vec![p::Chat {
                        chat_id: 19,
                        owner_id: self.owner.unwrap_or(42),
                        chat_type: 1,
                        ..Default::default()
                    }],
                }
                .encode_to_vec()
            }
            methods::channelsservice::GET_PARTICIPANT => {
                let r = p::GetParticipantRequest::decode(body).unwrap();
                assert_eq!((r.channel_id, r.user_id), (19, 42));
                p::GetParticipantResponse {
                    participant: self.manager.clone(),
                }
                .encode_to_vec()
            }
            m::CREATE_GROUP_CALL => {
                let r = p::CreateGroupCallRequest::decode(body).unwrap();
                assert_eq!(
                    r.target.unwrap().room,
                    Some(p::room_query_target::Room::ChatId(19))
                );
                self.creates.push(r);
                self.miss_lookup = true;
                p::CreateGroupCallResponse {
                    group_call_id: 17,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::GET_GROUP_CALL => {
                assert_eq!(
                    p::GetGroupCallRequest::decode(body).unwrap().group_call_id,
                    17
                );
                if std::mem::take(&mut self.miss_lookup) {
                    return vec![];
                }
                let scheduled = self
                    .creates
                    .first()
                    .and_then(|c| c.scheduled_for)
                    .unwrap_or(time(101));
                let (state, revision) = match self.transition {
                    Some(state) => (state, 2),
                    None => (State::ScheduledFor(scheduled), 1),
                };
                p::GetGroupCallResponse {
                    start_reminder_enabled: self.reminder,
                    start_reminder_revision: u64::from(self.reminder),
                    group_call: Some(p::GroupCall {
                        group_call_id: 17,
                        target: Some(p::RoomQueryTarget {
                            room: Some(if self.manager.is_some() {
                                p::room_query_target::Room::ChannelId(19)
                            } else {
                                p::room_query_target::Room::ChatId(19)
                            }),
                        }),
                        revision: revision
                            + u64::from(!self.title.is_empty())
                            + u64::from(self.settings.allow_presentation),
                        title: self.title.clone(),
                        created_at: Some(time(100)),
                        creator_user_id: self.creator.unwrap_or(42),
                        participants_revision: 1,
                        media_kind: 2,
                        settings: Some(self.settings),
                        state: Some(state),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::SET_GROUP_CALL_TITLE => {
                self.title = p::SetGroupCallTitleRequest::decode(body).unwrap().title;
                vec![]
            }
            m::UPDATE_GROUP_CALL_SETTINGS => {
                let req = p::UpdateGroupCallSettingsRequest::decode(body).unwrap();
                assert_eq!(req.expected_revision, 2);
                self.settings = req.settings.unwrap();
                vec![]
            }
            m::SET_GROUP_CALL_START_REMINDER => {
                self.reminder = p::SetGroupCallStartReminderRequest::decode(body)
                    .unwrap()
                    .enabled;
                vec![]
            }
            m::LIST_GROUP_CALL_INVITATIONS => p::ListGroupCallInvitationsResponse {
                revision: 1,
                invitations: vec![p::GroupCallInvitation {
                    group_call_id: 17,
                    invitation_id: 99,
                    inviter_user_id: 51,
                    invitee_user_id: 42,
                    revision: 1,
                    state: 1,
                    created_at: Some(time(100)),
                    expires_at: Some(time(4_000_000_000)),
                }],
                ..Default::default()
            }
            .encode_to_vec(),
            m::DECLINE_GROUP_CALL_INVITATION => {
                let req = p::DeclineGroupCallInvitationRequest::decode(body).unwrap();
                assert_eq!((req.group_call_id, req.invitation_id), (17, 99));
                self.declined = true;
                vec![]
            }
            m::INVITE_GROUP_CALL_PARTICIPANTS => {
                self.invites
                    .push(p::InviteGroupCallParticipantsRequest::decode(body).unwrap());
                if self.invites.last().unwrap().user_ids.len() == 2 {
                    p::InviteGroupCallParticipantsResponse {
                        invitation_ids: if self.invites.len() == 1 {
                            vec![92, 92]
                        } else {
                            vec![92, 85]
                        },
                        updates: vec![],
                    }
                    .encode_to_vec()
                } else if self.invites.len() == 1 {
                    vec![]
                } else {
                    p::InviteGroupCallParticipantsResponse {
                        invitation_ids: vec![88],
                        updates: self.terminal_updates(),
                    }
                    .encode_to_vec()
                }
            }
            m::START_SCHEDULED_GROUP_CALL => {
                let r = p::StartScheduledGroupCallRequest::decode(body).unwrap();
                assert_eq!(r.group_call_id, 17);
                if !self.unchanged {
                    self.transition = Some(State::StartedAt(time(102)));
                }
                p::StartScheduledGroupCallResponse::default().encode_to_vec()
            }
            m::CANCEL_SCHEDULED_GROUP_CALL => {
                assert_eq!(
                    p::CancelScheduledGroupCallRequest::decode(body)
                        .unwrap()
                        .group_call_id,
                    17
                );
                self.cancels += 1;
                if !self.unchanged {
                    self.transition = Some(if self.start_wins_race {
                        self.miss_lookup = true;
                        State::StartedAt(time(102))
                    } else {
                        State::CancelledAt(time(102))
                    });
                }
                p::CancelScheduledGroupCallResponse {
                    updates: self.terminal_updates(),
                }
                .encode_to_vec()
            }
            methods::accountservice::GET_SESSIONS => vec![],
            path => panic!("unexpected RPC {path}"),
        }
    }
}

async fn accept(
    listener: &tokio::net::TcpListener,
    peer: Arc<Mutex<Peer>>,
    other_scope: bool,
    hold: Option<(&'static str, Arc<tokio::sync::Notify>)>,
) -> syntra_net::tcp::HostHandle {
    let mut security = support::server_security();
    if other_scope {
        security.scope.push(b'2');
    }
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    support::accept_with_security(
        listener.accept().await.unwrap().0,
        security,
        move |req, _| {
            let peer = peer.clone();
            let barrier = hold.clone();
            async move {
                let outcome = {
                    let mut peer = peer.lock().unwrap();
                    let reply = peer.response(&req.method, &req.payload);
                    if let Some((_, code)) =
                        peer.refusal.filter(|(method, _)| req.method == *method)
                    {
                        rpc_result::Outcome::Error(syntra_core::proto::RpcError {
                            code: code as i32,
                            message: String::new(),
                        })
                    } else {
                        rpc_result::Outcome::Payload(reply)
                    }
                };
                if let Some((_, barrier)) = barrier.filter(|(method, _)| req.method == *method) {
                    let release = peer.lock().unwrap().release.clone();
                    barrier.notify_one();
                    if let Some(release) = release {
                        release.notified().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                }
            }
        },
    )
    .await
    .unwrap()
}

async fn scheduled(
    peer: Arc<Mutex<Peer>>,
) -> (Client, syntra_net::tcp::HostHandle, tempfile::TempDir) {
    scheduled_with_hold(peer, None).await
}

#[tokio::test]
async fn group_manager_rechecks_display_and_private_reminder_and_invitation() {
    use tinkle_sdk::group_membership::directory::Edit;
    let peer = Arc::new(Mutex::new(Peer::default()));
    let (c, _host, _dir) = scheduled(peer.clone()).await;
    let manager = c.group_membership(42).await.unwrap();
    let open = || manager.management(19, false, LegacyCheck::RoomSlotEmpty);
    let slot = |user| LegacyCheck::RoomAndInviteSlotsEmpty { call: 17, user };
    let sheet = open().await.unwrap();
    assert!(sheet
        .invite_batch(17, 1, vec![slot(73), slot(73)])
        .await
        .is_err());
    assert!(sheet
        .invite_batch(17, 1, vec![slot(73), slot(55)])
        .await
        .is_err());
    let repair = open().await.unwrap();
    assert!(repair.pending());
    assert_eq!(repair.recover_invitations().await.unwrap(), [92, 85]);
    {
        let peer = peer.lock().unwrap();
        assert_eq!(peer.invites[0], peer.invites[1]);
        assert_eq!(peer.invites[0].user_ids, [73, 55]);
    }
    assert!(manager
        .edit_call(
            17,
            1,
            Edit::Reminder {
                revision: 0,
                enabled: true
            }
        )
        .await
        .unwrap());
    assert!(manager
        .edit_call(
            17,
            1,
            Edit::Reminder {
                revision: 0,
                enabled: false
            }
        )
        .await
        .is_err());
    assert!(manager.decline_invitation(17, 98, 1).await.is_err());
    assert!(!peer.lock().unwrap().declined);
    manager.decline_invitation(17, 99, 1).await.unwrap();
    assert!(peer.lock().unwrap().declined);
    assert!(manager
        .edit_call(17, 1, Edit::Title("Study".into()))
        .await
        .unwrap());
    assert!(manager
        .edit_call(17, 1, Edit::Title("Old".into()))
        .await
        .is_err());
    assert!(manager
        .edit_call(
            17,
            2,
            Edit::Settings {
                join_as_listener: true,
                allow_presentation: true
            }
        )
        .await
        .unwrap());
    assert!(manager.selected().await.unwrap().is_none());
    c.close().await;
}

async fn scheduled_with_hold(
    peer: Arc<Mutex<Peer>>,
    hold: Option<(&'static str, Arc<tokio::sync::Notify>)>,
) -> (Client, syntra_net::tcp::HostHandle, tempfile::TempDir) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls.sqlite");
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(),
        Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
    );
    c.set_principal_user_id(42).await;
    let (host, connected) = tokio::join!(accept(&listener, peer, false, hold), c.connect());
    connected.unwrap();
    (c, host, dir)
}

#[tokio::test]
async fn original_grant_wire_cannot_merge_owner_or_channel_role() {
    let peer = Arc::new(Mutex::new(Peer::default()));
    let (client, host, _dir) = scheduled(peer.clone()).await;
    let group = client.group_membership(42).await.unwrap();
    // Duplicate Chat.owner_id: an ordinary decoder would retain 42.
    let chat = vec![10, 8, 8, 19, 40, 1, 64, 81, 64, 42];
    assert_eq!(
        p::GetChatsResponse::decode(chat.as_slice()).unwrap().chats[0].owner_id,
        42
    );
    let mut channel = p::GetParticipantResponse {
        participant: Some(p::ChannelParticipant {
            role: p::ChannelParticipantRole::Member as i32,
            user: Some(p::User {
                user_type: Some(p::user::UserType::Data(p::user::UserData {
                    id: 42,
                    ..Default::default()
                })),
            }),
            ..Default::default()
        }),
    }
    .encode_to_vec();
    // A second wrapper supplies only the owner role, not the account.
    channel.extend([10, 2, 16, 1]);
    assert_eq!(
        p::GetParticipantResponse::decode(channel.as_slice())
            .unwrap()
            .participant
            .unwrap()
            .role(),
        p::ChannelParticipantRole::Owner
    );
    for (channel, wire) in [(false, chat), (true, channel)] {
        peer.lock().unwrap().malformed_grant = Some(wire);
        let sheet = group
            .management(19, channel, LegacyCheck::RoomSlotEmpty)
            .await
            .unwrap();
        assert!(sheet
            .confirm(Command::Start {
                call: 17,
                revision: 1
            })
            .await
            .is_err());
    }
    assert_eq!(
        peer.lock().unwrap().methods,
        [
            methods::messagesservice::GET_CHATS,
            methods::channelsservice::GET_PARTICIPANT
        ]
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn post_admission_status_does_not_retire_management_evidence() {
    use syntra_core::ErrorCode;
    for (method, code, command) in [
        (
            m::CREATE_GROUP_CALL,
            ErrorCode::ResourceExhausted,
            Command::Create { scheduled_ms: None },
        ),
        (
            m::INVITE_GROUP_CALL_PARTICIPANTS,
            ErrorCode::DataLoss,
            Command::Invite {
                call: 17,
                user: 52,
                revision: 1,
            },
        ),
        (
            m::START_SCHEDULED_GROUP_CALL,
            ErrorCode::Cancelled,
            Command::Start {
                call: 17,
                revision: 1,
            },
        ),
        (
            m::CANCEL_SCHEDULED_GROUP_CALL,
            ErrorCode::ResourceExhausted,
            Command::Cancel {
                call: 17,
                revision: 1,
            },
        ),
    ] {
        let peer = Arc::new(Mutex::new(Peer {
            refusal: Some((method, code)),
            unchanged: true,
            ..Peer::default()
        }));
        let (client, host, _dir) = scheduled(peer.clone()).await;
        let group = client.group_membership(42).await.unwrap();
        let manage = || {
            group.management(
                19,
                false,
                LegacyCheck::RoomAndInviteSlotsEmpty { call: 17, user: 52 },
            )
        };
        assert!(manage().await.unwrap().confirm(command).await.is_err());
        assert!(manage().await.unwrap().pending());
        assert_eq!(
            peer.lock()
                .unwrap()
                .methods
                .iter()
                .filter(|m| *m == method)
                .count(),
            1
        );
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn access_loss_during_held_invite_review_prevents_dispatch() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let peer = Arc::new(Mutex::new(Peer {
        release: Some(release.clone()),
        ..Peer::default()
    }));
    let (c, host, _dir) =
        scheduled_with_hold(peer.clone(), Some((m::GET_GROUP_CALL, entered.clone()))).await;
    let group = c.group_membership(42).await.unwrap();
    let legacy = LegacyCheck::RoomAndInviteSlotsEmpty { call: 17, user: 52 };
    let sheet = group.management(19, false, legacy).await.unwrap();
    let confirming = tokio::spawn(async move {
        sheet
            .confirm(Command::Invite {
                call: 17,
                revision: 1,
                user: 52,
            })
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    super::group_membership::withdraw(&c, &host, 17).await;
    release.notify_one();
    assert!(confirming.await.unwrap().is_err());
    assert!(!group.management(19, false, legacy).await.unwrap().pending());
    assert!(peer.lock().unwrap().invites.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn scheduled_start_and_cancel_require_exact_revision_and_read_back_once() {
    use methods::messagesservice::GET_CHATS;
    for (method, expected) in [
        (m::START_SCHEDULED_GROUP_CALL, Outcome::Live),
        (m::CANCEL_SCHEDULED_GROUP_CALL, Outcome::Cancelled),
    ] {
        let peer = Arc::new(Mutex::new(Peer {
            terminal_hint: method == m::CANCEL_SCHEDULED_GROUP_CALL,
            ..Peer::default()
        }));
        let (c, host, _dir) = scheduled(peer.clone()).await;
        assert!(c.group_membership(71).await.is_err());
        let group = c.group_membership(42).await.unwrap();
        let manage = || group.management(19, false, LegacyCheck::RoomSlotEmpty);
        let command = |revision| match method {
            m::START_SCHEDULED_GROUP_CALL => Command::Start { call: 17, revision },
            _ => Command::Cancel { call: 17, revision },
        };
        assert!(matches!(
            manage().await.unwrap().confirm(command(2)).await,
            Err(tinkle_sdk::TinkleError::Sync(_))
        ));
        assert!(!manage().await.unwrap().pending());
        assert_eq!(peer.lock().unwrap().methods, [GET_CHATS, m::GET_GROUP_CALL]);
        let outcome = manage().await.unwrap().confirm(command(1)).await.unwrap();
        assert_eq!(outcome, expected);
        assert!(!manage().await.unwrap().pending());
        assert!(group.selected().await.unwrap().is_none());
        assert_eq!(
            &peer.lock().unwrap().methods[2..],
            [
                GET_CHATS,
                m::GET_GROUP_CALL,
                method,
                m::GET_GROUP_CALL,
                GET_CHATS
            ]
        );
        // A fresh read of the winning revision cannot reverse the transition.
        let opposite = match expected {
            Outcome::Live => Command::Cancel {
                call: 17,
                revision: 2,
            },
            _ => Command::Start {
                call: 17,
                revision: 2,
            },
        };
        assert_eq!(
            manage().await.unwrap().confirm(opposite).await.unwrap(),
            expected
        );
        assert_eq!(
            &peer.lock().unwrap().methods[7..],
            [GET_CHATS, m::GET_GROUP_CALL]
        );
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn scheduled_start_denial_reads_back_scheduled_without_retry() {
    let peer = Arc::new(Mutex::new(Peer {
        refusal: Some((
            m::START_SCHEDULED_GROUP_CALL,
            syntra_core::ErrorCode::FailedPrecondition,
        )),
        unchanged: true,
        ..Peer::default()
    }));
    let (c, host, _dir) = scheduled(peer.clone()).await;
    let group = c.group_membership(42).await.unwrap();
    let manage = || group.management(19, false, LegacyCheck::RoomSlotEmpty);
    let start = Command::Start {
        call: 17,
        revision: 1,
    };
    let result = manage().await.unwrap().confirm(start).await;
    assert_eq!(result.unwrap(), Outcome::Scheduled);
    assert!(!manage().await.unwrap().pending());
    assert_eq!(
        peer.lock().unwrap().methods,
        [
            methods::messagesservice::GET_CHATS,
            m::GET_GROUP_CALL,
            m::START_SCHEDULED_GROUP_CALL,
            m::GET_GROUP_CALL,
            methods::messagesservice::GET_CHATS,
        ]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn scheduled_cancel_denial_withdraws_session_before_readback() {
    use syntra_core::ErrorCode;
    let peer = Arc::new(Mutex::new(Peer {
        refusal: Some((m::CANCEL_SCHEDULED_GROUP_CALL, ErrorCode::PermissionDenied)),
        unchanged: true,
        ..Peer::default()
    }));
    let (c, host, _dir) = scheduled(peer.clone()).await;
    let group = c.group_membership(42).await.unwrap();
    let sheet = group
        .management(19, false, LegacyCheck::RoomSlotEmpty)
        .await
        .unwrap();
    let error = sheet
        .confirm(Command::Cancel {
            call: 17,
            revision: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::PermissionDenied);
    assert!(group.selected().await.is_err());
    assert_eq!(
        peer.lock().unwrap().methods,
        [
            methods::messagesservice::GET_CHATS,
            m::GET_GROUP_CALL,
            m::CANCEL_SCHEDULED_GROUP_CALL
        ]
    );
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn channel_scheduled_start_requires_current_manager_not_a_roster_role() {
    use p::ChannelParticipantRole::{Admin, Member, Owner};
    let peer = Arc::new(Mutex::new(Peer::default()));
    let (c, host, _dir) = scheduled(peer.clone()).await;
    let group = c.group_membership(42).await.unwrap();
    for (role, scope, banned, allowed) in [
        (Member, true, false, false),
        (Admin, false, false, false),
        (Owner, true, true, false),
        (Admin, true, false, true),
    ] {
        peer.lock().unwrap().manager = Some(p::ChannelParticipant {
            role: role as i32,
            user: Some(p::User {
                user_type: Some(p::user::UserType::Data(p::user::UserData {
                    id: 42,
                    ..Default::default()
                })),
            }),
            admin_scopes: Some(p::ChatAdminScopes {
                manage_video_chats: scope,
                ..Default::default()
            }),
            banned_rights: banned.then(Default::default),
            ..Default::default()
        });
        let sheet = group
            .management(19, true, LegacyCheck::RoomSlotEmpty)
            .await
            .unwrap();
        let result = sheet
            .confirm(Command::Start {
                call: 17,
                revision: 1,
            })
            .await;
        if allowed {
            assert_eq!(result.unwrap(), Outcome::Live);
        } else {
            assert!(result.is_err());
            assert!(peer.lock().unwrap().transition.is_none());
        }
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn scheduled_lost_reply_reopen_retains_unchanged_state_until_newer_winner() {
    for method in [
        m::START_SCHEDULED_GROUP_CALL,
        m::CANCEL_SCHEDULED_GROUP_CALL,
    ] {
        let peer = Arc::new(Mutex::new(Peer {
            unchanged: true,
            ..Peer::default()
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = support::config(listener.local_addr().unwrap());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("calls.sqlite");
        let open = || {
            Client::new_sqlite(
                cfg.clone(),
                returning(),
                Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
            )
        };
        let held = Arc::new(tokio::sync::Notify::new());
        let c = open();
        c.set_principal_user_id(42).await;
        let (host, connected) = tokio::join!(
            accept(&listener, peer.clone(), false, Some((method, held.clone()))),
            c.connect()
        );
        connected.unwrap();
        let sheet = c
            .group_membership(42)
            .await
            .unwrap()
            .management(19, false, LegacyCheck::RoomSlotEmpty)
            .await
            .unwrap();
        let command = || {
            if method == m::START_SCHEDULED_GROUP_CALL {
                Command::Start {
                    call: 17,
                    revision: 1,
                }
            } else {
                Command::Cancel {
                    call: 17,
                    revision: 1,
                }
            }
        };
        let first = command();
        let tx = tokio::spawn(async move { sheet.confirm(first).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), held.notified())
            .await
            .unwrap();
        host.close().await;
        assert!(tokio::time::timeout(std::time::Duration::from_secs(5), tx)
            .await
            .unwrap()
            .unwrap()
            .is_err());
        c.close().await;
        drop(c);

        let c = open();
        c.set_principal_user_id(42).await;
        let (host, connected) =
            tokio::join!(accept(&listener, peer.clone(), false, None), c.connect());
        connected.unwrap();
        let group = c.group_membership(42).await.unwrap();
        let manage = || group.management(19, false, LegacyCheck::RoomSlotEmpty);
        assert!(manage().await.unwrap().recover().await.is_err());
        assert!(manage().await.unwrap().pending());
        assert!(manage().await.unwrap().confirm(command()).await.is_err());
        peer.lock().unwrap().transition = Some(State::ScheduledFor(time(101)));
        assert!(manage().await.unwrap().recover().await.is_err());
        peer.lock().unwrap().transition = Some(State::StartedAt(time(102)));
        assert_eq!(
            manage().await.unwrap().recover().await.unwrap(),
            Outcome::Live
        );
        assert!(!manage().await.unwrap().pending());
        assert_eq!(
            peer.lock()
                .unwrap()
                .methods
                .iter()
                .filter(|s| *s == method)
                .count(),
            1
        );
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn explicit_recovery_of_old_create_and_invite_uses_only_the_retained_request() {
    // Persisted v1 requests predate the first-use window, including the due date.
    #[derive(Clone, Message)]
    struct Legacy {
        #[prost(message, optional, tag = "1")]
        create: Option<p::CreateGroupCallRequest>,
        #[prost(message, optional, tag = "2")]
        invite: Option<p::InviteGroupCallParticipantsRequest>,
        #[prost(int64, tag = "5")]
        created_ms: i64,
        #[prost(uint64, tag = "6")]
        shown_revision: u64,
    }
    let create = p::CreateGroupCallRequest {
        target: Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChatId(19)),
        }),
        idempotency_key: "018bcfe5-6800-7000-8000-000000000001".into(),
        scheduled_for: Some(time(1_700_000_001)),
        ..Default::default()
    };
    let invite = p::InviteGroupCallParticipantsRequest {
        group_call_id: 17,
        user_ids: vec![52],
        idempotency_key: "018bcfe5-6800-7000-8000-000000000002".into(),
    };
    for creating in [true, false] {
        let peer = Arc::new(Mutex::new(Peer::default()));
        let (c, host, dir) = scheduled(peer.clone()).await;
        let group = c.group_membership(42).await.unwrap();
        group
            .import("12345678-1234-4123-8123-123456789abc".into(), None, vec![])
            .await
            .unwrap();
        let bytes = Legacy {
            create: creating.then(|| create.clone()),
            invite: (!creating).then(|| invite.clone()),
            created_ms: 1_700_000_000_000,
            shown_revision: u64::from(!creating),
        }
        .encode_to_vec();
        rusqlite::Connection::open(dir.path().join("calls.sqlite")).unwrap().execute(
            "INSERT INTO group_management_v1 SELECT principal,device,0,19,1,? FROM group_membership_v1",
            [bytes],
        ).unwrap();
        let manage = || group.management(19, false, LegacyCheck::RoomSlotEmpty);
        let pending = manage().await.unwrap();
        assert!(pending.pending());
        assert!(peer.lock().unwrap().methods.is_empty());
        assert!(pending.recover().await.is_err());
        if !creating {
            // The original invitation IDs survive the call becoming terminal.
            let mut peer = peer.lock().unwrap();
            peer.transition = Some(State::CancelledAt(time(102)));
            peer.terminal_hint = true;
        }
        let outcome = manage().await.unwrap().recover().await.unwrap();
        if creating {
            assert_eq!(outcome, Outcome::Scheduled);
            assert_eq!(
                peer.lock().unwrap().creates.as_slice(),
                std::slice::from_ref(&create)
            );
        } else {
            assert_eq!(outcome, Outcome::Invited(88));
            assert_eq!(
                peer.lock().unwrap().invites,
                [invite.clone(), invite.clone()]
            );
        }
        assert!(!manage().await.unwrap().pending());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn group_management_confirm_restart_race_and_stale_handles() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let peer = Arc::new(Mutex::new(Peer {
        start_wins_race: true,
        ..Peer::default()
    }));
    let remote = peer.clone();
    let received = Arc::new(tokio::sync::Notify::new());
    let barrier = received.clone();
    let server = tokio::spawn(async move {
        [
            accept(
                &listener,
                remote.clone(),
                false,
                Some((m::CREATE_GROUP_CALL, barrier)),
            )
            .await,
            accept(&listener, remote.clone(), true, None).await,
            accept(&listener, remote, false, None).await,
        ]
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls.sqlite");
    let open = |source| {
        Client::new_sqlite(
            cfg.clone(),
            source,
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let clear = LegacyCheck::RoomSlotEmpty;
    let at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        + 123456;
    let create = move || Command::Create {
        scheduled_ms: Some(at),
    };
    {
        let c = open(returning());
        c.set_principal_user_id(42).await;
        c.connect().await.unwrap();
        let group = c.group_membership(42).await.unwrap();
        let fenced = group
            .management(19, false, LegacyCheck::Unknown)
            .await
            .unwrap();
        assert!(fenced.confirm(create()).await.is_err());
        let handle = Arc::new(group.management(19, false, clear).await.unwrap());
        let cmd = handle.clone();
        let send = tokio::spawn(async move { cmd.confirm(create()).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), received.notified())
            .await
            .unwrap();
        assert!(handle.confirm(create()).await.is_err());
        let pending = group.management(19, false, clear).await.unwrap();
        assert!(pending.pending());
        c.stop().await;
        assert!(send.await.unwrap().is_err());
        let mut other = returning();
        if let TrustSource::Returning { trust, .. } = &mut other {
            trust.scope.push('2');
        }
        // A deployment change requires a new client. Even if the host reopens the same
        // file and the actor and enrollment tuple coincide, it must not see the old job.
        let c = open(other);
        c.set_principal_user_id(42).await;
        c.connect().await.unwrap();
        let other = c
            .group_membership(42)
            .await
            .unwrap()
            .management(19, false, clear)
            .await
            .unwrap();
        assert!(!other.pending());
        assert!(other.recover().await.is_err());
        assert!(pending.recover().await.is_err());
        c.stop().await;
    }
    let c = open(returning());
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    let _hosts = server.await.unwrap();
    let group = c.group_membership(42).await.unwrap();
    let manage = || group.management(19, false, clear);
    assert!(!group.management(19, true, clear).await.unwrap().pending());
    // A newer writer's evidence is not ours to normalize and reissue with its original key.
    let db = rusqlite::Connection::open(&path).unwrap();
    let pending: Vec<u8> = db
        .query_row("SELECT pending FROM group_management_v1", [], |r| r.get(0))
        .unwrap();
    let mut newer = pending.clone();
    newer.extend([0x40, 1]); // unknown v1 evidence field
    db.execute("UPDATE group_management_v1 SET pending=?", [&newer])
        .unwrap();
    assert!(manage().await.is_err());
    assert_eq!(peer.lock().unwrap().creates.len(), 1);
    db.execute("UPDATE group_management_v1 SET pending=?", [&pending])
        .unwrap();
    let uncertain = manage().await.unwrap();
    assert!(uncertain.pending());
    assert!(uncertain.confirm(create()).await.is_err());
    assert_eq!(peer.lock().unwrap().creates.len(), 1); // Reopen, reconnect and reads did not replay.
    assert!(uncertain.recover().await.is_err()); // ID received, matching lookup missing.
    assert!(uncertain.recover().await.is_err()); // Cannot reuse the stale handle.
    peer.lock().unwrap().creator = Some(71);
    assert!(manage().await.unwrap().recover().await.is_err());
    peer.lock().unwrap().creator = None;
    peer.lock().unwrap().transition = Some(State::ScheduledFor(time(111)));
    assert!(manage().await.unwrap().recover().await.is_err());
    peer.lock().unwrap().transition = None;
    assert_eq!(
        manage().await.unwrap().recover().await.unwrap(),
        Outcome::Scheduled
    );
    {
        let p = peer.lock().unwrap();
        assert_eq!(p.creates.len(), 2);
        assert_eq!(p.creates[0], p.creates[1]);
        let r = &p.creates[0];
        let ts = r.scheduled_for.unwrap();
        assert_eq!(ts.seconds * 1000 + i64::from(ts.nanos) / 1_000_000, at);
        assert!(r.settings.is_none() && r.title.is_empty());
        assert_eq!(r.idempotency_key.as_bytes()[14], b'7');
    }
    let invite = || Command::Invite {
        call: 17,
        user: 52,
        revision: 1,
    };
    assert!(manage().await.unwrap().confirm(invite()).await.is_err());
    let confirmed = group
        .management(
            19,
            false,
            LegacyCheck::RoomAndInviteSlotsEmpty { call: 17, user: 52 },
        )
        .await
        .unwrap();
    assert!(confirmed.confirm(invite()).await.is_err());
    peer.lock().unwrap().owner = Some(71);
    assert!(manage().await.unwrap().recover().await.is_err());
    assert_eq!(peer.lock().unwrap().invites.len(), 1);
    peer.lock().unwrap().owner = None;
    assert_eq!(
        manage().await.unwrap().recover().await.unwrap(),
        Outcome::Invited(88)
    );
    {
        let p = peer.lock().unwrap();
        assert_eq!(p.invites.len(), 2);
        assert_eq!(p.invites[0], p.invites[1]);
        assert_eq!(p.invites[0].user_ids, [52]);
    }
    assert!(manage()
        .await
        .unwrap()
        .confirm(Command::Cancel {
            call: 17,
            revision: 1
        })
        .await
        .is_err());
    let stale = manage().await.unwrap();
    assert!(stale.pending());
    assert_eq!(
        manage().await.unwrap().recover().await.unwrap(),
        Outcome::Live
    ); // Concurrent start won, no End or second Cancel.
    assert!(stale.recover().await.is_err());
    let old = manage().await.unwrap();
    c.set_principal_user_id(81).await;
    assert!(old.confirm(create()).await.is_err());
    assert!(stale.recover().await.is_err());
    assert_eq!(peer.lock().unwrap().cancels, 1);
}
