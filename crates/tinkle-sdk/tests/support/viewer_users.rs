//! Authorized domain sidecars and body-free peer withdrawal, without directory retrieval.
use super::*;
use tinkle_sdk::ChatId;
use tinkle_sdk_schema::methods::messagesservice as messages;

#[derive(Default)]
pub(super) struct Script {
    rows: Option<Vec<User>>,
    response: Option<(&'static str, Vec<u8>)>,
    calls: std::collections::HashMap<String, usize>,
}

impl Script {
    pub(super) fn reply(&mut self, method: &str) -> Option<HandlerOutcome> {
        *self.calls.entry(method.into()).or_default() += 1;
        if let Some((path, bytes)) = &self.response {
            if *path == method {
                return Some(HandlerOutcome::Payload(bytes.clone()));
            }
        }
        let users = self.rows.as_ref()?.clone();
        Some(match method {
            messages::GET_DIALOGS => payload(GetDialogsResponse {
                users,
                ..Default::default()
            }),
            messages::GET_HISTORY => payload(GetHistoryResponse {
                users,
                more_available: Some(false),
                ..Default::default()
            }),
            messages::GET_MESSAGES => payload(GetMessagesResponse {
                users,
                ..Default::default()
            }),
            _ => return None,
        })
    }
}

fn reply(f: &Fixture, method: &'static str, response: impl Message) {
    f.state.lock().unwrap().account_data.viewer.response = Some((method, response.encode_to_vec()));
}

fn target() -> Option<Target> {
    Some(Target {
        kind: Some(target::Kind::ChatId(5)),
    })
}

fn dialogs_request() -> GetDialogsRequest {
    GetDialogsRequest {
        limit: Some(10),
        ..Default::default()
    }
}

fn history_request() -> GetHistoryRequest {
    GetHistoryRequest {
        target: target(),
        limit: 10,
        ..Default::default()
    }
}

fn body() -> tinkle_sdk_schema::proto::Message {
    tinkle_sdk_schema::proto::Message {
        message_id: 1,
        target: target(),
        from_id: OWNER,
        accept_seq: Some(1),
        message: "accepted".into(),
        ..Default::default()
    }
}

async fn assert_basic(client: &Client, f: &Fixture, label: &str) {
    let calls = f.state.lock().unwrap().application_calls;
    let slots = client
        .local_users(OWNER, vec![PEER, 991, PEER])
        .await
        .unwrap();
    assert!(
        matches!(&slots[0], LocalUser::Visible { profile } if profile.name.as_deref()==Some(label) && profile.presence.is_none())
    );
    assert!(matches!(&slots[1], LocalUser::Unknown { user_id: 991 }));
    assert!(
        matches!(&slots[2], LocalUser::Visible { profile } if profile.name.as_deref()==Some(label))
    );
    assert!(matches!(
        client.local_user_profile(OWNER, PEER).await.unwrap(),
        LocalUser::Unknown { .. }
    ));
    assert_eq!(
        client
            .search_local_users(OWNER, label.into(), 0)
            .await
            .unwrap()
            .profiles
            .len(),
        1
    );
    assert_eq!(f.state.lock().unwrap().application_calls, calls);
}

#[tokio::test]
async fn ordinary_message_mutation_search_reaction_poll_and_thread_facades_publish_basic_users() {
    use tinkle_sdk_schema::proto as p;

    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("carriers.sqlite")).await;
    let m = client.messages();
    macro_rules! check {
        ($path:ident, $method:ident, $request:expr, $response:ident $(, $field:ident : $value:expr)* $(;)?) => {{
            reply(&f, messages::$path, $response {
                users: vec![data(stringify!($path), photo(2, 82))], $($field: $value,)* ..Default::default()
            });
            m.$method($request).await.unwrap();
            assert_basic(&client, &f, stringify!($path)).await;
        }};
    }
    check!(
        CREATE_CHAT,
        create_chat,
        CreateChatRequest {
            title: "group".into(),
            user_ids: vec![PEER],
            ..Default::default()
        },
        CreateChatResponse, chat: Some(p::Chat {
            chat_id: 5, title: "group".into(), chat_type: p::ChatType::Group as i32,
            owner_id: OWNER, ..Default::default()
        })
    );
    check!(
        ADD_CHAT_PARTICIPANT,
        add_chat_participant,
        AddChatParticipantRequest {
            chat_id: 5,
            user_id: PEER,
            ..Default::default()
        },
        AddChatParticipantResponse
    );
    check!(SEND_MESSAGE, send_message, SendMessageRequest {
        target: target(), message: "hello".into(), idempotency_key: 9, ..Default::default()
    }, SendMessageResponse, message: Some(p::Message { message: "hello".into(), ..body() }));
    check!(SEND_MEDIA, send_media, SendMediaRequest {
        target: target(), idempotency_key: 10,
        media: Some(MediaSource { media: Some(media_source::Media::Geo(GeoPointSource::default())) }),
        ..Default::default()
    }, SendMediaResponse, message: Some(p::Message {
        message_id: 2, accept_seq: Some(2), message: String::new(),
        media: Some(p::Media { media: Some(p::media::Media::Geo(Default::default())) }),
        ..body()
    }));
    let album = [3, 4].map(|id| p::Message {
        message_id: id,
        accept_seq: Some(id),
        album_id: Some(17),
        message: String::new(),
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: 81,
                ..Default::default()
            })),
        }),
        ..body()
    });
    let status = SendStatus {
        target: target(),
        idempotency_key: 1,
        revision: 2,
        state: SendState::Succeeded as i32,
        retain_until: Some(prost_types::Timestamp {
            seconds: 4_100_000_000,
            nanos: 0,
        }),
        accepted: (1..=2)
            .zip(&album)
            .map(|(idempotency_key, message)| SendReceipt {
                idempotency_key,
                message_id: Some(message.message_id),
                album_id: message.album_id,
                reference_withheld: Some(false),
            })
            .collect(),
        ..Default::default()
    };
    check!(SEND_ALBUM, send_album, SendAlbumRequest { target:target(), items:(1..=2).map(|idempotency_key| AlbumItem {
        idempotency_key, media:Some(MediaSource { media:Some(media_source::Media::Photo(PhotoSource { file_id:81, ..Default::default() })) }), ..Default::default()
    }).collect(), ..Default::default() }, SendAlbumResponse, messages: album.into(), send_status: Some(status));
    check!(EDIT_MESSAGE, edit_message, EditMessageRequest { target:target(), message_id:1, message:Some("edit".into()), ..Default::default() }, EditMessageResponse, message:Some(tinkle_sdk_schema::proto::Message { message: "edit".into(), body_revision: Some(2), ..body() }));
    check!(
        START_BOT,
        start_bot,
        StartBotRequest {
            target: target(),
            bot: Some(Target {
                kind: Some(target::Kind::UserId(PEER))
            }),
            idempotency_key: 11,
            ..Default::default()
        },
        StartBotResponse, message: Some(p::Message { message: "/start".into(), ..body() })
    );
    check!(SEARCH, search, SearchRequest { target:target(), query:"text".into(), limit:10, ..Default::default() }, SearchResponse, source:SearchSource::Server as i32, coverage:SearchCoverage::Indexed as i32, more_available:Some(false));
    check!(
        LIST_MESSAGE_REACTIONS,
        list_message_reactions,
        ListMessageReactionsRequest {
            target: target(),
            message_id: 1,
            limit: 10,
            ..Default::default()
        },
        ListMessageReactionsResponse
    );
    check!(
        SEND_REACTION,
        send_reaction,
        SendReactionRequest {
            target: target(),
            message_id: 1,
            ..Default::default()
        },
        SendReactionResponse
    );
    check!(
        GET_UNREAD_MENTIONS,
        get_unread_mentions,
        GetUnreadMentionsRequest {
            target: target(),
            limit: 10,
            ..Default::default()
        },
        GetUnreadMentionsResponse
    );
    check!(
        GET_UNREAD_REACTIONS,
        get_unread_reactions,
        GetUnreadReactionsRequest {
            target: target(),
            limit: 10,
            ..Default::default()
        },
        GetUnreadReactionsResponse
    );
    check!(
        SEND_VOTE,
        send_vote,
        SendVoteRequest {
            target: target(),
            message_id: 1,
            ..Default::default()
        },
        SendVoteResponse
    );
    check!(
        GET_POLL_VOTES,
        get_poll_votes,
        GetPollVotesRequest {
            target: target(),
            message_id: 1,
            limit: 10,
            ..Default::default()
        },
        GetPollVotesResponse
    );
    check!(
        GET_POLL_RESULTS,
        get_poll_results,
        GetPollResultsRequest {
            target: target(),
            message_id: 1
        },
        GetPollResultsResponse
    );
    check!(
        LIST_THREAD_MESSAGES,
        list_thread_messages,
        ListThreadMessagesRequest {
            target: target(),
            message_id: 1,
            limit: 10,
            ..Default::default()
        },
        ListThreadMessagesResponse
    );
    client.stop().await;
}

#[tokio::test]
async fn channel_nested_users_do_not_persist_roles_and_roster_ids_only_withdraw() {
    use tinkle_sdk_schema::methods::channelsservice as channels;
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("channel.sqlite");
    let (client, _) = manual(&f, &path).await;
    let observer = client.subscribe_account_revisions(OWNER).await.unwrap();
    let before = observer.next().await.unwrap().unwrap().directory;
    let member = |name| ChannelParticipant {
        user: Some(data(name, photo(2, 82))),
        role: ChannelParticipantRole::Admin as i32,
        rank: "DO NOT CACHE ROLE".into(),
        admin_scopes: Some(ChatAdminScopes {
            manage_video_chats: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    reply(
        &f,
        channels::GET_PARTICIPANTS,
        GetParticipantsResponse {
            participants: vec![member("participants")],
            count: 1,
        },
    );
    client
        .channels()
        .get_participants(GetParticipantsRequest {
            channel_id: 5,
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_basic(&client, &f, "participants").await;
    assert!(observer.next().await.unwrap().unwrap().directory > before);
    reply(
        &f,
        channels::GET_PARTICIPANT,
        GetParticipantResponse {
            participant: Some(member("participant")),
        },
    );
    client
        .channels()
        .get_participant(GetParticipantRequest {
            channel_id: 5,
            user_id: PEER,
        })
        .await
        .unwrap();
    assert_basic(&client, &f, "participant").await;
    reply(
        &f,
        channels::INVITE_TO_CHANNEL,
        InviteToChannelResponse {
            invited_users: Some(InvitedUsers {
                users: vec![data("invited", None)],
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let receipt = client
        .channels()
        .invite_to_channel(InviteToChannelRequest {
            channel_id: 5,
            user_ids: vec![PEER],
        })
        .await
        .unwrap();
    assert_eq!(
        receipt.invited_users.unwrap().users,
        [User {
            user_type: Some(user::UserType::Data(user::UserData {
                id: PEER,
                ..Default::default()
            }))
        }]
    );
    assert_basic(&client, &f, "invited").await;
    reply(
        &f,
        channels::GET_JOIN_REQUESTS,
        GetJoinRequestsResponse {
            requests: vec![ChannelJoinRequest {
                user: Some(data("join request", None)),
                ..Default::default()
            }],
            count: 1,
        },
    );
    client
        .channels()
        .get_join_requests(GetJoinRequestsRequest {
            channel_id: 5,
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_basic(&client, &f, "join request").await;
    reply(
        &f,
        tinkle_sdk_schema::methods::helpservice::GET_USER_INFO,
        GetUserInfoResponse {
            user_info: Some(WorkforceUserInfo {
                user: Some(data("staff-only projection", photo(3, 83))),
                message: "staff-only note".into(),
                ..Default::default()
            }),
        },
    );
    client
        .help()
        .get_user_info(GetUserInfoRequest {
            user: Some(UserInput { user_id: PEER }),
        })
        .await
        .unwrap();
    assert_basic(&client, &f, "join request").await;
    let db = rusqlite::Connection::open(&path).unwrap();
    let retained: Vec<u8> = db
        .query_row("SELECT basic FROM directory_v1 WHERE user_id=77", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(!retained
        .windows(b"DO NOT CACHE ROLE".len())
        .any(|b| b == b"DO NOT CACHE ROLE"));
    reply(
        &f,
        messages::GET_CHAT_DETAILS,
        GetChatDetailsResponse {
            chat_details: Some(ChatDetails {
                participants: vec![Participant {
                    user_id: PEER,
                    is_admin: true,
                    ..Default::default()
                }],
                ..Default::default()
            }),
        },
    );
    client
        .messages()
        .get_chat_details(GetChatDetailsRequest { chat_id: 5 })
        .await
        .unwrap();
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    reply(
        &f,
        messages::GET_ROOM_MEMBERS,
        GetRoomMembersResponse {
            members: vec![Participant {
                user_id: PEER + 1,
                ..Default::default()
            }],
            next_after_user_id: 0,
        },
    );
    client
        .messages()
        .get_room_members(GetRoomMembersRequest {
            target: Some(RoomQueryTarget {
                room: Some(room_query_target::Room::ChannelId(5)),
            }),
            after_user_id: 0,
            limit: 10,
        })
        .await
        .unwrap();
    let ids: Vec<i64> = db
        .prepare("SELECT user_id FROM directory_v1 WHERE user_id>0 ORDER BY user_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(ids.contains(&(PEER + 1)));
    observer.stop();
    client.stop().await;
}

fn data(name: &str, photo: Option<UserPhoto>) -> User {
    User {
        user_type: Some(user::UserType::Data(user::UserData {
            id: PEER,
            name: Some(name.into()),
            photo,
            ..Default::default()
        })),
    }
}

fn photo(revision: u64, thumbnail: i64) -> Option<UserPhoto> {
    Some(UserPhoto {
        file_id: 81,
        photo_id: 9,
        representation_revision: Some(revision),
        thumbnail: Some(Thumbnail {
            file_id: thumbnail,
            width: 10,
            height: 20,
        }),
        ..Default::default()
    })
}

fn rows(f: &Fixture, users: Vec<User>) {
    f.state.lock().unwrap().account_data.viewer.rows = Some(users);
}

async fn manual(f: &Fixture, path: &Path) -> (Client, Arc<FencedStore>) {
    let (client, store) = foreground(f, path).await;
    client.stop().await;
    drop(client);
    let client = open(f, path);
    client
        .restore_active_enrollment(store.clone())
        .await
        .unwrap();
    review_ready(&client).await;
    assert!(!client.foreground_sync_enabled());
    (client, store)
}

async fn visible(client: &Client) -> tinkle_sdk::contact_reads::UserProfile {
    match stable_snapshot(|| client.local_users(OWNER, vec![PEER]))
        .await
        .unwrap()
        .pop()
        .unwrap()
    {
        LocalUser::Visible { profile } => *profile,
        _ => panic!("basic sidecar was not committed"),
    }
}

#[tokio::test]
async fn domain_sidecars_replace_basic_and_withdraw_old_extended_without_user_retrieval() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("viewer.sqlite");
    let (client, _) = manual(&fixture, &path).await;
    rows(&fixture, vec![data("Ren", photo(2, 82))]);
    client.load_dialogs(dialogs_request()).await.unwrap();
    let profile = visible(&client).await;
    assert_eq!(profile.name.as_deref(), Some("Ren"));
    let selected = profile.photo.unwrap();
    assert_eq!(selected.representation_revision, Some(2));
    assert_eq!(selected.thumbnail.unwrap().file_id, 82);
    assert!(matches!(
        client.local_user_profile(OWNER, PEER).await.unwrap(),
        LocalUser::Unknown { .. }
    ));

    // A history sidecar cannot downgrade the same selected main's output clock.
    rows(&fixture, vec![data("Older representation", photo(1, 82))]);
    client.load_history_page(history_request()).await.unwrap();
    assert_eq!(
        visible(&client)
            .await
            .photo
            .unwrap()
            .representation_revision,
        Some(2)
    );
    rows(&fixture, vec![data("New representation", photo(3, 83))]);
    client
        .get_messages(target().unwrap(), vec![1])
        .await
        .unwrap();
    let photo = visible(&client).await.photo.unwrap();
    assert_eq!(photo.representation_revision, Some(3));
    assert_eq!(photo.thumbnail.unwrap().file_id, 83);

    // Cloud discovery's returned entities can still be insert-only. Directory
    // publication must use the network sidecar.
    rows(&fixture, vec![data("Cloud-compatible", None)]);
    client.load_dialogs(dialogs_request()).await.unwrap();
    assert_eq!(
        visible(&client).await.name.as_deref(),
        Some("Cloud-compatible")
    );
    rows(&fixture, vec![data("Withheld photo", None)]);
    client.load_history_page(history_request()).await.unwrap();
    assert!(visible(&client).await.photo.is_none());
    rows(&fixture, vec![data("Direct batch", None)]);
    client
        .get_messages(
            Target {
                kind: Some(target::Kind::ChatId(5)),
            },
            vec![1],
        )
        .await
        .unwrap();
    assert_eq!(visible(&client).await.name.as_deref(), Some("Direct batch"));
    rows(
        &fixture,
        vec![User {
            user_type: Some(user::UserType::Empty(user::Empty { id: PEER })),
        }],
    );
    client
        .get_messages(target().unwrap(), vec![1])
        .await
        .unwrap();
    let calls = fixture.state.lock().unwrap().application_calls;
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unavailable { .. }
    ));
    assert!(matches!(
        client.local_user_profile(OWNER, PEER).await.unwrap(),
        LocalUser::Unavailable { .. }
    ));
    assert!(client
        .search_local_users(OWNER, "Ren".into(), 0)
        .await
        .unwrap()
        .profiles
        .is_empty());
    assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
    client.stop().await;
}

#[tokio::test]
async fn user_changed_tag_28_fences_held_sidecars_notifies_observer_and_survives_offline() {
    let mut fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("viewer.sqlite");
    let (client, store) = manual(&fixture, &path).await;
    rows(&fixture, vec![data("Stale", None)]);
    let observer = client.subscribe_account_revisions(OWNER).await.unwrap();
    let before = observer.next().await.unwrap().unwrap().directory;
    let gate = arm(&fixture, messages::GET_DIALOGS);
    let read = client.load_dialogs(dialogs_request());
    tokio::pin!(read);
    tokio::select! {
        result = &mut read => panic!("premature reply: {:?}", result.err()),
        result = timeout(WAIT, gate.entered.notified()) => result.unwrap(),
    }
    let update = Update {
        change: Some(update::Change::UserChanged(UserChanged { user_id: PEER })),
    };
    let wire = update.encode_to_vec();
    assert_eq!(&wire[..2], &[0xe2, 0x01]);
    let host = fixture
        .state
        .lock()
        .unwrap()
        .live_hosts
        .iter()
        .rev()
        .filter_map(std::sync::Weak::upgrade)
        .find(|h| !h.is_closed())
        .unwrap();
    host.notify(
        prost_types::Any {
            type_url: tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.into(),
            value: wire,
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
    let calls = fixture.state.lock().unwrap().application_calls;
    // Startup session review can publish a preference-only revision first.
    timeout(WAIT, async {
        while observer.next().await.unwrap().unwrap().directory <= before {}
    })
    .await
    .expect("tag 28 did not advance the directory revision");
    assert!(matches!(
        client.local_user_profile(OWNER, PEER).await.unwrap(),
        LocalUser::Unknown { .. }
    ));
    assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
    gate.released.notify_one();
    let _ = timeout(WAIT, &mut read).await.unwrap();
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    observer.stop();
    client.stop().await;
    fixture.task.abort();
    let _ = (&mut fixture.task).await;
    let offline = open(&fixture, &path);
    offline.restore_active_enrollment(store).await.unwrap();
    assert!(!offline.is_connected().await);
    assert!(matches!(
        offline.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    assert!(matches!(
        offline.local_user_profile(OWNER, PEER).await.unwrap(),
        LocalUser::Unknown { .. }
    ));
    offline.stop().await;
}

#[tokio::test]
async fn sidecars_consume_the_original_directory_cas_not_the_reply_time_revision() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("viewer.sqlite");
    let (client, _) = manual(&fixture, &path).await;
    rows(&fixture, vec![data("Delayed", None)]);
    let gate = arm(&fixture, messages::GET_DIALOGS);
    let read = client.load_dialogs(dialogs_request());
    tokio::pin!(read);
    tokio::select! {
        result = &mut read => panic!("premature reply: {:?}", result.err()),
        result = timeout(WAIT, gate.entered.notified()) => result.unwrap(),
    }
    rows(&fixture, vec![data("Current", None)]);
    client.load_history_page(history_request()).await.unwrap();
    gate.released.notify_one();
    assert!(timeout(WAIT, &mut read).await.unwrap().is_err());
    assert_eq!(visible(&client).await.name.as_deref(), Some("Current"));
    client.stop().await;
}

#[tokio::test]
async fn legacy_enrollment_hydrates_messages_without_admitting_private_user_sidecars() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.sqlite");
    let client = open(&fixture, &path);
    activate_fenced(&client, fixture.store.clone()).await;
    rows(&fixture, vec![data("Legacy sidecar", None)]);
    client
        .get_messages(
            Target {
                kind: Some(target::Kind::ChatId(5)),
            },
            vec![1],
        )
        .await
        .unwrap();
    client
        .load_dialogs(GetDialogsRequest {
            limit: Some(10),
            ..Default::default()
        })
        .await
        .unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    let stored: i64 = db
        .query_row("SELECT count(*) FROM directory_v1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(stored, 0);
    assert!(client.local_users(OWNER, vec![PEER]).await.is_err());
    client.stop().await;
}

#[tokio::test]
async fn admitted_private_ingress_does_not_downgrade_a_changed_protected_namespace_to_optional() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("private.sqlite");
    let (client, store) = manual(&fixture, &path).await;
    rows(&fixture, vec![data("Must not publish", None)]);
    store.incarnation.fetch_add(1, Ordering::SeqCst);
    assert!(matches!(
        client
            .get_messages(
                Target {
                    kind: Some(target::Kind::ChatId(5)),
                },
                vec![1],
            )
            .await,
        Err(tinkle_sdk::TinkleError::SecureStore)
    ));
    client.stop().await;
}

#[tokio::test]
async fn late_channel_omission_cannot_erase_a_newer_projection_and_cancelled_read_cannot_publish() {
    use tinkle_sdk_schema::methods::channelsservice as channels;
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("late.sqlite")).await;
    reply(
        &f,
        channels::GET_PARTICIPANT,
        GetParticipantResponse {
            participant: Some(ChannelParticipant {
                user: Some(User {
                    user_type: Some(user::UserType::Empty(user::Empty { id: PEER })),
                }),
                ..Default::default()
            }),
        },
    );
    let gate = arm(&f, channels::GET_PARTICIPANT);
    let read = client.channels();
    let read = read.get_participant(GetParticipantRequest {
        channel_id: 5,
        user_id: PEER,
    });
    tokio::pin!(read);
    tokio::select! { result=&mut read=>panic!("premature reply: {:?}",result.err()), result=timeout(WAIT,gate.entered.notified())=>result.unwrap() }
    reply(
        &f,
        messages::SEND_VOTE,
        SendVoteResponse {
            users: vec![data("newer", None)],
            ..Default::default()
        },
    );
    client
        .messages()
        .send_vote(SendVoteRequest {
            target: target(),
            message_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    // Restore the held reply; the fixture selected it before entering the gate.
    gate.released.notify_one();
    timeout(WAIT, &mut read).await.unwrap().unwrap();
    assert_basic(&client, &f, "newer").await;

    reply(
        &f,
        channels::GET_JOIN_REQUESTS,
        GetJoinRequestsResponse {
            requests: vec![ChannelJoinRequest {
                user: Some(data("cancelled", None)),
                ..Default::default()
            }],
            count: 1,
        },
    );
    let gate = arm(&f, channels::GET_JOIN_REQUESTS);
    {
        let channel = client.channels();
        let read = channel.get_join_requests(GetJoinRequestsRequest {
            channel_id: 5,
            limit: 10,
            ..Default::default()
        });
        tokio::pin!(read);
        tokio::select! { result=&mut read=>panic!("premature reply: {:?}",result.err()), result=timeout(WAIT,gate.entered.notified())=>result.unwrap() }
    }
    gate.released.notify_one();
    assert_basic(&client, &f, "newer").await;
    client.stop().await;
}

#[tokio::test]
async fn malformed_and_unordered_sidecars_withdraw_without_failing_or_replaying_a_command() {
    let mut f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("malformed.sqlite");
    let (client, store) = manual(&f, &path).await;
    let req = SendVoteRequest {
        target: target(),
        message_id: 1,
        ..Default::default()
    };
    let observer = client.subscribe_account_revisions(OWNER).await.unwrap();
    observer.next().await.unwrap();
    reply(
        &f,
        messages::SEND_VOTE,
        SendVoteResponse {
            users: vec![data("before", photo(2, 82))],
            ..Default::default()
        },
    );
    client.messages().send_vote(req.clone()).await.unwrap();
    assert_basic(&client, &f, "before").await;
    let before = observer.next().await.unwrap().unwrap().directory;
    // Equal representation revisions with conflicting output are not freshness.
    reply(
        &f,
        messages::SEND_VOTE,
        SendVoteResponse {
            message: Some(body()),
            users: vec![data("conflict", photo(2, 83))],
            ..Default::default()
        },
    );
    let calls = f.state.lock().unwrap().application_calls;
    let receipt = client.messages().send_vote(req.clone()).await.unwrap();
    assert_eq!(receipt.message.unwrap().message_id, 1);
    assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
    assert!(observer.next().await.unwrap().unwrap().directory > before);
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));

    // A second original UserData ID must not let prost relabel the name.
    let mut data = user::UserData {
        id: PEER,
        name: Some("never grant".into()),
        ..Default::default()
    }
    .encode_to_vec();
    data.extend(
        user::UserData {
            id: PEER + 1,
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let mut user = vec![0x12];
    prost::encode_length_delimiter(data.len(), &mut user).unwrap();
    user.extend(data);
    let mut bytes = vec![0x12];
    prost::encode_length_delimiter(user.len(), &mut bytes).unwrap();
    bytes.extend(user);
    f.state.lock().unwrap().account_data.viewer.response = Some((messages::SEND_VOTE, bytes));
    client.messages().send_vote(req).await.unwrap();
    assert!(matches!(
        client.local_users(OWNER, vec![PEER + 1]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    let calls = f.state.lock().unwrap().application_calls;
    assert!(client
        .search_local_users(OWNER, "never grant".into(), 0)
        .await
        .unwrap()
        .profiles
        .is_empty());
    observer.stop();
    client.stop().await;
    assert_eq!(f.state.lock().unwrap().application_calls, calls);
    f.task.abort();
    let _ = (&mut f.task).await;
    let offline = open(&f, &path);
    offline.restore_active_enrollment(store).await.unwrap();
    assert!(!offline.is_connected().await);
    assert!(matches!(
        offline
            .local_users(OWNER, vec![PEER, PEER + 1, PEER])
            .await
            .unwrap()
            .as_slice(),
        [
            LocalUser::Unknown { .. },
            LocalUser::Unknown { .. },
            LocalUser::Unknown { .. }
        ]
    ));
    offline.stop().await;
}

#[tokio::test]
async fn unknown_search_provenance_and_private_send_status_never_grant_user_fields() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("no-authority.sqlite")).await;
    reply(
        &f,
        messages::SEARCH,
        SearchResponse {
            users: vec![data("unknown source", None)],
            more_available: Some(false),
            ..Default::default()
        },
    );
    client
        .messages()
        .search(SearchRequest {
            target: target(),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    reply(
        &f,
        messages::GET_SEND_STATUS,
        GetSendStatusResponse {
            send_status: Some(SendStatus {
                target: target(),
                idempotency_key: 9,
                revision: 1,
                state: SendState::Pending as i32,
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    client
        .messages()
        .get_send_status(
            GetSendStatusRequest {
                target: target(),
                idempotency_key: 9,
            },
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    // Empty related lists are not a complete directory: unrelated users survive.
    reply(
        &f,
        messages::SEND_REACTION,
        SendReactionResponse {
            users: vec![data("independent", None)],
            ..Default::default()
        },
    );
    client
        .messages()
        .send_reaction(SendReactionRequest {
            target: target(),
            message_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    reply(
        &f,
        messages::GET_POLL_VOTES,
        GetPollVotesResponse::default(),
    );
    client
        .messages()
        .get_poll_votes(GetPollVotesRequest {
            target: target(),
            message_id: 1,
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_basic(&client, &f, "independent").await;
    reply(
        &f,
        messages::GET_SEND_STATUS,
        GetSendStatusResponse {
            send_status: Some(SendStatus {
                target: target(),
                idempotency_key: 9,
                revision: 3,
                state: SendState::Succeeded as i32,
                retain_until: Some(prost_types::Timestamp {
                    seconds: 2_000_000_000,
                    nanos: 0,
                }),
                accepted: vec![SendReceipt {
                    idempotency_key: 9,
                    message_id: Some(1),
                    reference_withheld: Some(false),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            messages: vec![body()],
            users: vec![data("receipt is not profile freshness", None)],
            ..Default::default()
        },
    );
    let status = client
        .messages()
        .get_send_status(
            GetSendStatusRequest {
                target: target(),
                idempotency_key: 9,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        status.send_status.unwrap().state,
        SendState::Succeeded as i32
    );
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    client.stop().await;
}

#[tokio::test]
async fn durable_text_and_typed_thread_reads_ingest_only_live_sidecars_not_retained_receipts() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("live-only.sqlite")).await;
    reply(
        &f,
        messages::SEND_MESSAGE,
        SendMessageResponse {
            message: Some(body()),
            users: vec![data("live text", None)],
            ..Default::default()
        },
    );
    let job = client
        .sending()
        .send_text(target().unwrap(), "accepted".into())
        .await
        .unwrap();
    assert_basic(&client, &f, "live text").await;
    let mut thread = body();
    thread.message_id = 2;
    thread.accept_seq = Some(2);
    thread.reply_to = Some(MessageReplyHeader {
        thread_root_id: 1,
        reply_to_message_id: 1,
        ..Default::default()
    });
    reply(
        &f,
        messages::LIST_THREAD_MESSAGES,
        ListThreadMessagesResponse {
            messages: vec![thread],
            users: vec![data("typed thread", None)],
            count: 1,
            ..Default::default()
        },
    );
    let page = client
        .messages()
        .list_thread_messages(ListThreadMessagesRequest {
            target: target(),
            message_id: 1,
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.messages[0].message_id, 2);
    assert_basic(&client, &f, "typed thread").await;
    let calls = f.state.lock().unwrap().application_calls;
    let chat = client.chat(ChatId::Room(5)).unwrap();
    let thread = chat.thread(1).unwrap();
    let local = thread.local_messages(None, 10).await.unwrap();
    assert!(local.replies.is_empty());
    assert!(client
        .sending()
        .resume_text(target().unwrap(), job.operation_id)
        .await
        .is_err());
    assert_basic(&client, &f, "typed thread").await;
    assert_eq!(f.state.lock().unwrap().application_calls, calls);
    client.stop().await;
}

#[tokio::test]
async fn held_channel_sidecar_loses_to_a_live_peer_invalidation_without_foreground_retrieval() {
    use tinkle_sdk_schema::methods::channelsservice as channels;
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("hint.sqlite")).await;
    let observer = client.subscribe_account_revisions(OWNER).await.unwrap();
    let before = observer.next().await.unwrap().unwrap().directory;
    reply(
        &f,
        channels::GET_PARTICIPANTS,
        GetParticipantsResponse {
            participants: vec![ChannelParticipant {
                user: Some(data("stale channel", None)),
                ..Default::default()
            }],
            count: 1,
        },
    );
    let gate = arm(&f, channels::GET_PARTICIPANTS);
    let channel = client.channels();
    let read = channel.get_participants(GetParticipantsRequest {
        channel_id: 5,
        limit: 10,
        ..Default::default()
    });
    tokio::pin!(read);
    tokio::select! { result=&mut read=>panic!("premature reply: {:?}",result.err()), result=timeout(WAIT,gate.entered.notified())=>result.unwrap() }
    let host = f
        .state
        .lock()
        .unwrap()
        .live_hosts
        .iter()
        .rev()
        .filter_map(std::sync::Weak::upgrade)
        .find(|h| !h.is_closed())
        .unwrap();
    host.notify(
        prost_types::Any {
            type_url: tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.into(),
            value: Update {
                change: Some(update::Change::UserChanged(UserChanged { user_id: PEER })),
            }
            .encode_to_vec(),
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
    let calls = f.state.lock().unwrap().application_calls;
    assert!(
        timeout(WAIT, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .directory
            > before
    );
    gate.released.notify_one();
    timeout(WAIT, &mut read).await.unwrap().unwrap();
    assert!(matches!(
        client
            .local_users(OWNER, vec![PEER, PEER])
            .await
            .unwrap()
            .as_slice(),
        [LocalUser::Unknown { .. }, LocalUser::Unknown { .. }]
    ));
    assert_eq!(f.state.lock().unwrap().application_calls, calls);
    observer.stop();
    client.stop().await;
}

#[tokio::test]
async fn room_users_are_not_receipt_fields_after_a_directory_write_failure() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("room-sidecars.sqlite");
    let (client, _) = manual(&f, &path).await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_room_user BEFORE INSERT ON directory_v1
        WHEN NEW.user_id>0 BEGIN SELECT RAISE(ABORT,'sidecar failure'); END;",
    )
    .unwrap();
    let request = AddChatParticipantRequest {
        chat_id: 5,
        user_id: PEER,
        ..Default::default()
    };
    reply(
        &f,
        messages::ADD_CHAT_PARTICIPANT,
        AddChatParticipantResponse {
            users: vec![data("not committed", None)],
            ..Default::default()
        },
    );
    let calls = f.state.lock().unwrap().application_calls;
    let receipt: AddChatParticipantResponse = client
        .files()
        .call(messages::ADD_CHAT_PARTICIPANT, &request, 3000)
        .await
        .unwrap();
    assert!(receipt.users.is_empty());
    assert!(receipt.missing.is_empty());
    assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
    assert_no_visible(&client, vec![PEER]).await;
    sql.execute_batch("DROP TRIGGER reject_room_user").unwrap();
    client.stop().await;
}

#[tokio::test]
async fn held_creation_reply_cannot_return_a_withdrawn_profile() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("held-creation.sqlite")).await;
    let observer = client.subscribe_account_revisions(OWNER).await.unwrap();
    let before = observer.next().await.unwrap().unwrap().directory;
    reply(
        &f,
        messages::CREATE_CHAT,
        CreateChatResponse {
            chat: Some(Chat {
                chat_id: 91,
                title: "Team".into(),
                owner_id: OWNER,
                chat_type: ChatType::Group as i32,
                ..Default::default()
            }),
            users: vec![data("withdrawn", None)],
            ..Default::default()
        },
    );
    let gate = arm(&f, messages::CREATE_CHAT);
    let request = CreateChatRequest {
        title: "Team".into(),
        user_ids: vec![PEER],
        ..Default::default()
    };
    let messages = client.messages();
    let work = messages.call::<_, CreateChatResponse>(messages::CREATE_CHAT, &request, 5000);
    tokio::pin!(work);
    tokio::select! {
        _ = &mut work => panic!("creation finished early"),
        r = timeout(WAIT, gate.entered.notified()) => r.unwrap(),
    }
    let host = f
        .state
        .lock()
        .unwrap()
        .live_hosts
        .iter()
        .rev()
        .filter_map(std::sync::Weak::upgrade)
        .find(|h| !h.is_closed())
        .unwrap();
    host.notify(
        prost_types::Any {
            type_url: tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.into(),
            value: Update {
                change: Some(update::Change::UserChanged(UserChanged { user_id: PEER })),
            }
            .encode_to_vec(),
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
    assert!(
        timeout(WAIT, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .directory
            > before
    );
    gate.released.notify_one();
    let receipt = timeout(WAIT, work).await.unwrap().unwrap();
    assert_eq!(receipt.chat.unwrap().chat_id, 91);
    assert!(receipt.users.is_empty());
    assert_no_visible(&client, vec![PEER]).await;
    observer.stop();
    client.stop().await;
}

#[tokio::test]
async fn sidecar_sqlite_failure_does_not_fail_the_command_or_create_a_retry() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sidecar-error.sqlite");
    let (client, _) = manual(&f, &path).await;
    let observer = client.subscribe_account_revisions(OWNER).await.unwrap();
    let revision = observer.next().await.unwrap().unwrap().directory;
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER reject_user_sidecar BEFORE INSERT ON directory_v1 WHEN NEW.user_id>0 BEGIN SELECT RAISE(ABORT,'sidecar failure'); END;").unwrap();
    reply(
        &f,
        messages::SEND_VOTE,
        SendVoteResponse {
            message: Some(body()),
            users: vec![User {
                user_type: Some(user::UserType::Empty(user::Empty { id: PEER })),
            }],
            ..Default::default()
        },
    );
    let calls = f.state.lock().unwrap().application_calls;
    assert_eq!(
        client
            .messages()
            .send_vote(SendVoteRequest {
                target: target(),
                message_id: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .message
            .unwrap()
            .message_id,
        1
    );
    assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
    // A failed negative transaction must fence reads, not preserve the old name.
    assert_no_visible(&client, vec![PEER]).await;
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await,
        Err(tinkle_sdk::TinkleError::CursorStore(_))
    ));
    assert!(observer.next().await.is_err());
    if let Ok(slot) = client.local_user_profile(OWNER, PEER).await {
        assert!(!matches!(slot, LocalUser::Visible { .. }));
    }
    db.execute_batch("DROP TRIGGER reject_user_sidecar")
        .unwrap();
    assert!(client
        .search_local_users(OWNER, "not committed".into(), 0)
        .await
        .unwrap()
        .profiles
        .is_empty());
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
    assert!(
        timeout(WAIT, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .directory
            > revision
    );
    observer.stop();
    client.stop().await;
}

async fn assert_no_visible(client: &Client, ids: Vec<i64>) {
    if let Ok(slots) = client.local_users(OWNER, ids).await {
        assert!(
            slots
                .iter()
                .all(|slot| !matches!(slot, LocalUser::Visible { .. })),
            "old disclosure survived a negative obligation"
        );
    }
}

#[tokio::test]
async fn directory_busy_merge_retains_accepted_empty_without_rebasing_an_obsolete_cas() {
    // Isolate the read-worker semaphore and blocking-pool handoffs from other tests.
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    child.kill_on_drop(true).args([
        "--ignored",
        "--exact",
        "account_state::viewer_users::directory_busy_merge_child",
        "--nocapture",
    ]);
    assert!(timeout(WAIT * 6, child.status())
        .await
        .unwrap()
        .unwrap()
        .success());
}

struct ContentionRelease(Option<std::sync::mpsc::Sender<()>>);
impl Drop for ContentionRelease {
    fn drop(&mut self) {
        if let Some(send) = self.0.take() {
            let _ = send.send(());
        }
    }
}

async fn occupy_contention_worker() -> (ContentionRelease, tokio::task::JoinHandle<()>) {
    let (send, wait) = std::sync::mpsc::channel();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let worker = tokio::task::spawn_blocking(move || {
        entered.send(()).unwrap();
        wait.recv_timeout(WAIT)
            .expect("contention worker not released");
    });
    let release = ContentionRelease(Some(send));
    timeout(WAIT, ready).await.unwrap().unwrap();
    (release, worker)
}

#[test]
#[ignore = "isolated handoff helper for directory_busy_merge_retains_accepted_empty_without_rebasing_an_obsolete_cas"]
fn directory_busy_merge_child() {
    tokio::runtime::Builder::new_current_thread().enable_all().max_blocking_threads(1).build().unwrap().block_on(async {
        use tinkle_sdk_storage::{cloud::Pass,directory::{DirectoryChange,DirectoryPeer},updates::Transition};
        for obsolete in [false,true] {
            let f=Fixture::new().await;
            let dir=tempfile::tempdir().unwrap();
            let path=dir.path().join("busy-merge.sqlite");
            let client=open(&f,&path);
            let store=FencedStore::new(f.store.clone());
            activate_fenced(&client,store.clone()).await;
            review_ready(&client).await;
            let sql=rusqlite::Connection::open(&path).unwrap();
            observer_until(||sql.query_row("SELECT EXISTS(SELECT 1 FROM account_preferences_v1 WHERE slot=12 AND payload IS NOT NULL)",[],|r|r.get::<_,bool>(0)).unwrap()).await;
            let scope:String=sql.query_row("SELECT scope FROM account_preferences_v1 WHERE slot=12",[],|r|r.get(0)).unwrap();
            let db=client.sqlite_storage().unwrap();
            let foreign=Storage::open(path.to_str().unwrap()).unwrap();
            let row=|name:&str|DirectoryPeer {id:PEER,basic:Some(GetUserCompleteResponse {id:PEER,name:Some(name.into()),..Default::default()}.encode_to_vec()),extended:None};
            let key=foreign.directory_fence("user:42",&scope).unwrap();
            let key=foreign.commit_directory(key,DirectoryChange::Users(vec![row("old name")])).unwrap();
            assert_eq!(visible(&client).await.name.as_deref(),Some("old name"));

            // This unrelated transaction supplies a real hold of this handle's
            // mutex. Its callback returns false, so it commits no recipient work.
            let pass=Pass {principal:"user:999".into(),incarnation:db.cache_principal_incarnation("user:999").unwrap(),id:1};
            pass.begin(&db).unwrap();
            pass.position(&db,"contention").unwrap().commit(&db,Transition::Cut(b"test"),||true).unwrap();
            let position=pass.position(&db,"contention").unwrap();
            reply(&f,messages::SEND_VOTE,SendVoteResponse {message:Some(body()),users:vec![User {user_type:Some(user::UserType::Empty(user::Empty {id:PEER}))}],..Default::default()});
            let snapshots=store.snapshot_calls.load(Ordering::SeqCst);
            *store.snapshot_skip.lock().unwrap()=1;
            store.snapshot_gate.store(true,Ordering::SeqCst);
            let messages=client.messages();
            let mut call=Box::pin(messages.send_vote(SendVoteRequest {target:target(),message_id:1,..Default::default()}));
            tokio::select! {
                result=&mut call=>panic!("sidecar escaped the merge-scope gate: {:?}",result.err()),
                result=timeout(WAIT,store.snapshot_entered.notified())=>result.unwrap(),
            }
            assert_eq!(store.snapshot_calls.load(Ordering::SeqCst)-snapshots,2);
            store.snapshot_released.notify_one();
            // Bound merge preparation: runtime proof, bound cache incarnation,
            // then directory fence. Complete the last worker without polling it.
            for _ in 0..3 {
                let (release,worker)=occupy_contention_worker().await;
                let pending=futures_util::poll!(&mut call).is_pending();
                drop(release);
                timeout(WAIT,worker).await.unwrap().unwrap();
                timeout(WAIT,tokio::task::spawn_blocking(||())).await.unwrap().unwrap();
                assert!(pending,"merge preparation did not yield at its worker handoff");
            }
            if obsolete {foreign.commit_directory(key,DirectoryChange::Users(vec![row("newer name")])).unwrap();}
            let current=foreign.directory_fence("user:42",&scope).unwrap();
            let (send,wait)=std::sync::mpsc::channel();
            let release=ContentionRelease(Some(send));
            let (entered,ready)=tokio::sync::oneshot::channel();
            let held=db.clone();
            let holder=std::thread::spawn(move||position.commit(&held,Transition::Scanned,|| {
                entered.send(()).unwrap();
                let _=wait.recv_timeout(WAIT);
                false
            }));
            timeout(WAIT,ready).await.unwrap().unwrap();
            assert!(db.try_check_directory(&current).is_err(),"the storage mutex was not busy");
            let result=futures_util::poll!(&mut call);
            drop(release);
            assert!(holder.join().unwrap().is_err());
            let result=match result {std::task::Poll::Ready(result)=>result,std::task::Poll::Pending=>timeout(WAIT,&mut call).await.unwrap()};
            assert_eq!(result.unwrap().message.unwrap().message_id,1);
            if obsolete {
                assert_eq!(visible(&client).await.name.as_deref(),Some("newer name"));
            } else {
                assert_no_visible(&client,vec![PEER]).await;
                let current=foreign.directory_fence("user:42",&scope).unwrap();
                let peer=foreign.directory_peers(&current,&[PEER]).unwrap().pop().unwrap();
                assert!(peer.basic.as_ref().is_none_or(Vec::is_empty));
                assert!(peer.extended.as_ref().is_none_or(Vec::is_empty));
            }
            assert!(!client.foreground_sync_enabled());
            client.stop().await;
        }
    });
}

fn ambiguous_snapshot(method: &str) -> Vec<u8> {
    let mut data = user::UserData {
        id: PEER,
        name: Some("mislabelled fields".into()),
        ..Default::default()
    }
    .encode_to_vec();
    data.extend(
        user::UserData {
            id: PEER + 1,
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let mut user = vec![0x12];
    prost::encode_length_delimiter(data.len(), &mut user).unwrap();
    user.extend(data);
    let mut response = vec![if method == messages::GET_DIALOGS {
        0x1a
    } else {
        0x12
    }];
    prost::encode_length_delimiter(user.len(), &mut response).unwrap();
    response.extend(user);
    response
}

#[tokio::test]
async fn security_original_snapshot_user_wire_cannot_relabel_fields_in_hydrated_or_raw_paths() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("original-wire.sqlite")).await;
    for method in [
        messages::GET_DIALOGS,
        messages::GET_HISTORY,
        messages::GET_MESSAGES,
    ] {
        f.state.lock().unwrap().account_data.viewer.response =
            Some((method, ambiguous_snapshot(method)));
        match method {
            messages::GET_DIALOGS => {
                client.load_dialogs(dialogs_request()).await.unwrap();
            }
            messages::GET_HISTORY => {
                client.load_history_page(history_request()).await.unwrap();
            }
            _ => {
                client
                    .get_messages(target().unwrap(), vec![1])
                    .await
                    .unwrap();
            }
        }
        let slots = client.local_users(OWNER, vec![PEER + 1]).await;
        assert!(!slots.is_ok_and(|slots| matches!(&slots[0],LocalUser::Visible { profile } if profile.name.as_deref()==Some("mislabelled fields"))),"{method}: normalized User bypassed original identity");
        let request = match method {
            messages::GET_DIALOGS => GetDialogsRequest {
                limit: Some(10),
                ..Default::default()
            }
            .encode_to_vec(),
            messages::GET_HISTORY => GetHistoryRequest {
                target: target(),
                limit: 10,
                ..Default::default()
            }
            .encode_to_vec(),
            _ => GetMessagesRequest {
                target: target(),
                message_ids: vec![1],
            }
            .encode_to_vec(),
        };
        let bytes = client.call_raw(method, request, 30_000).await.unwrap();
        let users = match method {
            messages::GET_DIALOGS => GetDialogsResponse::decode(bytes.as_slice()).unwrap().users,
            messages::GET_HISTORY => GetHistoryResponse::decode(bytes.as_slice()).unwrap().users,
            _ => GetMessagesResponse::decode(bytes.as_slice()).unwrap().users,
        };
        assert!(
            users.is_empty(),
            "{method}: ambiguous original User escaped the raw boundary"
        );
    }
    client.stop().await;
}

#[tokio::test]
async fn security_oversized_sidecar_keeps_negative_work_without_foreground_retrieval() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("oversized.sqlite")).await;
    let mut users = vec![User {
        user_type: Some(user::UserType::Empty(user::Empty { id: PEER })),
    }];
    users.extend((1000..1512).map(|id| User {
        user_type: Some(user::UserType::Empty(user::Empty { id })),
    }));
    reply(
        &f,
        messages::SEND_VOTE,
        SendVoteResponse {
            message: Some(body()),
            users: users.clone(),
            ..Default::default()
        },
    );
    let calls = f.state.lock().unwrap().application_calls;
    client
        .messages()
        .send_vote(SendVoteRequest {
            target: target(),
            message_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_no_visible(&client, vec![PEER]).await;
    assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
    for method in [
        messages::GET_DIALOGS,
        messages::GET_HISTORY,
        messages::GET_MESSAGES,
    ] {
        reply(
            &f,
            messages::SEND_VOTE,
            SendVoteResponse {
                users: vec![data("visible before oversized snapshot", None)],
                ..Default::default()
            },
        );
        client
            .messages()
            .send_vote(SendVoteRequest {
                target: target(),
                message_id: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_basic(&client, &f, "visible before oversized snapshot").await;
        match method {
            messages::GET_DIALOGS => reply(
                &f,
                method,
                GetDialogsResponse {
                    users: users.clone(),
                    ..Default::default()
                },
            ),
            messages::GET_HISTORY => reply(
                &f,
                method,
                GetHistoryResponse {
                    users: users.clone(),
                    ..Default::default()
                },
            ),
            _ => reply(
                &f,
                method,
                GetMessagesResponse {
                    users: users.clone(),
                    ..Default::default()
                },
            ),
        }
        // Raw wrappers and coordinator reads share the same original-wire gate.
        let request = match method {
            messages::GET_DIALOGS => GetDialogsRequest {
                limit: Some(10),
                ..Default::default()
            }
            .encode_to_vec(),
            messages::GET_HISTORY => GetHistoryRequest {
                target: target(),
                limit: 10,
                ..Default::default()
            }
            .encode_to_vec(),
            _ => GetMessagesRequest {
                target: target(),
                message_ids: vec![1],
            }
            .encode_to_vec(),
        };
        client.call_raw(method, request, 30_000).await.unwrap();
        assert_no_visible(&client, vec![PEER]).await;
    }
    client.stop().await;
}

#[tokio::test]
async fn security_snapshot_negative_survives_a_later_body_identity_failure() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("body-budget.sqlite")).await;
    let users = std::iter::once(PEER)
        .chain(1000..1200)
        .map(|id| User {
            user_type: Some(user::UserType::Empty(user::Empty { id })),
        })
        .collect();
    reply(
        &f,
        messages::GET_MESSAGES,
        GetMessagesResponse {
            messages: vec![body()],
            users,
            ..Default::default()
        },
    );
    // The body is not one of the requested IDs. User withdrawals precede that check.
    assert!(matches!(
        client.get_messages(target().unwrap(), vec![2]).await,
        Err(TinkleError::Codec(_))
    ));
    assert_no_visible(&client, vec![PEER]).await;
    client.stop().await;
}

#[tokio::test]
async fn snapshot_sidecar_wait_respects_deadline_and_cancellation_and_withdraws() {
    use tinkle_sdk::{CancelToken, ErrorCode};

    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot-abandon.sqlite");
    let (client, store) = manual(&f, &path).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let request = GetHistoryRequest {
        target: target(),
        limit: 10,
        ..Default::default()
    }
    .encode_to_vec();

    for (budget, expected) in [
        (1000, Some(ErrorCode::DeadlineExceeded)),
        (30_000, Some(ErrorCode::Cancelled)),
        (30_000, None),
    ] {
        let after_commit = expected == Some(ErrorCode::Cancelled);
        rows(&f, vec![data("previous disclosure", None)]);
        client
            .call_raw(messages::GET_HISTORY, request.clone(), 30_000)
            .await
            .unwrap();
        assert_basic(&client, &f, "previous disclosure").await;
        rows(
            &f,
            vec![if after_commit {
                data("undelivered disclosure", None)
            } else {
                User {
                    user_type: Some(user::UserType::Empty(user::Empty { id: PEER })),
                }
            }],
        );
        let gate = arm(&f, messages::GET_HISTORY);
        let token = CancelToken::new();
        let mut call = Box::pin(client.call_raw_cancellable(
            messages::GET_HISTORY,
            request.clone(),
            budget,
            &token,
        ));
        tokio::select! {
            _ = &mut call => panic!("call completed before dispatch"),
            entered = timeout(WAIT, gate.entered.notified()) => entered.unwrap(),
        }
        // Preflight is done. Hold either the merge proof or the post-commit proof.
        *store.snapshot_skip.lock().unwrap() = if after_commit { 2 } else { 0 };
        store.snapshot_gate.store(true, Ordering::SeqCst);
        gate.released.notify_one();
        tokio::select! {
            _ = &mut call => panic!("call completed before the sidecar wait"),
            entered = timeout(WAIT, store.snapshot_entered.notified()) => entered.unwrap(),
        }
        if after_commit {
            let basic: Vec<u8> = db
                .query_row(
                    "SELECT basic FROM directory_v1 WHERE user_id=?",
                    [PEER],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                GetUserCompleteResponse::decode(basic.as_slice())
                    .unwrap()
                    .name
                    .as_deref(),
                Some("undelivered disclosure")
            );
            token.cancel();
        }
        if let Some(expected) = expected {
            let error = timeout(WAIT, call)
                .await
                .expect("snapshot waited for the stalled sidecar past its cutoff")
                .unwrap_err();
            assert_eq!(error.code(), expected);
        } else {
            drop(call);
        }
        // No release of the sidecar waiter is needed for the retained write to settle.
        let slots = timeout(WAIT, client.local_users(OWNER, vec![PEER]))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(slots[0], LocalUser::Unknown { user_id: PEER }));
    }
    client.stop().await;
}

#[tokio::test]
async fn security_legacy_photo_sidecar_never_erases_clock_or_enriches_output() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("legacy-clock.sqlite")).await;
    let versioned = Some(UserPhoto {
        file_id: 81,
        photo_id: 9,
        representation_revision: Some(3),
        ..Default::default()
    });
    reply(
        &f,
        messages::SEND_VOTE,
        SendVoteResponse {
            users: vec![data("versioned", versioned)],
            ..Default::default()
        },
    );
    client
        .messages()
        .send_vote(SendVoteRequest {
            target: target(),
            message_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    let legacy = Some(UserPhoto {
        file_id: 81,
        photo_id: 9,
        thumbnail: Some(Thumbnail {
            file_id: 83,
            width: 10,
            height: 20,
        }),
        ..Default::default()
    });
    reply(
        &f,
        messages::GET_HISTORY,
        GetHistoryResponse {
            users: vec![data("legacy", legacy)],
            more_available: Some(false),
            ..Default::default()
        },
    );
    client.load_history_page(history_request()).await.unwrap();
    let photo = visible(&client).await.photo.unwrap();
    assert_eq!(photo.representation_revision, Some(3));
    assert!(photo.thumbnail.is_none());
    client.stop().await;
}

#[tokio::test]
async fn security_membership_withdraws_before_handoff_and_survives_waiter_cancellation() {
    use tinkle_sdk_schema::methods::channelsservice as channels;
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("preflight.sqlite")).await;
    assert!(visible(&client).await.name.is_some());
    reply(
        &f,
        channels::LEAVE_CHANNEL,
        LeaveChannelResponse {
            success: true,
            ..Default::default()
        },
    );
    let gate = arm(&f, channels::LEAVE_CHANNEL);
    {
        let channels = client.channels();
        let call = channels.leave_channel(LeaveChannelRequest { channel_id: 5 });
        tokio::pin!(call);
        tokio::select! { result=&mut call=>panic!("premature reply {:?}",result.err()), result=timeout(WAIT,gate.entered.notified())=>result.unwrap() }
        assert_no_visible(&client, vec![PEER]).await;
    }
    gate.released.notify_one();
    assert_no_visible(&client, vec![PEER]).await;
    client.stop().await;
}

#[tokio::test]
async fn security_removing_the_viewer_withdraws_peer_fields_not_the_protected_self_profile() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("remove-viewer.sqlite")).await;
    assert!(visible(&client).await.name.is_some());
    reply(
        &f,
        messages::REMOVE_CHAT_PARTICIPANT,
        RemoveChatParticipantResponse {
            success: true,
            ..Default::default()
        },
    );
    let gate = arm(&f, messages::REMOVE_CHAT_PARTICIPANT);
    let messages = client.messages();
    let mut call = Box::pin(
        messages.remove_chat_participant(RemoveChatParticipantRequest {
            chat_id: 5,
            user_id: OWNER,
        }),
    );
    tokio::select! { result=&mut call=>panic!("premature reply {:?}",result.err()), result=timeout(WAIT,gate.entered.notified())=>result.unwrap() }
    assert_no_visible(&client, vec![PEER]).await;
    assert!(client
        .account()
        .local_self_profile()
        .await
        .unwrap()
        .is_some());
    drop(call);
    gate.released.notify_one();
    assert_no_visible(&client, vec![PEER]).await;
    client.stop().await;
}

#[tokio::test]
async fn security_membership_preflight_sql_failure_never_dispatches_and_local_retry_is_negative_only(
) {
    use tinkle_sdk_schema::methods::channelsservice as channels;
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("preflight-failure.sqlite");
    let (client, _) = manual(&f, &path).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER reject_withdrawal BEFORE UPDATE ON directory_v1 BEGIN SELECT RAISE(ABORT,'negative write failure'); END;").unwrap();
    reply(
        &f,
        channels::DELETE_CHANNEL,
        DeleteChannelResponse {
            success: true,
            ..Default::default()
        },
    );
    let calls = f.state.lock().unwrap().application_calls;
    assert!(client
        .channels()
        .delete_channel(DeleteChannelRequest { channel_id: 5 })
        .await
        .is_err());
    assert_eq!(f.state.lock().unwrap().application_calls, calls);
    assert_no_visible(&client, vec![PEER]).await;
    db.execute_batch("DROP TRIGGER reject_withdrawal").unwrap();
    assert!(matches!(
        client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    assert_eq!(f.state.lock().unwrap().application_calls, calls);
    client.stop().await;
}

#[tokio::test]
async fn security_membership_exit_fences_a_reply_started_inside_the_command_interval() {
    use tinkle_sdk_schema::methods::channelsservice as channels;
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("membership-overlap.sqlite")).await;
    reply(
        &f,
        channels::LEAVE_CHANNEL,
        LeaveChannelResponse {
            success: true,
            ..Default::default()
        },
    );
    let leave_gate = arm(&f, channels::LEAVE_CHANNEL);
    let channel = client.channels();
    let mut leave = Box::pin(channel.leave_channel(LeaveChannelRequest { channel_id: 5 }));
    tokio::select! { result=&mut leave=>panic!("premature reply {:?}",result.err()), result=timeout(WAIT,leave_gate.entered.notified())=>result.unwrap() }
    reply(
        &f,
        channels::GET_PARTICIPANT,
        GetParticipantResponse {
            participant: Some(ChannelParticipant {
                user: Some(data("inside command", None)),
                ..Default::default()
            }),
        },
    );
    let peer_gate = arm(&f, channels::GET_PARTICIPANT);
    let mut peer = Box::pin(channel.get_participant(GetParticipantRequest {
        channel_id: 5,
        user_id: PEER,
    }));
    tokio::select! { result=&mut peer=>panic!("premature reply {:?}",result.err()), result=timeout(WAIT,peer_gate.entered.notified())=>result.unwrap() }
    drop(leave);
    peer_gate.released.notify_one();
    timeout(WAIT, &mut peer).await.unwrap().unwrap();
    assert_no_visible(&client, vec![PEER]).await;
    leave_gate.released.notify_one();
    client.stop().await;
}

#[tokio::test]
async fn security_membership_lost_delete_reply_does_not_restore_old_fields_or_retry_mutation() {
    use tinkle_sdk_schema::methods::channelsservice as channels;
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("membership-lost.sqlite")).await;
    reply(
        &f,
        channels::DELETE_CHANNEL,
        DeleteChannelResponse {
            success: true,
            ..Default::default()
        },
    );
    let gate = arm(&f, channels::DELETE_CHANNEL);
    let calls = f
        .state
        .lock()
        .unwrap()
        .account_data
        .viewer
        .calls
        .get(channels::DELETE_CHANNEL)
        .copied()
        .unwrap_or(0);
    let channel = client.channels();
    let mut call = Box::pin(channel.delete_channel(DeleteChannelRequest { channel_id: 5 }));
    tokio::select! { result=&mut call=>panic!("premature reply {:?}",result.err()), result=timeout(WAIT,gate.entered.notified())=>result.unwrap() }
    assert_no_visible(&client, vec![PEER]).await;
    let host = f
        .state
        .lock()
        .unwrap()
        .live_hosts
        .iter()
        .rev()
        .filter_map(std::sync::Weak::upgrade)
        .find(|h| !h.is_closed())
        .unwrap();
    host.close().await;
    assert!(timeout(WAIT, &mut call).await.unwrap().is_err());
    assert_no_visible(&client, vec![PEER]).await;
    assert_eq!(
        f.state
            .lock()
            .unwrap()
            .account_data
            .viewer
            .calls
            .get(channels::DELETE_CHANNEL)
            .copied()
            .unwrap_or(0),
        calls + 1
    );
    gate.released.notify_one();
    client.stop().await;
}

#[tokio::test]
async fn membership_commands_withdraw_ids_or_unknown_room_provenance_without_granting_rights() {
    use tinkle_sdk_schema::methods::channelsservice as channels;
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("membership.sqlite")).await;
    macro_rules! negative {
        ($family:ident, $path:expr, $method:ident, $request:expr, $response:expr) => {{
            reply(
                &f,
                messages::SEND_VOTE,
                SendVoteResponse {
                    users: vec![data("prior membership", None)],
                    ..Default::default()
                },
            );
            client
                .messages()
                .send_vote(SendVoteRequest {
                    target: target(),
                    message_id: 1,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_basic(&client, &f, "prior membership").await;
            reply(&f, $path, $response);
            let calls = f.state.lock().unwrap().application_calls;
            client.$family().$method($request).await.unwrap();
            assert!(matches!(
                client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
                LocalUser::Unknown { .. }
            ));
            assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
        }};
    }
    negative!(
        messages,
        messages::REMOVE_CHAT_PARTICIPANT,
        remove_chat_participant,
        RemoveChatParticipantRequest {
            chat_id: 5,
            user_id: PEER
        },
        RemoveChatParticipantResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        messages,
        messages::EDIT_CHAT_ADMIN,
        edit_chat_admin,
        EditChatAdminRequest {
            chat_id: 5,
            user_id: PEER,
            ..Default::default()
        },
        EditChatAdminResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        messages,
        messages::EDIT_CHAT_RESTRICTED_SCOPES,
        edit_chat_restricted_scopes,
        EditChatRestrictedScopesRequest {
            chat_id: 5,
            user_id: PEER,
            ..Default::default()
        },
        EditChatRestrictedScopesResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::EDIT_ADMIN,
        edit_admin,
        EditAdminRequest {
            channel_id: 5,
            user_id: PEER,
            ..Default::default()
        },
        EditAdminResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::EDIT_BANNED,
        edit_banned,
        EditBannedRequest {
            channel_id: 5,
            user_id: PEER,
            ..Default::default()
        },
        EditBannedResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::HIDE_JOIN_REQUEST,
        hide_join_request,
        HideJoinRequestRequest {
            channel_id: 5,
            user_id: PEER,
            approved: true
        },
        HideJoinRequestResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::HIDE_ALL_JOIN_REQUESTS,
        hide_all_join_requests,
        HideAllJoinRequestsRequest {
            channel_id: 5,
            approved: false
        },
        HideAllJoinRequestsResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::JOIN_CHANNEL,
        join_channel,
        JoinChannelRequest { channel_id: 5 },
        JoinChannelResponse {
            chat: Some(Chat {
                chat_id: 5,
                chat_type: ChatType::Channel as i32,
                title: "joined".into(),
                owner_id: PEER,
                ..Default::default()
            }),
            updates: vec![]
        }
    );
    negative!(
        channels,
        channels::LEAVE_CHANNEL,
        leave_channel,
        LeaveChannelRequest { channel_id: 5 },
        LeaveChannelResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::DELETE_CHANNEL,
        delete_channel,
        DeleteChannelRequest { channel_id: 5 },
        DeleteChannelResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::TOGGLE_PARTICIPANTS_HIDDEN,
        toggle_participants_hidden,
        ToggleParticipantsHiddenRequest {
            channel_id: 5,
            ..Default::default()
        },
        ToggleParticipantsHiddenResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::TOGGLE_PRE_HISTORY_HIDDEN,
        toggle_pre_history_hidden,
        TogglePreHistoryHiddenRequest {
            channel_id: 5,
            ..Default::default()
        },
        TogglePreHistoryHiddenResponse {
            success: true,
            ..Default::default()
        }
    );
    negative!(
        channels,
        channels::TOGGLE_JOIN_REQUEST,
        toggle_join_request,
        ToggleJoinRequestRequest {
            channel_id: 5,
            ..Default::default()
        },
        ToggleJoinRequestResponse {
            success: true,
            ..Default::default()
        }
    );
    // Unidentifiable bulk privacy changes retain a conservative directory-wide negative.
    assert!(client
        .local_contacts(OWNER, String::new(), 0, 10)
        .await
        .unwrap()
        .is_none());
    client.stop().await;
}

#[tokio::test]
async fn durable_media_and_album_pending_receipts_survive_invalid_sidecars_and_query_without_replay(
) {
    use tinkle_sdk::{OutgoingRequest, OutgoingState, SendRetry};
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("pending.sqlite")).await;
    let media = || {
        Some(MediaSource {
            media: Some(media_source::Media::Photo(PhotoSource {
                file_id: 81,
                ..Default::default()
            })),
        })
    };
    for album in [false, true] {
        let id = if album {
            "viewer-album"
        } else {
            "viewer-media"
        };
        let key = if album { 19 } else { 9 };
        let status = SendStatus {
            target: target(),
            idempotency_key: key,
            revision: 1,
            state: SendState::Pending as i32,
            ..Default::default()
        };
        let mut invalid_photo = photo(1, 82).unwrap();
        invalid_photo.file_id = 0;
        if album {
            reply(
                &f,
                messages::SEND_ALBUM,
                SendAlbumResponse {
                    send_status: Some(status.clone()),
                    users: vec![data("not an album disclosure", Some(invalid_photo))],
                    ..Default::default()
                },
            );
            client
                .sending()
                .enqueue(
                    id.into(),
                    OutgoingRequest::Album(SendAlbumRequest {
                        target: target(),
                        items: (key..=key + 1)
                            .map(|idempotency_key| AlbumItem {
                                idempotency_key,
                                media: media(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
        } else {
            reply(
                &f,
                messages::SEND_MEDIA,
                SendMediaResponse {
                    send_status: Some(status.clone()),
                    users: vec![data("not a send disclosure", Some(invalid_photo))],
                    ..Default::default()
                },
            );
            client
                .sending()
                .enqueue(
                    id.into(),
                    OutgoingRequest::Media(SendMediaRequest {
                        target: target(),
                        idempotency_key: 9,
                        media: media(),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
        }
        let calls = f.state.lock().unwrap().application_calls;
        let job = client
            .sending()
            .resume(id.into(), SendRetry::Never, None)
            .await
            .unwrap();
        assert_eq!(job.state, OutgoingState::ActionPending);
        assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
        assert!(matches!(
            client.local_users(OWNER, vec![PEER]).await.unwrap()[0],
            LocalUser::Unknown { .. }
        ));
        reply(
            &f,
            messages::GET_SEND_STATUS,
            GetSendStatusResponse {
                send_status: Some(status),
                ..Default::default()
            },
        );
        let job = client
            .sending()
            .get_send_status(id.into(), None)
            .await
            .unwrap();
        assert_eq!(job.state, OutgoingState::ActionPending);
        assert_eq!(f.state.lock().unwrap().application_calls, calls + 2);
    }
    client.stop().await;
}

#[path = "carrier_rejection_tests.rs"]
mod carrier_rejection_tests;

#[path = "send_sidecar_tests.rs"]
mod send_sidecar_tests;
