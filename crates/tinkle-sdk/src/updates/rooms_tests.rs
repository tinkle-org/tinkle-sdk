//! Real recipient pages and held domain replies, no seeded read evidence.
use super::*;
use own_dialog_tests::{connected, deny, fail_checkpoint, Gateway};
use p::update::Change;
use rusqlite::Connection;
use syntra_core::proto::rpc_result::Outcome;
use tinkle_sdk_schema::methods::{channelsservice as channels, messagesservice as messages};
use tinkle_sdk_storage::updates::rooms::Scope;

#[path = "rooms_tests/continuation.rs"]
mod continuation;
#[path = "rooms_tests/fences.rs"]
mod fences;
#[path = "rooms_tests/recovery.rs"]
mod recovery;

const USER: &str = "user:42";

async fn start(db: &Arc<Storage>) -> (Client, Client, Pass, Gateway) {
    let (client, server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
        id: 22,
    };
    pass.begin(db).unwrap();
    let pos = reader.position(&pass).await.unwrap();
    if pos.pending() == Pending::None && pos.checkpoint().is_none() {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(db, change, || true)
                .unwrap();
        }
    }
    (client, reader, pass, server)
}

fn room(chat_id: i64, chat_type: i32) -> p::Chat {
    p::Chat {
        chat_id,
        chat_type,
        owner_id: 42,
        title: "current".into(),
        ..Default::default()
    }
}

fn seed(db: &Storage, id: i64, kind: i32) {
    let row = crate::cache_projector::encode_chat_row(&room(id, kind)).unwrap();
    db.upsert_chat(USER, &row).unwrap();
}

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

fn changed(chat_id: i64) -> p::Update {
    update(Change::ChatChanged(p::ChatChanged { chat_id }))
}

fn removed(chat_id: i64) -> p::Update {
    update(Change::ChatRemoved(p::ChatRemoved { chat_id }))
}

fn members(chat_id: i64, user_ids: Vec<i64>) -> p::Update {
    update(Change::ChatMembersChanged(p::ChatMembersChanged {
        chat_id,
        user_ids,
    }))
}

fn rights(chat_id: i64) -> p::Update {
    permission(chat_id, 77)
}

fn permission(chat_id: i64, user_id: i64) -> p::Update {
    update(Change::ChatMemberPermissionsChanged(
        p::ChatMemberPermissionsChanged { chat_id, user_id },
    ))
}

#[tokio::test]
async fn channel_metadata_requires_exact_current_visibility_and_retires_on_reply_loss() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    let sql = Connection::open(&path).unwrap();
    seed(&db, 7, 1);
    seed(&db, 8, 3);
    let req = p::GetChannelsRequest {
        channel_ids: vec![8],
    };
    for chats in [
        vec![],
        vec![room(9, 3)],
        vec![room(8, 2)],
        vec![room(8, 3), room(9, 3)],
        vec![p::Chat {
            owner_id: 0,
            ..room(8, 3)
        }],
        vec![p::Chat {
            about: "x".repeat(1001),
            ..room(8, 3)
        }],
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            s.page(b"cut", b"next", vec![changed(8)]).await;
            reply(
                &mut s,
                channels::GET_CHANNELS,
                req.clone(),
                p::GetChannelsResponse { chats },
            )
            .await;
        });
        assert!(step.is_err());
        assert!(db.get_chat(USER, 8).unwrap().is_none());
        assert!(db.get_chat(USER, 7).unwrap().is_some());
        assert!(facts(&sql, 8).is_empty());
    }
    let current = p::Chat {
        title: "visible again".into(),
        ..room(8, 3)
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![changed(8), rights(8)]).await;
        reply(
            &mut s,
            channels::GET_CHANNELS,
            req,
            p::GetChannelsResponse {
                chats: vec![current.clone()],
            },
        )
        .await;
        reply(
            &mut s,
            channels::GET_PARTICIPANT,
            selected(),
            p::GetParticipantResponse {
                participant: Some(participant(77)),
            },
        )
        .await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(
        db.get_chat(USER, 8).unwrap().unwrap().proto,
        current.encode_to_vec()
    );
    assert_eq!(facts(&sql, 8), [(1, 1), (3, 1)]);
    db.capture_dialog_scope(USER)
        .unwrap()
        .withdraw_reply_chats(&db, &[8], || true)
        .unwrap();
    assert!(facts(&sql, 8).is_empty());
    assert!(db.get_chat(USER, 7).unwrap().is_some());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    s.close(client).await;
}

fn details(ids: &[i64]) -> p::GetChatDetailsResponse {
    p::GetChatDetailsResponse {
        chat_details: Some(p::ChatDetails {
            chat: Some(room(7, 1)),
            participants: ids
                .iter()
                .map(|&user_id| p::Participant {
                    user_id,
                    is_admin: user_id == 77,
                    ..Default::default()
                })
                .collect(),
            ttl_period: 60,
            ..Default::default()
        }),
    }
}

#[tokio::test]
async fn group_permission_omission_and_denied_roster_retry_only_from_the_prior_cut() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    let sql = Connection::open(&path).unwrap();
    seed(&db, 7, 1);
    let req = p::GetChatDetailsRequest { chat_id: 7 };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let settings = update(Change::ChatSettingsChanged(p::ChatSettingsChanged {
            chat_id: 7,
        }));
        s.page(
            b"cut",
            b"prior",
            vec![rights(7), permission(7, 78), settings],
        )
        .await;
        reply(&mut s, messages::GET_CHAT_DETAILS, req, details(&[77, 78])).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(facts(&sql, 7), [(3, 1), (3, 1), (4, 1)]);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"prior", b"next", vec![rights(7)]).await;
        let held = s.request(messages::GET_CHAT_DETAILS, req).await;
        assert_eq!(facts(&sql, 7), [(3, 1), (4, 1)]);
        held.send(Outcome::Payload(details(&[78]).encode_to_vec()))
            .unwrap();
    });
    assert!(step.is_err());
    assert_eq!(facts(&sql, 7), [(3, 1), (4, 1)]);
    let page = || vec![members(7, vec![99]), rights(7)];
    let first = || p::GetRoomMembersResponse {
        members: vec![p::Participant {
            user_id: 5,
            ..Default::default()
        }],
        next_after_user_id: 5,
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"prior", b"next", page()).await;
        reply(&mut s, messages::GET_ROOM_MEMBERS, group_page(0), first()).await;
        let held = s.request(messages::GET_ROOM_MEMBERS, group_page(5)).await;
        assert_eq!(facts(&sql, 7), [(4, 1)]);
        deny(held);
    });
    assert!(step.is_err());
    s.close(client).await;
    drop((reader, db, sql));

    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    let sql = Connection::open(&path).unwrap();
    assert_eq!(facts(&sql, 7), [(4, 1)]);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"prior", b"next", page()).await;
        reply(&mut s, messages::GET_ROOM_MEMBERS, group_page(0), first()).await;
        reply(
            &mut s,
            messages::GET_ROOM_MEMBERS,
            group_page(5),
            p::GetRoomMembersResponse {
                members: vec![p::Participant {
                    user_id: 77,
                    is_admin: true,
                    ..Default::default()
                }],
                next_after_user_id: 0,
            },
        )
        .await;
        reply(&mut s, messages::GET_CHAT_DETAILS, req, details(&[77])).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(facts(&sql, 7), [(2, 2), (3, 1), (4, 1)]);
    s.reset(&reader, &pass).await;
    assert!(facts(&sql, 7).is_empty());
    // The build needs fresh routing evidence and scoped reads before it can poll.
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        reply(
            &mut s,
            messages::GET_CHATS,
            p::GetChatsRequest { chat_ids: vec![7] },
            p::GetChatsResponse {
                chats: vec![room(7, 1)],
            },
        )
        .await;
        reply(
            &mut s,
            messages::GET_ROOM_MEMBERS,
            group_page(0),
            p::GetRoomMembersResponse {
                members: vec![p::Participant {
                    user_id: 77,
                    ..Default::default()
                }],
                next_after_user_id: 0,
            },
        )
        .await;
        // Both subjects were explicitly selected before the roster withdrawal.
        // A current restriction can be disclosed independently of membership.
        let mut current = details(&[77]);
        current
            .chat_details
            .as_mut()
            .unwrap()
            .restricted_users
            .push(p::RestrictedUser {
                user_id: 78,
                restricted_scopes: vec![1],
                ..Default::default()
            });
        reply(&mut s, messages::GET_CHAT_DETAILS, req, current).await;
        s.page(b"reset", b"rebuilt", vec![removed(9)]).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(facts(&sql, 7), [(2, 1), (3, 1), (3, 1), (4, 1)]);
    assert_eq!(
        rooms::local(&reader, &pass, 7, Scope::Members)
            .await
            .unwrap(),
        Some(77_i64.to_be_bytes().to_vec())
    );
    s.close(client).await;
}

fn requests(chat_id: i64) -> p::Update {
    update(Change::JoinRequestsChanged(p::JoinRequestsChanged {
        chat_id,
    }))
}

fn participant(id: i64) -> p::ChannelParticipant {
    p::ChannelParticipant {
        role: p::ChannelParticipantRole::Member as i32,
        user: Some(p::User {
            user_type: Some(p::user::UserType::Data(p::user::UserData {
                id,
                name: Some("private".into()),
                ..Default::default()
            })),
        }),
        ..Default::default()
    }
}

async fn reply(s: &mut Gateway, method: &str, req: impl Message, res: impl Message) {
    s.request(method, req)
        .await
        .send(Outcome::Payload(res.encode_to_vec()))
        .unwrap();
}

fn group_page(after_user_id: i64) -> p::GetRoomMembersRequest {
    p::GetRoomMembersRequest {
        target: Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChatId(7)),
        }),
        after_user_id,
        limit: 100,
    }
}

fn join(offset: i32) -> p::GetJoinRequestsRequest {
    p::GetJoinRequestsRequest {
        channel_id: 8,
        offset,
        limit: 100,
    }
}

fn selected() -> p::GetParticipantRequest {
    p::GetParticipantRequest {
        channel_id: 8,
        user_id: 77,
    }
}

fn facts(sql: &Connection, room: i64) -> Vec<(i32, i32)> {
    sql.prepare(
        "SELECT domain,items FROM recipient_room_reads_v1 WHERE principal='user:42'
         AND room=? AND length(digest)=32 ORDER BY domain",
    )
    .unwrap()
    .query_map([room], |r| Ok((r.get(0)?, r.get(1)?)))
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

async fn mixed(s: &mut Gateway, db: &Storage) {
    let mut page = vec![
        changed(8),
        removed(9),
        removed(9),
        requests(8),
        members(7, vec![99]),
        members(7, vec![]),
        members(8, vec![]),
        rights(8),
        rights(8),
        rights(7),
        update(Change::ChatAdded(p::ChatAdded {
            chat: Some(p::Chat {
                title: "stale".into(),
                ..room(7, 1)
            }),
        })),
    ];
    for chat_id in [7, 8] {
        page.push(update(Change::ChatSettingsChanged(
            p::ChatSettingsChanged { chat_id },
        )));
    }
    s.page(b"cut", b"next", page).await;
    let held = s
        .request(
            messages::GET_CHATS,
            p::GetChatsRequest { chat_ids: vec![7] },
        )
        .await;
    for id in 7..=9 {
        assert!(db.get_chat(USER, id).unwrap().is_none());
    }
    held.send(Outcome::Payload(
        p::GetChatsResponse {
            chats: vec![room(7, 1)],
        }
        .encode_to_vec(),
    ))
    .unwrap();
    for (after, user_id, next) in [(0, 5, 5), (5, 77, 0)] {
        reply(
            s,
            messages::GET_ROOM_MEMBERS,
            group_page(after),
            p::GetRoomMembersResponse {
                members: vec![p::Participant {
                    user_id,
                    ..Default::default()
                }],
                next_after_user_id: next,
            },
        )
        .await;
    }
    reply(
        s,
        messages::GET_CHAT_DETAILS,
        p::GetChatDetailsRequest { chat_id: 7 },
        p::GetChatDetailsResponse {
            chat_details: Some(p::ChatDetails {
                chat: Some(room(7, 1)),
                participants: vec![p::Participant {
                    user_id: 77,
                    ..Default::default()
                }],
                ttl_period: 60,
                ..Default::default()
            }),
        },
    )
    .await;
    reply(
        s,
        channels::GET_CHANNELS,
        p::GetChannelsRequest {
            channel_ids: vec![8],
        },
        p::GetChannelsResponse {
            chats: vec![room(8, 2)],
        },
    )
    .await;
    reply(
        s,
        channels::GET_PARTICIPANTS,
        p::GetParticipantsRequest {
            channel_id: 8,
            filter: p::ChannelParticipantFilter::All as i32,
            limit: 100,
            ..Default::default()
        },
        p::GetParticipantsResponse {
            participants: vec![participant(77)],
            count: 1,
        },
    )
    .await;
    reply(
        s,
        channels::GET_PARTICIPANT,
        selected(),
        p::GetParticipantResponse {
            participant: Some(participant(77)),
        },
    )
    .await;
    reply(
        s,
        channels::GET_FULL_CHANNEL,
        p::GetFullChannelRequest { channel_id: 8 },
        p::GetFullChannelResponse {
            full_channel: Some(p::ChannelFull {
                chat: Some(room(8, 2)),
                slow_mode_seconds: 10,
                ..Default::default()
            }),
        },
    )
    .await;
    for offset in 0..2 {
        reply(
            s,
            channels::GET_JOIN_REQUESTS,
            join(offset),
            p::GetJoinRequestsResponse {
                requests: vec![p::ChannelJoinRequest {
                    user: participant(88 + i64::from(offset)).user,
                    date: None,
                }],
                count: 2,
            },
        )
        .await;
    }
}

#[tokio::test]
async fn rooms_mixed_rollback_restart_and_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    seed(&db, 8, 2);
    seed(&db, 9, 1);
    let sql = Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let (result, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut s, &db));
    assert!(matches!(result, Err(TinkleError::CursorStore(_))));
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    for id in 7..=9 {
        assert!(facts(&sql, id).is_empty());
        assert!(db.get_chat(USER, id).unwrap().is_none());
    }
    s.close(client).await;
    drop((sql, reader, db));

    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    let (result, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut s, &db));
    assert!(matches!(result, Ok(Step::Done)));
    s.close(client).await;
    drop((reader, db));

    let db = open();
    let sql = Connection::open(&path).unwrap();
    let (client, reader, pass, mut s) = start(&db).await;
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    assert!(pos.targets(&db).unwrap().is_empty());
    assert_eq!(facts(&sql, 7), [(1, 1), (2, 2), (3, 1), (4, 1)]);
    assert_eq!(facts(&sql, 8), [(1, 1), (2, 1), (3, 1), (4, 1), (5, 2)]);
    let row = db.get_chat(USER, 7).unwrap().unwrap();
    assert_eq!(row.proto, room(7, 1).encode_to_vec());
    assert!(db.get_user(USER, 77).unwrap().is_none());
    assert!(db.get_user(USER, 88).unwrap().is_none());
    assert!(db.get_chat(USER, 9).unwrap().is_none());
    let stale = crate::cache_projector::encode_chat_row(&room(9, 1)).unwrap();
    assert!(db.upsert_chat(USER, &stale).is_err());
    db.upsert_chat("user:43", &stale).unwrap();
    s.reset(&reader, &pass).await;
    assert!(facts(&sql, 7).is_empty() && facts(&sql, 8).is_empty());
    assert!(db.get_chat(USER, 7).unwrap().is_none());
    assert!(db.get_chat("user:43", 9).unwrap().is_some());
    s.close(client).await;
}

#[tokio::test]
async fn unknown_wrong_or_incomplete_rooms_never_advance() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    seed(&db, 7, 1);
    seed(&db, 8, 2);
    seed(&db, 9, 1);
    for page in [
        vec![requests(7)],
        vec![members(7, vec![1, 1]), removed(9)],
        vec![members(7, vec![1; 101])],
        vec![members(7, vec![-1])],
        vec![changed(9), removed(9)],
    ] {
        let (result, ()) = tokio::join!(
            reader.update_step(&pass, true),
            s.page(b"cut", b"next", page)
        );
        assert!(result.is_err());
    }
    assert!(db.get_chat(USER, 9).unwrap().is_none());
    let (result, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![rights(8)]).await;
        reply(
            &mut s,
            channels::GET_PARTICIPANT,
            selected(),
            p::GetParticipantResponse {
                participant: Some(participant(78)),
            },
        )
        .await;
    });
    assert!(result.is_err());
    let (result, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![members(7, vec![])]).await;
        for after in 0..4 {
            reply(
                &mut s,
                messages::GET_ROOM_MEMBERS,
                group_page(after),
                p::GetRoomMembersResponse {
                    members: vec![p::Participant {
                        user_id: after + 1,
                        ..Default::default()
                    }],
                    next_after_user_id: after + 1,
                },
            )
            .await;
        }
    });
    assert!(result.is_err());
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    s.close(client).await;
}

#[tokio::test]
async fn held_channel_permission_cannot_outlive_a_roster_withdrawal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    let sql = Connection::open(&path).unwrap();
    seed(&db, 8, 2);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![rights(8)]).await;
        let held = s.request(channels::GET_PARTICIPANT, selected()).await;
        let (other, ()) = tokio::join!(
            reader.update_step(&pass, true),
            s.page(
                b"cut",
                b"other",
                vec![members(8, vec![77]), p::Update::default()]
            )
        );
        assert!(other.is_err());
        held.send(Outcome::Payload(
            p::GetParticipantResponse {
                participant: Some(participant(77)),
            }
            .encode_to_vec(),
        ))
        .unwrap();
    });
    assert!(step.is_err());
    assert!(facts(&sql, 8).is_empty());
    assert!(db.get_chat(USER, 8).unwrap().is_some());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    s.close(client).await;
}

#[tokio::test]
async fn denied_requests_withdraw_only_the_selected_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    seed(&db, 8, 3);
    let sql = Connection::open(&path).unwrap();
    let (result, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![rights(8), requests(8)]).await;
        reply(
            &mut s,
            channels::GET_PARTICIPANT,
            selected(),
            p::GetParticipantResponse {
                participant: Some(participant(77)),
            },
        )
        .await;
        reply(
            &mut s,
            channels::GET_JOIN_REQUESTS,
            join(0),
            p::GetJoinRequestsResponse::default(),
        )
        .await;
    });
    assert!(matches!(result, Ok(Step::Done)));
    assert_eq!(facts(&sql, 8), [(3, 1), (5, 0)]);
    let (result, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"next", b"later", vec![requests(8)]).await;
        let held = s.request(channels::GET_JOIN_REQUESTS, join(0)).await;
        assert_eq!(facts(&sql, 8), [(3, 1)]);
        deny(held);
    });
    assert!(result.is_err());
    let pos = pass.position(&db, &deployment).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    assert_eq!(facts(&sql, 8), [(3, 1)]);
    s.close(client).await;
}

#[tokio::test]
async fn held_basic_cannot_restore_after_wipe_or_newer_removal() {
    for wipe in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (client, reader, pass, mut s) = start(&db).await;
        seed(&db, 7, 1);
        let (result, ()) = tokio::join!(reader.update_step(&pass, true), async {
            s.page(b"cut", b"next", vec![changed(7)]).await;
            let held = s
                .request(
                    messages::GET_CHATS,
                    p::GetChatsRequest { chat_ids: vec![7] },
                )
                .await;
            assert!(db.get_chat(USER, 7).unwrap().is_none());
            if wipe {
                db.clear_principal(USER).unwrap();
            } else {
                let page = vec![members(7, vec![0]), removed(7)];
                let (blocked, ()) = tokio::join!(
                    reader.update_step(&pass, true),
                    s.page(b"cut", b"later", page)
                );
                assert!(blocked.is_err());
            }
            held.send(Outcome::Payload(
                p::GetChatsResponse {
                    chats: vec![room(7, 1)],
                }
                .encode_to_vec(),
            ))
            .unwrap();
        });
        assert!(result.is_err());
        assert!(db.get_chat(USER, 7).unwrap().is_none());
        let sql = Connection::open(&path).unwrap();
        assert!(facts(&sql, 7).is_empty());
        if wipe {
            for table in ["recipient_rooms_v1", "recipient_updates_v1"] {
                let count: i32 = sql
                    .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                    .unwrap();
                assert_eq!(count, 0);
            }
        } else {
            let pos = reader.position(&pass).await.unwrap();
            assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
        }
        s.close(client).await;
    }
}
