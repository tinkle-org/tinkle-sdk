use super::*;

fn withheld() -> Outcome {
    Outcome::Error(syntra_core::proto::RpcError {
        code: crate::ErrorCode::NotFound as i32,
        message: "room not found".into(),
    })
}

async fn group_basic(s: &mut Gateway, chats: Vec<p::Chat>) {
    reply(
        s,
        messages::GET_CHATS,
        p::GetChatsRequest { chat_ids: vec![7] },
        p::GetChatsResponse { chats },
    )
    .await;
}

async fn fresh_reads(s: &mut Gateway) {
    group_basic(s, vec![room(7, 1)]).await;
    s.request(messages::GET_ROOM_MEMBERS, group_page(0))
        .await
        .send(withheld())
        .unwrap();
    // Explicit non-admin is different from an omitted subject.
    let mut group = details(&[77]);
    group.chat_details.as_mut().unwrap().participants[0].is_admin = false;
    reply(
        s,
        messages::GET_CHAT_DETAILS,
        p::GetChatDetailsRequest { chat_id: 7 },
        group,
    )
    .await;
    reply(
        s,
        channels::GET_CHANNELS,
        p::GetChannelsRequest {
            channel_ids: vec![8],
        },
        p::GetChannelsResponse {
            chats: vec![p::Chat {
                participants_count: 999,
                title: "new".into(),
                ..room(8, 2)
            }],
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
            participants: vec![participant(111)],
            count: 1,
        },
    )
    .await;
    // Neither user 111 nor the occupancy count selects the permission subject.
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
                slow_mode_seconds: 30,
                ..Default::default()
            }),
        },
    )
    .await;
    reply(
        s,
        channels::GET_JOIN_REQUESTS,
        join(0),
        p::GetJoinRequestsResponse {
            requests: vec![p::ChannelJoinRequest {
                user: participant(101).user,
                date: None,
            }],
            count: 1,
        },
    )
    .await;
}

#[tokio::test]
async fn reopened_reset_rechecks_only_held_selectors_and_publishes_with_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rooms");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    seed(&db, 8, 2);
    seed(&db, 9, 1);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut s, &db));
    step.unwrap();
    assert_eq!(
        rooms::local(&reader, &pass, 8, Scope::Members)
            .await
            .unwrap(),
        Some(77_i64.to_be_bytes().to_vec())
    );
    s.reset(&reader, &pass).await;
    s.close(client).await;
    drop((reader, db));

    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.commit(&db, Transition::Scanned, || true).is_err());
    let (missing, ()) = tokio::join!(
        rooms::rebuild(&reader, &pass, pos),
        group_basic(&mut s, vec![])
    );
    assert!(missing.is_err());
    // Not even a conflicting route can replace the original selector.
    let wrong = crate::cache_projector::encode_chat_row(&room(7, 2)).unwrap();
    assert!(db.upsert_chat(USER, &wrong).is_err());
    let pos = reader.position(&pass).await.unwrap();
    let (rebuilt, ()) = tokio::join!(rooms::rebuild(&reader, &pass, pos), fresh_reads(&mut s));
    db.capture_dialog_scope(USER)
        .unwrap()
        .withdraw_reply_chats(&db, &[8], || true)
        .unwrap();
    assert!(rebuilt
        .unwrap()
        .commit(&db, Transition::Scanned, || true)
        .is_err());
    let sql = Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let dialogs = reader.call_generation.as_ref().unwrap().dialogs.revision();
    for retry in [false, true] {
        let pos = reader.position(&pass).await.unwrap();
        assert!(pos.pending() == Pending::Build);
        assert!(rooms::local(&reader, &pass, 8, Scope::Members)
            .await
            .unwrap()
            .is_none());
        let (scan, ()) = tokio::join!(
            reader.finish_recipient_scan_at(pos, dialogs),
            fresh_reads(&mut s)
        );
        if !retry {
            assert!(matches!(scan, Err(TinkleError::CursorStore(_))));
            assert!(facts(&sql, 7).is_empty() && facts(&sql, 8).is_empty());
            sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        } else {
            scan.unwrap();
        }
    }
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    assert!(facts(&sql, 9).is_empty());
    s.close(client).await;
    drop((reader, db, sql));

    let db = open();
    let (client, reader, pass, s) = start(&db).await;
    let get = async |id, scope| rooms::local(&reader, &pass, id, scope).await.unwrap();
    assert_eq!(get(7, Scope::Members).await, None);
    assert_eq!(get(7, rooms::permission_scope(7, 77)).await, Some(vec![0]));
    assert_eq!(
        get(7, Scope::Settings).await,
        Some(60_i32.to_be_bytes().to_vec())
    );
    assert_eq!(
        get(8, Scope::Members).await,
        Some(111_i64.to_be_bytes().to_vec())
    );
    assert_eq!(
        get(8, Scope::Requests).await,
        Some(101_i64.to_be_bytes().to_vec())
    );
    assert_eq!(get(8, rooms::permission_scope(8, 111)).await, None);
    let mut expected = participant(77);
    expected.user = None;
    assert_eq!(
        get(8, rooms::permission_scope(8, 77)).await,
        Some(expected.encode_to_vec())
    );
    let settings =
        p::ChannelFull::decode(get(8, Scope::Settings).await.unwrap().as_slice()).unwrap();
    assert!(settings.chat.is_none());
    assert_eq!(settings.slow_mode_seconds, 30);
    let basic = p::Chat::decode(get(8, Scope::Basic).await.unwrap().as_slice()).unwrap();
    assert_eq!(basic.title, "new");
    assert!(db.get_user(USER, 101).unwrap().is_none());
    let other = Pass {
        principal: "user:43".into(),
        ..pass.clone()
    };
    assert!(rooms::local(&reader, &other, 8, Scope::Members)
        .await
        .is_err());
    s.close(client).await;
}

#[tokio::test]
async fn scoped_roster_and_review_refusals_discard_prefixes_without_claiming_empty() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    seed(&db, 7, 1);
    seed(&db, 8, 2);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![members(7, vec![77]), requests(8)])
            .await;
        reply(
            &mut s,
            messages::GET_ROOM_MEMBERS,
            group_page(0),
            p::GetRoomMembersResponse::default(),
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
    step.unwrap();
    for (room, scope) in [(7, Scope::Members), (8, Scope::Requests)] {
        assert_eq!(
            rooms::local(&reader, &pass, room, scope).await.unwrap(),
            Some(vec![])
        );
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"next", b"later", vec![members(7, vec![]), requests(8)])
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
                next_after_user_id: 77,
            },
        )
        .await;
        s.request(messages::GET_ROOM_MEMBERS, group_page(77))
            .await
            .send(withheld())
            .unwrap();
        s.request(channels::GET_JOIN_REQUESTS, join(0))
            .await
            .send(withheld())
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert!(!client.session_state.denied());
    for (room, scope) in [(7, Scope::Members), (8, Scope::Requests)] {
        assert_eq!(
            rooms::local(&reader, &pass, room, scope).await.unwrap(),
            None
        );
    }
    s.close(client).await;
}
