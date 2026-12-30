use super::*;

async fn basic(s: &mut Gateway, id: i64) {
    reply(
        s,
        messages::GET_CHATS,
        p::GetChatsRequest { chat_ids: vec![id] },
        p::GetChatsResponse {
            chats: vec![room(id, 1)],
        },
    )
    .await;
}

async fn settings(s: &mut Gateway, id: i64, ttl_period: i32) {
    reply(
        s,
        messages::GET_CHAT_DETAILS,
        p::GetChatDetailsRequest { chat_id: id },
        p::GetChatDetailsResponse {
            chat_details: Some(p::ChatDetails {
                chat: Some(room(id, 1)),
                ttl_period,
                ..Default::default()
            }),
        },
    )
    .await;
}

async fn prefix(s: &mut Gateway, ttl: i32) {
    for id in 1..=16 {
        basic(s, id).await;
        settings(s, id, ttl).await;
    }
}

fn setting(id: i64) -> p::Update {
    update(Change::ChatSettingsChanged(p::ChatSettingsChanged {
        chat_id: id,
    }))
}

async fn roster(s: &mut Gateway, id: i64, pages: i64) {
    for after in 0..pages {
        let mut req = group_page(after);
        req.target = Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChatId(id)),
        });
        reply(
            s,
            messages::GET_ROOM_MEMBERS,
            req,
            p::GetRoomMembersResponse {
                members: vec![p::Participant {
                    user_id: after + 1,
                    ..Default::default()
                }],
                next_after_user_id: if after + 1 < pages { after + 1 } else { 0 },
            },
        )
        .await;
    }
}

#[tokio::test]
async fn full_incremental_page_keeps_multipage_rosters_hidden_until_the_last_room() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    let last = i64::from(LIMIT);
    for id in 1..=last {
        seed(&db, id, 1);
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let entries = (1..=last).map(|id| members(id, vec![99])).collect();
        s.page(b"cut", b"next", entries).await;
        for id in 1..last {
            roster(&mut s, id, 2).await;
        }
        assert!(rooms::local(&reader, &pass, 1, Scope::Members)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
        roster(&mut s, last, 4).await;
    });
    step.unwrap();
    for id in 1..=last {
        let count = if id == last { 4 } else { 2 };
        let expected = (1..=count).flat_map(i64::to_be_bytes).collect::<Vec<_>>();
        assert_eq!(
            rooms::local(&reader, &pass, id, Scope::Members)
                .await
                .unwrap(),
            Some(expected)
        );
    }
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    s.close(client).await;
}

#[tokio::test]
async fn private_rosters_charge_support_and_every_page_before_admitting_another_room() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    for id in 1..=7 {
        seed(&db, id, 1);
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(
            b"cut",
            b"next",
            (1..=7).map(|id| members(id, vec![])).collect(),
        )
        .await;
        for id in 1..=7 {
            roster(&mut s, id, 1).await;
        }
    });
    step.unwrap();
    s.reset(&reader, &pass).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        for id in 1..=6 {
            basic(&mut s, id).await;
            roster(&mut s, id, 4).await;
        }
    });
    assert!(matches!(step, Ok(Step::More)));
    assert!(db.get_chat(USER, 1).unwrap().is_none());
    // A fresh withdrawal fences even an absent shared entity and all previously
    // persisted scratch. The next turn must start at the original room.
    db.capture_dialog_scope(USER)
        .unwrap()
        .withdraw_reply_chats(&db, &[1], || true)
        .unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        reply(
            &mut s,
            messages::GET_CHATS,
            p::GetChatsRequest { chat_ids: vec![1] },
            p::GetChatsResponse::default(),
        )
        .await;
    });
    assert!(step.is_err());
    assert!(reader.position(&pass).await.unwrap().checkpoint().is_none());
    s.close(client).await;
}

#[tokio::test]
async fn thirty_three_watches_resume_hidden_and_a_superseding_cut_retires_the_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("turns");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    for change in [Transition::Cut(b"other-cut"), Transition::Scanned] {
        pass.position(&db, "other")
            .unwrap()
            .commit(&db, change, || true)
            .unwrap();
    }
    for id in 1..=17 {
        seed(&db, id, 1);
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let entries = (1..=16).flat_map(|id| [changed(id), setting(id)]).collect();
        s.page(b"cut", b"more", entries).await;
        prefix(&mut s, 10).await;
    });
    step.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"more", b"next", vec![setting(17)]).await;
        settings(&mut s, 17, 10).await;
    });
    step.unwrap();
    s.reset(&reader, &pass).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), prefix(&mut s, 20));
    assert!(matches!(step, Ok(Step::More)));
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.checkpoint().is_none());
    assert!(pos.commit(&db, Transition::Scanned, || true).is_err());
    assert!(db.get_chat(USER, 1).unwrap().is_none());
    assert!(rooms::local(&reader, &pass, 1, Scope::Settings)
        .await
        .unwrap()
        .is_none());
    s.close(client).await;
    drop((reader, db));

    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    // Only the final room is due. A missing basic cannot skip the watch.
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        reply(
            &mut s,
            messages::GET_CHATS,
            p::GetChatsRequest { chat_ids: vec![17] },
            p::GetChatsResponse::default(),
        )
        .await;
    });
    assert!(step.is_err());
    assert!(reader.position(&pass).await.unwrap().checkpoint().is_none());
    assert!(db.get_chat(USER, 1).unwrap().is_none());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        basic(&mut s, 17).await;
        let held = s
            .request(
                messages::GET_CHAT_DETAILS,
                p::GetChatDetailsRequest { chat_id: 17 },
            )
            .await;
        // A build itself cannot poll. Another installation's cut supersedes
        // the shared projection even with no chat rows left to delete.
        pass.position(&db, "other")
            .unwrap()
            .commit(&db, Transition::Reset(b"new"), || true)
            .unwrap();
        held.send(Outcome::Payload(
            p::GetChatDetailsResponse {
                chat_details: Some(p::ChatDetails {
                    chat: Some(room(17, 1)),
                    ttl_period: 20,
                    ..Default::default()
                }),
            }
            .encode_to_vec(),
        ))
        .unwrap();
    });
    assert!(step.is_err());
    assert!(db.get_chat(USER, 17).unwrap().is_none());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), prefix(&mut s, 30));
    assert!(matches!(step, Ok(Step::More)));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        basic(&mut s, 17).await;
        settings(&mut s, 17, 30).await;
        s.page(b"reset", b"done", vec![removed(99)]).await;
    });
    step.unwrap();
    for id in 1..=17 {
        assert_eq!(
            rooms::local(&reader, &pass, id, Scope::Settings)
                .await
                .unwrap(),
            Some(30_i32.to_be_bytes().to_vec())
        );
    }
    assert!(rooms::local(&reader, &pass, 17, Scope::Basic)
        .await
        .unwrap()
        .is_none());
    s.close(client).await;
}

fn dialog(id: i64) -> p::Dialog {
    p::Dialog {
        target: Some(p::Target {
            kind: Some(p::target::Kind::ChatId(id)),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn typed_discovery_leaves_every_incremental_room_its_exact_read() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    let ids = 1..=i64::from(LIMIT);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", ids.clone().map(changed).collect())
            .await;
        let page = p::GetDialogsResponse {
            dialogs: ids.clone().chain([99]).map(dialog).collect(),
            chats: ids.clone().chain([99]).map(|id| room(id, 1)).collect(),
            ..Default::default()
        };
        s.dialogs(None)
            .await
            .send(Outcome::Payload(page.encode_to_vec()))
            .unwrap();
        for id in ids.clone() {
            basic(&mut s, id).await;
        }
    });
    step.unwrap();
    for id in ids {
        assert_eq!(
            db.get_chat(USER, id).unwrap().unwrap().proto,
            room(id, 1).encode_to_vec()
        );
    }
    assert!(db.get_chat(USER, 99).unwrap().is_none());
    assert!(db.own_dialog_proto(USER, "room", 99).unwrap().is_none());
    s.close(client).await;
}

#[tokio::test]
async fn unknown_change_requires_fresh_paired_dialog_kind_before_the_exact_read() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut s) = start(&db).await;
    for page in [
        p::GetDialogsResponse::default(),
        p::GetDialogsResponse {
            dialogs: vec![dialog(6)],
            chats: vec![room(7, 1)],
            ..Default::default()
        },
        p::GetDialogsResponse {
            dialogs: vec![dialog(7)],
            chats: vec![room(7, 1), room(7, 2)],
            ..Default::default()
        },
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            s.page(b"cut", b"next", vec![changed(7)]).await;
            s.dialogs(None)
                .await
                .send(Outcome::Payload(page.encode_to_vec()))
                .unwrap();
        });
        assert!(step.is_err());
        assert!(db.get_chat(USER, 7).unwrap().is_none());
    }
    let stale = crate::cache_projector::project_entities_to_ops(&[], &[room(7, 2)]);
    db.hydrate_entity_snapshot(USER, &stale).unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![changed(7)]).await;
        s.dialogs(None)
            .await
            .send(Outcome::Payload(
                p::GetDialogsResponse {
                    next_cursor: Some("next".into()),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        s.dialogs(Some("next"))
            .await
            .send(Outcome::Payload(
                p::GetDialogsResponse {
                    dialogs: vec![dialog(7)],
                    chats: vec![p::Chat {
                        title: "not authoritative".into(),
                        ..room(7, 1)
                    }],
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        let held = s
            .request(
                messages::GET_CHATS,
                p::GetChatsRequest { chat_ids: vec![7] },
            )
            .await;
        assert!(db.get_chat(USER, 7).unwrap().is_none());
        assert!(db.own_dialog_proto(USER, "room", 7).unwrap().is_none());
        held.send(Outcome::Payload(vec![])).unwrap();
    });
    assert!(step.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![changed(7)]).await;
        basic(&mut s, 7).await;
    });
    step.unwrap();
    assert_eq!(
        db.get_chat(USER, 7).unwrap().unwrap().proto,
        room(7, 1).encode_to_vec()
    );
    s.close(client).await;
}
