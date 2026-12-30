//! The discovery sidecar is not the selected room's authorization read.
use super::*;
use tinkle_sdk_storage::{DialogRow, EntityFileRef};

fn photo(id: i64) -> EntityFileRef {
    EntityFileRef {
        kind: "chat".into(),
        entity_id: id,
        file_scope: String::new(),
        file_id: 1000 + id,
        role: "photo".into(),
    }
}

fn hidden(db: &Storage, id: i64) {
    let row = crate::cache_projector::encode_chat_row(&room(id, 1)).unwrap();
    assert!(db.upsert_chat(USER, &row).is_err());
    assert!(db.upsert_entity_file_ref(USER, &photo(id)).is_err());
    assert!(db.get_chat(USER, id).unwrap().is_none());
    assert_eq!(db.file_refcount(USER, "", photo(id).file_id).unwrap(), 0);
}

fn discover(db: &Storage) {
    let mut ops = crate::cache_projector::project_entities_to_ops(
        &[],
        &[room(7, 1), room(9, 1), room(11, 1)],
    );
    ops.entity_files.extend([photo(7), photo(9), photo(11)]);
    let dialog = DialogRow {
        peer_kind: "room".into(),
        peer_id: 7,
        top_message: 0,
        unread_count: 0,
        read_inbox_max_id: 0,
        read_outbox_max_id: 0,
        pinned: false,
        proto: p::Dialog {
            target: Some(parse_target_key("target:room:7").unwrap()),
            ..Default::default()
        }
        .encode_to_vec(),
        origin_stream: String::new(),
        read_state_pending: false,
    };
    db.hydrate_dialog_snapshot_fenced(
        USER,
        &[dialog],
        &[],
        &ops,
        &db.capture_dialog_scope(USER).unwrap(),
    )
    .unwrap();
    assert!(db.own_dialog_proto(USER, "room", 7).unwrap().is_some());
    assert!(db.get_chat(USER, 11).unwrap().is_some());
    // The caller publishes the transaction's winners, not the input sidecars.
    // A hidden room has no winner; visible siblings must still be returned.
    let winners = db
        .dialog_hydration(
            USER,
            &[],
            &[],
            &ops,
            &db.capture_dialog_scope(USER).unwrap(),
            &[],
        )
        .unwrap();
    assert_eq!(winners.chats, [room(11, 1).encode_to_vec()]);
    assert_eq!(db.file_refcount(USER, "", 1011).unwrap(), 1);
    hidden(db, 7);
    hidden(db, 9);
}

#[tokio::test]
async fn removed_and_withdrawn_rooms_stay_fenced_through_discovery_until_exact_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fences");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    let basic = p::GetChatsRequest { chat_ids: vec![7] };
    for id in [7, 9] {
        seed(&db, id, 1);
        db.upsert_entity_file_ref(USER, &photo(id)).unwrap();
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"cut", b"next", vec![changed(7), rights(7), removed(9)])
            .await;
        reply(
            &mut s,
            messages::GET_CHATS,
            basic.clone(),
            p::GetChatsResponse {
                chats: vec![room(7, 1)],
            },
        )
        .await;
        reply(
            &mut s,
            messages::GET_CHAT_DETAILS,
            p::GetChatDetailsRequest { chat_id: 7 },
            details(&[77]),
        )
        .await;
    });
    step.unwrap();
    hidden(&db, 9);
    let selected = rooms::permission_scope(7, 77);
    assert_eq!(
        rooms::local(&reader, &pass, 7, selected).await.unwrap(),
        Some(vec![1])
    );
    // The pre-read withdrawal already removed *all* observations before the
    // next poll returns ResetRequired. Keep only the original selectors.
    let (failed, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(b"next", b"failed", vec![changed(7)]).await;
        reply(
            &mut s,
            messages::GET_CHATS,
            basic.clone(),
            p::GetChatsResponse::default(),
        )
        .await;
    });
    assert!(failed.is_err());
    hidden(&db, 7);
    assert!(rooms::local(&reader, &pass, 7, selected)
        .await
        .unwrap()
        .is_none());
    s.reset(&reader, &pass).await;
    discover(&db);
    s.close(client).await;
    drop((reader, db));

    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    let pos = reader.position(&pass).await.unwrap();
    let (denied, ()) = tokio::join!(rooms::rebuild(&reader, &pass, pos), async {
        let held = s.request(messages::GET_CHATS, basic.clone()).await;
        hidden(&db, 7);
        hidden(&db, 9);
        deny(held);
    });
    assert!(denied.is_err());
    assert!(client.session_state.denied());
    hidden(&db, 7);
    s.close(client).await;
    drop((reader, db));

    let db = open();
    let (client, reader, pass, mut s) = start(&db).await;
    hidden(&db, 7);
    hidden(&db, 9);
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.pending() == Pending::Build);
    let current = p::Chat {
        title: "authorized".into(),
        ..room(7, 1)
    };
    let (rebuilt, ()) = tokio::join!(rooms::rebuild(&reader, &pass, pos), async {
        reply(
            &mut s,
            messages::GET_CHATS,
            basic,
            p::GetChatsResponse {
                chats: vec![current.clone()],
            },
        )
        .await;
        let held = s
            .request(
                messages::GET_CHAT_DETAILS,
                p::GetChatDetailsRequest { chat_id: 7 },
            )
            .await;
        hidden(&db, 7);
        let mut now = details(&[77]);
        now.chat_details.as_mut().unwrap().participants[0].is_admin = false;
        held.send(Outcome::Payload(now.encode_to_vec())).unwrap();
    });
    hidden(&db, 7);
    rebuilt
        .unwrap()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    assert_eq!(
        db.get_chat(USER, 7).unwrap().unwrap().proto,
        current.encode_to_vec()
    );
    assert_eq!(db.file_refcount(USER, "", 1007).unwrap(), 0);
    assert_eq!(
        rooms::local(&reader, &pass, 7, selected).await.unwrap(),
        Some(vec![0])
    );
    hidden(&db, 9);
    let (added, ()) = tokio::join!(reader.update_step(&pass, true), async {
        s.page(
            b"reset",
            b"restored",
            vec![update(Change::ChatAdded(p::ChatAdded {
                chat: Some(room(9, 1)),
            }))],
        )
        .await;
        let held = s
            .request(
                messages::GET_CHATS,
                p::GetChatsRequest { chat_ids: vec![9] },
            )
            .await;
        hidden(&db, 9);
        held.send(Outcome::Payload(
            p::GetChatsResponse {
                chats: vec![p::Chat {
                    title: "restored".into(),
                    ..room(9, 1)
                }],
            }
            .encode_to_vec(),
        ))
        .unwrap();
    });
    added.unwrap();
    let row = db.get_chat(USER, 9).unwrap().unwrap();
    assert_eq!(
        p::Chat::decode(row.proto.as_slice()).unwrap().title,
        "restored"
    );
    assert_eq!(db.file_refcount(USER, "", 1009).unwrap(), 0);
    s.close(client).await;
}
