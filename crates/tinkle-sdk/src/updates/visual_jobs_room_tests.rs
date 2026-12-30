use super::*;

fn duplicates() -> Vec<p::Update> {
    vec![chat_hint(3), chat_hint(1), chat_hint(3)]
}

async fn complete_chat(reader: &Client, pass: &Pass, server: &mut Gateway) {
    let (step, ()) = exchange(reader, pass, true, "duplicate group hints", async {
        server.page(b"cut", b"next", duplicates()).await;
        server
            .request(m::GET_CHAT_PHOTO_UPDATE, chat_query())
            .await
            .send(Outcome::Payload(reply(success(Some(12)))))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Done)));
}

#[tokio::test]
async fn chat_photo_duplicates_require_a_fresh_read_but_never_revive_disposed_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rooms");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let sending = client.sending();
    sending
        .enqueue_chat_photo("job".into(), chat())
        .await
        .unwrap();
    let (pending, ()) = tokio::join!(
        sending.resume("job".into(), crate::SendRetry::Never, None),
        async {
            let receipt = p::EditChatPhotoResponse {
                photo_update: Some(p::ChatPhotoUpdate {
                    chat_id: 7,
                    operation_id: i64::MAX,
                    revision: 1,
                    state: 1,
                    ..Default::default()
                }),
                ..Default::default()
            };
            server
                .request(m::EDIT_CHAT_PHOTO, chat())
                .await
                .send(Outcome::Payload(receipt.encode_to_vec()))
                .unwrap();
        }
    );
    let pending = pending.unwrap();
    assert_eq!(pending.state, S::ActionPending);
    let manager = reader.live_mgr().await.unwrap();
    let revision = manager.action_hint_revision();
    let (step, ()) = exchange(&reader, &pass, true, "in-flight duplicates", async {
        server.page(b"cut", b"next", duplicates()).await;
        let held = server.request(m::GET_CHAT_PHOTO_UPDATE, chat_query()).await;
        crate::service_catalog::route_domain_hints(
            &reader,
            reader.call_generation.as_ref().unwrap(),
            &duplicates(),
        )
        .await
        .unwrap();
        assert_eq!(manager.action_hint_revision(), revision + 1);
        held.send(Outcome::Payload(reply(success(Some(12)))))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::Codec(_))));
    assert_eq!(read(&db, "job"), pending);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );

    complete_chat(&reader, &pass, &mut server).await;
    let terminal = read(&db, "job");
    assert_eq!(terminal.revision, pending.revision + 1);
    assert_eq!(
        sending
            .retained_chat_photo_update("job".into())
            .await
            .unwrap(),
        Some(success(Some(12)))
    );
    server.reset(&reader, &pass).await;
    reader
        .finish_recipient_scan(reader.position(&pass).await.unwrap())
        .await
        .unwrap();
    let (step, ()) = exchange(&reader, &pass, true, "post-reset duplicate", async {
        server.page(b"reset", b"same", duplicates()).await;
        server
            .request(m::GET_CHAT_PHOTO_UPDATE, chat_query())
            .await
            .send(Outcome::Payload(reply(success(Some(12)))))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(read(&db, "job"), terminal);
    let (step, ()) = exchange(&reader, &pass, true, "discard during lookup", async {
        server.page(b"same", b"late", duplicates()).await;
        let held = server.request(m::GET_CHAT_PHOTO_UPDATE, chat_query()).await;
        assert!(sending.discard("job".into()).await.unwrap());
        held.send(Outcome::Payload(reply(success(Some(12)))))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    server.close(client).await;
    drop((reader, db));

    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    assert!(db
        .outgoing(USER, &terminal.source, "job")
        .unwrap()
        .is_none());
    assert!(db
        .outgoing_action_evidence(USER, &terminal.source, "job")
        .unwrap()
        .is_none());
    // The surviving numeric reservation blocks reuse; it does not identify a readable job.
    assert!(matches!(
        client
            .sending()
            .enqueue_chat_photo("new".into(), chat())
            .await,
        Err(crate::SendError::Conflict)
    ));
    let mut page = duplicates();
    page.push(update(Change::MessageAdded(p::MessageAdded {
        message: Some(p::Message {
            target: Some(parse_target_key(ROOM).unwrap()),
            from_id: 42,
            message_id: 61,
            accept_seq: Some(1),
            body_revision: Some(1),
            message: "must not commit".into(),
            ..Default::default()
        }),
    })));
    let (step, ()) = exchange(
        &reader,
        &pass,
        true,
        "disposed selector",
        server.page(b"same", b"late", page),
    )
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"same"[..])
    );
    assert!(db.list_outgoing(USER, &terminal.source).unwrap().is_empty());
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    assert_eq!(db.file_refcount(USER, "", 9).unwrap(), 0);
    server.close(client).await;
}

#[tokio::test]
async fn chat_photo_disposed_while_queued_behind_another_read_is_not_queried() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "b", ROOM, m::EDIT_CHAT_PHOTO, chat());
    complete_chat(&reader, &pass, &mut server).await;
    dispatch(
        &db,
        "a",
        ROOM,
        m::EDIT_CHAT_PHOTO,
        p::EditChatPhotoRequest {
            operation_id: 2,
            ..chat()
        },
    );
    let before = read(&db, "a");
    let (step, ()) = exchange(&reader, &pass, true, "queued disposal", async {
        let mut page = duplicates();
        page.push(update(Change::ChatPhotoUpdateChanged(
            p::ChatPhotoUpdateChanged {
                chat_id: 7,
                operation_id: 2,
                revision: 3,
            },
        )));
        server.page(b"next", b"late", page).await;
        let held = server
            .request(
                m::GET_CHAT_PHOTO_UPDATE,
                p::GetChatPhotoUpdateRequest {
                    operation_id: 2,
                    ..chat_query()
                },
            )
            .await;
        assert!(client.sending().discard("b".into()).await.unwrap());
        held.send(Outcome::Payload(reply(p::ChatPhotoUpdate {
            operation_id: 2,
            ..success(None)
        })))
        .unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(read(&db, "a"), before);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"next"[..])
    );
    server.close(client).await;
}

fn channel(id: i64) -> p::EditPhotoRequest {
    p::EditPhotoRequest {
        channel_id: id,
        request_id: UUID.into(),
        photo: photo(),
    }
}

fn channel_hints() -> Vec<p::Update> {
    [3, 1, 3]
        .map(|revision| {
            update(Change::ChannelPhotoUpdateChanged(
                p::ChannelPhotoUpdateChanged {
                    channel_id: 7,
                    request_id: UUID.into(),
                    revision,
                },
            ))
        })
        .into()
}

async fn channel_read(server: &mut Gateway) -> tokio::sync::oneshot::Sender<Outcome> {
    server
        .request(
            c::GET_PHOTO_UPDATE,
            p::GetPhotoUpdateRequest {
                channel_id: 7,
                request_id: UUID.into(),
            },
        )
        .await
}

fn channel_reply(main: Option<i64>) -> Outcome {
    Outcome::Payload(
        p::GetPhotoUpdateResponse {
            photo_update: Some(p::ChannelPhotoUpdate {
                channel_id: 7,
                request_id: UUID.into(),
                revision: 3,
                state: 3,
                photo_id: Some(12),
                reference_withheld: Some(false),
                retain_until: deadline(),
                ..Default::default()
            }),
            photo: main.map(|file_id| p::ChatPhoto {
                photo_id: 12,
                file_id,
                representation_revision: Some(1),
                metadata: Some(p::ImageMetadata {
                    width: 2,
                    height: 2,
                    format: 1,
                    validation: Some(p::MediaValidation {
                        profile: 2,
                        version: 1,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        }
        .encode_to_vec(),
    )
}

#[tokio::test]
async fn channel_photo_key_refusal_cannot_select_the_winning_request() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "job", ROOM, c::EDIT_PHOTO, channel(7));
    let collision = tinkle_sdk_storage::OutgoingOutcome {
        code: crate::ErrorCode::AlreadyExists as i32,
        raw_code: None,
        unknown_outcome: true,
    };
    assert!(db
        .transition_outgoing_action(
            USER,
            &read(&db, "job"),
            S::ActionUnconfirmed,
            &[],
            Some(&collision)
        )
        .unwrap());
    let before = read(&db, "job");
    let (step, ()) = exchange(
        &reader,
        &pass,
        true,
        "refused channel key",
        server.page(b"cut", b"next", channel_hints()),
    )
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(read(&db, "job"), before);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    server.close(client).await;
}

#[tokio::test]
async fn channel_photo_duplicates_cannot_substitute_a_main_or_bypass_denial() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "job", ROOM, c::EDIT_PHOTO, channel(7));
    let before = read(&db, "job");
    let (step, ()) = exchange(&reader, &pass, true, "wrong channel main", async {
        server.page(b"cut", b"next", channel_hints()).await;
        channel_read(&mut server)
            .await
            .send(channel_reply(Some(10)))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::Codec(_))));
    assert_eq!(read(&db, "job"), before);
    // Permission denial can retire the reader, so inspect the original cut directly.
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = exchange(&reader, &pass, true, "denied channel", async {
        server.page(b"cut", b"next", channel_hints()).await;
        deny(channel_read(&mut server).await);
    })
    .await;
    assert!(matches!(step, Err(error) if error.code() == crate::ErrorCode::PermissionDenied));
    assert_eq!(read(&db, "job"), before);
    assert_eq!(
        pass.position(&db, &deployment).unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    server.close(client).await;
}

#[tokio::test]
async fn channel_photo_duplicate_rechecks_even_an_unchanged_receipt_before_advancing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("channel");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(path).unwrap();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "job", ROOM, c::EDIT_PHOTO, channel(7));
    let (step, ()) = exchange(&reader, &pass, true, "channel receipt", async {
        server.page(b"cut", b"next", channel_hints()).await;
        channel_read(&mut server)
            .await
            .send(channel_reply(Some(9)))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Done)));
    let before = read(&db, "job");
    assert_eq!(before.state, S::ActionSucceeded);
    assert_eq!(db.file_refcount(USER, "", 9).unwrap(), 0);
    let (step, ()) = exchange(&reader, &pass, true, "prepared competitor", async {
        server.page(b"next", b"late", channel_hints()).await;
        let held = channel_read(&mut server).await;
        assert!(matches!(
            client
                .sending()
                .enqueue_channel_photo("other".into(), channel(8))
                .await,
            Err(crate::SendError::Conflict)
        ));
        // Simulate a competing legacy writer that did not reserve UUIDs.
        sql.execute(
            "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,state)
                     VALUES(?1,?2,'other','target:room:8',?3,?4,?5)",
            (
                USER,
                &before.source,
                c::EDIT_PHOTO,
                channel(8).encode_to_vec(),
                S::ActionPrepared as i64,
            ),
        )
        .unwrap();
        held.send(channel_reply(None)).unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(read(&db, "job"), before);
    let (step, ()) = exchange(
        &reader,
        &pass,
        true,
        "ambiguous UUID",
        server.page(b"next", b"late", channel_hints()),
    )
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert!(client.sending().discard("other".into()).await.unwrap());
    let (step, ()) = exchange(&reader, &pass, true, "disposed channel", async {
        server.page(b"next", b"late", channel_hints()).await;
        let held = channel_read(&mut server).await;
        assert!(client.sending().discard("job".into()).await.unwrap());
        held.send(channel_reply(None)).unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"next"[..])
    );
    assert!(db.outgoing(USER, &before.source, "job").unwrap().is_none());
    let replacement = p::EditPhotoRequest {
        photo: Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::FileId(10)),
        }),
        ..channel(7)
    };
    assert!(matches!(
        client
            .sending()
            .enqueue_channel_photo("job".into(), replacement)
            .await,
        Err(crate::SendError::Conflict)
    ));
    let (step, ()) = exchange(
        &reader,
        &pass,
        true,
        "post-disposal duplicates",
        server.page(b"next", b"late", channel_hints()),
    )
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"next"[..])
    );
    server.close(client).await;
}
