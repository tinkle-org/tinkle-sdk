use super::*;
use tinkle_sdk_schema::methods::stickersservice::GET_RECENT_STICKERS;

fn hint() -> p::Update {
    hints().pop().unwrap()
}

fn emoji() -> p::StickerView {
    p::StickerView {
        kind: 2,
        fallback_text: "!".into(),
        ..asset()
    }
}

fn captured() -> p::Message {
    p::Message {
        target: Some(parse_target_key("target:user:7").unwrap()),
        message_id: 11,
        from_id: 7,
        body_revision: Some(1),
        accept_seq: Some(2),
        message: "!".into(),
        entities: vec![p::Entity {
            r#type: 16,
            length: 1,
            custom_emoji_id: 9,
            asset_version: Some(u64::MAX),
            fallback_text: Some("!".into()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn context() -> p::GetStickerAssetsRequest {
    p::GetStickerAssetsRequest {
        message_reference: Some(p::MessageFileReference {
            target: captured().target,
            message_id: 11,
        }),
        ..query()
    }
}

fn check_pin(db: &Storage) {
    let rows = db.get_messages(USER, "target:user:7", 1, None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].proto, captured().encode_to_vec());
    for file in [23, 43] {
        assert!(db.get_file(USER, "", file).unwrap().is_none());
        assert_eq!(db.file_refcount(USER, "", file).unwrap(), 0);
    }
}

fn added() -> p::Update {
    p::Update {
        change: Some(Change::MessageAdded(p::MessageAdded {
            message: Some(captured()),
        })),
    }
}

fn removal(target: Option<p::Target>) -> p::Update {
    p::Update {
        change: Some(Change::MessagesRemoved(p::MessagesRemoved {
            target,
            removals: vec![p::MessageRemoval {
                message_id: 11,
                scope: 1,
                message_revision: None,
            }],
        })),
    }
}

fn scoped_reply() -> Outcome {
    Outcome::Payload(
        p::GetStickerAssetsResponse {
            assets: vec![emoji()],
        }
        .encode_to_vec(),
    )
}

fn no_body(db: &Storage) {
    assert!(db
        .get_messages(USER, "target:user:7", 1, None)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn same_page_pin_is_private_until_commit_and_survives_reopen_without_grants() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("same-page");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"next", vec![hint(), added(), hint()])
            .await;
        assets(&mut server, vec![]).await;
        let held = server.request(GET_STICKER_ASSETS, context()).await;
        no_body(&db);
        let pos = reader.position(&pass).await.unwrap();
        assert_eq!(pos.checkpoint(), Some(&b"cut"[..]));
        held.send(scoped_reply()).unwrap();
    });
    step.unwrap();
    check_pin(&db);
    server.close(client).await;
    drop((reader, db));
    let db = open();
    let (client, reader, pass, server) = start(&db).await;
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(&b"next"[..]));
    check_pin(&db);
    for version in [None, Some(u64::MAX)] {
        assert!(pos.sticker_asset(&db, 9, version).unwrap().is_none());
    }
    server.close(client).await;
}

#[tokio::test]
async fn scoped_refusal_denial_or_concurrent_reset_cannot_commit_a_disclosure() {
    use syntra_core::{proto::RpcError, ErrorCode};

    for case in ["refused", "denied", "reset"] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, reader, pass, mut server) = start(&db).await;
        let deployment = reader.recipient_deployment().await.unwrap();
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", vec![added(), hint()]).await;
            assets(&mut server, vec![]).await;
            let held = server.request(GET_STICKER_ASSETS, context()).await;
            no_body(&db);
            match case {
                "denied" => deny(held),
                "refused" => held
                    .send(Outcome::Error(RpcError {
                        code: ErrorCode::NotFound as i32,
                        message: "unavailable".into(),
                    }))
                    .unwrap(),
                _ => {
                    pass.position(&db, &deployment)
                        .unwrap()
                        .commit(&db, Transition::Reset(b"new"), || true)
                        .unwrap();
                    held.send(scoped_reply()).unwrap();
                }
            }
        });
        assert!(step.is_err(), "{case}");
        assert_eq!(client.session_state.denied(), case == "denied");
        no_body(&db);
        let pos = pass.position(&db, &deployment).unwrap();
        if case == "reset" {
            assert!(pos.pending() == Pending::Build);
            assert_eq!(pos.checkpoint(), None);
        } else {
            assert_eq!(pos.checkpoint(), Some(&b"cut"[..]));
            assert!(pos.sticker_asset(&db, 9, Some(u64::MAX)).unwrap().is_none());
        }
        for id in [23, 43] {
            assert!(db.get_file(USER, "", id).unwrap().is_none());
        }
        server.close(client).await;
    }
}

#[tokio::test]
async fn winning_edit_and_terminal_removal_mask_both_cached_and_staged_pins() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"saved", vec![added()]).await;
    });
    step.unwrap();
    let mut body = captured();
    body.body_revision = Some(2);
    body.entities.clear();
    let edit = p::Update {
        change: Some(Change::MessageEdited(p::MessageEdited {
            message: Some(body.clone()),
        })),
    };
    let removed = removal(body.target);
    let mut fresh = captured();
    fresh.body_revision = Some(3);
    let fresh = p::Update {
        change: Some(Change::MessageEdited(p::MessageEdited {
            message: Some(fresh),
        })),
    };
    let pages: [(&[u8], &[u8], Vec<p::Update>); 4] = [
        (b"saved", b"edit", vec![edit, hint(), added()]),
        (b"edit", b"stale", vec![added(), hint()]),
        (
            b"stale",
            b"gone",
            vec![fresh.clone(), removed, hint(), fresh],
        ),
        (b"gone", b"end", vec![hint(), added()]),
    ];
    for (after, next, updates) in pages {
        let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
            server.page(after, next, updates).await;
            assets(&mut server, vec![]).await;
            // No scoped request: neither input order nor a stale body is evidence.
        });
        step.unwrap();
        if next == b"edit" || next == b"stale" {
            let rows = db.get_messages(USER, "target:user:7", 1, None).unwrap();
            assert_eq!(rows[0].proto, body.encode_to_vec());
        } else {
            no_body(&db);
        }
    }
    server.close(client).await;
}

#[tokio::test]
async fn removal_skips_the_first_snapshot_match_but_not_a_sibling_with_the_same_id() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let target = Some(parse_target_key("target:user:8").unwrap());
    let other = p::Update {
        change: Some(Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                target,
                from_id: 8,
                ..captured()
            }),
        })),
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"saved", vec![added(), other]).await;
    });
    step.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server
            .page(b"saved", b"next", vec![hint(), removal(target)])
            .await;
        assets(&mut server, vec![]).await;
        server
            .request(GET_STICKER_ASSETS, context())
            .await
            .send(scoped_reply())
            .unwrap();
    });
    step.unwrap();
    check_pin(&db);
    assert!(db
        .get_messages(USER, "target:user:8", 1, None)
        .unwrap()
        .is_empty());
    server.close(client).await;
}

#[tokio::test]
async fn quarantine_only_accepts_a_fresh_head_not_a_cached_or_replayed_pin() {
    for restored in [false, true] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, reader, pass, mut server) = start(&db).await;
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"saved", vec![added()]).await;
        });
        step.unwrap();
        let target = captured().target;
        let access = p::Update {
            change: Some(Change::ConversationAccessChanged(
                p::ConversationAccessChanged { target },
            )),
        };
        let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
            server
                .page(b"saved", b"next", vec![added(), access, hint()])
                .await;
            let held = server
                .request(
                    tinkle_sdk_schema::sync::GET_HISTORY_METHOD,
                    p::GetHistoryRequest {
                        target,
                        limit: 1,
                        ..Default::default()
                    },
                )
                .await;
            let mut history = p::GetHistoryResponse {
                more_available: Some(false),
                ..Default::default()
            };
            if restored {
                history.messages.push(p::Message {
                    message_id: 12,
                    accept_seq: Some(3),
                    ..captured()
                });
            }
            held.send(Outcome::Payload(history.encode_to_vec()))
                .unwrap();
            assets(&mut server, vec![]).await;
            if restored {
                let mut request = context();
                request.message_reference.as_mut().unwrap().message_id = 12;
                let held = server.request(GET_STICKER_ASSETS, request).await;
                no_body(&db);
                held.send(scoped_reply()).unwrap();
            }
        });
        step.unwrap();
        let rows = db.get_messages(USER, "target:user:7", 2, None).unwrap();
        if restored {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].message_id, 12);
        } else {
            assert!(rows.is_empty());
        }
        server.close(client).await;
    }
}

#[tokio::test]
async fn exact_representation_denial_withdraws_populated_catalog_at_old_position() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("denied");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    let recent = p::Update {
        change: Some(Change::RecentStickersChanged(Default::default())),
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"saved", vec![recent, hint()]).await;
        server
            .request(GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
            .await
            .send(Outcome::Payload(
                p::GetRecentStickersResponse {
                    stickers: vec![asset()],
                }
                .encode_to_vec(),
            ))
            .unwrap();
        assets(&mut server, vec![asset()]).await;
    });
    step.unwrap();
    let before = reader.position(&pass).await.unwrap();
    assert_eq!(before.recent_stickers(&db).unwrap(), Some(vec![asset()]));
    assert_eq!(
        before.sticker_asset(&db, 9, Some(u64::MAX)).unwrap(),
        Some(asset())
    );
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"saved", b"blocked", vec![hint()]).await;
        deny(server.request(GET_STICKER_ASSETS, query()).await);
    });
    assert!(step.is_err() && client.session_state.denied());
    assert!(before.recent_stickers(&db).is_err());
    server.close(client).await;
    drop((reader, db));
    let db = open();
    let (client, reader, pass, server) = start(&db).await;
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(&b"saved"[..]));
    assert!(pos.recent_stickers(&db).unwrap().is_none());
    assert!(pos.sticker_asset(&db, 9, Some(u64::MAX)).unwrap().is_none());
    server.close(client).await;
}

#[tokio::test]
async fn message_only_recheck_uses_reopened_exact_pin_not_selector_or_reset_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scoped");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"saved", vec![added()]).await;
    });
    step.unwrap();
    server.close(client).await;
    drop((reader, db));
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    check_pin(&db);
    for case in 0..3 {
        let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
            server.page(b"saved", b"next", vec![hint()]).await;
            assets(&mut server, vec![]).await;
            let held = server.request(GET_STICKER_ASSETS, context()).await;
            let mut value = emoji();
            if case == 0 {
                value.asset_version -= 1;
            } else if case == 1 {
                reader.live_mgr().await.unwrap().mark_action_hint();
            }
            held.send(Outcome::Payload(
                p::GetStickerAssetsResponse {
                    assets: vec![value],
                }
                .encode_to_vec(),
            ))
            .unwrap();
        });
        assert_eq!(step.is_ok(), case == 2);
        let pos = reader.position(&pass).await.unwrap();
        assert_eq!(
            pos.checkpoint(),
            Some(if case == 2 {
                &b"next"[..]
            } else {
                &b"saved"[..]
            })
        );
        assert!(pos.sticker_asset(&db, 9, Some(u64::MAX)).unwrap().is_none());
        assert!(pos.sticker_asset(&db, 9, None).unwrap().is_none());
        check_pin(&db);
    }
    server.reset(&reader, &pass).await;
    no_body(&db);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"reset", b"rebuilt", vec![hint()]).await;
        assets(&mut server, vec![]).await;
    });
    step.unwrap();
    assert!(reader
        .position(&pass)
        .await
        .unwrap()
        .sticker_asset(&db, 9, Some(u64::MAX))
        .unwrap()
        .is_none());
    // A freshly disclosed reaction is an independent source of the exact
    // pin. A delayed reply after the body disappears cannot move the cut.
    let mut body = captured();
    body.entities.clear();
    body.reactions = Some(p::MessageReactions {
        message_id: body.message_id,
        results: vec![p::ReactionCount {
            count: 1,
            reaction: Some(p::Reaction {
                custom_emoji_id: 9,
                asset_version: Some(u64::MAX),
                emoticon: "!".into(),
            }),
            ..Default::default()
        }],
        ..Default::default()
    });
    let added = p::Update {
        change: Some(Change::MessageAdded(p::MessageAdded {
            message: Some(body),
        })),
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"rebuilt", b"fresh", vec![added]).await;
    });
    step.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"fresh", b"omitted", vec![hint()]).await;
        assets(&mut server, vec![]).await;
        server
            .request(GET_STICKER_ASSETS, context())
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
    });
    step.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"omitted", b"late", vec![hint()]).await;
        assets(&mut server, vec![]).await;
        let held = server.request(GET_STICKER_ASSETS, context()).await;
        db.mark_rebuild(USER, "target:user:7").unwrap();
        held.send(scoped_reply()).unwrap();
    });
    assert!(step.is_err());
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(&b"omitted"[..]));
    assert!(pos.sticker_asset(&db, 9, Some(u64::MAX)).unwrap().is_none());
    no_body(&db);
    server.close(client).await;
}
