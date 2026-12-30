use super::*;

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

#[tokio::test]
async fn held_sibling_cannot_withdraw_a_replaced_chat_or_user_avatar() {
    for replace_chat in [true, false] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, reader, pass, mut server) = start(&db).await;
        seed(&db);
        let mut group = chat(1);
        let mut peer = user(1);
        let (kind, id, ops) = if replace_chat {
            let photo = group.photo.as_mut().unwrap();
            photo.photo_id = 91;
            photo.file_id = 61;
            photo.thumbnail = thumb(71);
            (
                "chat",
                7,
                crate::cache_projector::project_entities_to_ops(&[], std::slice::from_ref(&group)),
            )
        } else {
            let Some(p::user::UserType::Data(data)) = peer.user_type.as_mut() else {
                unreachable!()
            };
            let photo = data.photo.as_mut().unwrap();
            photo.photo_id = 91;
            photo.file_id = 61;
            photo.thumbnail = thumb(71);
            (
                "user",
                8,
                crate::cache_projector::project_entities_to_ops(std::slice::from_ref(&peer), &[]),
            )
        };
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"bad", hints()).await;
            room(&mut server, vec![]).await;
            profile(&mut server, Default::default()).await;
            // Both withdrawals are staged. The entity write alone must invalidate
            // the page proof, without a live hint or another checkpoint writer.
            let held = server.request(GET_STICKER_ASSETS, query()).await;
            let before = db.capture_dialog_scope(USER).unwrap();
            if replace_chat {
                db.upsert_chat(USER, &ops.chats[0]).unwrap();
            } else {
                db.upsert_user(USER, &ops.users[0]).unwrap();
            }
            assert_ne!(before, db.capture_dialog_scope(USER).unwrap());
            db.replace_entity_file_refs(USER, kind, id, &ops.entity_files)
                .unwrap();
            let reply = p::GetStickerAssetsResponse {
                assets: vec![asset()],
            };
            held.send(Outcome::Payload(reply.encode_to_vec())).unwrap();
        });
        assert!(step.is_err(), "{kind}");
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(&b"cut"[..])
        );
        assert_eq!(
            db.get_chat(USER, 7).unwrap().unwrap().proto,
            group.encode_to_vec()
        );
        assert_eq!(
            db.get_user(USER, 8).unwrap().unwrap().proto,
            peer.encode_to_vec()
        );
        for file in [61, 71, 33, if replace_chat { 32 } else { 31 }] {
            assert_eq!(db.file_refcount(USER, "", file).unwrap(), 1);
        }
        server.close(client).await;
    }
}

#[tokio::test]
async fn one_owner_gallery_rechecks_each_clock_and_skips_superseded_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gallery");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    let ops = crate::cache_projector::project_entities_to_ops(&[avatar(42, 1)], &[]);
    db.hydrate_entity_snapshot(USER, &ops).unwrap();
    let preferences = db.preference_snapshot(USER, "account").unwrap();
    db.commit_preferences(
        &preferences,
        "generation",
        &[tinkle_sdk_storage::preferences::Value {
            slot: 11,
            payload: vec![1],
            gallery_revision: Some(6),
        }],
    )
    .unwrap();
    let held = db.preference_snapshot(USER, "account").unwrap();
    for revision in [3, 4] {
        let updates = vec![
            owner_hint(10, 50, 4),
            owner_hint(12, 22, 2),
            owner_hint(13, 53, 8),
            owner_hint(10, 50, 1),
        ];
        let (step, ()) = tokio::join!(owner_step(&reader, &pass, updates, b"next"), async {
            let mut g = owner_gallery();
            g.photos[1].metadata = image(1);
            g.photos[1].representation_revision = Some(revision);
            server
                .request(
                    GET_PROFILE_PHOTOS,
                    p::GetProfilePhotosRequest { user_id: None },
                )
                .await
                .send(Outcome::Payload(g.encode_to_vec()))
                .unwrap();
        });
        assert_eq!(step.is_ok(), revision == 4);
        let pos = reader.position(&pass).await.unwrap();
        assert_eq!(
            pos.checkpoint(),
            Some(if revision == 4 {
                &b"next"[..]
            } else {
                &b"cut"[..]
            })
        );
        assert_eq!(
            pos.account_repair(&db).unwrap(),
            (false, true, false, false)
        );
        assert!(db.check_preference_slot(&held, 11).is_err());
        assert_eq!(
            db.get_user(USER, 42).unwrap().unwrap().proto,
            avatar(42, if revision == 4 { 2 } else { 1 }).encode_to_vec()
        );
        assert_eq!(db.file_refcount(USER, "", 51).unwrap(), 0);
    }
    server.close(client).await;
    drop((reader, db));
    let db = open();
    let (client, reader, pass, server) = start(&db).await;
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(&b"next"[..]));
    assert!(pos.pending() == Pending::Refresh);
    assert_eq!(
        pos.account_repair(&db).unwrap(),
        (false, true, false, false)
    );
    assert!(db
        .preference_snapshot(USER, "account")
        .unwrap()
        .entry(11)
        .unwrap()
        .payload()
        .is_none());
    server.close(client).await;
}

#[tokio::test]
async fn channel_and_peer_withdrawal_do_not_install_a_replacement_main() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let channel = |rev| p::Chat {
        chat_type: 2,
        ..chat(rev)
    };
    let ops = crate::cache_projector::project_entities_to_ops(&[user(1)], &[channel(1)]);
    for case in 0..4 {
        let (client, mut reader, pass, mut server) = start(&db).await;
        if case == 1 {
            // This inline pass owns the lease; do not start a second scanner
            // on the connected client's shared foreground mode.
            reader.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
        }
        let deployment = reader.recipient_deployment().await.unwrap();
        if case == 0 {
            db.hydrate_entity_snapshot(USER, &ops).unwrap();
        }
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            let mut page = hints();
            page.pop();
            if case == 3 {
                server.page(b"next", b"later", page).await;
            } else {
                server.page(b"cut", b"next", page).await;
            }
            let mut fresh = channel(2);
            fresh.title = "Concurrent title not owned by the photo read".into();
            if case == 3 {
                let v = fresh.photo.as_mut().unwrap();
                v.photo_id = 70;
                v.file_id = 71;
                v.thumbnail = thumb(72);
                v.representation_revision = Some(1);
            }
            server
                .request(
                    GET_CHANNELS,
                    p::GetChannelsRequest {
                        channel_ids: vec![7],
                    },
                )
                .await
                .send(Outcome::Payload(
                    p::GetChannelsResponse { chats: vec![fresh] }.encode_to_vec(),
                ))
                .unwrap();
            let held = server
                .request(
                    GET_PROFILE_PHOTOS,
                    p::GetProfilePhotosRequest { user_id: Some(8) },
                )
                .await;
            if case == 0 {
                return deny(held);
            }
            if case == 1 {
                reader.foreground_sync.send_replace(Mode::Scan);
            }
            let mut g = gallery();
            if case == 3 {
                g.selected_photo_id = Some(80);
                g.photos[0].photo_id = 80;
                g.photos[0].file_id = 81;
                g.photos[0].representation_revision = Some(1);
            }
            held.send(Outcome::Payload(g.encode_to_vec())).unwrap();
        });
        assert_eq!(step.is_ok(), case >= 2);
        if case == 0 {
            assert!(client.session_state.denied());
        }
        let expected = match case {
            0 | 1 => b"cut".as_slice(),
            2 => b"next".as_slice(),
            _ => b"later".as_slice(),
        };
        assert_eq!(
            pass.position(&db, &deployment).unwrap().checkpoint(),
            Some(expected)
        );
        if case < 3 {
            let revision = if case == 2 { 2 } else { 1 };
            assert_eq!(
                db.get_chat(USER, 7).unwrap().unwrap().proto,
                channel(revision).encode_to_vec()
            );
            assert_eq!(
                db.get_user(USER, 8).unwrap().unwrap().proto,
                user(revision).encode_to_vec()
            );
        }
        server.close(client).await;
    }
    assert!(db.get_chat(USER, 7).unwrap().is_none());
    assert!(db.get_user(USER, 8).unwrap().is_none());
    for file in [21, 22, 31, 32, 41, 71, 72, 81] {
        assert_eq!(db.file_refcount(USER, "", file).unwrap(), 0);
    }
}

#[tokio::test]
async fn exact_output_sets_are_independent_of_head_and_survive_only_authorized_reads() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let mut older = asset();
    older.asset_version = 1;
    older.file_id = 24;
    older.thumbnail = thumb(44);
    older.representation_revision = Some(u64::MAX);
    let mut current = asset();
    current.metadata = Some(p::StickerMetadata {
        width: 32,
        height: 32,
        format: 4,
        emoji: "!".into(),
        validation: Some(p::MediaValidation {
            profile: 1,
            version: 1,
        }),
        ..Default::default()
    });
    let hint = |v: &p::StickerView| {
        update(Change::StickerAssetRepresentationChanged(
            p::StickerAssetRepresentationChanged {
                asset: Some(p::AssetReference {
                    asset_id: v.id,
                    asset_version: v.asset_version,
                }),
                main_file_id: v.file_id,
                representation_revision: 2,
            },
        ))
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"saved", vec![hint(&current), hint(&older)])
            .await;
        server
            .request(
                GET_STICKER_ASSETS,
                p::GetStickerAssetsRequest {
                    references: vec![p::AssetReference {
                        asset_id: 9,
                        asset_version: 1,
                    }],
                    ..Default::default()
                },
            )
            .await
            .send(Outcome::Payload(
                p::GetStickerAssetsResponse {
                    assets: vec![older.clone()],
                }
                .encode_to_vec(),
            ))
            .unwrap();
        assets(&mut server, vec![current.clone()]).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    let saved = reader.position(&pass).await.unwrap();
    for case in 0..4 {
        let mut response = current.clone();
        response.thumbnail = None;
        response.representation_revision = Some([2, 3, 4, 4][case]);
        if case == 2 {
            response.metadata.as_mut().unwrap().width += 1;
        }
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"saved", b"next", vec![hint(&current)]).await;
            assets(&mut server, vec![response.clone()]).await;
        });
        if case < 3 {
            assert!(step.is_err());
            assert_eq!(
                saved.sticker_asset(&db, 9, Some(u64::MAX)).unwrap(),
                Some(current.clone())
            );
        } else {
            assert!(matches!(step, Ok(Step::Done)));
            let pos = reader.position(&pass).await.unwrap();
            assert_eq!(
                pos.sticker_asset(&db, 9, Some(u64::MAX)).unwrap(),
                Some(response)
            );
            assert_eq!(
                pos.sticker_asset(&db, 9, Some(1)).unwrap(),
                Some(older.clone())
            );
            assert!(pos.sticker_asset(&db, 9, None).unwrap().is_none());
        }
    }
    server.reset(&reader, &pass).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"reset", b"rebuilt", vec![hint(&current)])
            .await;
        assets(&mut server, vec![]).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    let pos = reader.position(&pass).await.unwrap();
    for version in [1, u64::MAX] {
        assert!(pos.sticker_asset(&db, 9, Some(version)).unwrap().is_none());
    }
    for file in [23, 24, 43, 44] {
        assert_eq!(db.file_refcount(USER, "", file).unwrap(), 0);
    }
    server.close(client).await;
}
