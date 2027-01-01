use super::*;

fn frozen() -> p::StickerView {
    super::super::view(5, 1)
}

fn enriched() -> p::StickerView {
    let mut item = frozen();
    previous(&mut item);
    item
}

fn authored(revision: Option<u64>, image: image::DynamicImage) -> p::StickerView {
    p::StickerView {
        representation_revision: revision,
        inline_preview: Some(p::InlinePreview {
            width: 1,
            height: 1,
            jpeg: crate::media::tiny_jpeg_preview(&image).unwrap().into(),
        }),
        metadata: Some(p::StickerMetadata {
            emoji: "!".into(),
            width: 32,
            height: 32,
            format: 4,
            validation: Some(p::MediaValidation {
                profile: 1,
                version: 1,
            }),
            ..Default::default()
        }),
        ..super::super::view(7, 1)
    }
}

#[tokio::test]
async fn withdrawn_versions_refuse_changed_preview_bytes_and_metadata_after_reopen() {
    for revision in [None, Some(1)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("asset");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let original = authored(revision, image::DynamicImage::new_rgb8(1, 1));
        let different = authored(revision, image::DynamicImage::new_rgba8(1, 1));
        assert_ne!(original.inline_preview, different.inline_preview);
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let (saved, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"saved", vec![favorite()]).await;
            server
                .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
                .await
                .send(payload(p::GetFavoriteStickersResponse {
                    stickers: vec![original.clone()],
                }))
                .unwrap();
        });
        saved.unwrap();
        server.close(client).await;
        drop((reader, db));
        let sql = Connection::open(&path).unwrap();
        if revision.is_none() {
            // Simulate the earlier dimensions-only clock. The next open must
            // backfill from disclosed media before any withdrawal can run.
            sql.execute_batch(
                "ALTER TABLE sticker_clocks_v1 DROP COLUMN authored_v1;
                 CREATE TRIGGER reject_backfill BEFORE UPDATE ON sticker_clocks_v1
                 BEGIN SELECT RAISE(ABORT,'backfill unavailable'); END;",
            )
            .unwrap();
            assert!(Storage::open(path.to_str().unwrap()).is_err());
            assert_eq!(
                count(
                    &sql,
                    "pragma_table_info('sticker_clocks_v1') WHERE name='authored_v1'"
                ),
                0
            );
            assert_eq!(count(&sql, "sticker_media_v1 WHERE length(jpeg)>0"), 1);
            sql.execute_batch("DROP TRIGGER reject_backfill").unwrap();
        }
        let db = open();
        assert_eq!(
            count(&sql, "sticker_clocks_v1 WHERE length(authored_v1)=32"),
            1
        );
        let (client, reader, pass, mut server) = start(&db).await;
        let (gone, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"saved", b"gone", vec![favorite()]).await;
            server
                .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
                .await
                .send(payload(p::GetFavoriteStickersResponse::default()))
                .unwrap();
        });
        gone.unwrap();
        assert_eq!(count(&sql, "sticker_media_v1"), 0);
        server.close(client).await;
        drop((reader, db));

        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let mut metadata = original.clone();
        metadata.metadata.as_mut().unwrap().emoji = "?".into();
        let mut changed = different.clone();
        let mut restored = original.clone();
        if revision.is_some() {
            previous(&mut restored);
            previous(&mut changed);
            previous(&mut metadata);
        }
        for item in [different, changed, metadata, restored.clone()] {
            assert!(crate::sending::direct::stickers::valid_media(&item));
            let accepted = item == restored;
            let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
                server.page(b"gone", b"restored", vec![favorite()]).await;
                server
                    .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
                    .await
                    .send(payload(p::GetFavoriteStickersResponse {
                        stickers: vec![item],
                    }))
                    .unwrap();
            });
            assert_eq!(step.is_ok(), accepted);
            let pos = reader.position(&pass).await.unwrap();
            assert_eq!(
                pos.checkpoint(),
                Some(if accepted {
                    b"restored".as_slice()
                } else {
                    b"gone".as_slice()
                })
            );
            assert_eq!(count(&sql, "sticker_media_v1"), i64::from(accepted));
            assert_eq!(db.file_refcount(USER, "", 17).unwrap(), 0);
        }
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(&db, Transition::Reset(b"reset"), || true)
            .unwrap();
        assert_eq!(count(&sql, "sticker_media_v1"), 0);
        assert_eq!(
            count(&sql, "sticker_clocks_v1 WHERE length(authored_v1)=32"),
            1
        );
        db.clear_principal(USER).unwrap();
        assert_eq!(count(&sql, "sticker_clocks_v1"), 0);
        server.close(client).await;
    }
}

#[tokio::test]
async fn favorite_withdrawal_removes_media_but_not_frozen_output_equality() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let mut initial = super::super::view(7, 1);
    initial.thumbnail = enriched().thumbnail;
    let mut changed = initial.clone();
    changed.thumbnail.as_mut().unwrap().file_id += 1;
    type Case = (&'static [u8], &'static [u8], Option<p::StickerView>, bool);
    let cases: &[Case] = &[
        (b"cut", b"present", Some(initial.clone()), true),
        (b"present", b"gone", None, true),
        (b"gone", b"changed", Some(changed), false),
        (b"gone", b"removed", Some(super::super::view(7, 1)), false),
        (b"gone", b"restored", Some(initial), true),
    ];
    for (after, next, item, accepted) in cases {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(after, next, vec![favorite()]).await;
            server
                .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
                .await
                .send(payload(p::GetFavoriteStickersResponse {
                    stickers: item.iter().cloned().collect(),
                }))
                .unwrap();
        });
        assert_eq!(step.is_ok(), *accepted);
        let pos = reader.position(&pass).await.unwrap();
        assert_eq!(
            pos.checkpoint(),
            Some(if *accepted { *next } else { *after })
        );
        let list = pos.favorite_stickers(&db).unwrap().unwrap();
        assert_eq!(
            list.as_slice(),
            if *accepted { item.as_slice() } else { &[] }
        );
        assert_eq!(db.file_refcount(USER, "", 105).unwrap(), 0);
    }
    server.close(client).await;
}

#[tokio::test]
async fn repeated_selectors_cannot_thaw_a_pin_or_rewrite_a_message() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    for conflict in [true, false] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(
                    b"cut",
                    b"saved",
                    vec![asset(None), asset(Some(1)), message()],
                )
                .await;
            let head = p::GetStickerAssetsRequest {
                asset_ids: vec![5],
                ..Default::default()
            };
            for (request, item) in [
                (head, frozen()),
                (exact(), if conflict { enriched() } else { frozen() }),
            ] {
                server
                    .request(rpc::GET_STICKER_ASSETS, request)
                    .await
                    .send(payload(p::GetStickerAssetsResponse { assets: vec![item] }))
                    .unwrap();
            }
        });
        if conflict {
            assert!(step.is_err());
            assert_eq!(
                reader.position(&pass).await.unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
            assert!(db
                .get_messages(USER, "target:user:7", 1, None)
                .unwrap()
                .is_empty());
        } else {
            step.unwrap();
        }
    }
    let pin = || {
        db.get_messages(USER, "target:user:7", 1, None)
            .unwrap()
            .remove(0)
            .proto
    };
    let before = pin();
    let mut changed = enriched();
    changed.representation_revision = None;
    for item in [Some(changed), Some(view(5, 1)), Some(enriched()), None] {
        let withdrawn = item.is_none();
        let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
            server.page(b"saved", b"next", vec![asset(Some(1))]).await;
            server
                .request(rpc::GET_STICKER_ASSETS, exact())
                .await
                .send(payload(p::GetStickerAssetsResponse {
                    assets: item.into_iter().collect(),
                }))
                .unwrap();
        });
        assert_eq!(step.is_ok(), withdrawn);
        let pos = reader.position(&pass).await.unwrap();
        for selector in [None, Some(1)] {
            assert_eq!(
                pos.sticker_asset(&db, 5, selector).unwrap(),
                (!withdrawn).then(frozen)
            );
        }
        assert_eq!(pin(), before);
        for id in [15, 105] {
            assert_eq!(db.file_refcount(USER, "", id).unwrap(), 0);
        }
    }
    server.close(client).await;
}

async fn exact_turn(
    sweep: &mut StickerSweep,
    reader: &Client,
    pass: &Pass,
    rx: &mut Replies,
    reset: bool,
    reply: Option<p::StickerView>,
) -> Status {
    let (result, ()) = tokio::join!(sweep.turn(reader, pass), async {
        let (wire, send) = timeout(PAGE_TIME, rx.recv()).await.unwrap().unwrap();
        let mut request = exact();
        let mut assets: Vec<_> = reply.into_iter().collect();
        if reset {
            request.references.push(p::AssetReference {
                asset_id: 7,
                asset_version: 1,
            });
            assets.push(view(7, 1));
        }
        assert_eq!(wire, request.encode_to_vec());
        send.send(payload(p::GetStickerAssetsResponse { assets }))
            .unwrap();
    });
    result.unwrap()
}

#[tokio::test]
async fn frozen_reconnect_and_reset_omit_without_forgetting_or_rediscovering_a_grant() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frozen");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let pass = Pass {
        id: 127,
        principal: USER.into(),
        incarnation: open().principal_cache_incarnation(USER).unwrap(),
    };
    {
        let db = open();
        let (client, host, _) = protected(db.clone(), false).await;
        let reader = client.own_dialog_scope(42).await.unwrap();
        pass.begin(&db).unwrap();
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
        let pos = reader.position(&pass).await.unwrap();
        let mut views = pos
            .foreground_stickers(&db, reader.local_collection_account(42).unwrap().unwrap())
            .unwrap();
        views.installed = Some(vec![]);
        views.recent = Some(vec![]);
        views.favorite = Some(vec![]);
        views.assets.push((5, Some(1), Some(frozen())));
        pos.commit_foreground_stickers(&db, &views, || true)
            .unwrap();
        client.close().await;
        host.close().await;
    }
    let sql = Connection::open(&path).unwrap();
    for reset in [false, true] {
        let db = open();
        let (client, host, mut rx) = protected(db.clone(), false).await;
        let reader = client.own_dialog_scope(42).await.unwrap();
        pass.begin(&db).unwrap();
        let mut sweep = StickerSweep::new(true);
        if reset {
            assert_eq!(
                sweep.turn(&reader, &pass).await.unwrap(),
                Status::CatchingUp
            );
        }
        for _ in 0..2 {
            assert_eq!(
                sweep.turn(&reader, &pass).await.unwrap(),
                Status::CatchingUp
            );
        }
        assert_eq!(
            exact_turn(&mut sweep, &reader, &pass, &mut rx, reset, Some(enriched())).await,
            Status::Failed
        );
        assert_eq!(count(&sql, "sticker_media_v1 WHERE thumb IS NOT NULL"), 0);
        assert_eq!(count(&sql, "sticker_recheck_v1"), i64::from(reset));
        let mut sweep = StickerSweep::new(true);
        for _ in 0..2 {
            assert_eq!(
                sweep.turn(&reader, &pass).await.unwrap(),
                Status::CatchingUp
            );
        }
        assert_eq!(
            exact_turn(
                &mut sweep,
                &reader,
                &pass,
                &mut rx,
                reset,
                (!reset).then(frozen)
            )
            .await,
            Status::CatchingUp
        );
        assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::CaughtUp);
        if !reset {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, Transition::Reset(b"reset"), || true)
                .unwrap();
            assert_eq!(count(&sql, "sticker_media_v1"), 0);
        } else {
            assert_eq!(count(&sql, "sticker_recheck_v1"), 0);
            assert_eq!(count(&sql, "sticker_items_v1 WHERE asset_id=5"), 0);
            let pos = reader.position(&pass).await.unwrap();
            let account = reader.local_collection_account(42).unwrap().unwrap();
            let mut views = pos.foreground_stickers(&db, account).unwrap();
            views.assets.push((5, Some(1), Some(enriched())));
            assert!(pos
                .commit_foreground_stickers(&db, &views, || true)
                .is_err());
            views.assets.clear();
            views.assets.push((5, Some(2), Some(view(5, 2))));
            pos.commit_foreground_stickers(&db, &views, || true)
                .unwrap();
            assert_eq!(db.file_refcount(USER, "", 105).unwrap(), 0);
            db.clear_principal(USER).unwrap();
            assert_eq!(count(&sql, "sticker_clocks_v1"), 0);
        }
        client.close().await;
        host.close().await;
    }
}
