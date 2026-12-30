use super::*;

fn installed() -> p::Update {
    hint(Change::InstalledPacksChanged(Default::default()))
}

fn order(reverse: bool) -> p::GetInstalledPacksResponse {
    let mut packs = vec![preview(17, view(5, 1)), preview(9, view(8, 1))];
    if reverse {
        packs.reverse();
    }
    p::GetInstalledPacksResponse { packs }
}

#[tokio::test]
async fn library_observes_only_committed_members_withdrawal_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("library");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    let observer = client.subscribe_chat_revisions(42).await.unwrap();
    let first = observer.next().await.unwrap().unwrap();
    let cold = client.local_sticker_library().await.unwrap();
    assert_eq!(cold.revision, first.revision);
    assert!(cold.installed.is_none() && cold.recent.is_none() && cold.favorites.is_none());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(
                b"cut",
                b"private",
                vec![installed(), pack(), recent(), favorite()],
            )
            .await;
        server
            .request(
                rpc::GET_INSTALLED_PACKS,
                p::GetInstalledPacksRequest { kind: 0 },
            )
            .await
            .send(payload(order(false)))
            .unwrap();
        server
            .request(rpc::GET_PACK, p::GetPackRequest { pack_id: 9 })
            .await
            .send(payload(p::GetPackResponse {
                pack: Some(detail()),
            }))
            .unwrap();
        server
            .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
            .await
            .send(payload(p::GetRecentStickersResponse {
                stickers: vec![view(5, u64::MAX), view(6, u64::MAX)],
            }))
            .unwrap();
        let held = server
            .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
            .await;
        assert_eq!(cold, client.local_sticker_library().await.unwrap());
        held.send(Outcome::Payload(vec![])).unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    let saved = client.local_sticker_library().await.unwrap();
    assert_eq!(
        timeout(PAGE_TIME, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .revision,
        saved.revision
    );
    assert!(saved.revision > first.revision);
    let packs = saved.installed.as_ref().unwrap();
    assert_eq!(
        packs.iter().map(|p| (p.id, p.kind)).collect::<Vec<_>>(),
        [(17, 2), (9, 1)]
    );
    assert!(packs[0].stickers.is_none());
    assert_eq!(
        packs[1]
            .stickers
            .as_ref()
            .unwrap()
            .iter()
            .map(|v| v.id)
            .collect::<Vec<_>>(),
        [8, 2]
    );
    assert_eq!(saved.recent.as_ref().unwrap().len(), 1);
    let item = &saved.recent.as_ref().unwrap()[0];
    assert_eq!(
        (item.id, item.version, item.file, item.emoji.as_str()),
        (6, u64::MAX, 26, "")
    );
    assert_eq!(saved.favorites.as_deref(), Some(&[][..]));
    observer.stop();
    server.close(client).await;
    drop((observer, reader, db));

    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    assert_eq!(saved, client.local_sticker_library().await.unwrap());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"private", b"denied", vec![recent()]).await;
        deny(
            server
                .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
                .await,
        );
    });
    assert!(step.is_err());
    assert!(client.local_sticker_library().await.is_err());
    server.close(client).await;
    drop((reader, db));
    let db = open();
    let (client, reader, pass, server) = start(&db).await;
    let withdrawn = client.local_sticker_library().await.unwrap();
    assert!(withdrawn.revision > saved.revision && withdrawn.recent.is_none());
    assert!(withdrawn.installed.is_none() && withdrawn.favorites.is_none());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"private".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn populated_catalog_denial_withdraws_before_reopen_at_the_same_position() {
    let dir = tempfile::tempdir().unwrap();
    for (index, (denied, hint)) in [
        (rpc::GET_INSTALLED_PACKS, installed()),
        (rpc::GET_PACK, pack()),
        (rpc::GET_STICKER_ASSETS, asset(None)),
        (rpc::GET_STICKER_ASSETS, asset(Some(1))),
        (rpc::GET_RECENT_STICKERS, recent()),
        (rpc::GET_FAVORITE_STICKERS, favorite()),
    ]
    .into_iter()
    .enumerate()
    {
        let path = dir.path().join(index.to_string());
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(
                    b"cut",
                    b"visible",
                    vec![
                        installed(),
                        pack(),
                        asset(None),
                        asset(Some(1)),
                        recent(),
                        favorite(),
                    ],
                )
                .await;
            server
                .request(
                    rpc::GET_INSTALLED_PACKS,
                    p::GetInstalledPacksRequest { kind: 0 },
                )
                .await
                .send(payload(order(false)))
                .unwrap();
            server
                .request(rpc::GET_PACK, p::GetPackRequest { pack_id: 9 })
                .await
                .send(payload(p::GetPackResponse {
                    pack: Some(detail()),
                }))
                .unwrap();
            for request in [
                p::GetStickerAssetsRequest {
                    asset_ids: vec![5],
                    ..Default::default()
                },
                exact(),
            ] {
                server
                    .request(rpc::GET_STICKER_ASSETS, request)
                    .await
                    .send(payload(p::GetStickerAssetsResponse {
                        assets: vec![view(5, 1)],
                    }))
                    .unwrap();
            }
            server
                .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
                .await
                .send(payload(p::GetRecentStickersResponse {
                    stickers: vec![view(2, 1)],
                }))
                .unwrap();
            server
                .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
                .await
                .send(payload(p::GetFavoriteStickersResponse {
                    stickers: vec![view(8, 1)],
                }))
                .unwrap();
        });
        assert!(matches!(step, Ok(Step::Done)));
        let original = reader.position(&pass).await.unwrap();
        let known = client.local_sticker_library().await.unwrap();
        assert_eq!(known.installed.unwrap().len(), 2);
        assert_eq!(known.recent.unwrap()[0].id, 2);
        assert_eq!(known.favorites.unwrap()[0].id, 8);
        assert!(original.sticker_asset(&db, 5, Some(1)).unwrap().is_some());
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"visible", b"denied", vec![hint]).await;
            let (request, reply) = server.next().await;
            assert_eq!(request.method, denied);
            deny(reply);
        });
        assert!(step.is_err());
        assert!(original.sticker_asset(&db, 5, Some(1)).is_err());
        server.close(client).await;
        drop((reader, db));
        let db = open();
        let (client, reader, pass, server) = start(&db).await;
        let fresh = reader.position(&pass).await.unwrap();
        assert_eq!(fresh.checkpoint(), Some(b"visible".as_slice()));
        let hidden = client.local_sticker_library().await.unwrap();
        assert!(hidden.revision > known.revision);
        assert!(
            hidden.installed.is_none() && hidden.recent.is_none() && hidden.favorites.is_none()
        );
        assert!(fresh.sticker_pack(&db, 9).unwrap().is_none());
        assert!(fresh.sticker_asset(&db, 5, Some(1)).unwrap().is_none());
        assert!(fresh.sticker_asset(&db, 5, None).unwrap().is_none());
        server.close(client).await;
    }
}

#[tokio::test]
async fn private_catalog_denial_at_each_reader_is_not_an_empty_disclosure() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    for change in [
        installed(),
        pack(),
        asset(None),
        asset(Some(1)),
        recent(),
        favorite(),
    ] {
        let (client, reader, pass, mut server) = start(&db).await;
        let before = reader.position(&pass).await.unwrap();
        assert_eq!(before.checkpoint(), Some(&b"cut"[..]));
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"blocked", vec![change.clone()]).await;
            let held = match change.change.unwrap() {
                Change::InstalledPacksChanged(_) => {
                    server
                        .request(
                            rpc::GET_INSTALLED_PACKS,
                            p::GetInstalledPacksRequest { kind: 0 },
                        )
                        .await
                }
                Change::StickerPackChanged(_) => {
                    server
                        .request(rpc::GET_PACK, p::GetPackRequest { pack_id: 9 })
                        .await
                }
                Change::StickerAssetChanged(x) => {
                    server
                        .request(
                            rpc::GET_STICKER_ASSETS,
                            if x.asset_version.is_some() {
                                exact()
                            } else {
                                p::GetStickerAssetsRequest {
                                    asset_ids: vec![5],
                                    ..Default::default()
                                }
                            },
                        )
                        .await
                }
                Change::RecentStickersChanged(_) => {
                    server
                        .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
                        .await
                }
                Change::FavoriteStickersChanged(_) => {
                    server
                        .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
                        .await
                }
                _ => unreachable!(),
            };
            deny(held);
        });
        assert!(step.is_err());
        assert!(client.session_state.denied());
        assert!(before.installed_sticker_packs(&db).unwrap().is_none());
        assert!(before.sticker_pack(&db, 9).unwrap().is_none());
        assert!(before.recent_stickers(&db).unwrap().is_none());
        assert!(before.favorite_stickers(&db).unwrap().is_none());
        assert!(before.sticker_asset(&db, 5, Some(1)).unwrap().is_none());
        assert!(before.sticker_asset(&db, 5, None).unwrap().is_none());
        server.close(client).await;
    }
    let (client, reader, pass, mut server) = start(&db).await;
    let mut draft = detail();
    draft.owner_id = 42;
    draft.published = false;
    draft.is_installed = false;
    for member in &mut draft.stickers {
        member.owner_id = 42;
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![pack(), recent()]).await;
        server
            .request(rpc::GET_PACK, p::GetPackRequest { pack_id: 9 })
            .await
            .send(payload(p::GetPackResponse {
                pack: Some(draft.clone()),
            }))
            .unwrap();
        server
            .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    let saved = reader.position(&pass).await.unwrap();
    assert_eq!(saved.sticker_pack(&db, 9).unwrap(), Some(draft));
    assert_eq!(saved.recent_stickers(&db).unwrap(), Some(vec![]));
    assert!(saved.favorite_stickers(&db).unwrap().is_none());
    assert!(saved.installed_sticker_packs(&db).unwrap().is_none());
    server.close(client).await;
}

#[tokio::test]
async fn expired_order_reply_cannot_overwrite_a_competing_order() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let (step, held) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"late", vec![installed()]).await;
        server
            .request(
                rpc::GET_INSTALLED_PACKS,
                p::GetInstalledPacksRequest { kind: 0 },
            )
            .await
    });
    assert!(step.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    // The first heartbeat falls due while the original request is held.
    // Verify its exact bytes; any automatic retry or other RPC fails here.
    server
        .request(
            crate::liveness::KEEP_ALIVE_METHOD,
            p::KeepAliveRequest { sequence: 1 },
        )
        .await
        .send(payload(p::KeepAliveResponse { sequence: 1 }))
        .unwrap();
    let (winner, retry, fresh_pass, mut fresh) = start(&db).await;
    let (step, ()) = tokio::join!(retry.update_step(&fresh_pass, true), async {
        fresh.page(b"cut", b"next", vec![installed()]).await;
        fresh
            .request(
                rpc::GET_INSTALLED_PACKS,
                p::GetInstalledPacksRequest { kind: 0 },
            )
            .await
            .send(payload(order(true)))
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    // The carrier may already have dropped the expired request's reply port.
    // Either way the delayed result cannot replace the committed order.
    let _ = held.send(payload(order(false)));
    server.close(client).await;
    let saved = retry.position(&fresh_pass).await.unwrap();
    assert_eq!(saved.checkpoint(), Some(b"next".as_slice()));
    let expected: Vec<_> = order(true)
        .packs
        .into_iter()
        .map(|x| x.pack.unwrap())
        .collect();
    assert_eq!(saved.installed_sticker_packs(&db).unwrap(), Some(expected));
    fresh.close(winner).await;
}

/// Exercise the real initial build, held last read and status publication.
#[tokio::test]
async fn supervisor_catalog_commit_is_observable_only_after_the_last_reader_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("supervisor");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    for rebuilding in [false, true] {
        let (after, next) = if rebuilding {
            (b"reset".as_slice(), b"rebuilt".as_slice())
        } else {
            (b"cut".as_slice(), b"next".as_slice())
        };
        let item = view(if rebuilding { 8 } else { 2 }, 1);
        let mut output = view(6, 1);
        output.representation_revision = Some(if rebuilding { 3 } else { 2 });
        output.thumbnail = (!rebuilding).then_some(p::Thumbnail {
            file_id: 35,
            width: 8,
            height: 8,
        });
        let reference = p::AssetReference {
            asset_id: 6,
            asset_version: 1,
        };
        let changed = hint(Change::StickerAssetRepresentationChanged(
            p::StickerAssetRepresentationChanged {
                asset: Some(reference),
                main_file_id: output.file_id,
                representation_revision: 2,
            },
        ));
        let (client, mut server) = connected(open()).await;
        let mut reader = client.own_dialog_scope(42).await.unwrap();
        reader.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
        let mgr = reader.live_mgr().await.unwrap();
        let mut status = mgr.cloud_status.subscribe();
        let sql = Connection::open(&path).unwrap();
        let mut run = Box::pin(reader.cloud_pass(&mgr, USER.into(), (0, 0)));
        let serve = async {
            if !rebuilding {
                server
                    .request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
                    .await
                    .send(payload(p::GetUpdateStateResponse {
                        state: Some(p::UpdateState {
                            checkpoint: after.into(),
                        }),
                    }))
                    .unwrap();
            }
            server
                .dialogs(None)
                .await
                .send(Outcome::Payload(vec![]))
                .unwrap();
            benefits_tests::empty_inventory(&mut server).await;
            server
                .page(after, next, vec![installed(), recent(), changed])
                .await;
            server
                .request(
                    rpc::GET_INSTALLED_PACKS,
                    p::GetInstalledPacksRequest { kind: 0 },
                )
                .await
                .send(payload(order(rebuilding)))
                .unwrap();
            server
                .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
                .await
                .send(payload(p::GetRecentStickersResponse {
                    stickers: vec![item.clone()],
                }))
                .unwrap();
            let held = server
                .request(
                    rpc::GET_STICKER_ASSETS,
                    p::GetStickerAssetsRequest {
                        references: vec![reference],
                        ..Default::default()
                    },
                )
                .await;
            assert_ne!(status.borrow().status, Status::CaughtUp);
            if rebuilding {
                assert_eq!(count(&sql, "sticker_lists_v1"), 0);
            } else {
                assert!(!sql.table_exists(None, "sticker_lists_v1").unwrap());
            }
            held.send(payload(p::GetStickerAssetsResponse {
                assets: vec![output.clone()],
            }))
            .unwrap();
            let observed = status
                .wait_for(|v| matches!(v.status, Status::CaughtUp | Status::Failed))
                .await
                .unwrap();
            assert_eq!(observed.status, Status::CaughtUp);
            let committed: Vec<u8> = sql.query_row(
                "SELECT checkpoint FROM sticker_lists_v1 JOIN recipient_updates_v1 USING(principal,deployment)
                 WHERE installed=1 AND recent=1", [], |r|r.get(0)).unwrap();
            assert_eq!(committed, next);
        };
        timeout(PAGE_TIME, async {
            tokio::select! {
                result = &mut run => panic!("premature pass exit: {result:?}"),
                _ = serve => {}
            }
        })
        .await
        .unwrap();
        drop(run);
        server.close(client).await;
        drop((reader, mgr, status, sql));
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let before = reader.position(&pass).await.unwrap();
        assert_eq!(before.sticker_asset(&db, 6, Some(1)).unwrap(), Some(output));
        assert_eq!(db.file_refcount(USER, "", 35).unwrap(), 0);
        assert_eq!(before.recent_stickers(&db).unwrap(), Some(vec![item]));
        assert_eq!(
            before.installed_sticker_packs(&db).unwrap().unwrap()[0].id,
            if rebuilding { 9 } else { 17 }
        );
        if !rebuilding {
            server.reset(&reader, &pass).await;
            assert!(before.installed_sticker_packs(&db).is_err());
            let reset = reader.position(&pass).await.unwrap();
            assert!(reset.recent_stickers(&db).unwrap().is_none());
        }
        server.close(client).await;
    }
}
