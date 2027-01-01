use super::*;
use crate::chats::{CreatedStickerPack, StickerPackKind, StickerPin};

fn owned(id: i64, version: u64) -> p::StickerView {
    p::StickerView {
        owner_id: 42,
        ..view(id, version)
    }
}

fn draft() -> p::StickerPackDetail {
    p::StickerPackDetail {
        owner_id: 42,
        is_installed: false,
        published: false,
        stickers: vec![owned(8, 1), owned(2, 1)],
        ..detail()
    }
}

async fn seed(client: &Client, db: &Storage, pass: &Pass, pack: p::StickerPackDetail) {
    let pos = client.position(pass).await.unwrap();
    let deployment = client.recipient_deployment().await.unwrap();
    let mut views = pos.sticker_refresh(db, pass, &deployment).unwrap();
    views.installed = Some(vec![preview(17, owned(5, 1)), preview(18, view(3, 1))]);
    views.packs.push((9, Some(pack)));
    for item in [owned(6, u64::MAX), owned(5, 1), view(7, 1), owned(8, 1)] {
        views.assets.push((item.id, None, Some(item)));
    }
    views.assets.push((6, Some(1), Some(owned(6, 1))));
    let applied = Applied {
        stickers: Some(Box::new(views)),
        ..Default::default()
    };
    pos.commit(
        db,
        Transition::Page {
            next: b"catalog",
            partial: false,
            applied: &applied,
        },
        || true,
    )
    .unwrap();
}

async fn exchange<T>(
    server: &mut Gateway,
    method: &str,
    request: impl Message,
    response: Outcome,
    command: impl std::future::Future<Output = Result<T, TinkleError>>,
) -> Result<T, TinkleError> {
    let (result, ()) = tokio::join!(command, async {
        server
            .request(method, request)
            .await
            .send(response)
            .unwrap();
    });
    result
}

#[tokio::test]
async fn displayed_order_refuses_partial_duplicate_stale_and_overlapping_writes() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    assert!(client.reorder_sticker_packs(0, vec![]).await.is_err());
    seed(&reader, &db, &pass, draft()).await;
    let before = client.local_sticker_library().await.unwrap();
    let revision = before.revision;
    for ids in [vec![17], vec![17, 17], vec![18, 19]] {
        assert!(client.reorder_sticker_packs(revision, ids).await.is_err());
    }
    assert!(client
        .reorder_sticker_packs(revision - 1, vec![18, 17])
        .await
        .is_err());
    assert!(client.install_sticker_pack(9, revision).await.is_err());
    assert!(client.uninstall_sticker_pack(9, revision).await.is_err());
    let (result, ()) = tokio::join!(
        client.reorder_sticker_packs(revision, vec![18, 17]),
        async {
            let held = server
                .request(
                    rpc::REORDER_PACKS,
                    p::ReorderPacksRequest {
                        pack_ids: vec![18, 17],
                    },
                )
                .await;
            assert!(client
                .reorder_sticker_packs(revision, vec![17, 18])
                .await
                .is_err());
            held.send(payload(p::ReorderPacksResponse::default()))
                .unwrap();
        }
    );
    assert!(!result.unwrap());
    assert_eq!(before, client.local_sticker_library().await.unwrap());
    assert!(exchange(
        &mut server,
        rpc::UNINSTALL_PACK,
        p::UninstallPackRequest { pack_id: 17 },
        payload(p::UninstallPackResponse {
            success: true,
            ..Default::default()
        }),
        client.uninstall_sticker_pack(17, revision)
    )
    .await
    .unwrap());
    assert!(client
        .reorder_sticker_packs(revision, vec![18, 17])
        .await
        .is_err());
    assert_eq!(before, client.local_sticker_library().await.unwrap());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"catalog".as_slice())
    );
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(
                b"catalog",
                b"removed",
                vec![hint(Change::InstalledPacksChanged(Default::default()))],
            )
            .await;
        let held = server
            .request(
                rpc::GET_INSTALLED_PACKS,
                p::GetInstalledPacksRequest { kind: 0 },
            )
            .await;
        assert_eq!(before, client.local_sticker_library().await.unwrap());
        held.send(payload(p::GetInstalledPacksResponse {
            packs: vec![preview(18, view(3, 1))],
        }))
        .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    let after = client.local_sticker_library().await.unwrap();
    assert!(after.revision > revision);
    assert_eq!(
        after
            .installed
            .unwrap()
            .iter()
            .map(|p| p.id)
            .collect::<Vec<_>>(),
        [18]
    );
    server.close(client).await;
}

#[tokio::test]
async fn draft_creation_handles_conflict_and_exact_identity_without_replay() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, _, _, mut server) = start(&db).await;
    let create =
        || client.create_sticker_pack(StickerPackKind::CustomEmoji, "🌊".into(), "waves".into());
    let request = p::CreatePackRequest {
        kind: 2,
        name: "🌊".into(),
        short_name: "waves".into(),
    };
    let conflict = Outcome::Error(RpcError {
        code: crate::ErrorCode::AlreadyExists as i32,
        message: "private".into(),
    });
    let error = exchange(
        &mut server,
        rpc::CREATE_PACK,
        request.clone(),
        conflict,
        create(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), crate::ErrorCode::AlreadyExists);
    let response = p::CreatePackResponse {
        pack: Some(p::StickerPackDetail {
            id: i64::MAX,
            kind: 2,
            name: "🌊".into(),
            short_name: "waves".into(),
            owner_id: 42,
            pack_revision: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        exchange(
            &mut server,
            rpc::CREATE_PACK,
            request,
            payload(response),
            create()
        )
        .await
        .unwrap(),
        CreatedStickerPack {
            id: i64::MAX,
            revision: 1
        }
    );
    assert!(client
        .local_sticker_library()
        .await
        .unwrap()
        .installed
        .is_none());
    server.close(client).await;
}

#[tokio::test]
async fn draft_edits_require_matching_disclosures_and_preserve_pins() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    seed(&reader, &db, &pass, draft()).await;
    let pin = |id, version| StickerPin { id, version };
    assert!(client.delete_sticker_pack(9, 7).await.is_err());
    assert!(client
        .remove_sticker_from_pack(9, 8, pin(8, 2))
        .await
        .is_err());
    for p in [pin(7, 1), pin(5, 1), pin(8, 2), pin(6, 2)] {
        assert!(client.add_sticker_to_pack(9, 8, p).await.is_err());
    }
    for pins in [
        vec![pin(8, 1)],
        vec![pin(8, 1), pin(8, 1)],
        vec![pin(2, 1), pin(8, 2)],
    ] {
        assert!(client.reorder_pack_stickers(9, 8, pins).await.is_err());
    }
    for (id, version) in [(8, 1), (7, 1), (6, 1)] {
        assert!(client.delete_sticker_asset(id, version).await.is_err());
    }
    let mut after = draft();
    after.pack_revision += 1;
    after.sticker_count += 1;
    after.stickers.push(owned(6, 1));
    let response = p::AddPackAssetResponse {
        pack: Some(after),
        ..Default::default()
    };
    assert!(exchange(
        &mut server,
        rpc::ADD_PACK_ASSET,
        p::AddPackAssetRequest {
            pack_id: 9,
            expected_revision: 8,
            asset_id: 6,
            asset_version: 1
        },
        payload(response),
        client.add_sticker_to_pack(9, 8, pin(6, 1))
    )
    .await
    .unwrap());
    assert_eq!(
        reader
            .position(&pass)
            .await
            .unwrap()
            .sticker_pack(&db, 9)
            .unwrap(),
        Some(draft())
    );
    server.close(client).await;
}

#[tokio::test]
async fn published_pack_rejects_edits_and_allows_only_revision_bound_withdrawal() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    seed(
        &reader,
        &db,
        &pass,
        p::StickerPackDetail {
            published: true,
            ..draft()
        },
    )
    .await;
    assert!(client
        .rename_sticker_pack(9, 8, "New".into(), "other".into())
        .await
        .is_err());
    assert!(client.delete_sticker_pack(9, 8).await.is_err());
    assert!(client.unpublish_sticker_pack(9, 7).await.is_err());
    let response = p::UnpublishPackResponse {
        pack: Some(p::StickerPackDetail {
            pack_revision: 9,
            ..draft()
        }),
        ..Default::default()
    };
    assert!(exchange(
        &mut server,
        rpc::UNPUBLISH_PACK,
        p::UnpublishPackRequest {
            pack_id: 9,
            expected_revision: 8
        },
        payload(response),
        client.unpublish_sticker_pack(9, 8)
    )
    .await
    .unwrap());
    server.close(client).await;
}

#[tokio::test]
async fn catalog_intents_send_only_the_displayed_values_once() {
    for method in [
        rpc::INSTALL_PACK,
        rpc::REORDER_PACKS,
        rpc::CLEAR_RECENT_STICKERS,
        rpc::TOGGLE_FAVORITE_STICKER,
        rpc::UPDATE_PACK,
        rpc::DELETE_PACK,
        rpc::REMOVE_PACK_ASSET,
        rpc::REORDER_PACK_ASSETS,
        rpc::PUBLISH_PACK,
        rpc::DELETE_STICKER_ASSET,
    ] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, reader, pass, mut server) = start(&db).await;
        let mut pack = draft();
        pack.published = method == rpc::INSTALL_PACK;
        seed(&reader, &db, &pass, pack.clone()).await;
        let before = client.local_sticker_library().await.unwrap();
        let revision = before.revision;
        let pin = |id| StickerPin { id, version: 1 };
        let result = match method {
            rpc::INSTALL_PACK => {
                exchange(
                    &mut server,
                    method,
                    p::InstallPackRequest { pack_id: 9 },
                    payload(p::InstallPackResponse {
                        success: true,
                        ..Default::default()
                    }),
                    client.install_sticker_pack(9, revision),
                )
                .await
            }
            rpc::REORDER_PACKS => {
                exchange(
                    &mut server,
                    method,
                    p::ReorderPacksRequest {
                        pack_ids: vec![18, 17],
                    },
                    payload(p::ReorderPacksResponse {
                        success: true,
                        ..Default::default()
                    }),
                    client.reorder_sticker_packs(revision, vec![18, 17]),
                )
                .await
            }
            rpc::CLEAR_RECENT_STICKERS => {
                exchange(
                    &mut server,
                    method,
                    p::ClearRecentStickersRequest {},
                    payload(p::ClearRecentStickersResponse {
                        success: true,
                        ..Default::default()
                    }),
                    client.clear_recent_stickers(),
                )
                .await
            }
            rpc::TOGGLE_FAVORITE_STICKER => {
                exchange(
                    &mut server,
                    method,
                    p::ToggleFavoriteStickerRequest {
                        sticker_id: 6,
                        is_favorite: false,
                    },
                    payload(p::ToggleFavoriteStickerResponse {
                        success: true,
                        is_favorited: false,
                        ..Default::default()
                    }),
                    client.set_sticker_favorite(6, false),
                )
                .await
            }
            rpc::UPDATE_PACK => {
                exchange(
                    &mut server,
                    method,
                    p::UpdatePackRequest {
                        pack_id: 9,
                        expected_revision: 8,
                        name: Some(pack.name.clone()),
                        short_name: Some(pack.short_name.clone()),
                    },
                    payload(p::UpdatePackResponse {
                        pack: Some(pack.clone()),
                        ..Default::default()
                    }),
                    client.rename_sticker_pack(9, 8, pack.name, pack.short_name),
                )
                .await
            }
            rpc::DELETE_PACK => {
                exchange(
                    &mut server,
                    method,
                    p::DeletePackRequest {
                        pack_id: 9,
                        expected_revision: 8,
                    },
                    payload(p::DeletePackResponse {
                        deleted: true,
                        ..Default::default()
                    }),
                    client.delete_sticker_pack(9, 8),
                )
                .await
            }
            rpc::REMOVE_PACK_ASSET => {
                pack.stickers.pop();
                pack.sticker_count = 1;
                pack.pack_revision = 9;
                exchange(
                    &mut server,
                    method,
                    p::RemovePackAssetRequest {
                        pack_id: 9,
                        expected_revision: 8,
                        asset_id: 2,
                    },
                    payload(p::RemovePackAssetResponse {
                        pack: Some(pack),
                        ..Default::default()
                    }),
                    client.remove_sticker_from_pack(9, 8, pin(2)),
                )
                .await
            }
            rpc::REORDER_PACK_ASSETS => {
                pack.stickers.reverse();
                pack.pack_revision = 9;
                exchange(
                    &mut server,
                    method,
                    p::ReorderPackAssetsRequest {
                        pack_id: 9,
                        expected_revision: 8,
                        asset_ids: vec![2, 8],
                    },
                    payload(p::ReorderPackAssetsResponse {
                        pack: Some(pack),
                        ..Default::default()
                    }),
                    client.reorder_pack_stickers(9, 8, vec![pin(2), pin(8)]),
                )
                .await
            }
            rpc::PUBLISH_PACK => {
                pack.published = true;
                pack.pack_revision = 9;
                exchange(
                    &mut server,
                    method,
                    p::PublishPackRequest {
                        pack_id: 9,
                        expected_revision: 8,
                    },
                    payload(p::PublishPackResponse {
                        pack: Some(pack),
                        ..Default::default()
                    }),
                    client.publish_sticker_pack(9, 8),
                )
                .await
            }
            rpc::DELETE_STICKER_ASSET => {
                exchange(
                    &mut server,
                    method,
                    p::DeleteStickerAssetRequest {
                        asset_id: 6,
                        expected_version: u64::MAX,
                    },
                    payload(p::DeleteStickerAssetResponse {
                        deleted: true,
                        ..Default::default()
                    }),
                    client.delete_sticker_asset(6, u64::MAX),
                )
                .await
            }
            _ => unreachable!(),
        };
        assert!(result.unwrap(), "{method}");
        assert_eq!(before, client.local_sticker_library().await.unwrap());
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(b"catalog".as_slice())
        );
        server.close(client).await;
    }
}

#[tokio::test]
async fn interrupted_create_marks_the_catalog_for_reads_not_replay() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let generation = reader.bound_transfer_generation().unwrap();
    let before = generation.sticker_catalog.load(Ordering::SeqCst);
    let mut attempt = Box::pin(client.create_sticker_pack(
        StickerPackKind::Sticker,
        "Waves".into(),
        "waves".into(),
    ));
    let held = tokio::select! {
        result = &mut attempt => panic!("unexpected early result {result:?}"),
        held = server.request(rpc::CREATE_PACK,p::CreatePackRequest{kind:1,name:"Waves".into(),short_name:"waves".into()}) => held,
    };
    drop(attempt);
    assert!(generation.sticker_catalog.load(Ordering::SeqCst) > before);
    let _ = held.send(Outcome::Payload(vec![]));
    assert!(client
        .local_sticker_library()
        .await
        .unwrap()
        .installed
        .is_none());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn empty_publication_and_full_pack_append_are_refused_locally() {
    for count in [0, 100] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, reader, pass, server) = start(&db).await;
        let mut pack = draft();
        pack.stickers = (100..100 + count).map(|id| owned(id, 1)).collect();
        pack.sticker_count = count as i32;
        seed(&reader, &db, &pass, pack).await;
        if count == 0 {
            assert!(client.publish_sticker_pack(9, 8).await.is_err());
        } else {
            assert!(client
                .add_sticker_to_pack(9, 8, StickerPin { id: 6, version: 1 })
                .await
                .is_err());
        }
        server.close(client).await;
    }
}
