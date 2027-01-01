//! Returning gateway verifies both method and exact request bytes.
use super::*;
use own_dialog_tests::{connected, deny, fail_checkpoint, Gateway};
use p::update::Change;
use rusqlite::Connection;
use syntra_core::proto::{rpc_result::Outcome, RpcError};
use tinkle_sdk_schema::methods::stickersservice as rpc;

const USER: &str = "user:42";

pub(super) fn empty_library(method: &str, payload: &[u8]) -> Option<Vec<u8>> {
    if method == rpc::GET_OWNED_PACKS {
        assert_eq!(
            payload,
            p::GetOwnedPacksRequest {
                limit: 50,
                ..Default::default()
            }
            .encode_to_vec()
        );
        return Some(Vec::new());
    }
    if method == rpc::GET_ARCHIVED_PACKS {
        assert_eq!(
            payload,
            p::GetArchivedPacksRequest {
                limit: 50,
                ..Default::default()
            }
            .encode_to_vec()
        );
        return Some(Vec::new());
    }
    // The protected foreground fixture also serves `detail()` above an
    // otherwise empty library. Accept only its deduplicated exact request.
    if method == rpc::GET_STICKER_ASSETS {
        let assets = vec![view(2, 1), view(8, 1)];
        let request = p::GetStickerAssetsRequest {
            references: assets
                .iter()
                .map(|v| p::AssetReference {
                    asset_id: v.id,
                    asset_version: v.asset_version,
                })
                .collect(),
            ..Default::default()
        };
        return (payload == request.encode_to_vec())
            .then(|| p::GetStickerAssetsResponse { assets }.encode_to_vec());
    }
    (payload.is_empty()
        && matches!(
            method,
            rpc::GET_INSTALLED_PACKS | rpc::GET_RECENT_STICKERS | rpc::GET_FAVORITE_STICKERS
        ))
    .then(Vec::new)
}

#[path = "stickers_tests/catalog.rs"]
mod catalog;
#[path = "stickers_tests/commands.rs"]
mod commands;
#[path = "stickers_tests/foreground.rs"]
mod foreground;

async fn start(db: &Arc<Storage>) -> (Client, Client, Pass, Gateway) {
    let (client, server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        id: 41,
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
    };
    pass.begin(db).unwrap();
    if reader.position(&pass).await.unwrap().checkpoint().is_none() {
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

fn hint(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

fn pack() -> p::Update {
    hint(Change::StickerPackChanged(p::StickerPackChanged {
        pack_id: 9,
        pack_revision: Some(7),
    }))
}

fn asset(version: Option<u64>) -> p::Update {
    hint(Change::StickerAssetChanged(p::StickerAssetChanged {
        asset_id: 5,
        asset_version: version,
    }))
}

fn recent() -> p::Update {
    hint(Change::RecentStickersChanged(Default::default()))
}

fn favorite() -> p::Update {
    hint(Change::FavoriteStickersChanged(Default::default()))
}

pub(super) fn view(id: i64, version: u64) -> p::StickerView {
    p::StickerView {
        id,
        kind: if id == 5 { 2 } else { 1 },
        owner_id: 71,
        file_id: id + if version == 1 { 10 } else { 20 },
        fallback_text: if id == 5 { "!".into() } else { String::new() },
        asset_version: version,
        ..Default::default()
    }
}

pub(super) fn preview(id: i64, cover: p::StickerView) -> p::InstalledPackEntry {
    p::InstalledPackEntry {
        pack: Some(p::StickerPackPreview {
            id,
            name: format!("Pack {id}"),
            short_name: format!("icons{id}"),
            sticker_count: if id == 9 { 2 } else { 1 },
            kind: cover.kind,
            owner_id: cover.owner_id,
            published: true,
            pack_revision: 8,
            covers: vec![cover],
        }),
        installed_at: None,
    }
}

pub(super) fn detail() -> p::StickerPackDetail {
    p::StickerPackDetail {
        id: 9,
        name: "Pack 9".into(),
        short_name: "icons9".into(),
        sticker_count: 2,
        stickers: vec![view(8, 1), view(2, 1)],
        is_installed: true,
        kind: 1,
        owner_id: 71,
        published: true,
        pack_revision: 8,
    }
}

fn exact() -> p::GetStickerAssetsRequest {
    p::GetStickerAssetsRequest {
        references: vec![p::AssetReference {
            asset_id: 5,
            asset_version: 1,
        }],
        ..Default::default()
    }
}

fn payload(message: impl Message) -> Outcome {
    Outcome::Payload(message.encode_to_vec())
}

fn message() -> p::Update {
    hint(Change::MessageAdded(p::MessageAdded {
        message: Some(p::Message {
            target: Some(parse_target_key("target:user:7").unwrap()),
            message_id: 11,
            from_id: 7,
            body_revision: Some(1),
            accept_seq: Some(2),
            message: "!".into(),
            entities: vec![p::Entity {
                r#type: 16,
                length: 1,
                custom_emoji_id: 5,
                asset_version: Some(1),
                fallback_text: Some("!".into()),
                ..Default::default()
            }],
            ..Default::default()
        }),
    }))
}

fn count(sql: &Connection, table: &str) -> i64 {
    sql.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

fn items(sql: &Connection, lane: &str) -> Vec<(i64, u64)> {
    sql.prepare(
        "SELECT asset_id,version FROM sticker_items_v1 JOIN recipient_updates_v1 USING(principal,deployment)
         WHERE principal='user:42' AND lane=? ORDER BY ordinal",
    ).unwrap().query_map([lane], |r| Ok((r.get(0)?,u64::from_be_bytes(r.get(1)?))))
        .unwrap().collect::<Result<_,_>>().unwrap()
}

#[tokio::test]
async fn ordered_catalog_reopens_and_withdraws_without_losing_message_pin() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalog");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    {
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let installed = hint(Change::InstalledPacksChanged(p::InstalledPacksChanged {
            kind: 2,
        }));
        let changes = vec![
            installed,
            pack(),
            asset(None),
            asset(Some(1)),
            asset(Some(1)),
            recent(),
            recent(),
            favorite(),
            message(),
        ];
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"saved", changes).await;
            server
                .request(
                    rpc::GET_INSTALLED_PACKS,
                    p::GetInstalledPacksRequest { kind: 0 },
                )
                .await
                .send(payload(p::GetInstalledPacksResponse {
                    packs: vec![preview(17, view(5, 1)), preview(9, view(8, 1))],
                }))
                .unwrap();
            server
                .request(rpc::GET_PACK, p::GetPackRequest { pack_id: 9 })
                .await
                .send(payload(p::GetPackResponse {
                    pack: Some(detail()),
                }))
                .unwrap();
            let heads = p::GetStickerAssetsRequest {
                asset_ids: vec![5],
                ..Default::default()
            };
            for (request, version) in [(heads, u64::MAX), (exact(), 1)] {
                server
                    .request(rpc::GET_STICKER_ASSETS, request)
                    .await
                    .send(payload(p::GetStickerAssetsResponse {
                        assets: vec![view(5, version)],
                    }))
                    .unwrap();
            }
            server
                .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
                .await
                .send(payload(p::GetRecentStickersResponse {
                    stickers: vec![view(2, 1), view(8, 1)],
                }))
                .unwrap();
            server
                .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
                .await
                .send(payload(p::GetFavoriteStickersResponse {
                    stickers: vec![view(8, 1), view(2, 1)],
                }))
                .unwrap();
        });
        assert!(matches!(step, Ok(Step::Rescan)));
        server.close(client).await;
    }
    let db = open();
    let sql = Connection::open(&path).unwrap();
    let (client, reader, pass, mut server) = start(&db).await;
    let saved = reader.position(&pass).await.unwrap();
    assert_eq!(saved.sticker_pack(&db, 9).unwrap(), Some(detail()));
    assert_eq!(
        saved.sticker_asset(&db, 5, None).unwrap(),
        Some(view(5, u64::MAX))
    );
    assert_eq!(
        saved.sticker_asset(&db, 5, Some(1)).unwrap(),
        Some(view(5, 1))
    );
    assert!(saved
        .sticker_asset(&db, 5, Some(u64::MAX))
        .unwrap()
        .is_none());
    assert_eq!(
        saved.recent_stickers(&db).unwrap(),
        Some(vec![view(2, 1), view(8, 1)])
    );
    assert_eq!(
        saved.favorite_stickers(&db).unwrap(),
        Some(vec![view(8, 1), view(2, 1)])
    );
    assert_eq!(
        count(
            &sql,
            "sticker_packs_v1 WHERE (ordinal,kind,pack_id) IN ((0,2,17),(1,1,9))"
        ),
        2
    );
    assert_eq!(items(&sql, "member"), [(8, 1), (2, 1)]);
    assert_eq!(items(&sql, "head"), [(5, u64::MAX)]);
    assert_eq!(items(&sql, "exact"), [(5, 1)]);
    assert_eq!(items(&sql, "recent"), [(2, 1), (8, 1)]);
    assert_eq!(items(&sql, "favorite"), [(8, 1), (2, 1)]);
    let pin = || {
        sql.query_row("SELECT proto FROM messages WHERE message_id=11", [], |r| {
            r.get::<_, Vec<u8>>(0)
        })
        .unwrap()
    };
    let before = pin();
    let entity = p::Message::decode(&*before).unwrap().entities.remove(0);
    assert_eq!((entity.custom_emoji_id, entity.asset_version), (5, Some(1)));
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server
            .page(b"saved", b"next", vec![pack(), asset(Some(1)), favorite()])
            .await;
        server
            .request(rpc::GET_PACK, p::GetPackRequest { pack_id: 9 })
            .await
            .send(Outcome::Error(RpcError {
                code: crate::ErrorCode::NotFound as i32,
                message: String::new(),
            }))
            .unwrap();
        server
            .request(rpc::GET_STICKER_ASSETS, exact())
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
        server
            .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
    });
    assert!(step.is_ok());
    assert!(saved.sticker_pack(&db, 9).is_err());
    let next = reader.position(&pass).await.unwrap();
    assert!(next.sticker_pack(&db, 9).unwrap().is_none());
    assert!(next.sticker_asset(&db, 5, Some(1)).unwrap().is_none());
    assert_eq!(next.favorite_stickers(&db).unwrap(), Some(vec![]));
    assert_eq!(count(&sql, "sticker_packs_v1"), 0);
    for lane in ["member", "cover", "exact", "favorite"] {
        assert!(items(&sql, lane).is_empty());
    }
    assert_eq!(items(&sql, "head"), [(5, u64::MAX)]);
    assert_eq!(items(&sql, "recent"), [(2, 1), (8, 1)]);
    let scoped = p::GetStickerAssetsRequest {
        message_reference: Some(p::MessageFileReference {
            target: Some(parse_target_key("target:user:7").unwrap()),
            message_id: 11,
        }),
        ..exact()
    };
    let stickers = reader.stickers();
    let (reply, ()) = tokio::join!(stickers.get_sticker_assets(scoped.clone()), async {
        server
            .request(rpc::GET_STICKER_ASSETS, scoped.clone())
            .await
            .send(payload(p::GetStickerAssetsResponse {
                assets: vec![view(5, 1)],
            }))
            .unwrap();
    });
    assert_eq!(reply.unwrap().assets, [view(5, 1)]);
    assert!(next.sticker_asset(&db, 5, Some(1)).unwrap().is_none());
    assert_eq!(pin(), before);
    for table in ["files", "entity_files", "message_files", "checkpoints"] {
        assert_eq!(count(&sql, table), 0);
    }
    server.reset(&reader, &pass).await;
    assert_eq!(count(&sql, "sticker_lists_v1"), 0);
    assert_eq!(count(&sql, "sticker_items_v1"), 0);
    assert_eq!(count(&sql, "sticker_media_v1"), 0);
    assert!(next.favorite_stickers(&db).is_err());
    let (reply, ()) = tokio::join!(stickers.get_sticker_assets(scoped.clone()), async {
        server
            .request(rpc::GET_STICKER_ASSETS, scoped)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
    });
    assert!(reply.unwrap().assets.is_empty());
    assert_eq!(count(&sql, "sticker_items_v1"), 0);
    server.close(client).await;
}

#[tokio::test]
async fn mixed_rollback_bad_pin_and_denial_keep_prior_position() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = Connection::open(path).unwrap();
    fail_checkpoint(&sql);
    for version in [2, 1] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(b"cut", b"next", vec![message(), asset(Some(1))])
                .await;
            server
                .request(rpc::GET_STICKER_ASSETS, exact())
                .await
                .send(payload(p::GetStickerAssetsResponse {
                    assets: vec![view(5, version)],
                }))
                .unwrap();
        });
        if version == 1 {
            assert!(matches!(step, Err(TinkleError::CursorStore(_))));
        } else {
            assert!(matches!(step, Err(TinkleError::Codec(_))));
        }
        assert_eq!(count(&sql, "messages"), 0);
        assert!(!sql.table_exists(None, "sticker_items_v1").unwrap());
    }
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"next", vec![message(), recent(), favorite()])
            .await;
        server
            .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
            .await
            .send(payload(p::GetRecentStickersResponse {
                stickers: vec![view(2, 1)],
            }))
            .unwrap();
        deny(
            server
                .request(rpc::GET_FAVORITE_STICKERS, p::GetFavoriteStickersRequest {})
                .await,
        );
    });
    assert!(step.is_err());
    assert_eq!(
        count(&sql, "recipient_updates_v1 WHERE checkpoint=X'637574'"),
        1
    );
    assert_eq!(count(&sql, "messages"), 0);
    assert!(!sql.table_exists(None, "sticker_items_v1").unwrap());
    server.close(client).await;
}

#[tokio::test]
async fn stale_pack_foreign_draft_and_replaced_pass_cannot_advance() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let mut replacement = pass.clone();
    replacement.id += 1;
    for case in 0..4 {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", vec![pack()]).await;
            let held = server
                .request(rpc::GET_PACK, p::GetPackRequest { pack_id: 9 })
                .await;
            let mut v = detail();
            match case {
                0 => v.pack_revision = 6,
                1 => v.published = false,
                2 => v.stickers[0].owner_id = 42,
                _ => replacement.begin(&db).unwrap(),
            }
            held.send(payload(p::GetPackResponse { pack: Some(v) }))
                .unwrap();
        });
        assert!(step.is_err());
    }
    assert_eq!(
        reader.position(&replacement).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    server.close(client).await;
}

#[tokio::test]
async fn invalid_selectors_and_unknown_siblings_block_before_reads() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    for bad in [
        hint(Change::InstalledPacksChanged(p::InstalledPacksChanged {
            kind: 3,
        })),
        hint(Change::StickerPackChanged(p::StickerPackChanged {
            pack_id: 9,
            pack_revision: Some(0),
        })),
        asset(Some(0)),
        p::Update::default(),
    ] {
        let (result, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", vec![recent(), bad])
        );
        assert!(result.is_err());
    }
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    server.close(client).await;
}

#[tokio::test]
async fn held_recent_cannot_repopulate_after_wipe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wipe");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = Connection::open(path).unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![recent()]).await;
        let held = server
            .request(rpc::GET_RECENT_STICKERS, p::GetRecentStickersRequest {})
            .await;
        db.clear_principal(USER).unwrap();
        let _ = held.send(payload(p::GetRecentStickersResponse {
            stickers: vec![view(8, 1)],
        }));
    });
    assert!(step.is_err());
    assert_eq!(count(&sql, "recipient_updates_v1"), 0);
    assert!(!sql.table_exists(None, "sticker_items_v1").unwrap());
    server.close(client).await;
}
