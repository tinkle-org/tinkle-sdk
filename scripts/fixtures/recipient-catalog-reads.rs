mod catalog_reads {
    use super::*;
    use rpc::stickersservice as s;

    pub(super) fn changes() -> Vec<Change> {
        [36, 37, 38, 39, 40, 47]
            .into_iter()
            .map(crate::client::cloud::fixture_change)
            .collect()
    }

    // Discovery sees only the pack member before the page. The two exact
    // versions must come from the asset and representation reads respectively.
    fn member() -> p::StickerView {
        p::StickerView {
            id: 12,
            asset_version: 1,
            file_id: 13,
            kind: 1,
            owner_id: OWNER,
            ..Default::default()
        }
    }

    fn assets(bytes: &[u8]) -> Vec<u8> {
        let old = p::StickerView {
            id: 9,
            asset_version: 2,
            file_id: 11,
            ..member()
        };
        let current = p::StickerView {
            id: 9,
            asset_version: 3,
            file_id: 10,
            representation_revision: Some(2),
            thumbnail: Some(p::Thumbnail {
                file_id: 14,
                width: 8,
                height: 8,
            }),
            ..member()
        };
        // Single selectors and the sorted, deduplicated foreground recheck.
        for assets in [
            vec![member()],
            vec![old.clone()],
            vec![current.clone()],
            vec![old, current, member()],
        ] {
            let query = p::GetStickerAssetsRequest {
                references: assets
                    .iter()
                    .map(|v| p::AssetReference {
                        asset_id: v.id,
                        asset_version: v.asset_version,
                    })
                    .collect(),
                ..Default::default()
            };
            if bytes == query.encode_to_vec() {
                return p::GetStickerAssetsResponse { assets }.encode_to_vec();
            }
        }
        panic!("unexpected sticker asset selector")
    }

    pub(super) fn answer(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
        let preview = || p::StickerPackPreview {
            id: 8,
            name: "Pack 8".into(),
            short_name: "icons8".into(),
            sticker_count: 1,
            kind: 1,
            owner_id: OWNER,
            published: true,
            pack_revision: 2,
            covers: vec![member()],
        };
        Some(match method {
            s::GET_INSTALLED_PACKS => {
                assert!(bytes.is_empty());
                p::GetInstalledPacksResponse {
                    packs: vec![p::InstalledPackEntry {
                        pack: Some(preview()),
                        installed_at: None,
                    }],
                }
                .encode_to_vec()
            }
            s::GET_PACK => {
                let v = preview();
                assert!(bytes == p::GetPackRequest { pack_id: v.id }.encode_to_vec());
                p::GetPackResponse {
                    pack: Some(p::StickerPackDetail {
                        id: v.id,
                        name: v.name,
                        short_name: v.short_name,
                        sticker_count: v.sticker_count,
                        stickers: v.covers,
                        is_installed: true,
                        kind: v.kind,
                        owner_id: v.owner_id,
                        published: v.published,
                        pack_revision: v.pack_revision,
                    }),
                }
                .encode_to_vec()
            }
            s::GET_STICKER_ASSETS => assets(bytes),
            s::GET_RECENT_STICKERS => {
                assert!(bytes.is_empty());
                p::GetRecentStickersResponse {
                    stickers: vec![member()],
                }
                .encode_to_vec()
            }
            s::GET_FAVORITE_STICKERS => {
                assert!(bytes.is_empty());
                p::GetFavoriteStickersResponse {
                    stickers: vec![member()],
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    }

    pub(super) async fn verify(client: &Client, db: &rusqlite::Connection, reads: &[String]) {
        let expected = [
            s::GET_INSTALLED_PACKS,
            s::GET_PACK,
            s::GET_STICKER_ASSETS,
            s::GET_RECENT_STICKERS,
            s::GET_FAVORITE_STICKERS,
            s::GET_STICKER_ASSETS,
        ];
        let methods: Vec<_> = reads
            .iter()
            .map(String::as_str)
            .filter(|m| expected.contains(m))
            .collect();
        assert!(methods.windows(expected.len()).any(|w| w == expected));

        let pins = db.query_row(
            "SELECT count(*) FROM sticker_items_v1 i
             JOIN sticker_media_v1 m USING(principal,deployment,asset_id,version)
             JOIN recipient_updates_v1 USING(principal,deployment)
             WHERE principal='user:42' AND pending=0 AND lane='exact' AND asset_id=9
             AND ((version=?1 AND main=11) OR
                  (version=?2 AND main=10 AND m.revision=?1 AND thumb=14))",
            [2u64.to_be_bytes(), 3u64.to_be_bytes()],
            |row| row.get::<_, i64>(0),
        );
        assert!(matches!(pins, Ok(2)));
        let Ok(library) = client.local_sticker_library().await else {
            panic!("catalog snapshot unavailable")
        };
        let packs = library.installed.unwrap();
        assert!(packs.len() == 1 && packs[0].id == 8 && packs[0].pack_revision == 2);
        for list in [&packs[0].stickers, &library.recent, &library.favorites] {
            assert!(
                matches!(list.as_deref(), Some([v]) if (v.id, v.version, v.file) == (12, 1, 13))
            );
        }
    }
}
