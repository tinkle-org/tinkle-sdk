use super::{FfiError, TinkleClient};
use tinkle_sdk::chats::{CreatedStickerPack, StickerPackKind, StickerPin};

#[uniffi::remote(Enum)]
enum StickerPackKind {
    Sticker,
    CustomEmoji,
}

#[uniffi::remote(Record)]
struct StickerPin {
    id: i64,
    version: u64,
}

#[uniffi::remote(Record)]
struct CreatedStickerPack {
    id: i64,
    revision: u64,
}

#[test]
fn sticker_command_values_round_trip_in_display_order() {
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;

    for kind in [StickerPackKind::Sticker, StickerPackKind::CustomEmoji] {
        let wire = <StickerPackKind as Lower<Tag>>::lower(kind);
        assert_eq!(
            <StickerPackKind as Lift<Tag>>::try_lift(wire).unwrap(),
            kind
        );
    }
    let pack = CreatedStickerPack {
        id: i64::MAX,
        revision: 1,
    };
    let wire = <CreatedStickerPack as Lower<Tag>>::lower(pack);
    assert_eq!(
        <CreatedStickerPack as Lift<Tag>>::try_lift(wire).unwrap(),
        pack
    );
    let pins = vec![
        StickerPin {
            id: i64::MAX,
            version: u64::MAX,
        },
        StickerPin {
            id: 7,
            version: (1 << 53) + 1,
        },
    ];
    let wire = <Vec<StickerPin> as Lower<Tag>>::lower(pins.clone());
    assert_eq!(
        <Vec<StickerPin> as Lift<Tag>>::try_lift(wire).unwrap(),
        pins
    );
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn install_sticker_pack(
        &self,
        pack_id: i64,
        library_revision: i64,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .install_sticker_pack(pack_id, library_revision)
            .await?)
    }
    pub async fn uninstall_sticker_pack(
        &self,
        pack_id: i64,
        library_revision: i64,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .uninstall_sticker_pack(pack_id, library_revision)
            .await?)
    }
    pub async fn reorder_sticker_packs(
        &self,
        library_revision: i64,
        pack_ids: Vec<i64>,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .reorder_sticker_packs(library_revision, pack_ids)
            .await?)
    }
    pub async fn set_sticker_favorite(
        &self,
        sticker_id: i64,
        favorite: bool,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .set_sticker_favorite(sticker_id, favorite)
            .await?)
    }
    pub async fn clear_recent_stickers(&self) -> Result<bool, FfiError> {
        Ok(self.core_client().clear_recent_stickers().await?)
    }
    pub async fn create_sticker_pack(
        &self,
        kind: StickerPackKind,
        name: String,
        short_name: String,
    ) -> Result<CreatedStickerPack, FfiError> {
        Ok(self
            .core_client()
            .create_sticker_pack(kind, name, short_name)
            .await?)
    }
    pub async fn rename_sticker_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
        name: String,
        short_name: String,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .rename_sticker_pack(pack_id, pack_revision, name, short_name)
            .await?)
    }
    pub async fn delete_sticker_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .delete_sticker_pack(pack_id, pack_revision)
            .await?)
    }
    pub async fn add_sticker_to_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
        pin: StickerPin,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .add_sticker_to_pack(pack_id, pack_revision, pin)
            .await?)
    }
    pub async fn remove_sticker_from_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
        pin: StickerPin,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .remove_sticker_from_pack(pack_id, pack_revision, pin)
            .await?)
    }
    pub async fn reorder_pack_stickers(
        &self,
        pack_id: i64,
        pack_revision: u64,
        pins: Vec<StickerPin>,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .reorder_pack_stickers(pack_id, pack_revision, pins)
            .await?)
    }
    pub async fn publish_sticker_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .publish_sticker_pack(pack_id, pack_revision)
            .await?)
    }
    pub async fn unpublish_sticker_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .unpublish_sticker_pack(pack_id, pack_revision)
            .await?)
    }
    pub async fn delete_sticker_asset(
        &self,
        asset_id: i64,
        version: u64,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .delete_sticker_asset(asset_id, version)
            .await?)
    }
}
