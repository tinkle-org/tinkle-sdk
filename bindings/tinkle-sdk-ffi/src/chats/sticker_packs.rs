use super::{FfiError, TinkleClient};
use tinkle_sdk::chats::{
    LocalCoverage, LocalOwnedSticker, LocalSticker, LocalStickerAsset, LocalStickerDetail,
    LocalStickerPackPage, LocalStickerPackPreview, StickerPackCollection, StickerPackDetails,
    StickerPackFilter, StickerSearchScope,
};

#[uniffi::remote(Enum)]
enum StickerPackCollection {
    Owned,
    Archived,
}

#[uniffi::remote(Enum)]
enum StickerPackFilter {
    All,
    Sticker,
    CustomEmoji,
}

#[uniffi::remote(Enum)]
enum StickerSearchScope {
    Library,
    Published,
}

#[uniffi::remote(Record)]
struct LocalStickerPackPreview {
    id: i64,
    owner_id: i64,
    kind: i32,
    name: String,
    short_name: String,
    pack_revision: u64,
    published: bool,
    sticker_count: i32,
    archived_at_millis: Option<i64>,
    covers: Vec<LocalSticker>,
}

#[uniffi::remote(Record)]
struct LocalStickerPackPage {
    revision: i64,
    coverage: LocalCoverage,
    packs: Vec<LocalStickerPackPreview>,
    next: Option<String>,
}

#[uniffi::remote(Record)]
struct StickerPackDetails {
    id: i64,
    owner_id: i64,
    kind: i32,
    name: String,
    short_name: String,
    pack_revision: u64,
    published: bool,
    installed: bool,
    stickers: Vec<LocalSticker>,
}

#[uniffi::remote(Record)]
struct LocalStickerDetail {
    revision: i64,
    pack: Option<StickerPackDetails>,
}

#[uniffi::remote(Record)]
struct LocalOwnedSticker {
    id: i64,
    version: u64,
    kind: i32,
    emoji: String,
    representation_revision: Option<u64>,
}

#[uniffi::remote(Record)]
struct LocalStickerAsset {
    revision: i64,
    asset: Option<LocalOwnedSticker>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn request_sticker_pack_search(
        &self,
        query: String,
        filter: StickerPackFilter,
    ) -> Result<(), FfiError> {
        Ok(self
            .core_client()
            .request_sticker_pack_search(query, filter)
            .await?)
    }

    pub async fn search_local_sticker_packs(
        &self,
        query: String,
        scope: StickerSearchScope,
        filter: StickerPackFilter,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalStickerPackPage, FfiError> {
        Ok(self
            .core_client()
            .search_local_sticker_packs(query, scope, filter, cursor, limit)
            .await?)
    }
    pub async fn local_sticker_pack(&self, id: i64) -> Result<LocalStickerDetail, FfiError> {
        Ok(self.core_client().local_sticker_pack(id).await?)
    }

    pub async fn request_sticker_pack(&self, id: i64) -> Result<LocalStickerDetail, FfiError> {
        Ok(self.core_client().request_sticker_pack(id).await?)
    }

    pub async fn request_sticker_pack_by_short_name(
        &self,
        short_name: String,
    ) -> Result<LocalStickerDetail, FfiError> {
        Ok(self
            .core_client()
            .request_sticker_pack_by_short_name(short_name)
            .await?)
    }

    pub async fn local_owned_sticker(
        &self,
        id: i64,
        version: Option<u64>,
    ) -> Result<LocalStickerAsset, FfiError> {
        Ok(self.core_client().local_owned_sticker(id, version).await?)
    }

    pub async fn request_owned_sticker(
        &self,
        id: i64,
        version: Option<u64>,
    ) -> Result<LocalStickerAsset, FfiError> {
        Ok(self
            .core_client()
            .request_owned_sticker(id, version)
            .await?)
    }

    pub async fn local_sticker_packs(
        &self,
        collection: StickerPackCollection,
        filter: StickerPackFilter,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalStickerPackPage, FfiError> {
        Ok(self
            .core_client()
            .local_sticker_packs(collection, filter, cursor, limit)
            .await?)
    }
}
