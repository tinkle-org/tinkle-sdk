//! Private lists have different remote positions. Neither a partial traversal nor
//! a list that changed mid-read can replace the last committed observation.
use super::*;
use std::collections::HashSet;
use tinkle_sdk_storage::updates::{StickerCollectionRead, StickerPackCollection};
use StickerPackCollection::{Archived, Owned};

#[derive(Default)]
pub(super) struct PackLists {
    complete: u8,
    bytes: usize,
    owned: Vec<p::StickerPackPreview>,
    archived: Vec<p::ArchivedPackEntry>,
    cursor: Option<String>,
    seen: HashSet<String>,
    ids: HashSet<i64>,
}

pub(super) fn bit(collection: StickerPackCollection) -> u8 {
    match collection {
        Owned => 1,
        Archived => 2,
    }
}

impl PackLists {
    pub(super) fn next(&self, unsupported: u8) -> Option<StickerPackCollection> {
        [Owned, Archived]
            .into_iter()
            .find(|v| (unsupported | self.complete) & bit(*v) == 0)
    }

    pub(super) async fn page(
        &mut self,
        client: &Client,
        collection: StickerPackCollection,
    ) -> Result<Option<StickerCollectionRead>, TinkleError> {
        let result = match collection {
            Owned => {
                let request = p::GetOwnedPacksRequest {
                    kind: 0,
                    cursor: self.cursor.clone(),
                    limit: 50,
                };
                let wire = client.update_rpc(rpc::GET_OWNED_PACKS, &request).await?;
                self.check_page(".tinkle.v1.GetOwnedPacksResponse", &wire)?;
                let page =
                    p::GetOwnedPacksResponse::decode(wire.as_slice()).map_err(|_| invalid())?;
                for pack in page.packs {
                    if pack.id <= 0
                        || self.owned.last().is_some_and(|last| last.id <= pack.id)
                        || self.owned.len() >= 512
                    {
                        return Err(invalid());
                    }
                    self.owned.push(pack);
                }
                if let Some(cursor) = page.next_cursor.filter(|v| !v.is_empty()) {
                    if cursor.len() > 16_384
                        || self.seen.len() >= 512
                        || !self.seen.insert(cursor.clone())
                    {
                        return Err(invalid());
                    }
                    self.cursor = Some(cursor);
                    return Ok(None);
                }
                StickerCollectionRead::Owned(std::mem::take(&mut self.owned))
            }
            Archived => {
                let offset_id = self
                    .archived
                    .last()
                    .and_then(|e| e.pack.as_ref())
                    .map_or(0, |v| v.id);
                let request = p::GetArchivedPacksRequest {
                    kind: 0,
                    offset_id,
                    limit: 50,
                };
                let wire = client.update_rpc(rpc::GET_ARCHIVED_PACKS, &request).await?;
                self.check_page(".tinkle.v1.GetArchivedPacksResponse", &wire)?;
                let page =
                    p::GetArchivedPacksResponse::decode(wire.as_slice()).map_err(|_| invalid())?;
                if page.has_more && page.packs.is_empty() {
                    return Err(invalid());
                }
                for entry in page.packs {
                    let id = entry.pack.as_ref().ok_or_else(invalid)?.id;
                    if id <= 0 || !self.ids.insert(id) || self.archived.len() >= 512 {
                        return Err(invalid());
                    }
                    self.archived.push(entry);
                }
                if page.has_more {
                    return Ok(None);
                }
                StickerCollectionRead::Archived(std::mem::take(&mut self.archived))
            }
        };
        *self = Self {
            complete: self.complete | bit(collection),
            ..Default::default()
        };
        Ok(Some(result))
    }

    pub(super) fn check_page(&mut self, name: &str, bytes: &[u8]) -> Result<(), TinkleError> {
        use prost::encoding::{decode_key, skip_field, WireType};
        self.bytes += bytes.len();
        if self.bytes > 2 * 1024 * 1024 {
            return Err(invalid());
        }
        let mut input = bytes;
        let mut items = 0;
        while !input.is_empty() {
            let before = input.len();
            let (tag, kind) = decode_key(&mut input).map_err(|_| invalid())?;
            match (tag, kind) {
                (1, WireType::LengthDelimited) if items < 50 => items += 1,
                (2, WireType::LengthDelimited | WireType::Varint) => {}
                _ => return Err(invalid()),
            }
            skip_field(kind, tag, &mut input, Default::default()).map_err(|_| invalid())?;
            if before - input.len() > 128 * 1024 {
                return Err(invalid());
            }
        }
        exact_fields(name, bytes).map_err(|_| invalid())
    }
}
