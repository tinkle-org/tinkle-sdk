//! Caller-private catalog receipts. No mutation result installs a catalog snapshot,
//! advances a journal, retargets an accepted message or authorizes a file.
use super::*;
use crate::services::{distinct_ids, pack_name};
use std::collections::HashSet;
use tinkle_sdk_schema::methods::stickersservice as s;

pub(crate) fn owns(method: &str) -> bool {
    matches!(
        method,
        s::INSTALL_PACK
            | s::UNINSTALL_PACK
            | s::REORDER_PACKS
            | s::SAVE_RECENT_STICKER
            | s::CLEAR_RECENT_STICKERS
            | s::TOGGLE_FAVORITE_STICKER
            | s::DELETE_STICKER_ASSET
            | s::CREATE_PACK
            | s::UPDATE_PACK
            | s::DELETE_PACK
            | s::ADD_PACK_ASSET
            | s::REMOVE_PACK_ASSET
            | s::REORDER_PACK_ASSETS
            | s::PUBLISH_PACK
            | s::UNPUBLISH_PACK
    )
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid sticker command or receipt".into())
}

// A dropped waiter may already have sent the request. Supersede held reads
// even when there is no receipt, including for the managed post-send save.
pub(super) struct Repair<'a> {
    pub generation: &'a crate::liveness::LiveGeneration,
    pub method: &'a str,
    pub armed: bool,
}

impl Drop for Repair<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.generation.invalidate_stickers();
            if matches!(
                self.method,
                s::SAVE_RECENT_STICKER | s::CLEAR_RECENT_STICKERS
            ) {
                self.generation
                    .sticker_recents
                    .fetch_add(1, Ordering::SeqCst);
            }
        }
    }
}

// Retain only what the corresponding receipt can actually corroborate.
pub(super) enum Command {
    Ack,
    Favorite(bool),
    Create(p::CreatePackRequest),
    Update(p::UpdatePackRequest),
    Add(p::AddPackAssetRequest),
    Remove(p::RemovePackAssetRequest),
    Order(p::ReorderPackAssetsRequest),
    Publication(i64, u64, bool),
}

impl Command {
    pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        macro_rules! parse {
            ($ty:ident, $r:ident, $valid:expr, $command:expr) => {{
                let $r = p::$ty::decode(bytes).map_err(|_| invalid())?;
                if !($valid) {
                    return Err(invalid());
                }
                let encoded = $r.encode_to_vec();
                Ok(($command, encoded))
            }};
        }
        macro_rules! edit {
            ($ty:ident, $r:ident, $valid:expr, $command:expr) => {
                parse!(
                    $ty,
                    $r,
                    $r.pack_id > 0 && $r.expected_revision > 0 && ($valid),
                    $command
                )
            };
        }
        match method {
            s::INSTALL_PACK => parse!(InstallPackRequest, r, r.pack_id > 0, Self::Ack),
            s::UNINSTALL_PACK => parse!(UninstallPackRequest, r, r.pack_id > 0, Self::Ack),
            s::REORDER_PACKS => parse!(
                ReorderPacksRequest,
                r,
                distinct_ids(&r.pack_ids, 1000, true).is_ok(),
                Self::Ack
            ),
            s::SAVE_RECENT_STICKER => {
                parse!(SaveRecentStickerRequest, r, r.sticker_id > 0, Self::Ack)
            }
            s::CLEAR_RECENT_STICKERS => parse!(ClearRecentStickersRequest, r, true, Self::Ack),
            s::TOGGLE_FAVORITE_STICKER => parse!(
                ToggleFavoriteStickerRequest,
                r,
                r.sticker_id > 0,
                Self::Favorite(r.is_favorite)
            ),
            s::DELETE_STICKER_ASSET => parse!(
                DeleteStickerAssetRequest,
                r,
                r.asset_id > 0 && r.expected_version > 0,
                Self::Ack
            ),
            s::CREATE_PACK => parse!(
                CreatePackRequest,
                r,
                matches!(r.kind, 1 | 2) && name(&r.name) && pack_name(&r.short_name).is_ok(),
                Self::Create(r)
            ),
            s::UPDATE_PACK => edit!(
                UpdatePackRequest,
                r,
                (r.name.is_some() || r.short_name.is_some())
                    && r.name.as_deref().is_none_or(name)
                    && r.short_name.as_deref().is_none_or(|v| pack_name(v).is_ok()),
                Self::Update(r)
            ),
            s::DELETE_PACK => edit!(DeletePackRequest, r, true, Self::Ack),
            s::ADD_PACK_ASSET => edit!(
                AddPackAssetRequest,
                r,
                r.asset_id > 0 && r.asset_version > 0,
                Self::Add(r)
            ),
            s::REMOVE_PACK_ASSET => {
                edit!(RemovePackAssetRequest, r, r.asset_id > 0, Self::Remove(r))
            }
            s::REORDER_PACK_ASSETS => edit!(
                ReorderPackAssetsRequest,
                r,
                distinct_ids(&r.asset_ids, 100, true).is_ok(),
                Self::Order(r)
            ),
            s::PUBLISH_PACK => edit!(
                PublishPackRequest,
                r,
                true,
                Self::Publication(r.pack_id, r.expected_revision, true)
            ),
            s::UNPUBLISH_PACK => edit!(
                UnpublishPackRequest,
                r,
                true,
                Self::Publication(r.pack_id, r.expected_revision, false)
            ),
            _ => Err(invalid()),
        }
    }

    pub(super) fn validate(
        self,
        method: &str,
        principal: &str,
        generation: &crate::liveness::LiveGeneration,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
    ) -> Result<Checked, TinkleError> {
        let owner = principal
            .strip_prefix("user:")
            .and_then(|id| id.parse().ok())
            .ok_or_else(closed)?;
        let receipt = mutation_response::action_receipt(method, raw, entries);
        // Keep negatives even on a bad receipt. An unrelated message body can
        // request history repair on success, but cannot supply history here.
        let mut hints = Vec::new();
        entries.retain(|u| {
            if !crate::response_updates::valid_action_sibling(owner, u) {
                return false;
            }
            let valid = match &u.change {
                Some(Change::InstalledPacksChanged(x)) => matches!(x.kind, 0..=2),
                Some(Change::StickerPackChanged(x)) => x.pack_id > 0 && x.pack_revision != Some(0),
                Some(Change::StickerAssetChanged(x)) => {
                    x.asset_id > 0 && x.asset_version != Some(0)
                }
                Some(Change::RecentStickersChanged(_) | Change::FavoriteStickersChanged(_)) => true,
                Some(Change::MessagesRemoved(x)) => {
                    return crate::response_updates::valid_removals(x)
                        && crate::services::validate_target(x.target.as_ref()).is_ok()
                }
                _ => return true,
            };
            // The caller may use private invalidations to select independent reads.
            if valid {
                hints.push(u.clone());
            }
            false
        });
        let recent = hints
            .iter()
            .any(|u| matches!(u.change, Some(Change::RecentStickersChanged(_))));
        let invalidated = !hints.is_empty();
        let result = receipt.and_then(|wire| self.check(method, owner, &wire, hints));
        let accepted = matches!(result, Ok((true, _)));
        if invalidated || accepted {
            generation.invalidate_stickers();
        }
        if recent || accepted && matches!(method, s::SAVE_RECENT_STICKER | s::CLEAR_RECENT_STICKERS)
        {
            generation.sticker_recents.fetch_add(1, Ordering::SeqCst);
        }
        rooms::repair_body_hints(entries, accepted);
        let (_, bytes) = result?;
        Ok(Checked {
            bytes,
            bodies: vec![],
            positives: vec![],
        })
    }

    fn check(
        &self,
        method: &str,
        owner: i64,
        wire: &[u8],
        hints: Vec<p::Update>,
    ) -> Result<(bool, Vec<u8>), TinkleError> {
        macro_rules! reply {
            ($ty:ident, $r:ident, $accepted:expr) => {{
                let mut $r = p::$ty::decode(wire).map_err(|_| invalid())?;
                let accepted = $accepted;
                if accepted {
                    $r.updates = hints;
                }
                Ok((accepted, $r.encode_to_vec()))
            }};
            ($ty:ident) => {
                reply!($ty, r, {
                    self.check_pack(owner, r.pack.as_ref().ok_or_else(invalid)?)?;
                    true
                })
            };
        }
        match method {
            s::INSTALL_PACK => reply!(InstallPackResponse, r, r.success),
            s::UNINSTALL_PACK => reply!(UninstallPackResponse, r, r.success),
            s::REORDER_PACKS => reply!(ReorderPacksResponse, r, r.success),
            s::SAVE_RECENT_STICKER => reply!(SaveRecentStickerResponse, r, r.success),
            s::CLEAR_RECENT_STICKERS => reply!(ClearRecentStickersResponse, r, {
                if !(0..=200).contains(&r.cleared_count) || !r.success && r.cleared_count != 0 {
                    return Err(invalid());
                }
                r.success
            }),
            s::TOGGLE_FAVORITE_STICKER => reply!(ToggleFavoriteStickerResponse, r, {
                if r.success
                    && !matches!(self, Self::Favorite(desired) if r.is_favorited == *desired)
                {
                    return Err(invalid());
                }
                r.success
            }),
            s::DELETE_STICKER_ASSET => reply!(DeleteStickerAssetResponse, r, r.deleted),
            s::DELETE_PACK => reply!(DeletePackResponse, r, r.deleted),
            s::CREATE_PACK => reply!(CreatePackResponse),
            s::UPDATE_PACK => reply!(UpdatePackResponse),
            s::ADD_PACK_ASSET => reply!(AddPackAssetResponse),
            s::REMOVE_PACK_ASSET => reply!(RemovePackAssetResponse),
            s::REORDER_PACK_ASSETS => reply!(ReorderPackAssetsResponse),
            s::PUBLISH_PACK => reply!(PublishPackResponse),
            s::UNPUBLISH_PACK => reply!(UnpublishPackResponse),
            _ => Err(invalid()),
        }
    }

    fn check_pack(&self, owner: i64, pack: &p::StickerPackDetail) -> Result<(), TinkleError> {
        if !valid_pack(pack, owner) {
            return Err(invalid());
        }
        let matches = |id, revision: u64| {
            pack.id == id
                && (pack.pack_revision == revision
                    || revision.checked_add(1) == Some(pack.pack_revision))
        };
        let valid = match self {
            Self::Create(r) => {
                pack.pack_revision == 1
                    && !pack.is_installed
                    && pack.kind == r.kind
                    && pack.stickers.is_empty()
                    && pack.name == r.name
                    && pack.short_name.eq_ignore_ascii_case(&r.short_name)
            }
            Self::Update(r) => {
                matches(r.pack_id, r.expected_revision)
                    && r.name.as_ref().is_none_or(|v| *v == pack.name)
                    && r.short_name
                        .as_ref()
                        .is_none_or(|v| pack.short_name.eq_ignore_ascii_case(v))
            }
            Self::Add(r) => {
                matches(r.pack_id, r.expected_revision)
                    && pack
                        .stickers
                        .iter()
                        .any(|v| v.id == r.asset_id && v.asset_version == r.asset_version)
                    && (pack.pack_revision == r.expected_revision
                        || pack.stickers.last().is_some_and(|v| v.id == r.asset_id))
            }
            Self::Remove(r) => {
                matches(r.pack_id, r.expected_revision)
                    && (pack.pack_revision == r.expected_revision || pack.stickers.len() < 100)
                    && pack.stickers.iter().all(|v| v.id != r.asset_id)
            }
            Self::Order(r) => {
                matches(r.pack_id, r.expected_revision)
                    && (pack.pack_revision == r.expected_revision || pack.stickers.len() > 1)
                    && pack
                        .stickers
                        .iter()
                        .map(|v| v.id)
                        .eq(r.asset_ids.iter().copied())
            }
            // A changed publication bit implies a nonempty published pack on
            // one side of the transition. An empty draft can only be a no-op.
            Self::Publication(id, revision, _) => {
                matches(*id, *revision)
                    && (pack.pack_revision == *revision || !pack.stickers.is_empty())
            }
            _ => false,
        };
        if !valid || pack.published != matches!(self, Self::Publication(_, _, true)) {
            return Err(invalid());
        }
        Ok(())
    }
}

fn name(s: &str) -> bool {
    (1..=100).contains(&s.chars().count())
}

fn valid_pack(pack: &p::StickerPackDetail, owner: i64) -> bool {
    let mut seen = HashSet::new();
    pack.id > 0
        && pack.owner_id == owner
        && matches!(pack.kind, 1 | 2)
        && name(&pack.name)
        && pack_name(&pack.short_name).is_ok()
        && pack.stickers.len() <= 100
        && usize::try_from(pack.sticker_count) == Ok(pack.stickers.len())
        && (!pack.published || !pack.stickers.is_empty())
        && pack.stickers.iter().all(|v| {
            v.id > 0
                && seen.insert(v.id)
                && v.owner_id == owner
                && v.kind == pack.kind
                && v.file_id > 0
                && v.asset_version > 0
                && v.representation_revision != Some(0)
                && matches!((v.kind, v.fallback_text.len()), (1, 0) | (2, 1..=64))
                && valid_media(v)
        })
}

pub(crate) fn valid_media(v: &p::StickerView) -> bool {
    if v.metadata.is_some() {
        let source = p::StickerAssetSource {
            file_id: v.file_id,
            metadata: v.metadata.clone(),
            ..Default::default()
        };
        if crate::services::asset(Some(&source), v.kind).is_err() {
            return false;
        }
    }
    tinkle_sdk_schema::representations::validate_thumbnail(v.file_id, v.thumbnail.as_ref()).is_ok()
        && v.thumbnail
            .as_ref()
            .is_none_or(|t| t.width <= 128 && t.height <= 128)
        && v.inline_preview.as_ref().is_none_or(|i| {
            crate::media::validate_tiny_preview(&i.jpeg).ok() == Some((i.width, i.height))
        })
}
