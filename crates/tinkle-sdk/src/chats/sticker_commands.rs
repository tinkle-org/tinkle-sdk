//! Explicit catalog intents. Receipts confirm one attempt, not a replacement
//! library. Only independent reads can establish membership after a write.
use super::*;
use std::sync::atomic::Ordering::SeqCst;
use tinkle_sdk_schema::methods::stickersservice::GET_INSTALLED_PACKS;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StickerPackKind {
    Sticker,
    CustomEmoji,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StickerPin {
    pub id: i64,
    pub version: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreatedStickerPack {
    pub id: i64,
    pub revision: u64,
}

fn stale() -> TinkleError {
    TinkleError::Sync("sticker selection changed".into())
}

fn require(ok: bool) -> Result<(), TinkleError> {
    ok.then_some(()).ok_or_else(stale)
}

struct Attempt {
    client: Client,
    owner: i64,
    generation: Arc<LiveGeneration>,
    _writer: tokio::sync::OwnedMutexGuard<()>,
}

impl Attempt {
    async fn new(client: &Client) -> Result<Self, TinkleError> {
        let owner = client.chat_owner()?;
        let client = client.own_dialog_scope(owner).await?;
        let generation = client
            .bound_transfer_generation()
            .ok_or_else(closed)?
            .clone();
        let writer = generation
            .sticker_writer
            .clone()
            .try_lock_owned()
            .map_err(|_| stale())?;
        client.check_read_owner(owner)?;
        Ok(Self {
            client,
            owner,
            generation,
            _writer: writer,
        })
    }

    async fn submit<T>(
        &self,
        call: impl std::future::Future<Output = Result<T, TinkleError>>,
    ) -> Result<T, TinkleError> {
        self.client.check_read_owner(self.owner)?;
        require(
            self.generation.sticker_catalog.load(SeqCst)
                == self.generation.sticker_confirmed.load(SeqCst),
        )?;
        let value = call.await?;
        self.client.check_read_owner(self.owner)?;
        Ok(value)
    }

    async fn installed(&self, revision: i64) -> Result<Vec<i64>, TinkleError> {
        let library = self.client.local_sticker_library().await?;
        require(revision == library.revision)?;
        Ok(library
            .installed
            .ok_or_else(stale)?
            .into_iter()
            .map(|pack| pack.id)
            .collect())
    }

    async fn pack(
        &self,
        id: i64,
    ) -> Result<(p::StickerPackPreview, Option<Vec<LocalSticker>>), TinkleError> {
        let deployment = self.client.recipient_deployment().await?;
        let account = self.client.local_collection_account(self.owner)?;
        self.client
            .chat_snapshot(self.owner, GET_INSTALLED_PACKS, move |cache, revision| {
                cache.db.sticker_command_pack(
                    cache.principal,
                    &deployment,
                    account.as_deref(),
                    revision,
                    id,
                )
            })
            .await?
            .ok_or_else(stale)
    }

    async fn owned(&self, id: i64, revision: u64, publication: bool) -> Result<Draft, TinkleError> {
        let (pack, pins) = self.pack(id).await?;
        require(
            pack.owner_id == self.owner
                && pack.pack_revision == revision
                && revision > 0
                && (publication || !pack.published),
        )?;
        let pins = pins
            .ok_or_else(stale)?
            .into_iter()
            .map(|s| StickerPin {
                id: s.id,
                version: s.version,
            })
            .collect();
        Ok(Draft { pack, pins })
    }

    async fn asset(&self, pin: StickerPin, deleting: bool) -> Result<i32, TinkleError> {
        let deployment = self.client.recipient_deployment().await?;
        let account = self.client.local_collection_account(self.owner)?;
        let (owner, kind) = self
            .client
            .chat_snapshot(self.owner, GET_INSTALLED_PACKS, move |cache, revision| {
                cache.db.sticker_command_asset(
                    cache.principal,
                    &deployment,
                    account.as_deref(),
                    revision,
                    (pin.id, pin.version),
                    deleting,
                )
            })
            .await?
            .ok_or_else(stale)?;
        require(owner == self.owner && matches!(kind, 1 | 2))?;
        Ok(kind)
    }
}

struct Draft {
    pack: p::StickerPackPreview,
    pins: Vec<StickerPin>,
}

impl Draft {
    // The direct receipt validator checks the command fields. The displayed
    // basis additionally proves all untouched metadata and immutable versions.
    fn confirm(
        &self,
        reply: Option<p::StickerPackDetail>,
        changed: bool,
    ) -> Result<bool, TinkleError> {
        let p = &self.pack;
        let r = reply.ok_or_else(stale)?;
        require(
            r.id == p.id
                && r.kind == p.kind
                && r.published == p.published
                && r.name == p.name
                && r.short_name.eq_ignore_ascii_case(&p.short_name)
                && Some(r.pack_revision) == p.pack_revision.checked_add(u64::from(changed))
                && r.stickers
                    .iter()
                    .map(|s| (s.id, s.asset_version))
                    .eq(self.pins.iter().map(|s| (s.id, s.version))),
        )?;
        Ok(true)
    }
}

impl Client {
    pub async fn install_sticker_pack(
        &self,
        pack_id: i64,
        library_revision: i64,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        require(
            a.pack(pack_id).await?.0.published
                && !a.installed(library_revision).await?.contains(&pack_id),
        )?;
        Ok(a.submit(
            a.client
                .stickers()
                .install_pack(p::InstallPackRequest { pack_id }),
        )
        .await?
        .success)
    }

    pub async fn uninstall_sticker_pack(
        &self,
        pack_id: i64,
        library_revision: i64,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        require(a.installed(library_revision).await?.contains(&pack_id))?;
        Ok(a.submit(
            a.client
                .stickers()
                .uninstall_pack(p::UninstallPackRequest { pack_id }),
        )
        .await?
        .success)
    }

    pub async fn reorder_sticker_packs(
        &self,
        library_revision: i64,
        pack_ids: Vec<i64>,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        let installed = a.installed(library_revision).await?;
        require(
            installed.len() == pack_ids.len() && installed.iter().all(|id| pack_ids.contains(id)),
        )?;
        Ok(a.submit(
            a.client
                .stickers()
                .reorder_packs(p::ReorderPacksRequest { pack_ids }),
        )
        .await?
        .success)
    }

    pub async fn set_sticker_favorite(
        &self,
        sticker_id: i64,
        favorite: bool,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        Ok(a.submit(
            a.client
                .stickers()
                .toggle_favorite_sticker(p::ToggleFavoriteStickerRequest {
                    sticker_id,
                    is_favorite: favorite,
                }),
        )
        .await?
        .success)
    }

    pub async fn clear_recent_stickers(&self) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        Ok(a.submit(
            a.client
                .stickers()
                .clear_recent_stickers(p::ClearRecentStickersRequest {}),
        )
        .await?
        .success)
    }

    pub async fn create_sticker_pack(
        &self,
        kind: StickerPackKind,
        name: String,
        short_name: String,
    ) -> Result<CreatedStickerPack, TinkleError> {
        let a = Attempt::new(self).await?;
        let kind = match kind {
            StickerPackKind::Sticker => 1,
            StickerPackKind::CustomEmoji => 2,
        };
        let pack = a
            .submit(a.client.stickers().create_pack(p::CreatePackRequest {
                kind,
                name,
                short_name,
            }))
            .await?
            .pack
            .ok_or_else(stale)?;
        Ok(CreatedStickerPack {
            id: pack.id,
            revision: pack.pack_revision,
        })
    }

    pub async fn rename_sticker_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
        name: String,
        short_name: String,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        let mut d = a.owned(pack_id, pack_revision, false).await?;
        let changed = d.pack.name != name || !d.pack.short_name.eq_ignore_ascii_case(&short_name);
        d.pack.name.clone_from(&name);
        d.pack.short_name.clone_from(&short_name);
        let reply = a
            .submit(a.client.stickers().update_pack(p::UpdatePackRequest {
                pack_id,
                expected_revision: pack_revision,
                name: Some(name),
                short_name: Some(short_name),
            }))
            .await?;
        d.confirm(reply.pack, changed)
    }

    pub async fn delete_sticker_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        a.owned(pack_id, pack_revision, false).await?;
        Ok(
            a.submit(a.client.stickers().delete_pack(p::DeletePackRequest {
                pack_id,
                expected_revision: pack_revision,
            }))
            .await?
            .deleted,
        )
    }

    pub async fn add_sticker_to_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
        pin: StickerPin,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        let mut d = a.owned(pack_id, pack_revision, false).await?;
        let changed = !d.pins.contains(&pin);
        if changed {
            require(
                d.pins.len() < 100
                    && d.pins.iter().all(|p| p.id != pin.id)
                    && a.asset(pin, false).await? == d.pack.kind,
            )?;
            d.pins.push(pin);
        }
        let reply = a
            .submit(a.client.stickers().add_pack_asset(p::AddPackAssetRequest {
                pack_id,
                expected_revision: pack_revision,
                asset_id: pin.id,
                asset_version: pin.version,
            }))
            .await?;
        d.confirm(reply.pack, changed)
    }

    pub async fn remove_sticker_from_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
        pin: StickerPin,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        let mut d = a.owned(pack_id, pack_revision, false).await?;
        let index = d.pins.iter().position(|p| *p == pin).ok_or_else(stale)?;
        d.pins.remove(index);
        let reply = a
            .submit(
                a.client
                    .stickers()
                    .remove_pack_asset(p::RemovePackAssetRequest {
                        pack_id,
                        expected_revision: pack_revision,
                        asset_id: pin.id,
                    }),
            )
            .await?;
        d.confirm(reply.pack, true)
    }

    pub async fn reorder_pack_stickers(
        &self,
        pack_id: i64,
        pack_revision: u64,
        pins: Vec<StickerPin>,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        let mut d = a.owned(pack_id, pack_revision, false).await?;
        require(d.pins.len() == pins.len() && d.pins.iter().all(|p| pins.contains(p)))?;
        let changed = d.pins != pins;
        d.pins = pins;
        let asset_ids = d.pins.iter().map(|p| p.id).collect();
        let reply = a
            .submit(
                a.client
                    .stickers()
                    .reorder_pack_assets(p::ReorderPackAssetsRequest {
                        pack_id,
                        expected_revision: pack_revision,
                        asset_ids,
                    }),
            )
            .await?;
        d.confirm(reply.pack, changed)
    }

    pub async fn publish_sticker_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        let mut d = a.owned(pack_id, pack_revision, true).await?;
        require(!d.pins.is_empty())?;
        let changed = !d.pack.published;
        d.pack.published = true;
        let reply = a
            .submit(a.client.stickers().publish_pack(p::PublishPackRequest {
                pack_id,
                expected_revision: pack_revision,
            }))
            .await?;
        d.confirm(reply.pack, changed)
    }

    pub async fn unpublish_sticker_pack(
        &self,
        pack_id: i64,
        pack_revision: u64,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        let mut d = a.owned(pack_id, pack_revision, true).await?;
        let changed = d.pack.published;
        d.pack.published = false;
        let reply = a
            .submit(a.client.stickers().unpublish_pack(p::UnpublishPackRequest {
                pack_id,
                expected_revision: pack_revision,
            }))
            .await?;
        d.confirm(reply.pack, changed)
    }

    pub async fn delete_sticker_asset(
        &self,
        asset_id: i64,
        version: u64,
    ) -> Result<bool, TinkleError> {
        let a = Attempt::new(self).await?;
        a.asset(
            StickerPin {
                id: asset_id,
                version,
            },
            true,
        )
        .await?;
        Ok(a.submit(
            a.client
                .stickers()
                .delete_sticker_asset(p::DeleteStickerAssetRequest {
                    asset_id,
                    expected_version: version,
                }),
        )
        .await?
        .deleted)
    }
}
