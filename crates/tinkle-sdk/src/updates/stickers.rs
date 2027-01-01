//! Recipient hints select reads, never catalog contents or file membership.
use super::*;
use crate::service_catalog::mutation_response::exact_fields;
use p::update::Change;
use tinkle_sdk_schema::methods::stickersservice as rpc;
use tinkle_sdk_storage::updates::StickerCollectionRead;
use tinkle_sdk_storage::updates::{StickerDiscovery, StickerRefresh};

#[path = "stickers/lists.rs"]
mod lists;
#[path = "stickers/requests.rs"]
mod requests;

#[derive(Default, PartialEq)]
pub(super) struct Requests {
    installed: bool,
    packs: Vec<(i64, u64)>,
    heads: Vec<i64>,
    pins: Vec<p::AssetReference>,
    recent: bool,
    favorite: bool,
}

impl Requests {
    pub(super) fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    pub(super) fn add(&mut self, hint: Change) -> Result<(), TinkleError> {
        match hint {
            // A filtered replacement cannot reconstruct interleaved display order.
            Change::InstalledPacksChanged(x) if matches!(x.kind, 0..=2) => self.installed = true,
            Change::StickerPackChanged(x) if x.pack_id > 0 && x.pack_revision != Some(0) => {
                let floor = x.pack_revision.unwrap_or(1);
                if let Some((_, old)) = self.packs.iter_mut().find(|v| v.0 == x.pack_id) {
                    *old = floor.max(*old);
                } else {
                    self.packs.push((x.pack_id, floor));
                }
            }
            Change::StickerAssetChanged(x) if x.asset_id > 0 && x.asset_version != Some(0) => {
                if let Some(asset_version) = x.asset_version {
                    let pin = p::AssetReference {
                        asset_id: x.asset_id,
                        asset_version,
                    };
                    if !self.pins.contains(&pin) {
                        self.pins.push(pin);
                    }
                } else if !self.heads.contains(&x.asset_id) {
                    self.heads.push(x.asset_id);
                }
            }
            Change::RecentStickersChanged(_) => self.recent = true,
            Change::FavoriteStickersChanged(_) => self.favorite = true,
            _ => return Err(invalid()),
        }
        Ok(())
    }

    pub(super) async fn reconcile(
        self,
        client: &Client,
        pass: &Pass,
        pos: Position,
        applied: &mut Applied,
    ) -> Result<Position, TinkleError> {
        if self.is_empty() {
            return Ok(pos);
        }
        let owner = client.check_owner_read(None)?;
        if pass.principal != format!("user:{owner}")
            || client
                .call_generation
                .as_ref()
                .and_then(|g| g.account_incarnation.get())
                .is_some_and(|&id| id != pass.incarnation)
        {
            return Err(invalid());
        }
        let deployment = client.recipient_deployment().await?;
        let original = pass.clone();
        let account = client.local_collection_account(owner)?;
        let (pos, views) = client
            .cloud_db(move |db| {
                let views = match account {
                    Some(scope) => {
                        pos.check_sender_scope(db, &original, &deployment)?;
                        pos.foreground_stickers(db, scope)?
                    }
                    None => pos.sticker_refresh(db, &original, &deployment)?,
                };
                Ok((pos, views))
            })
            .await?;
        applied.stickers = Some(Box::new(self.fetch(client, owner, views).await?));
        Ok(pos)
    }

    async fn fetch(
        self,
        client: &Client,
        owner: i64,
        mut views: StickerRefresh,
    ) -> Result<StickerRefresh, TinkleError> {
        let result = self.read(client, owner, &mut views).await;
        if result.as_ref().is_err_and(|error| {
            matches!(
                error.code(),
                crate::ErrorCode::PermissionDenied | crate::ErrorCode::Unauthenticated
            )
        }) && client.session_state.denied()
        {
            client
                .withdraw_denied_read(owner, move |db, current| {
                    views.withdraw_catalog(db, current)
                })
                .await?;
            return Err(invalid());
        }
        result?;
        Ok(views)
    }

    async fn read(
        self,
        client: &Client,
        owner: i64,
        views: &mut StickerRefresh,
    ) -> Result<(), TinkleError> {
        let mut reader = Reader {
            client,
            owner,
            remaining: 2 * 1024 * 1024,
        };
        if self.installed {
            let response: p::GetInstalledPacksResponse = reader
                .read(
                    rpc::GET_INSTALLED_PACKS,
                    &p::GetInstalledPacksRequest { kind: 0 },
                    ".tinkle.v1.GetInstalledPacksResponse",
                    512,
                )
                .await?;
            views.installed = Some(response.packs);
        }
        for (pack_id, floor) in self.packs {
            let reply: Result<p::GetPackResponse, _> = reader
                .read(
                    rpc::GET_PACK,
                    &p::GetPackRequest { pack_id },
                    ".tinkle.v1.GetPackResponse",
                    1,
                )
                .await;
            let pack = match reply {
                Ok(r) => Some(
                    r.pack
                        .filter(|v| v.id == pack_id && v.pack_revision >= floor)
                        .ok_or_else(invalid)?,
                ),
                Err(
                    e @ TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                        code: crate::ErrorCode::NotFound,
                        ..
                    }),
                ) if !e.is_unknown_outcome() => None,
                Err(e) => return Err(e),
            };
            views.packs.push((pack_id, pack));
        }
        for query in [
            p::GetStickerAssetsRequest {
                asset_ids: self.heads,
                ..Default::default()
            },
            p::GetStickerAssetsRequest {
                references: self.pins,
                ..Default::default()
            },
        ] {
            let count = query.asset_ids.len() + query.references.len();
            if count == 0 {
                continue;
            }
            let response: p::GetStickerAssetsResponse = reader
                .read(
                    rpc::GET_STICKER_ASSETS,
                    &query,
                    ".tinkle.v1.GetStickerAssetsResponse",
                    count,
                )
                .await?;
            let missing_pin = response.assets.len() < query.references.len();
            match_assets(views, query, response.assets)?;
            if missing_pin {
                // A missing head does not withdraw an independently granted pin.
                if let Some(generation) = client.bound_transfer_generation() {
                    generation.sticker_viewers.send_replace(());
                }
            }
        }
        if self.recent {
            let response: p::GetRecentStickersResponse = reader
                .read(
                    rpc::GET_RECENT_STICKERS,
                    &p::GetRecentStickersRequest {},
                    ".tinkle.v1.GetRecentStickersResponse",
                    200,
                )
                .await?;
            views.recent = Some(response.stickers);
        }
        if self.favorite {
            let response: p::GetFavoriteStickersResponse = reader
                .read(
                    rpc::GET_FAVORITE_STICKERS,
                    &p::GetFavoriteStickersRequest {},
                    ".tinkle.v1.GetFavoriteStickersResponse",
                    100,
                )
                .await?;
            views.favorite = Some(response.stickers);
        }
        client.check_owner_read(Some(owner))?;
        validate_media(views)
    }
}

/// A protected account's foreground sweep has no dependency on recipient
/// service support. One turn reads the lists, one detail or one exact batch.
pub(in crate::client::cloud) struct StickerSweep {
    refresh: bool,
    epoch: u64,
    hints: u64,
    retry: Option<Instant>,
    serial: i64,
    after_pack: i64,
    after_asset: (i64, u64),
    after_head: i64,
    lists: lists::PackLists,
    settled: bool,
}

impl StickerSweep {
    pub(in crate::client::cloud) fn new(incremental: bool) -> Self {
        Self {
            refresh: !incremental,
            epoch: 0,
            hints: 0,
            retry: None,
            serial: 0,
            after_pack: 0,
            after_asset: (0, 0),
            after_head: 0,
            lists: Default::default(),
            settled: false,
        }
    }

    pub(in crate::client::cloud) async fn turn(
        &mut self,
        client: &Client,
        pass: &Pass,
    ) -> Result<Status, TinkleError> {
        let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
        let Some(profile) = generation.profile.get() else {
            return Ok(Status::CaughtUp);
        };
        if generation.sticker_unsupported.load(Ordering::SeqCst) {
            return Ok(Status::Failed);
        }
        if self.retry.is_some_and(|t| Instant::now() < t) {
            return Ok(Status::Failed);
        }
        let epoch = generation.sticker_catalog.load(Ordering::SeqCst);
        let manager = client.live_mgr().await?;
        let hints = manager.action_hint_revision();
        let refresh = self.refresh || epoch != self.epoch;
        let owner = client.check_owner_read(Some(profile.owner))?;
        if pass.principal != format!("user:{owner}")
            || generation.account_incarnation.get() != Some(&pass.incarnation)
            || profile.revoked.is_cancelled()
        {
            return Err(invalid());
        }
        let account = profile.account_digest();
        let serial = self.serial;
        let mut pack = self.after_pack;
        let mut asset = self.after_asset;
        let mut head = self.after_head;
        let mut unsupported = 0;
        let read = async {
            let pos = client.position(pass).await?;
            if refresh || hints != self.hints || pos.sticker_serial() != serial {
                pack = 0;
                asset = (0, 0);
                self.lists = lists::PackLists::default();
                self.settled = false;
                head = 0;
            } else if self.settled && !generation.sticker_pending.load(Ordering::SeqCst) {
                // An explicit lookup already validated its own result. Do not use an
                // idle turn to fetch the result again or expand search previews.
                return Ok((serial, true));
            }
            let cursor = (pack, asset);
            let heads_after = head;
            let (pos, mut views, next) = client
                .cloud_db(move |db| {
                    let (views, next) =
                        pos.sticker_discovery_after(db, account, refresh, cursor.0, cursor.1)?;
                    let next = if matches!(next, StickerDiscovery::Complete) {
                        let ids = views.owned_heads_after(db, heads_after)?;
                        if ids.is_empty() {
                            next
                        } else {
                            StickerDiscovery::Heads(ids)
                        }
                    } else {
                        next
                    };
                    Ok((pos, views, next))
                })
                .await?;
            // Finish discovery before hydrating detail and exact pins. Otherwise each
            // new collection would force a second read of previously visited assets.
            let blocked = generation.unavailable_pack_lists.load(Ordering::SeqCst);
            let collection = self.lists.next(blocked);
            let next = if collection.is_some() && !matches!(next, StickerDiscovery::Collections) {
                StickerDiscovery::Complete
            } else {
                next
            };
            let query = match next {
                StickerDiscovery::Collections => {
                    head = 0;
                    pack = 0;
                    asset = (0, 0);
                    Requests {
                        installed: true,
                        recent: true,
                        favorite: true,
                        ..Default::default()
                    }
                }
                StickerDiscovery::Pack(id, floor) => {
                    if id <= pack || floor == 0 {
                        return Err(invalid());
                    }
                    pack = id;
                    Requests {
                        packs: vec![(id, floor)],
                        ..Default::default()
                    }
                }
                StickerDiscovery::Exact(pins) => {
                    let last = pins.last().ok_or_else(invalid)?;
                    asset = (last.asset_id, last.asset_version);
                    Requests {
                        pins,
                        ..Default::default()
                    }
                }
                StickerDiscovery::Heads(heads) => {
                    head = *heads.last().ok_or_else(invalid)?;
                    Requests {
                        heads,
                        ..Default::default()
                    }
                }
                StickerDiscovery::Complete => {
                    let Some(collection) = collection else {
                        return Ok((pos.sticker_serial(), true));
                    };
                    match self.lists.page(client, collection).await {
                        Ok(Some(list)) => {
                            views.collection = Some(list);
                        }
                        Ok(None) => return Ok((serial, false)),
                        Err(error) if error.code() == crate::ErrorCode::Unimplemented => {
                            unsupported = lists::bit(collection);
                            views.collection = Some(StickerCollectionRead::Unavailable(collection));
                        }
                        Err(error) => {
                            if client.session_state.denied() {
                                client
                                    .withdraw_denied_read(owner, move |db, current| {
                                        views.withdraw_catalog(db, current)
                                    })
                                    .await?;
                            }
                            return Err(error);
                        }
                    }
                    Requests::default()
                }
            };
            let views = query.fetch(client, owner, views).await?;
            let caller = client.background_clone();
            let socket = generation.clone();
            let guard = manager.clone();
            let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
            client
                .cloud_db(move |db| {
                    pos.commit_sticker_turn(db, &views, || {
                        !live.is_closed()
                            && socket.sticker_catalog.load(Ordering::SeqCst) == epoch
                            && guard.action_hint_revision() == hints
                            && socket
                                .profile
                                .get()
                                .is_some_and(|v| !v.revoked.is_cancelled())
                            && caller.check_cloud_generation().is_ok()
                            && caller.check_owner_read(Some(owner)).is_ok()
                    })
                })
                .await
        };
        match timeout(PAGE_TIME, read).await {
            Ok(Ok((serial, complete))) => {
                if unsupported != 0 {
                    generation
                        .unavailable_pack_lists
                        .fetch_or(unsupported, Ordering::SeqCst);
                }
                self.serial = serial;
                self.after_pack = pack;
                self.after_asset = asset;
                self.after_head = head;
                self.epoch = epoch;
                self.hints = hints;
                self.refresh = false;
                self.retry = None;
                if complete
                    && generation.sticker_catalog.load(Ordering::SeqCst) == epoch
                    && manager.action_hint_revision() == hints
                {
                    if self
                        .lists
                        .next(generation.unavailable_pack_lists.load(Ordering::SeqCst))
                        .is_some()
                    {
                        return Ok(Status::CatchingUp);
                    }
                    generation.sticker_confirmed.store(epoch, Ordering::SeqCst);
                    generation.sticker_pending.store(false, Ordering::SeqCst);
                    self.settled = true;
                    return Ok(Status::CaughtUp);
                }
                Ok(Status::CatchingUp)
            }
            Ok(Err(error)) if error.code() == crate::ErrorCode::Unimplemented => {
                client.check_cloud_generation()?;
                generation.sticker_unsupported.store(true, Ordering::SeqCst);
                Ok(Status::Failed)
            }
            _ => {
                client.check_cloud_generation()?;
                self.retry = Some(Instant::now() + RETRY);
                self.refresh = true;
                Ok(Status::Failed)
            }
        }
    }
}

// Validate supplied metadata even though the catalog never authorizes media reads.
fn validate_media(views: &StickerRefresh) -> Result<(), TinkleError> {
    views
        .items()
        .all(crate::sending::direct::stickers::valid_media)
        .then_some(())
        .ok_or_else(invalid)
}

// Results must be a subsequence of the requested selectors. Only an omission
// in a successful, complete reply withdraws that selector.
fn match_assets(
    views: &mut StickerRefresh,
    query: p::GetStickerAssetsRequest,
    assets: Vec<p::StickerView>,
) -> Result<(), TinkleError> {
    // Neither a message-only disclosure nor its omission says anything about
    // unscoped catalog visibility.
    if query.message_reference.is_some() {
        return Err(invalid());
    }
    let heads = query.asset_ids.into_iter().map(|id| (id, None));
    let pins = query
        .references
        .into_iter()
        .map(|v| (v.asset_id, Some(v.asset_version)));
    let mut results = assets.into_iter().peekable();
    for (id, version) in heads.chain(pins) {
        let item = results.next_if(|v| v.id == id && version.is_none_or(|n| n == v.asset_version));
        views.assets.push((id, version, item));
    }
    if results.next().is_some() {
        return Err(invalid());
    }
    Ok(())
}

struct Reader<'a> {
    client: &'a Client,
    owner: i64,
    remaining: usize,
}

impl Reader<'_> {
    async fn read<R: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
        name: &str,
        limit: usize,
    ) -> Result<R, TinkleError> {
        self.client.check_owner_read(Some(self.owner))?;
        let result = self.client.update_rpc(method, request).await;
        let wire = result.map_err(|mut e| {
            if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut e {
                *message = "sticker read failed".into();
            }
            e
        })?;
        self.client.check_owner_read(Some(self.owner))?;
        self.remaining = self.remaining.checked_sub(wire.len()).ok_or_else(invalid)?;
        let mut rest = wire.as_slice();
        let mut count = 0;
        while !rest.is_empty() {
            count += 1;
            let (tag, item) = field(&mut rest)?;
            if tag != 1 || count > limit || item.len() > 128 * 1024 {
                return Err(invalid());
            }
        }
        exact_fields(name, &wire).map_err(|_| invalid())?;
        R::decode(wire.as_slice()).map_err(|_| invalid())
    }
}
