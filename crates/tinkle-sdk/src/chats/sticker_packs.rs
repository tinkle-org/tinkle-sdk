use super::{closed, ChatScope, Client, LocalCoverage, Storage, TinkleError};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::sync::{atomic::Ordering, Mutex};
use tinkle_sdk_schema::methods::stickersservice as rpc;
pub use tinkle_sdk_storage::updates::{
    LocalOwnedSticker, LocalStickerPackPreview, StickerPackCollection, StickerPackDetails,
};
use tinkle_sdk_storage::updates::{StickerPackSearch, StickerPackWindow, StickerSearchWindow};
use tinkle_sdk_storage::StorageError;
use tokio::sync::{oneshot, Notify};

pub(crate) enum StickerQuery {
    Name(String),
    Pack(i64),
    Asset(i64, Option<u64>),
    Search(String, StickerPackFilter),
}

pub(crate) struct StickerRequest {
    pub(crate) query: StickerQuery,
    pub(crate) owner: i64,
    pub(crate) account: String,
    pub(crate) epoch: u64,
    pub(crate) answer: oneshot::Sender<Result<Option<i64>, TinkleError>>,
}

#[derive(Default)]
pub(crate) struct StickerRequests {
    pending: Mutex<VecDeque<StickerRequest>>,
    wake: Notify,
    search_scope: std::sync::OnceLock<[u8; 16]>,
}

impl StickerRequests {
    pub(crate) fn selection(&self, query: &str, filter: StickerPackFilter, epoch: u64) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(self.search_scope.get_or_init(rand::random));
        digest.update(epoch.to_be_bytes());
        digest.update(filter.kind().unwrap_or_default().to_be_bytes());
        digest.update(query.as_bytes());
        digest.finalize().into()
    }
    pub(crate) async fn ready(&self) {
        self.wake.notified().await;
    }

    pub(crate) fn take(&self) -> Option<StickerRequest> {
        let mut pending = self.pending.lock().ok()?;
        pending.retain(|r| !r.answer.is_closed());
        let request = pending.pop_front();
        if !pending.is_empty() {
            self.wake.notify_one();
        }
        request
    }

    fn enqueue(&self, request: StickerRequest) -> Result<(), TinkleError> {
        let mut pending = self.pending.lock().map_err(|_| closed())?;
        pending.retain(|r| !r.answer.is_closed());
        if pending.len() >= 8 {
            return Err(TinkleError::Sync("sticker requests busy".into()));
        }
        pending.push_back(request);
        self.wake.notify_one();
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum StickerPackFilter {
    All,
    Sticker,
    CustomEmoji,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum StickerSearchScope {
    Library,
    Published,
}

impl StickerPackFilter {
    pub(crate) fn kind(self) -> Option<i32> {
        match self {
            Self::All => None,
            Self::Sticker => Some(1),
            Self::CustomEmoji => Some(2),
        }
    }
}

/// Previews in the collection's own order. Covers are not the pack's member list.
#[derive(Debug)]
pub struct LocalStickerPackPage {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub packs: Vec<LocalStickerPackPreview>,
    pub next: Option<String>,
}

#[derive(Debug)]
pub struct LocalStickerDetail {
    pub revision: i64,
    pub pack: Option<StickerPackDetails>,
}

#[derive(Debug)]
pub struct LocalStickerAsset {
    pub revision: i64,
    pub asset: Option<LocalOwnedSticker>,
}

impl Client {
    /// Request one bounded published ranking. The query and network offsets stay out
    /// of durable state. Only a local revision and the returned previews are published.
    pub async fn request_sticker_pack_search(
        &self,
        query: String,
        filter: StickerPackFilter,
    ) -> Result<(), TinkleError> {
        if query.trim().is_empty() || query.len() > 512 {
            return Err(TinkleError::Codec("invalid sticker search".into()));
        }
        self.request_catalog(StickerQuery::Search(query, filter))
            .await?;
        Ok(())
    }

    /// Search the private library or page the last ranking requested on this live session.
    pub async fn search_local_sticker_packs(
        &self,
        query: String,
        scope: StickerSearchScope,
        filter: StickerPackFilter,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalStickerPackPage, TinkleError> {
        if query.trim().is_empty() || query.len() > 512 || !(1..=100).contains(&limit) {
            return Err(TinkleError::Codec("invalid sticker search".into()));
        }
        let owner = self.chat_owner()?;
        let admission = ChatScope::capture(self, owner, rpc::SEARCH_PACKS)?;
        let deployment = self.recipient_deployment().await?;
        let original = admission.check(self)?;
        let account = self.local_collection_account(owner)?.ok_or_else(closed)?;
        let expected = account.clone();
        let generation = self
            .session_generation()
            .ok()
            .filter(|g| self.session_state.active_on(g));
        let epoch = generation
            .as_ref()
            .map(|g| g.sticker_catalog.load(Ordering::SeqCst));
        let source = match scope {
            StickerSearchScope::Library => Some(StickerPackSearch::Library(query.clone())),
            StickerSearchScope::Published => generation.as_ref().zip(epoch).map(|(g, n)| {
                StickerPackSearch::Published(g.sticker_requests.selection(&query, filter, n))
            }),
        };
        let result = self
            .chat_snapshot(owner, rpc::SEARCH_PACKS, move |cache, revision| {
                let binding = format!(
                    "search-packs:{deployment}:{expected}:{revision}:{scope:?}:{filter:?}:{query}"
                );
                let after = cache.pages.resolve(cursor.as_deref(), binding.as_bytes())?;
                let rows = match source {
                    Some(source) => cache.db.search_sticker_packs(
                        cache.principal,
                        &deployment,
                        &expected,
                        revision,
                        StickerSearchWindow {
                            source,
                            kind: filter.kind(),
                            after,
                            limit,
                        },
                    )?,
                    None => None,
                };
                let Some(rows) = rows else {
                    return Ok(LocalStickerPackPage {
                        revision,
                        coverage: LocalCoverage::Unknown,
                        packs: vec![],
                        next: None,
                    });
                };
                let next = rows
                    .next
                    .map(|n| cache.pages.issue(binding.as_bytes(), n))
                    .transpose()?;
                let coverage = if rows.complete {
                    LocalCoverage::Complete
                } else {
                    LocalCoverage::Partial
                };
                Ok(LocalStickerPackPage {
                    revision,
                    coverage,
                    packs: rows.packs,
                    next,
                })
            })
            .await?;
        if admission.check(self)? != original
            || self.local_collection_account(owner)?.as_ref() != Some(&account)
            || generation.as_ref().is_some_and(|g| {
                g.closed.is_cancelled()
                    || !self.session_state.active_on(g)
                    || Some(g.sticker_catalog.load(Ordering::SeqCst)) != epoch
            })
        {
            return Err(closed());
        }
        Ok(result)
    }

    async fn request_catalog(
        &self,
        query: StickerQuery,
    ) -> Result<(Client, Option<i64>), TinkleError> {
        if !self.foreground_sync_enabled() {
            return Err(TinkleError::NotConnected("foreground sync required".into()));
        }
        let owner = self.chat_owner()?;
        let caller = self.own_dialog_scope(owner).await?;
        caller.check_owner_read(Some(owner))?;
        let generation = caller.session_generation()?;
        let account = caller.local_collection_account(owner)?.ok_or_else(closed)?;
        let epoch = generation.sticker_catalog.load(Ordering::SeqCst);
        let (answer, result) = oneshot::channel();
        generation.sticker_requests.enqueue(StickerRequest {
            query,
            owner,
            account: account.clone(),
            epoch,
            answer,
        })?;
        let id = tokio::select! {
            _ = generation.closed.cancelled() => return Err(closed()),
            answer = tokio::time::timeout(std::time::Duration::from_secs(15), result) =>
                answer.map_err(|_| closed())?.map_err(|_| closed())??,
        };
        caller.check_owner_read(Some(owner))?;
        if generation.sticker_catalog.load(Ordering::SeqCst) != epoch
            || caller.local_collection_account(owner)?.as_ref() != Some(&account)
        {
            return Err(closed());
        }
        Ok((caller, id))
    }

    async fn sticker_snapshot<T: Send + 'static>(
        &self,
        method: &'static str,
        read: impl FnOnce(&Storage, &str, &str, &str, i64) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, TinkleError> {
        let owner = self.chat_owner()?;
        let scope = ChatScope::capture(self, owner, method)?;
        let source = scope.check(self)?;
        let account = self.local_collection_account(owner)?.ok_or_else(closed)?;
        let deployment = self.recipient_deployment().await?;
        let expected = account.clone();
        let reply = self
            .chat_snapshot(owner, method, move |cache, revision| {
                read(cache.db, cache.principal, &deployment, &expected, revision)
            })
            .await?;
        if scope.check(self)? != source
            || self.local_collection_account(owner)?.as_ref() != Some(&account)
        {
            return Err(closed());
        }
        Ok(reply)
    }

    /// A preview or a short name alone is insufficient to return members.
    pub async fn local_sticker_pack(&self, id: i64) -> Result<LocalStickerDetail, TinkleError> {
        if id <= 0 {
            return Err(TinkleError::Codec("invalid pack ID".into()));
        }
        self.sticker_snapshot(rpc::GET_PACK, move |db, p, d, account, revision| {
            Ok(LocalStickerDetail {
                revision,
                pack: db.local_sticker_pack(p, d, account, revision, id)?,
            })
        })
        .await
    }

    /// Explicitly resolve a selected pack. Browsing the library never calls this.
    pub async fn request_sticker_pack(&self, id: i64) -> Result<LocalStickerDetail, TinkleError> {
        if id <= 0 {
            return Err(TinkleError::Codec("invalid pack ID".into()));
        }
        let (caller, _) = self.request_catalog(StickerQuery::Pack(id)).await?;
        let result = caller.local_sticker_pack(id).await?;
        caller.check_owner_read(None)?;
        Ok(result)
    }

    /// Resolve the name as it is assigned now, without attributing a prior creation.
    pub async fn request_sticker_pack_by_short_name(
        &self,
        short_name: String,
    ) -> Result<LocalStickerDetail, TinkleError> {
        crate::services::pack_name(&short_name)?;
        let (caller, id) = self
            .request_catalog(StickerQuery::Name(short_name.clone()))
            .await?;
        let Some(id) = id else {
            let result = caller
                .sticker_snapshot(rpc::GET_PACK, |_, _, _, _, revision| {
                    Ok(LocalStickerDetail {
                        revision,
                        pack: None,
                    })
                })
                .await?;
            caller.check_owner_read(None)?;
            return Ok(result);
        };
        let result = caller.local_sticker_pack(id).await?;
        caller.check_owner_read(None)?;
        if result
            .pack
            .as_ref()
            .is_some_and(|p| !p.short_name.eq_ignore_ascii_case(&short_name))
        {
            return Err(closed());
        }
        Ok(result)
    }

    /// None selects a known current head, never the newest previously used version.
    pub async fn local_owned_sticker(
        &self,
        id: i64,
        version: Option<u64>,
    ) -> Result<LocalStickerAsset, TinkleError> {
        if id <= 0 || version == Some(0) {
            return Err(TinkleError::Codec("invalid sticker selector".into()));
        }
        self.sticker_snapshot(
            rpc::GET_STICKER_ASSETS,
            move |db, p, d, account, revision| {
                Ok(LocalStickerAsset {
                    revision,
                    asset: db.local_owned_sticker(p, d, account, revision, id, version)?,
                })
            },
        )
        .await
    }

    /// Explicitly check one owned version or head. A miss carries no replacement pin.
    pub async fn request_owned_sticker(
        &self,
        id: i64,
        version: Option<u64>,
    ) -> Result<LocalStickerAsset, TinkleError> {
        if id <= 0 || version == Some(0) {
            return Err(TinkleError::Codec("invalid sticker selector".into()));
        }
        let (caller, _) = self
            .request_catalog(StickerQuery::Asset(id, version))
            .await?;
        let result = caller.local_owned_sticker(id, version).await?;
        caller.check_owner_read(None)?;
        Ok(result)
    }

    /// Page the committed private library without retrieving packs or their media.
    pub async fn local_sticker_packs(
        &self,
        collection: StickerPackCollection,
        filter: StickerPackFilter,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalStickerPackPage, TinkleError> {
        if !(1..=100).contains(&limit) {
            return Err(TinkleError::Codec("invalid sticker page limit".into()));
        }
        let method = match collection {
            StickerPackCollection::Owned => rpc::GET_OWNED_PACKS,
            StickerPackCollection::Archived => rpc::GET_ARCHIVED_PACKS,
        };
        let owner = self.chat_owner()?;
        let scope = ChatScope::capture(self, owner, method)?;
        let source = scope.check(self)?;
        let account = self.local_collection_account(owner)?.ok_or_else(closed)?;
        let deployment = self.recipient_deployment().await?;
        let expected = account.clone();
        let page = self
            .chat_snapshot(owner, method, move |cache, revision| {
                let binding =
                    format!("packs:{deployment}:{expected}:{revision}:{collection:?}:{filter:?}");
                let after = cache.pages.resolve(cursor.as_deref(), binding.as_bytes())?;
                let rows = cache.db.local_sticker_packs(
                    cache.principal,
                    &deployment,
                    &expected,
                    revision,
                    StickerPackWindow {
                        collection,
                        kind: filter.kind(),
                        after,
                        limit,
                    },
                )?;
                let coverage = if rows.is_some() {
                    LocalCoverage::Complete
                } else {
                    LocalCoverage::Unknown
                };
                let (packs, position) = rows.unwrap_or_default();
                let next = position
                    .map(|n| cache.pages.issue(binding.as_bytes(), n))
                    .transpose()?;
                Ok(LocalStickerPackPage {
                    revision,
                    coverage,
                    packs,
                    next,
                })
            })
            .await?;
        if scope.check(self)? != source
            || self.local_collection_account(owner)?.as_ref() != Some(&account)
        {
            return Err(closed());
        }
        Ok(page)
    }
}
