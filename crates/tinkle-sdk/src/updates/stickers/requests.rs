//! Explicit catalog requests share the existing supervisor and its original writer proof.
use super::*;
use crate::chats::{StickerQuery, StickerRequest};

impl StickerSweep {
    pub(in crate::client::cloud) async fn serve(&mut self, client: &Client, pass: &Pass) {
        let Some(g) = client.call_generation.as_ref() else {
            return;
        };
        let Some(StickerRequest {
            owner,
            account,
            epoch,
            query,
            answer,
        }) = g.sticker_requests.take()
        else {
            return;
        };
        let answer = Arc::new(answer);
        let work = async {
            let current = |client: &Client| {
                !answer.is_closed()
                    && client.check_cloud_generation().is_ok()
                    && client.check_owner_read(Some(owner)).is_ok()
                    && g.sticker_catalog.load(Ordering::SeqCst) == epoch
                    && g.account_incarnation.get() == Some(&pass.incarnation)
                    && g.profile
                        .get()
                        .is_some_and(|p| !p.revoked.is_cancelled() && p.account_digest() == account)
            };
            if !current(client) || pass.principal != format!("user:{owner}") {
                return Err(invalid());
            }
            let mgr = client.live_mgr().await?;
            let hints = mgr.action_hint_revision();
            let pos = client.position(pass).await?;
            let captured = account.clone();
            let (pos, mut views) = client
                .cloud_db(move |db| {
                    let views = pos.foreground_stickers(db, captured)?;
                    Ok((pos, views))
                })
                .await?;
            if !current(client) || mgr.action_hint_revision() != hints {
                return Err(invalid());
            }
            let mut reader = Reader {
                client,
                owner,
                remaining: 2 * 1024 * 1024,
            };
            let result = match query {
                StickerQuery::Search(query, filter) => {
                    let selection = g.sticker_requests.selection(&query, filter, epoch);
                    reader
                        .search(&mut views, query, filter, selection, || {
                            current(client) && mgr.action_hint_revision() == hints
                        })
                        .await
                        .map(|_| None)
                }
                StickerQuery::Name(name) => reader.by_name(&mut views, name).await,
                StickerQuery::Pack(id) => {
                    let q = Requests {
                        packs: vec![(id, 1)],
                        ..Default::default()
                    };
                    q.read(client, owner, &mut views).await.map(|_| Some(id))
                }
                StickerQuery::Asset(id, version) => {
                    let mut q = Requests::default();
                    if let Some(asset_version) = version {
                        q.pins.push(p::AssetReference {
                            asset_id: id,
                            asset_version,
                        });
                    } else {
                        q.heads.push(id);
                    }
                    q.read(client, owner, &mut views).await.map(|_| None)
                }
            };
            if result.is_err() && client.session_state.denied() {
                client
                    .withdraw_denied_read(owner, move |db, current| {
                        views.withdraw_catalog(db, current)
                    })
                    .await?;
                return Err(invalid());
            }
            let id = result?;
            let socket = g.clone();
            let guard = mgr.clone();
            let caller = client.background_clone();
            let ticket = Arc::downgrade(&answer);
            let expected = account.clone();
            let before = pos.sticker_serial();
            let (serial, _) = client
                .cloud_db(move |db| {
                    pos.commit_sticker_turn(db, &views, || {
                        ticket.upgrade().is_some_and(|tx| !tx.is_closed())
                            && socket.sticker_catalog.load(Ordering::SeqCst) == epoch
                            && guard.action_hint_revision() == hints
                            && socket.profile.get().is_some_and(|p| {
                                !p.revoked.is_cancelled() && p.account_digest() == expected
                            })
                            && caller.check_cloud_generation().is_ok()
                            && caller.check_owner_read(Some(owner)).is_ok()
                    })
                })
                .await?;
            if self.serial == before {
                self.serial = serial;
            }
            if !current(client) || mgr.action_hint_revision() != hints {
                return Err(invalid());
            }
            Ok(id)
        };
        let result = timeout(PAGE_TIME, work)
            .await
            .unwrap_or_else(|_| Err(invalid()));
        if let Ok(answer) = Arc::try_unwrap(answer) {
            let _ = answer.send(result);
        }
    }
}

impl Reader<'_> {
    async fn search(
        &mut self,
        views: &mut StickerRefresh,
        query: String,
        filter: crate::chats::StickerPackFilter,
        selection: [u8; 32],
        current: impl Fn() -> bool,
    ) -> Result<(), TinkleError> {
        let kind = filter.kind().unwrap_or_default();
        let mut packs = Vec::new();
        let mut total = None;
        let mut ids = std::collections::HashSet::new();
        let mut budget = lists::PackLists::default();
        for _ in 0..10 {
            if !current() {
                return Err(invalid());
            }
            let offset = packs.len() as i32;
            let request = p::SearchPacksRequest {
                query: query.clone(),
                kind,
                offset,
                limit: 50,
            };
            let bytes = self
                .client
                .update_rpc(rpc::SEARCH_PACKS, &request)
                .await
                .map_err(|mut e| {
                    if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) =
                        &mut e
                    {
                        *message = "sticker search failed".into();
                    }
                    e
                })?;
            budget.check_page(".tinkle.v1.SearchPacksResponse", &bytes)?;
            let page = p::SearchPacksResponse::decode(bytes.as_slice()).map_err(|_| invalid())?;
            if total
                .replace(page.total_count)
                .is_some_and(|n| n != page.total_count)
                || page.total_count < offset + page.packs.len() as i32
                || (page.packs.is_empty() && offset < page.total_count)
                || page.packs.iter().any(|p| {
                    !p.published || p.id <= 0 || (kind != 0 && p.kind != kind) || !ids.insert(p.id)
                })
            {
                return Err(invalid());
            }
            packs.extend(page.packs);
            if packs.len() == page.total_count as usize {
                break;
            }
        }
        views.collection = Some(StickerCollectionRead::Published {
            selection,
            complete: total == Some(packs.len() as i32),
            packs,
        });
        validate_media(views)
    }

    async fn by_name(
        &mut self,
        views: &mut StickerRefresh,
        short_name: String,
    ) -> Result<Option<i64>, TinkleError> {
        let result: Result<p::GetPackByShortNameResponse, _> = self
            .read(
                rpc::GET_PACK_BY_SHORT_NAME,
                &p::GetPackByShortNameRequest {
                    short_name: short_name.clone(),
                },
                ".tinkle.v1.GetPackByShortNameResponse",
                1,
            )
            .await;
        let id = match result {
            Ok(reply) => {
                let pack = reply
                    .pack
                    .filter(|p| p.id > 0 && p.short_name.eq_ignore_ascii_case(&short_name))
                    .ok_or_else(invalid)?;
                let id = pack.id;
                views.packs.push((id, Some(pack)));
                validate_media(views)?;
                Some(id)
            }
            Err(e) if e.code() == crate::ErrorCode::NotFound && !e.is_unknown_outcome() => None,
            Err(e) => return Err(e),
        };
        views.lookup = Some((short_name, id));
        Ok(id)
    }
}
