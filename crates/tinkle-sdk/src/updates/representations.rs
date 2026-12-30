//! Hints select current reads. No read hydrates independently of the page.
use super::*;
use crate::cache_projector::project_entities_to_ops;
use crate::service_catalog::mutation_response::exact_fields;
use p::update::Change;
use std::collections::BTreeMap;
use tinkle_sdk_schema::methods::{
    accountservice::GET_PROFILE_PHOTOS, channelsservice::GET_CHANNELS, messagesservice::GET_CHATS,
    stickersservice::GET_STICKER_ASSETS,
};
use tinkle_sdk_storage::updates::Representation;

#[path = "representations/pins.rs"]
mod pins;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Chat(i64),
    User(i64),
    Asset(i64, u64),
}

#[derive(Clone, Copy)]
struct Demand {
    photo: i64,
    main: i64,
    minimum: u64,
}

#[derive(Default)]
pub(super) struct Requests(BTreeMap<Key, Vec<Demand>>);

impl Requests {
    pub(super) fn add(&mut self, hint: Change) -> Result<(), TinkleError> {
        let (key, photo, main, minimum) = match hint {
            Change::ChatPhotoRepresentationChanged(v) if v.chat_id > 0 && v.photo_id > 0 => (
                Key::Chat(v.chat_id),
                v.photo_id,
                v.main_file_id,
                v.representation_revision,
            ),
            Change::ProfilePhotoRepresentationChanged(v) if v.user_id > 0 && v.photo_id > 0 => (
                Key::User(v.user_id),
                v.photo_id,
                v.main_file_id,
                v.representation_revision,
            ),
            Change::StickerAssetRepresentationChanged(v) => {
                let a = v
                    .asset
                    .filter(|a| a.asset_id > 0 && a.asset_version > 0)
                    .ok_or_else(invalid)?;
                (
                    Key::Asset(a.asset_id, a.asset_version),
                    0,
                    v.main_file_id,
                    v.representation_revision,
                )
            }
            _ => return Err(invalid()),
        };
        if main <= 0 || minimum == 0 {
            return Err(invalid());
        }
        let entries = self.0.entry(key).or_default();
        if let Some(prior) = entries.iter_mut().find(|v| v.photo == photo) {
            prior.identity(photo, main)?;
            prior.minimum = minimum.max(prior.minimum);
        } else {
            entries.push(Demand {
                photo,
                main,
                minimum,
            });
        }
        Ok(())
    }

    pub(super) async fn reconcile(
        self,
        client: &Client,
        pass: &Pass,
        pos: Position,
        applied: &mut Applied,
    ) -> Result<(Position, Option<Guard>), TinkleError> {
        if self.0.is_empty() {
            return Ok((pos, None));
        }
        let owner = client.check_owner_read(None)?;
        let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
        if pass.principal != format!("user:{owner}")
            || generation
                .account_incarnation
                .get()
                .is_some_and(|&id| id != pass.incarnation)
        {
            return Err(invalid());
        }
        let assets =
            applied.stickers.is_none() && self.0.keys().any(|k| matches!(k, Key::Asset(..)));
        let original = pass.clone();
        let deployment = client.recipient_deployment().await?;
        let account = if assets {
            client.local_collection_account(owner)?
        } else {
            None
        };
        let (pos, catalog) = client
            .cloud_db(move |db| {
                let catalog = if let Some(account) = account {
                    pos.check_sender_scope(db, &original, &deployment)?;
                    Some(pos.foreground_stickers(db, account)?)
                } else if assets {
                    Some(pos.sticker_refresh(db, &original, &deployment)?)
                } else {
                    pos.check_sender_scope(db, &original, &deployment)?;
                    None
                };
                Ok((pos, catalog))
            })
            .await?;
        if let Some(catalog) = catalog {
            applied.stickers = Some(Box::new(catalog));
        }
        let manager = client.live_mgr().await?;
        let guard = Guard {
            revision: manager.action_hint_revision(),
            manager,
        };
        let mut reads = Reads {
            client,
            owner,
            guard: &guard,
            remaining: 2 * 1024 * 1024,
        };
        let mut omitted = BTreeMap::new();
        for (key, entries) in self.0 {
            match key {
                Key::Asset(id, version) => {
                    let [demand] = entries.as_slice() else {
                        return Err(invalid());
                    };
                    let asset = reads.asset(applied, id, version, *demand, None).await?;
                    if asset.is_none() {
                        omitted.insert((id, version), *demand);
                    }
                    let catalog = applied.stickers.as_mut().ok_or_else(invalid)?;
                    if catalog.items().any(|v| {
                        v.id == id && v.asset_version == version && Some(v) != asset.as_ref()
                    }) {
                        return Err(invalid());
                    }
                    if let Some((_, _, prior)) = catalog
                        .assets
                        .iter()
                        .find(|v| v.0 == id && v.1 == Some(version))
                    {
                        if *prior != asset {
                            return Err(invalid());
                        }
                    } else {
                        catalog.assets.push((id, Some(version), asset));
                    }
                    applied
                        .representations
                        .push(Representation::Sticker(id, demand.main));
                }
                Key::Chat(id) => {
                    let current = reads.chat(id, &entries).await?;
                    let principal = pass.principal.clone();
                    let old = client
                        .cloud_db(move |db| db.get_chat(&principal, id))
                        .await?;
                    if let Some(row) = old {
                        let mut cached: p::Chat = decode_exact(".tinkle.v1.Chat", &row.proto)?;
                        if cached.chat_id != id {
                            return Err(invalid());
                        }
                        if let Some(photo) = &mut cached.photo {
                            let demand = entries.iter().find(|x| x.photo == photo.photo_id);
                            if let Some(demand) = demand {
                                demand.identity(photo.photo_id, photo.file_id)?;
                            }
                            if let Some(chat) = current.filter(|chat| {
                                chat.photo
                                    .as_ref()
                                    .is_some_and(|x| x.photo_id == photo.photo_id)
                            }) {
                                let value = chat.photo.ok_or_else(invalid)?;
                                if chat.chat_type != cached.chat_type
                                    || value.file_id != photo.file_id
                                {
                                    return Err(invalid());
                                }
                                if demand.is_some() {
                                    // A concurrent title change belongs to the room reader.
                                    // Check the immutable main, then merge only its outputs.
                                    photo.representation_revision = value.representation_revision;
                                    photo.thumbnail = value.thumbnail;
                                    if *photo != value {
                                        return Err(invalid());
                                    }
                                    applied
                                        .representations
                                        .push(Representation::Avatar(Box::new(
                                            project_entities_to_ops(&[], &[cached]),
                                        )));
                                }
                            } else {
                                // Never install a replacement main via an output hint.
                                applied
                                    .representations
                                    .push(Representation::WithdrawChat(id));
                            }
                        }
                    }
                }
                Key::User(id) => {
                    let current = reads.profile(id, &entries).await?;
                    let principal = pass.principal.clone();
                    let old = client
                        .cloud_db(move |db| db.get_user(&principal, id))
                        .await?;
                    if let Some(row) = old {
                        let mut user: p::User = decode_exact(".tinkle.v1.User", &row.proto)?;
                        let Some(p::user::UserType::Data(data)) = user.user_type.as_mut() else {
                            return Err(invalid());
                        };
                        if data.id != id {
                            return Err(invalid());
                        }
                        if let Some(photo) = &mut data.photo {
                            let requested = entries.iter().find(|x| x.photo == photo.photo_id);
                            if let Some(demand) = requested {
                                demand.identity(photo.photo_id, photo.file_id)?;
                            }
                            if let Some(value) = current.filter(|x| x.photo_id == photo.photo_id) {
                                if value.file_id != photo.file_id
                                    || value.inline_preview != photo.inline_preview
                                {
                                    return Err(invalid());
                                }
                                if requested.is_some() {
                                    photo.representation_revision = value.representation_revision;
                                    photo.thumbnail = value.thumbnail;
                                    let ops = project_entities_to_ops(&[user], &[]);
                                    applied
                                        .representations
                                        .push(Representation::Avatar(Box::new(ops)));
                                }
                            } else {
                                applied
                                    .representations
                                    .push(Representation::WithdrawUser(id));
                            }
                        }
                    }
                    // The directory has its own privacy and repair boundary.
                    if id != owner && generation.profile.get().is_some() {
                        let work = applied.account.get_or_insert_with(Default::default);
                        client.bind_recipient_account(owner, work).await?;
                        work.users.insert(id);
                    }
                }
            }
        }
        let pos = reads.recheck_pins(pass, pos, applied, omitted).await?;
        client.check_owner_read(Some(owner))?;
        Ok((pos, Some(guard)))
    }
}

pub(super) struct Guard {
    manager: Arc<SyncManager>,
    revision: u64,
}

impl Guard {
    pub(super) fn current(&self) -> bool {
        self.manager.action_hint_revision() == self.revision
    }
}

struct Reads<'a> {
    client: &'a Client,
    owner: i64,
    guard: &'a Guard,
    remaining: usize,
}

fn decode_exact<T: Message + Default>(name: &str, bytes: &[u8]) -> Result<T, TinkleError> {
    exact_fields(name, bytes)?;
    let value = T::decode(bytes).map_err(|_| invalid())?;
    // Reject truncated uint32 dimensions and ambiguous encodings.
    if value.encode_to_vec() != bytes {
        return Err(invalid());
    }
    Ok(value)
}

impl Reads<'_> {
    async fn read<T: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
        name: &str,
    ) -> Result<T, TinkleError> {
        self.client.check_owner_read(Some(self.owner))?;
        if !self.guard.current() {
            return Err(invalid());
        }
        let bytes = self
            .client
            .update_rpc(method, request)
            .await
            .map_err(|error| match error.code() {
                crate::ErrorCode::PermissionDenied | crate::ErrorCode::Unauthenticated => error,
                _ => invalid(),
            })?;
        self.client.check_owner_read(Some(self.owner))?;
        if !self.guard.current() || bytes.len() > 64 * 1024 {
            return Err(invalid());
        }
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(invalid)?;
        decode_exact(name, &bytes)
    }

    async fn chat(&mut self, id: i64, entries: &[Demand]) -> Result<Option<p::Chat>, TinkleError> {
        let channels: p::GetChannelsResponse = self
            .read(
                GET_CHANNELS,
                &p::GetChannelsRequest {
                    channel_ids: vec![id],
                },
                ".tinkle.v1.GetChannelsResponse",
            )
            .await?;
        let channel = !channels.chats.is_empty();
        let mut rooms = if channel {
            channels.chats
        } else {
            let groups: p::GetChatsResponse = self
                .read(
                    GET_CHATS,
                    &p::GetChatsRequest { chat_ids: vec![id] },
                    ".tinkle.v1.GetChatsResponse",
                )
                .await?;
            groups.chats
        };
        let Some(chat) = rooms.pop() else {
            return Ok(None);
        };
        if !rooms.is_empty()
            || chat.chat_id != id
            || !matches!((channel, chat.chat_type), (true, 2 | 3) | (false, 1))
        {
            return Err(invalid());
        }
        let Some(v) = &chat.photo else {
            return Ok(None);
        };
        if v.photo_id <= 0 || v.file_id <= 0 || v.representation_revision == Some(0) {
            return Err(invalid());
        }
        image(v.metadata.as_ref(), false)?;
        if let Some(demand) = entries.iter().find(|x| x.photo == v.photo_id) {
            demand.identity(v.photo_id, v.file_id)?;
            demand.outputs(
                v.representation_revision,
                v.thumbnail.as_ref(),
                v.inline_preview.as_ref(),
                160,
            )?;
        } else {
            if entries.iter().any(|d| d.main == v.file_id) {
                return Err(invalid());
            }
            validate_outputs(
                v.file_id,
                v.thumbnail.as_ref(),
                v.inline_preview.as_ref(),
                160,
            )?;
        }
        Ok(Some(chat))
    }

    async fn profile(
        &mut self,
        id: i64,
        entries: &[Demand],
    ) -> Result<Option<p::ProfilePhoto>, TinkleError> {
        let own = self.owner == id;
        let gallery: p::GetProfilePhotosResponse = self
            .read(
                GET_PROFILE_PHOTOS,
                &p::GetProfilePhotosRequest {
                    user_id: (!own).then_some(id),
                },
                ".tinkle.v1.GetProfilePhotosResponse",
            )
            .await?;
        let selected = match (own, gallery.gallery_revision, gallery.selected_photo_id) {
            (true, Some(1..), Some(n @ 0..)) if gallery.photos.len() <= 10 => n,
            (false, None, None) if gallery.photos.is_empty() => return Ok(None),
            (false, None, Some(n @ 1..)) if gallery.photos.len() == 1 => n,
            _ => return Err(invalid()),
        };
        let mut seen = HashSet::new();
        let mut matched = None;
        for photo in gallery.photos {
            if photo.user_id != id
                || photo.photo_id <= 0
                || photo.file_id <= 0
                || !seen.insert(photo.photo_id)
                || photo.representation_revision == Some(0)
            {
                return Err(invalid());
            }
            // Older siblings can be frozen. Only the requested entry owes the hint's clock.
            let requested = entries.iter().find(|x| x.photo == photo.photo_id);
            if requested.is_some() || photo.metadata.is_some() {
                image(photo.metadata.as_ref(), true)?;
            }
            validate_outputs(
                photo.file_id,
                photo.thumbnail.as_ref(),
                photo.inline_preview.as_ref(),
                160,
            )?;
            if let Some(demand) = requested {
                demand.identity(photo.photo_id, photo.file_id)?;
                if photo
                    .representation_revision
                    .is_none_or(|r| r < demand.minimum)
                {
                    return Err(invalid());
                }
            }
            if selected == photo.photo_id {
                matched = Some(photo);
            }
        }
        if selected != 0 && !seen.contains(&selected) {
            return Err(invalid());
        }
        // This lane projects only the selected avatar. The independent owner
        // slot-11 withdrawal schedules a complete gallery read, including frozen
        // siblings and the case where the requested photo has disappeared.
        Ok(matched)
    }

    async fn asset(
        &mut self,
        applied: &mut Applied,
        id: i64,
        version: u64,
        demand: Demand,
        message_reference: Option<p::MessageFileReference>,
    ) -> Result<Option<p::StickerView>, TinkleError> {
        let result = self
            .read(
                GET_STICKER_ASSETS,
                &p::GetStickerAssetsRequest {
                    references: vec![p::AssetReference {
                        asset_id: id,
                        asset_version: version,
                    }],
                    message_reference,
                    ..Default::default()
                },
                ".tinkle.v1.GetStickerAssetsResponse",
            )
            .await;
        if result.as_ref().is_err_and(|error| {
            matches!(
                error.code(),
                crate::ErrorCode::PermissionDenied | crate::ErrorCode::Unauthenticated
            )
        }) && self.client.session_state.denied()
        {
            let views = applied.stickers.take().ok_or_else(invalid)?;
            self.client
                .withdraw_denied_read(self.owner, move |db, current| {
                    views.withdraw_catalog(db, current)
                })
                .await?;
            return Err(invalid());
        }
        let mut result: p::GetStickerAssetsResponse = result?;
        let Some(v) = result.assets.pop() else {
            return Ok(None);
        };
        if !result.assets.is_empty()
            || v.id != id
            || v.asset_version != version
            || v.file_id != demand.main
            || v.owner_id <= 0
            || !matches!((v.kind, v.fallback_text.len()), (1, 0) | (2, 1..=64))
        {
            return Err(invalid());
        }
        if v.metadata.is_some() {
            crate::services::asset(
                Some(&p::StickerAssetSource {
                    file_id: v.file_id,
                    metadata: v.metadata.clone(),
                    ..Default::default()
                }),
                v.kind,
            )?;
        }
        demand.outputs(
            v.representation_revision,
            v.thumbnail.as_ref(),
            v.inline_preview.as_ref(),
            128,
        )?;
        Ok(Some(v))
    }
}

impl Demand {
    fn identity(self, photo: i64, main: i64) -> Result<(), TinkleError> {
        if self.photo != photo || self.main != main {
            return Err(invalid());
        }
        Ok(())
    }

    fn outputs(
        self,
        revision: Option<u64>,
        thumbnail: Option<&p::Thumbnail>,
        preview: Option<&p::InlinePreview>,
        max: u32,
    ) -> Result<(), TinkleError> {
        if revision.is_none_or(|r| r < self.minimum) {
            return Err(invalid());
        }
        validate_outputs(self.main, thumbnail, preview, max)
    }
}

fn validate_outputs(
    main: i64,
    thumbnail: Option<&p::Thumbnail>,
    preview: Option<&p::InlinePreview>,
    max: u32,
) -> Result<(), TinkleError> {
    if thumbnail.is_some_and(|v| v.width > max || v.height > max)
        || preview.is_some_and(|v| {
            crate::media::validate_tiny_preview(&v.jpeg).ok() != Some((v.width, v.height))
        })
    {
        return Err(invalid());
    }
    tinkle_sdk_schema::representations::validate_thumbnail(main, thumbnail).map_err(|_| invalid())
}

fn image(metadata: Option<&p::ImageMetadata>, profile: bool) -> Result<(), TinkleError> {
    let m = metadata.ok_or_else(invalid)?;
    let (max, policy) = if profile { (4096, 1) } else { (10000, 2) };
    if !(1..=max).contains(&m.width)
        || !(1..=max).contains(&m.height)
        || !matches!(m.format, 1 | 2)
        || m.animated && (profile || m.format != 2)
        || !m
            .validation
            .as_ref()
            .is_some_and(|v| v.profile == policy && v.version == 1)
    {
        return Err(invalid());
    }
    Ok(())
}
