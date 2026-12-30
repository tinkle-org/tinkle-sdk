//! One dialog per turn. Lists advance by at most one live page each; neither
//! a dialog nor a completed traversal is a persistent authorization grant.
use super::*;
use crate::chats::{RoomList, RoomProjection, RoomRow};
use crate::service_catalog::mutation_response::exact_fields;
use p::{ChannelParticipantFilter as Filter, ChannelParticipantRole as Role};
use tinkle_sdk_schema::methods::{channelsservice as channels, messagesservice as messages};

#[path = "room_state/pages.rs"]
mod pages;
#[cfg(test)]
#[path = "room_state/tests.rs"]
mod tests;

const PAGE: i32 = 100;
const MAX_ROWS: usize = 10_000;

#[derive(Default)]
pub(in crate::client::cloud) struct RoomSweep {
    after: i64,
}

impl RoomSweep {
    pub(in crate::client::cloud) async fn turn(
        &mut self,
        client: &Client,
        pass: &Pass,
    ) -> Result<Status, TinkleError> {
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        let Some(profile) = g.profile.get() else {
            return Ok(Status::CaughtUp);
        };
        g.bind_display();
        let owner = client.check_owner_read(Some(profile.owner))?;
        if pass.principal != format!("user:{owner}")
            || g.account_incarnation.get() != Some(&pass.incarnation)
        {
            return Err(invalid());
        }
        let session = client
            .session_state
            .preference_epoch(g)
            .ok_or_else(invalid)?
            .0
            .to_be_bytes();
        let deployment = format!(
            "{}:{}",
            client.recipient_deployment().await?,
            profile.account_digest()
        );
        let batch = g.room_demand.batch().map_err(|_| invalid())?;
        let epoch = batch.epoch;
        let pending = batch.ids();
        let overflow = batch.overflow;
        let caller = client.background_clone();
        let q = pass.clone();
        // Storage already wraps among due rooms. No claim means idle, not
        // that another turn is needed to reset the round-robin cursor.
        let after = self.after;
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        let claim = client
            .cloud_db(move |db| {
                let current = || !live.is_closed() && caller.check_owner_read(Some(owner)).is_ok();
                if pending.as_ref().is_none_or(|ids| !ids.is_empty()) {
                    db.apply_room_hints(
                        &q,
                        pending.as_deref(),
                        Some((&deployment, session, &batch.routes)),
                        overflow,
                        current,
                    )?;
                }
                db.claim_room(
                    &q,
                    deployment,
                    session,
                    after,
                    RoomProjection::now()?,
                    current,
                )
            })
            .await?;
        if !g.room_demand.flushed(epoch) {
            return Ok(Status::CatchingUp);
        }
        if overflow {
            g.dialogs.hint(&[]);
            return Ok(Status::CatchingUp);
        }
        let Some(mut claim) = claim else {
            return Ok(Status::CaughtUp);
        };
        let id = claim.id;
        self.after = id;
        let reads = g.room_demand.reads(id).map_err(|_| invalid())?;
        let dialogs = g.dialogs.revision();
        let now = RoomProjection::now().map_err(|_| invalid())?;
        let mut reader = Reader {
            client,
            owner,
            id,
            remaining: 2 * 1024 * 1024,
            failed: false,
        };
        let read = async {
            let kind = if let Some(kind) = claim.route {
                if !claim.chat.is_empty() && rooms::cached_kind(id, &claim.chat) != Some(kind) {
                    return Err(invalid());
                }
                kind
            } else {
                let dialog = p::Dialog::decode(claim.dialog.as_slice()).map_err(|_| invalid())?;
                if claim.dialog.len() > 65536
                    || dialog.target.and_then(|t| t.kind) != Some(p::target::Kind::ChatId(id))
                {
                    return Err(invalid());
                }
                crate::chats::validate_read_state(&dialog)?;
                rooms::cached_kind(id, &claim.chat).ok_or_else(invalid)?
            };
            let previous = claim
                .previous
                .take()
                .and_then(|v| g.room_demand.open(id, v).ok())
                .filter(|v| {
                    v.chat.chat_id == id
                        && v.chat.chat_type == kind
                        && v.observed <= now
                        && now < v.expires
                        && v.more()
                });
            let mut room = match previous {
                Some(v) => v,
                None => {
                    if reads.basic && claim.route.is_none() {
                        if reader.refresh_basic(kind, &claim.chat).await? {
                            // The entity replacement invalidated the claim. Take a
                            // new one under its new provenance on the next turn.
                            return Ok(None);
                        }
                    } else if claim.route.is_some() {
                        reader.confirm_route(kind).await?.ok_or_else(invalid)?;
                    }
                    let mut room = reader.details(kind, now).await?;
                    if room
                        .settings
                        .as_ref()
                        .is_some_and(|v| v.can_view_participants)
                        && room
                            .exact
                            .iter()
                            .any(|v| v.id == owner && v.role() != Role::Banned)
                    {
                        for &user_id in reads.subjects.iter().filter(|&&id| id != owner) {
                            room.exact
                                .push(reader.participant(user_id, room.chat.owner_id).await?);
                        }
                    }
                    room
                }
            };
            reader.advance(&mut room).await?;
            if room.encoded_len() > 2 * 1024 * 1024 - 28
                || room.expires <= RoomProjection::now().map_err(|_| invalid())?
            {
                return Err(invalid());
            }
            Ok(Some(room))
        };
        let (value, due, expires) = match timeout(PAGE_TIME, read).await {
            Ok(Ok(None)) => {
                g.room_demand.completed(id, true);
                return Ok(Status::CatchingUp);
            }
            Ok(Ok(Some(room))) => {
                let due = if room.more() { 0 } else { room.expires };
                let value = g.room_demand.seal(id, &room).map_err(|_| invalid())?;
                (Some(value), due, room.expires)
            }
            _ => {
                reader.failed = true;
                (None, now + 30_000, now + 30_000)
            }
        };
        if g.room_demand.visible(id).is_none() || g.dialogs.revision() != dialogs {
            return Ok(Status::CatchingUp);
        }
        let caller = client.background_clone();
        let socket = g.clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        let result = client
            .cloud_db(move |db| {
                claim.finish(db, value, due, expires, || {
                    !live.is_closed()
                        && caller.check_owner_read(Some(owner)).is_ok()
                        && socket.dialogs.revision() == dialogs
                        && socket.room_demand.visible(id).is_some()
                })
            })
            .await;
        if result.is_err() {
            g.room_demand.changed(id);
            return Ok(Status::Failed);
        }
        Ok(if reader.failed {
            Status::Failed
        } else {
            g.room_demand.completed(id, false);
            Status::CatchingUp
        })
    }
}

struct Reader<'a> {
    client: &'a Client,
    owner: i64,
    id: i64,
    remaining: usize,
    failed: bool,
}

impl Reader<'_> {
    // ChatAdded contributes only a selector, even when it embeds a full chat.
    async fn confirm_route(&mut self, kind: i32) -> Result<Option<p::Chat>, TinkleError> {
        let id = self.id;
        let chats = match kind {
            1 => {
                self.read::<p::GetChatsResponse>(
                    messages::GET_CHATS,
                    &p::GetChatsRequest { chat_ids: vec![id] },
                )
                .await?
                .chats
            }
            2 | 3 => {
                self.read::<p::GetChannelsResponse>(
                    channels::GET_CHANNELS,
                    &p::GetChannelsRequest {
                        channel_ids: vec![id],
                    },
                )
                .await?
                .chats
            }
            _ => return Err(invalid()),
        };
        if chats.is_empty() {
            return Ok(None);
        }
        let [chat] = chats.as_slice() else {
            return Err(invalid());
        };
        if chat.chat_id != id
            || chat.chat_type != kind
            || chat.owner_id < 0
            || chat.participants_count < 0
            || !crate::sending::direct::rooms::title(&chat.title)
        {
            return Err(invalid());
        }
        Ok(chats.into_iter().next())
    }

    async fn refresh_basic(&mut self, kind: i32, old: &[u8]) -> Result<bool, TinkleError> {
        let owner = self.owner;
        let id = self.id;
        let principal = format!("user:{owner}");
        let original = old.to_vec();
        let fence = self
            .client
            .cloud_db(move |db| {
                let fence = db.capture_dialog_scope(&principal)?;
                if db
                    .get_chat(&principal, id)?
                    .is_none_or(|v| v.proto != original)
                {
                    return Err(StorageError::CacheScopeChanged);
                }
                Ok(fence)
            })
            .await?;
        let current = self.confirm_route(kind).await?;
        if let Some(room) = &current {
            let previous = p::Chat::decode(old).map_err(|_| invalid())?;
            let basic = crate::response_updates::RoomRead {
                basic: true,
                ..Default::default()
            };
            if !basic.accepts(&previous, room) {
                return Err(invalid());
            }
            if *room == previous {
                return Ok(false);
            }
        }
        let ops = current.map(|r| crate::cache_projector::project_entities_to_ops(&[], &[r]));
        let caller = self.client.background_clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        self.client
            .cloud_db(move |db| {
                fence.repair_reply_chat(db, id, true, ops.as_ref(), || {
                    !live.is_closed()
                        && caller.check_owner_read(Some(owner)).is_ok()
                        && caller
                            .call_generation
                            .as_ref()
                            .is_some_and(|g| g.room_demand.visible(id).is_some())
                })
            })
            .await?;
        Ok(true)
    }

    async fn participant(&mut self, user_id: i64, owner: i64) -> Result<RoomRow, TinkleError> {
        let req = p::GetParticipantRequest {
            channel_id: self.id,
            user_id,
        };
        let r: p::GetParticipantResponse = self.read(channels::GET_PARTICIPANT, &req).await?;
        let row = pages::participant(r.participant.ok_or_else(invalid)?, owner)?;
        (row.id == user_id).then_some(row).ok_or_else(invalid)
    }

    async fn read<T: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
    ) -> Result<T, TinkleError> {
        let g = self.client.call_generation.as_ref().ok_or_else(invalid)?;
        if g.room_demand.visible(self.id).is_none() {
            return Err(invalid());
        }
        self.client.check_owner_read(Some(self.owner))?;
        let wire = self.client.update_rpc(method, request).await?;
        self.client.check_owner_read(Some(self.owner))?;
        self.remaining = self.remaining.checked_sub(wire.len()).ok_or_else(invalid)?;
        let rpc = tinkle_sdk_schema::methods::RPC_INVENTORY
            .iter()
            .find(|v| v.path == method)
            .ok_or_else(invalid)?;
        exact_fields(rpc.output_type, &wire)?;
        T::decode(wire.as_slice()).map_err(|_| invalid())
    }

    async fn details(&mut self, kind: i32, now: i64) -> Result<RoomProjection, TinkleError> {
        let id = self.id;
        let mut out = RoomProjection {
            observed: now,
            expires: now + 300_000,
            ..Default::default()
        };
        if kind == 1 {
            let r: p::GetChatDetailsResponse = self
                .read(
                    messages::GET_CHAT_DETAILS,
                    &p::GetChatDetailsRequest { chat_id: id },
                )
                .await?;
            let mut d = r.chat_details.ok_or_else(invalid)?;
            out.chat = d.chat.take().ok_or_else(invalid)?;
            if !RoomProjection::valid_ttl(d.ttl_period) {
                return Err(invalid());
            }
            out.ttl = Some(d.ttl_period);
            pages::group(&mut out, d)?;
        } else {
            let r: p::GetFullChannelResponse = self
                .read(
                    channels::GET_FULL_CHANNEL,
                    &p::GetFullChannelRequest { channel_id: id },
                )
                .await?;
            let mut full = r.full_channel.ok_or_else(invalid)?;
            crate::sending::direct::rooms::check_settings(id, &full)?;
            if full.slow_mode_seconds > 86_400 {
                return Err(invalid());
            }
            out.chat = full.chat.take().ok_or_else(invalid)?;
            out.chat.about = std::mem::take(&mut full.about);
            out.chat.participants_count = full.participants_count;
            full.slow_mode_next_send_date = None;
            #[cfg(tinkle_channel_usernames)]
            {
                full.usernames = None;
            }
            out.settings = Some(full);
        }
        let c = &mut out.chat;
        let valid = if kind == 1 {
            c.owner_id > 0
                && c.participants_count >= 0
                && crate::sending::direct::rooms::title(&c.title)
                && !c.about.contains('\0')
                && c.about.chars().count() <= 2000
        } else {
            crate::sending::direct::rooms::channel_metadata(c)
        };
        if c.chat_id != id || c.chat_type != kind || !valid {
            return Err(invalid());
        }
        c.date = None;
        if let Some(photo) = &mut c.photo {
            if !RoomProjection::valid_photo(photo) {
                return Err(invalid());
            }
            *photo = p::ChatPhoto {
                photo_id: photo.photo_id,
                file_id: photo.file_id,
                ..Default::default()
            };
        }
        if kind != 1 {
            let viewer = self.participant(self.owner, out.chat.owner_id).await;
            match viewer {
                Ok(row) => out.exact.push(row),
                Err(_) => self.failed = true,
            }
        }
        Ok(out)
    }
}
