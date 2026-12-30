//! Live photo commands have no recipient position. A room hint selects a
//! current read, never a photo from the operation or a membership decision.
use super::*;
use crate::{
    cache_projector::project_entities_to_ops,
    cache_read::closed,
    response_updates::{PhotoRooms, RoomRead},
    service_catalog::mutation_response::exact_fields,
};
use tinkle_sdk_schema::methods::{channelsservice::GET_CHANNELS, messagesservice::GET_CHATS};

impl Client {
    /// Hand off independently framed removals before any current-room reads.
    /// The caller owns the original admission permit and deadline throughout.
    pub(crate) async fn deliver_photo_room_reply(
        &self,
        proof: (i64, DialogCacheFence),
        entries: &[p::Update],
        barrier: Option<WithdrawalBarrier>,
        rooms: PhotoRooms,
        budget: &ElapsedDeadline,
    ) -> Result<(), TinkleError> {
        let owner = proof.0;
        let cache = proof.1.incarnation();
        self.deliver_withdrawals(proof, entries, barrier, &rooms.removed)
            .await?;
        self.check_owner_read(Some(owner))?;
        let generation = self.bound_transfer_generation().ok_or_else(closed)?;
        // Also fence a held dialog projection. ChatRemoved is not DialogRemoved.
        generation.dialogs.hint(&[]);
        let manager = self.live_mgr().await?;
        let revision = generation.dialogs.revision();
        let action = manager.action_hint_revision();
        // Match the room reader's 32 calls / 2 MiB ceiling. Read failures
        // cannot change the outbox decision or authorize a command retry.
        for (id, demand) in rooms.reads.into_iter().take(32) {
            self.check_owner_read(Some(owner))?;
            if budget.check().is_err()
                || generation.dialogs.revision() != revision
                || manager.action_hint_revision() != action
            {
                break;
            }
            let principal = format!("user:{owner}");
            let (fence, row) = self
                .cloud_db(move |db| {
                    let fence = db.capture_dialog_scope(&principal)?;
                    Ok((fence, db.get_chat(&principal, id)?))
                })
                .await?;
            if fence.incarnation() != cache {
                return Err(closed());
            }
            // No cached entity to repair, or no trusted route. Never guess
            // the kind of an arbitrary sibling from the command's group ID.
            let Some(row) = row else { continue };
            if row.proto.len() > 65536 {
                continue;
            }
            let Some(channel) = crate::chats::is_channel(&row) else {
                continue;
            };
            let Ok(old) = p::Chat::decode(&*row.proto) else {
                continue;
            };
            if !demand.basic && !old.photo.as_ref().is_some_and(|p| demand.matches(p)) {
                continue;
            }
            self.check_owner_read(Some(owner))?;
            let Ok(mut current) = self.read_photo_room(id, channel, budget).await else {
                continue;
            };
            if current
                .as_ref()
                .is_some_and(|room| !demand.accepts(&old, room))
            {
                continue;
            }
            // An exact representation read withholding the photo withdraws
            // only its selected cached entity, not the conversation.
            if !demand.basic && current.as_ref().is_some_and(|r| r.photo.is_none()) {
                current = None;
            }
            let ops = current.map(|room| project_entities_to_ops(&[], &[room]));
            let caller = self.background_clone();
            let socket = generation.clone();
            let mgr = manager.clone();
            let cutoff = budget.clone();
            let _ = self
                .cloud_db(move |db| {
                    fence.repair_reply_chat(db, id, demand.basic, ops.as_ref(), || {
                        caller.check_owner_read(Some(owner)).is_ok()
                            && socket.dialogs.revision() == revision
                            && mgr.action_hint_revision() == action
                            && cutoff.check().is_ok()
                    })
                })
                .await;
        }
        if self.dialog_incarnation(owner).await? != Some(cache) {
            return Err(closed());
        }
        self.check_read_owner(owner)
    }

    async fn read_photo_room(
        &self,
        id: i64,
        channel: bool,
        budget: &ElapsedDeadline,
    ) -> Result<Option<p::Chat>, TinkleError> {
        let (method, name, request) = if channel {
            (
                GET_CHANNELS,
                ".tinkle.v1.GetChannelsResponse",
                p::GetChannelsRequest {
                    channel_ids: vec![id],
                }
                .encode_to_vec(),
            )
        } else {
            (
                GET_CHATS,
                ".tinkle.v1.GetChatsResponse",
                p::GetChatsRequest { chat_ids: vec![id] }.encode_to_vec(),
            )
        };
        let wire = self
            .call_initialized_with_budget(
                method,
                Zeroizing::new(request),
                budget,
                &CancelToken::new(),
                None,
                None,
            )
            .await?;
        if wire.len() > 65536 {
            return Err(closed());
        }
        exact_fields(name, &wire)?;
        let rooms = if channel {
            p::GetChannelsResponse::decode(&*wire)
                .map_err(|_| closed())?
                .chats
        } else {
            p::GetChatsResponse::decode(&*wire)
                .map_err(|_| closed())?
                .chats
        };
        crate::representation_refresh::select_photo_room(rooms, id, channel).map_err(|_| closed())
    }
}

impl RoomRead {
    fn matches(&self, photo: &p::ChatPhoto) -> bool {
        self.representations
            .iter()
            .any(|v| v.photo_id == photo.photo_id && v.main_file_id == photo.file_id)
    }

    pub(crate) fn accepts(&self, old: &p::Chat, current: &p::Chat) -> bool {
        if old.chat_type != current.chat_type
            || current.participants_count < 0
            || current.owner_id < 0
            || matches!(
                current.chat_type(),
                p::ChatType::Channel | p::ChatType::Broadcast
            ) && !crate::sending::direct::rooms::channel_metadata(current)
        {
            return false;
        }
        let Some(photo) = &current.photo else {
            return true;
        };
        let Some(revision @ 1..) = photo.representation_revision else {
            return false;
        };
        if !crate::sending::actions::chat_photo::valid_representation(photo)
            || !self.basic && !self.matches(photo)
            || old.photo.as_ref().is_some_and(|previous| {
                (!self.basic || previous.photo_id == photo.photo_id)
                    && !crate::action_api::same_or_enriched(previous, photo)
            })
        {
            return false;
        }
        self.representations.iter().all(|v| {
            v.photo_id != photo.photo_id
                || v.main_file_id == photo.file_id && v.representation_revision <= revision
        })
    }
}
