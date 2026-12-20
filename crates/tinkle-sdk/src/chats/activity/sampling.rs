use super::*;
use p::room_query_target::Room;

impl Scope {
    pub(super) fn room(&self) -> Option<p::RoomQueryTarget> {
        let p::target::Kind::ChatId(id) = canonical(&self.chat.key).ok()?.kind? else {
            return None;
        };
        let room = match self.access.kind {
            ChatKind::Group => Room::ChatId(id),
            ChatKind::Channel | ChatKind::Broadcast => Room::ChannelId(id),
            _ => return None,
        };
        Some(p::RoomQueryTarget { room: Some(room) })
    }

    async fn sample(&self) -> Result<(), TinkleError> {
        let activity = &self.socket.activity;
        let key = &self.chat.key;
        let ticket = activity.state.borrow().ticket(key);
        let request = p::GetRoomOnlineCountRequest {
            target: Some(self.room().ok_or_else(closed)?),
        };
        let caller = self.chat.client.for_session_generation(self.socket.clone());
        let result = tokio::select! { biased;
            _ = self.retired() => return Err(closed()),
            result = caller.call_raw(rpc::GET_ROOM_ONLINE_COUNT, request.encode_to_vec(), 5000) => result,
        };
        let bytes = result.inspect_err(|error| {
            if denied(error) {
                activity.deny(key);
            }
        })?;
        let sample = activity::sample(&bytes)?;
        self.check().await?;
        activity.sample(self, sample, ticket, false);
        Ok(())
    }
}

impl Client {
    // One bounded page per turn and one RPC at a time. There is no observer demand path.
    pub(crate) async fn supervise_online_counts(&self) {
        // Ordinary transport/repair supervision must not poll cached rooms.
        self.wait_foreground_sync().await;
        loop {
            if let Ok(socket) = self.session_generation() {
                if let Some(&(owner, epoch, _)) = socket.activity.binding.get() {
                    let caller = self
                        .for_read_scope(epoch, socket.source_revision)
                        .for_session_generation(socket.clone());
                    tokio::select! {
                        _ = socket.closed.cancelled() => {},
                        _ = caller.sample_rooms(owner) => {},
                    }
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    async fn sample_rooms(&self, owner: i64) -> Result<(), TinkleError> {
        let mut after = None;
        loop {
            let mut sampled = false;
            self.cache_read_admission(rpc::GET_ROOM_ONLINE_COUNT, &format!("user:{owner}"))?;
            let db = self.sqlite_storage().ok_or_else(closed)?;
            let page = read_db(move || {
                db.local_dialog_page(
                    &format!("user:{owner}"),
                    "",
                    DialogFilter::Space(None),
                    None,
                    after.as_ref(),
                    8,
                )
            })
            .await?;
            for head in page.heads {
                let Some(p::target::Kind::ChatId(id)) = canonical(&head.target_key)?.kind else {
                    continue;
                };
                let chat = self.chat(crate::ChatId::Room(id))?;
                if let Ok(scope) = Scope::capture(&chat, None, true).await {
                    sampled = true;
                    let _ = scope.sample().await;
                    sleep(Duration::from_millis(250)).await;
                }
            }
            after = page.next;
            // Keep the cursor across turns; a large account cannot drive continuous RPCs.
            sleep(Duration::from_secs(if sampled { 20 } else { 2 })).await;
        }
    }
}
