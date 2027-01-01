use super::*;
use p::{apply_boosts_request::Assignment, room_query_target::Room};
use std::sync::atomic::Ordering;
use tinkle_sdk_storage::boosts::Room as StoredRoom;

fn room(target: p::RoomQueryTarget) -> Result<StoredRoom, E> {
    match target.room {
        Some(Room::ChatId(id @ 1..)) => Ok(StoredRoom::Group(id)),
        Some(Room::ChannelId(id @ 1..)) => Ok(StoredRoom::Channel(id)),
        _ => Err(E::InvalidRequest),
    }
}

impl Attempt {
    pub(super) async fn prepare_boost(
        client: &Client,
        owner: i64,
        revision: u64,
        assignment: Assignment,
        retry: Option<bool>,
    ) -> Result<(Self, p::ApplyBoostsRequest), E> {
        if revision == 0 {
            return Err(E::InvalidRequest);
        }
        if let Assignment::Target(target) = assignment {
            room(target)?;
        }
        let caller = client.own_dialog_scope(owner).await?;
        let scope = Scope::capture(&caller).await?;
        let flight = scope.flight("community/boost")?;
        let inc = scope.cache_incarnation();
        let pending = scope
            .store(move |db, p, s| db.pending_boost(p, s, inc))
            .await?;
        // Check under the assignment flight: a delayed retry must never mint a new key.
        if retry.is_some_and(|expected| expected != pending.is_some()) {
            return Err(E::Conflict);
        }
        let uuid = match &pending {
            Some((id, _)) if valid_operation_key(id) => id.clone(),
            Some(_) => return Err(E::Storage),
            None => key()?,
        };
        let request = p::ApplyBoostsRequest {
            request_id: uuid.clone(),
            expected_revision: revision,
            assignment: Some(assignment),
        };
        let body = request.encode_to_vec();
        if let Some((_, original)) = pending {
            if original != body {
                return Err(E::Conflict);
            }
        } else {
            // Never reconstruct the old room from an acceptance or retry inventory.
            let socket = caller
                .bound_transfer_generation()
                .cloned()
                .ok_or(E::ScopeChanged)?;
            let epoch = socket.boost_changes.load(Ordering::SeqCst);
            // Keep the original session and journal guard with the waiter.
            // Only the nested RPC runs on the runtime's larger stack.
            let reader = caller.background_clone();
            let before = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                reader
                    .boosts()
                    .get_my_boosts(p::GetMyBoostsRequest {})
                    .await
            }))
            .await
            .map_err(|_| E::ScopeChanged)??
            .my_boosts
            .filter(|v| v.revision == revision)
            .and_then(|v| v.slot)
            .ok_or(E::Conflict)?;
            let previous = before.target.map(room).transpose()?;
            let admission = caller.background_clone();
            let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
            let id = uuid.clone();
            let bytes = body.clone();
            scope
                .store(move |db, p, s| {
                    db.begin_boost(p, s, inc, &id, &bytes, previous, before.expires_at, || {
                        !live.is_closed()
                            && admission.check_owner_read(Some(owner)).is_ok()
                            && socket.boost_writers.load(Ordering::SeqCst) == 0
                            && socket.boost_changes.load(Ordering::SeqCst) == epoch
                            && std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .is_ok_and(|now| now.as_secs() < before.expires_at as u64)
                    })
                })
                .await?;
        }
        caller.check_owner_read(Some(owner))?;
        Ok((
            Self {
                caller,
                owner,
                scope,
                _flight: flight,
                slot: "boost".into(),
                uuid,
                body,
            },
            request,
        ))
    }

    pub(super) async fn accept_boost(
        self,
        assignment: Assignment,
        advanced: bool,
        unchanged_expiry: Option<i64>,
    ) -> Result<(), E> {
        let destination = match assignment {
            Assignment::Target(target) => Some(room(target)?),
            Assignment::Release(()) => None,
        };
        let scope = self.scope.clone();
        let caller = self.caller.background_clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        self.scope
            .store(move |db, p, s| {
                db.accept_boost(
                    p,
                    s,
                    scope.cache_incarnation(),
                    &self.uuid,
                    &self.body,
                    destination,
                    advanced,
                    unchanged_expiry,
                    || {
                        !live.is_closed()
                            && scope.check().is_ok()
                            && caller.check_owner_read(Some(self.owner)).is_ok()
                    },
                )
            })
            .await?;
        if let Ok(mgr) = self.caller.live_mgr().await {
            mgr.cloud_hints.fetch_add(1, Ordering::SeqCst);
        }
        self.caller.check_owner_read(Some(self.owner))?;
        Ok(())
    }
}
