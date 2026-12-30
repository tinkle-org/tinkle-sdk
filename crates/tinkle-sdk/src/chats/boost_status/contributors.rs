//! One explicit management read at a time per room. The page selector is
//! local to the committed window; only Rust sees the server continuation.
use super::*;
use tinkle_sdk_schema::methods::boostsservice::LIST_BOOSTS;
use tinkle_sdk_storage::boosts::{ContributorReply, ContributorRequest};

type Epoch = (u64, Option<u64>, u64, Option<u64>);

/// Only the client clone that owns a projection may defer publication of
/// its comparison floor until the SQLite commit.
#[derive(Clone, Copy)]
pub(crate) enum BoostProjection {
    Status,
    Contributors {
        room: Room,
        ticket: Epoch,
        changes: u64,
        continuation: Option<(u64, i64)>,
    },
}

impl BoostProjection {
    pub(crate) fn before_dispatch(self, client: &Client) -> Result<(), TinkleError> {
        if let Self::Contributors {
            room,
            ticket,
            changes,
            continuation,
        } = self
        {
            let g = client.bound_transfer_generation().ok_or_else(closed)?;
            let rooms = g.activity.boost_status.get().ok_or_else(closed)?;
            if g.closed.is_cancelled()
                || g.boost_changes.load(SeqCst) != changes
                || g.boost_writers.load(SeqCst) != 0
                || rooms.management_epoch(room) != Some(ticket)
                || rooms.state().pending.contains_key(&room)
            {
                return Err(closed());
            }
            if let Some((revision, deadline)) = continuation {
                g.activity.check_boost_revision(room, revision, false)?;
                if now()? >= deadline || !rooms.visible(room, revision) {
                    return Err(closed());
                }
            }
        }
        Ok(())
    }
}

/// A missing page basis means unknown, not an empty list. Only an explicit
/// lookup can populate `user_id` and `boosting`, including a confirmed false.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalBoostContributors {
    pub revision: i64,
    pub room_revision: Option<u64>,
    pub page_basis: Option<i64>,
    pub user_ids: Vec<i64>,
    pub has_more: bool,
    pub user_id: Option<i64>,
    pub boosting: Option<bool>,
}

impl RoomStatuses {
    pub(crate) fn deny_contributors(&self, target: Option<p::RoomQueryTarget>) {
        if let Some(room) = selector(target) {
            self.withdraw_management(room);
        }
    }

    fn withdraw_management(&self, room: Room) {
        let mut s = self.state();
        if s.lease != self.lease || s.closed || !s.contributor_changes.contains_key(&room) {
            return;
        }
        if s.contributor_pending.insert(room) {
            s.epoch = s.epoch.wrapping_add(1);
            let epoch = s.epoch;
            s.contributor_changes.insert(room, epoch);
            self.backlog.withdraw.notify_one();
        }
    }

    // A completed withdrawal still fences a local selection made before it.
    fn management_epoch(&self, room: Room) -> Option<Epoch> {
        let s = self.state();
        if s.lease != self.lease
            || s.closed
            || s.all
            || s.denied.contains(&room)
            || s.contributor_pending.contains(&room)
            || s.pending.get(&room) == Some(&0)
        {
            return None;
        }
        Some((
            s.cleared,
            s.withdrawn.get(&room).copied(),
            *s.contributor_changes.get(&room)?,
            s.floors.get(&room).copied(),
        ))
    }

    fn reserve_management(&self, room: Room) -> Result<Attempt<'_>, TinkleError> {
        let mut s = self.state();
        if s.lease != self.lease
            || s.closed
            || s.all
            || s.denied.contains(&room)
            || s.pending.contains_key(&room)
            || s.contributor_pending.contains(&room)
            || (s.contributor_changes.len() >= LIMIT && !s.contributor_changes.contains_key(&room))
            || !s.contributor_requests.insert(room)
        {
            return Err(closed());
        }
        // Even without a foreground aggregate scan, access changes must now
        // reach the withdrawal writer for this socket.
        s.active = true;
        s.contributor_changes.entry(room).or_default();
        Ok(Attempt {
            scope: self,
            room,
            dispatched: false,
        })
    }
}

struct Attempt<'a> {
    scope: &'a RoomStatuses,
    room: Room,
    dispatched: bool,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if self.dispatched {
            self.scope.withdraw_management(self.room);
        }
        let mut s = self.scope.state();
        if s.lease == self.scope.lease {
            s.contributor_requests.remove(&self.room);
        }
    }
}

fn now() -> Result<i64, TinkleError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|t| t.as_secs() as i64)
        .map_err(|_| closed())
}

impl Chat {
    fn boost_room(&self, channel: bool) -> Result<Room, TinkleError> {
        let id = room_target(Some(canonical(&self.key)?)).ok_or_else(closed)?;
        Ok(if channel {
            Room::Channel(id)
        } else {
            Room::Group(id)
        })
    }

    /// Read the last committed management window without connecting or fetching.
    pub async fn local_boost_contributors(
        &self,
        channel: bool,
    ) -> Result<LocalBoostContributors, TinkleError> {
        let source = self.scope.check(&self.client)?;
        let room = self.boost_room(channel)?;
        let socket = self.client.session_generation().ok();
        let rooms = socket.as_ref().and_then(|g| g.activity.boost_status.get());
        let epoch = rooms.and_then(|s| s.management_epoch(room));
        let selected = rooms.cloned().filter(|_| epoch.is_some());
        let (revision, row) = self
            .client
            .chat_snapshot(self.scope.owner, LIST_BOOSTS, move |cache, revision| {
                let row = match selected {
                    Some(s)
                        if s.source == cache.source
                            && s.principal == cache.principal
                            && candidate(cache.db, cache.principal, id(room))?
                                .is_some_and(|(r, _)| r == room) =>
                    {
                        cache
                            .db
                            .local_contributors(cache.principal, cache.source, room, s.lease)?
                            .filter(|row| s.visible(room, row.revision))
                    }
                    _ => None,
                };
                Ok((revision, row))
            })
            .await?;
        if self.scope.check(&self.client)? != source {
            return Err(closed());
        }
        if let Some(value) = &row {
            let g = socket.as_ref().ok_or_else(closed)?;
            let s = rooms.ok_or_else(closed)?;
            g.activity
                .check_boost_revision(room, value.revision, false)?;
            if !self.client.session_state.active_on(g)
                || g.closed.is_cancelled()
                || g.boost_writers.load(SeqCst) != 0
                || now()? >= value.expires_at
                || !s.visible(room, value.revision)
                || s.management_epoch(room) != epoch
            {
                return Err(closed());
            }
        }
        let room_revision = row.as_ref().map(|v| v.revision);
        let lookup = row.as_ref().and_then(|v| v.lookup);
        let page = row.and_then(|v| v.page);
        Ok(LocalBoostContributors {
            revision,
            room_revision,
            page_basis: page.as_ref().map(|p| p.basis),
            has_more: page.as_ref().is_some_and(|p| !p.next.is_empty()),
            user_ids: page.map(|p| p.user_ids).unwrap_or_default(),
            user_id: lookup.map(|v| v.0),
            boosting: lookup.map(|v| v.1),
        })
    }

    /// Request a first page or advance the exact page currently displayed.
    pub async fn request_boost_contributors(
        &self,
        channel: bool,
        after: Option<i64>,
    ) -> Result<(), TinkleError> {
        if after.is_some_and(|v| v <= 0) {
            return Err(TinkleError::Configuration(
                "invalid contributor page".into(),
            ));
        }
        self.request_management(channel, ContributorRequest::Page(after.unwrap_or_default()))
            .await
    }

    /// Check one positive account ID, independently of any page or count.
    pub async fn request_boost_lookup(
        &self,
        channel: bool,
        user_id: i64,
    ) -> Result<(), TinkleError> {
        if user_id <= 0 {
            return Err(TinkleError::Configuration(
                "invalid contributor account".into(),
            ));
        }
        self.request_management(channel, ContributorRequest::Lookup(user_id))
            .await
    }

    async fn request_management(
        &self,
        channel: bool,
        request: ContributorRequest,
    ) -> Result<(), TinkleError> {
        let source = self.scope.check(&self.client)?;
        let owner = self.scope.owner;
        let room = self.boost_room(channel)?;
        let g = self.client.session_generation()?;
        let mut caller = self.client.for_session_generation(g.clone());
        caller.check_owner_read(Some(owner))?;
        let scope = g
            .activity
            .boost_status
            .get()
            .filter(|s| s.source == source && s.principal == self.scope.principal)
            .ok_or_else(closed)?;
        let mut attempt = scope.reserve_management(room)?;
        let ticket = scope.management_epoch(room).ok_or_else(closed)?;
        let changes = g.boost_changes.load(SeqCst);
        let bound = scope.clone();
        let (generation, proof) = caller
            .cloud_db(move |db| {
                let p = &bound.principal;
                let before = db.capture_dialog_scope(p)?;
                let (kind, generation) =
                    candidate(db, p, id(room))?.ok_or(StorageError::CacheScopeChanged)?;
                let proof = db.contributor_read(p, &bound.source, room, bound.lease, request)?;
                if kind != room
                    || proof.incarnation() != bound.incarnation
                    || db.capture_dialog_scope(p)? != before
                {
                    return Err(StorageError::CacheScopeChanged);
                }
                Ok((generation, proof))
            })
            .await?;
        let socket = g.clone();
        let bound = scope.clone();
        let client = caller.background_clone();
        let current = move || {
            client.check_owner_read(Some(owner)).is_ok()
                && !socket.closed.is_cancelled()
                && socket.boost_writers.load(SeqCst) == 0
                && socket.boost_changes.load(SeqCst) == changes
                && bound.management_epoch(room) == Some(ticket)
        };
        if !current() {
            return Err(closed());
        }
        let target = Some(p::RoomQueryTarget {
            room: Some(match room {
                Room::Group(n) => p::room_query_target::Room::ChatId(n),
                Room::Channel(n) => p::room_query_target::Room::ChannelId(n),
            }),
        });
        let expires = now()? + 60;
        caller.boost_projection = Some(Arc::new(BoostProjection::Contributors {
            room,
            ticket,
            changes,
            continuation: proof.continuation_scope(),
        }));
        attempt.dispatched = true;
        let reply = match request {
            ContributorRequest::Page(_) => {
                let page = caller
                    .boosts()
                    .list_boosts(p::ListBoostsRequest {
                        target,
                        page_size: 25,
                        page_token: proof.next_token().to_owned(),
                    })
                    .await?;
                ContributorReply::Page {
                    revision: page.revision,
                    user_ids: page.user_ids,
                    next: page.next_page_token,
                    basis: (rand::random::<i64>() & i64::MAX).max(1),
                }
            }
            ContributorRequest::Lookup(user_id) => {
                let result = caller
                    .boosts()
                    .get_user_boosts(p::GetUserBoostsRequest { target, user_id })
                    .await?;
                ContributorReply::Lookup {
                    revision: result.revision,
                    boosting: result.boosting,
                }
            }
        };
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        let revision = match &reply {
            ContributorReply::Page { revision, .. } | ContributorReply::Lookup { revision, .. } => {
                *revision
            }
        };
        let bound = scope.clone();
        let socket = g.clone();
        caller
            .cloud_db(move |db| {
                if candidate(db, &bound.principal, id(room))? != Some((room, generation)) {
                    return Err(StorageError::CacheScopeChanged);
                }
                proof.commit(db, reply, expires, || {
                    !live.is_closed()
                        && current()
                        && bound.visible(room, revision)
                        && socket
                            .activity
                            .check_boost_revision(room, revision, true)
                            .is_ok()
                })
            })
            .await?;
        if self.scope.check(&self.client)? != source || scope.management_epoch(room) != Some(ticket)
        {
            return Err(closed());
        }
        g.activity.check_boost_revision(room, revision, false)?;
        attempt.dispatched = false;
        Ok(())
    }
}
