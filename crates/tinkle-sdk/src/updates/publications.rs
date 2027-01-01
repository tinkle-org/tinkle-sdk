//! Viewer-bound metadata only. An observed revision never authorizes a file or body.
use super::*;
use crate::service_catalog::mutation_response::exact_fields;
use p::update::Change;
use sha2::{Digest, Sha256};
use tinkle_sdk_schema::methods::socialservice as rpc;
use tinkle_sdk_storage::updates::publications::{Fact, Scope, Snapshot};
#[path = "social.rs"]
pub(super) mod social;

#[derive(Default)]
pub(super) struct Requests {
    facts: Vec<Fact>,
    authors: Vec<i64>,
    items: Vec<Scope>,
}

fn timestamp(value: Option<prost_types::Timestamp>) -> Result<prost_types::Timestamp, TinkleError> {
    value
        .filter(|v| {
            (1..=253402300799).contains(&v.seconds) && (0..1_000_000_000).contains(&v.nanos)
        })
        .ok_or_else(invalid)
}

fn audience(viewer: &str, author: i64, policy: Option<&p::SocialAudience>) -> bool {
    if author <= 0 {
        return false;
    }
    if viewer != format!("user:{author}") {
        return policy.is_none();
    }
    policy.is_some_and(|a| match a.mode {
        1 | 3 => a.user_ids.is_empty(),
        2 => {
            let mut seen = HashSet::new();
            (1..=1024).contains(&a.user_ids.len())
                && a.user_ids
                    .iter()
                    .all(|&id| id > 0 && id != author && seen.insert(id))
        }
        _ => false,
    })
}

fn media(item: &p::SocialMedia) -> bool {
    use p::social_media::Kind;
    item.file_id > 0
        && match &item.kind {
            Some(Kind::Photo(v)) => {
                (1..=10000).contains(&v.width)
                    && (1..=10000).contains(&v.height)
                    && (v.format == 2 || v.format == 1 && !v.animated)
                    && v.validation
                        .is_some_and(|m| m.profile == 2 && m.version == 1)
            }
            Some(Kind::Video(v)) => {
                v.width.max(v.height) <= 1920
                    && (1..=1080).contains(&v.width.min(v.height))
                    && v.duration_ms > 0
                    && v.codec.as_deref() == Some("h264")
                    && v.validation
                        .is_some_and(|m| m.profile == 3 && m.version == 1)
            }
            None => false,
        }
}

fn caption(value: Option<&p::SocialCaption>) -> bool {
    value.is_none_or(|c| {
        c.text.len() < 65536
            && c.entities
                .iter()
                .all(|e| e.r#type != p::EntityType::CustomEmoji as i32)
            && crate::services::entities(&c.text, &c.entities).is_ok()
    })
}

fn post(v: p::Post, viewer: &str, exact: bool) -> Result<Fact, TinkleError> {
    if v.post_id <= 0
        || !caption(v.caption.as_ref())
        || v.revision == 0
        || !audience(viewer, v.author_id, v.audience.as_ref())
        || !(1..=10).contains(&v.media.len())
        || !v.media.iter().all(media)
        || v.liked_by_me && v.like_count == 0
    {
        return Err(invalid());
    }
    Ok(Fact::Item(Snapshot {
        // Unlike the separate Daily seen marker, both likes fields belong
        // to the viewer/Post revision. A hint is not a count or a toggle.
        digest: Sha256::digest(v.encode_to_vec()).into(),
        legacy_seen_digest: None,
        scope: Scope::Post(v.post_id),
        author: v.author_id,
        published: timestamp(v.published_at)?.seconds,
        revision: v.revision,
        seen: false,
        likes: Some((v.like_count, v.liked_by_me)),
        exact,
    }))
}

fn daily_snapshot(mut v: p::Daily, viewer: &str, exact: bool) -> Result<Fact, TinkleError> {
    let published = timestamp(v.published_at)?;
    let expires = timestamp(v.expires_at)?;
    if v.daily_id <= 0
        || !caption(v.caption.as_ref())
        || v.revision == 0
        || !audience(viewer, v.author_id, v.audience.as_ref())
        || !v.media.as_ref().is_some_and(media)
        || expires.seconds != published.seconds + 86400
        || expires.nanos != published.nanos
    {
        return Err(invalid());
    }
    // A tag-70 marker can precede or follow the disclosure. Keep that
    // monotone bit out of the content identity, including on exact rereads.
    let seen = v.seen;
    v.seen = true;
    let legacy_seen_digest = Some(Sha256::digest(v.encode_to_vec()).into());
    v.seen = false;
    Ok(Fact::Item(Snapshot {
        digest: Sha256::digest(v.encode_to_vec()).into(),
        legacy_seen_digest,
        scope: Scope::Daily(v.daily_id),
        author: v.author_id,
        published: published.seconds,
        revision: v.revision,
        seen,
        likes: None,
        exact,
    }))
}

impl Requests {
    pub(super) fn add(&mut self, change: Change, viewer: &str) -> Result<(), TinkleError> {
        match change {
            Change::DailyChanged(x) => {
                self.facts
                    .push(daily_snapshot(x.daily.ok_or_else(invalid)?, viewer, false)?);
            }
            Change::DailySeenChanged(x) if x.daily_id > 0 => {
                self.facts.push(Fact::Seen(x.daily_id))
            }
            Change::PostChanged(x) => {
                self.facts
                    .push(post(x.post.ok_or_else(invalid)?, viewer, false)?);
            }
            Change::DailyAvailabilityChanged(x) if x.user_id > 0 => {
                if !self.authors.contains(&x.user_id) {
                    self.authors.push(x.user_id);
                }
            }
            Change::PostLikesChanged(x) if x.post_id > 0 => {
                let scope = Scope::Post(x.post_id);
                if !self.items.contains(&scope) {
                    self.items.push(scope);
                }
            }
            Change::DailyRemoved(x) if x.daily_id > 0 && x.revision > 0 => {}
            Change::PostRemoved(x) if x.post_id > 0 && x.revision > 0 => {}
            _ => return Err(invalid()),
        }
        Ok(())
    }

    pub(super) async fn reconcile(
        mut self,
        client: &Client,
        pass: &Pass,
        mut pos: Position,
    ) -> Result<Position, TinkleError> {
        let requested = self.facts.len() + self.authors.len() + self.items.len();
        if requested > LIMIT as usize {
            return Err(invalid());
        }
        let mut remaining = 2 * 1024 * 1024usize;
        let admission = client.recipient_admission();
        let (due, quiet) = pos.due_availability().map_err(|_| invalid())?;
        let capacity = self.authors.len() + LIMIT as usize - requested;
        for &author in due {
            if self.authors.len() == capacity {
                break;
            }
            if !self.authors.contains(&author) {
                self.authors.push(author);
            }
        }
        if quiet {
            self.items.extend(
                pos.due_publications()
                    .map_err(|_| invalid())?
                    .iter()
                    .take(LIMIT as usize - self.authors.len())
                    .copied(),
            );
        }
        if !self.authors.is_empty() || !self.items.is_empty() {
            client.publication_owner(pass)?;
            let deployment = client.recipient_deployment().await?;
            let original = pass.clone();
            pos = client
                .cloud_db(move |db| {
                    pos.check_sender_scope(db, &original, &deployment)?;
                    Ok(pos)
                })
                .await?;
        }
        if !self.authors.is_empty() {
            let request = p::BatchGetDailyAvailabilityRequest {
                user_ids: self.authors,
            };
            let wire = client
                .update_rpc(rpc::BATCH_GET_DAILY_AVAILABILITY, &request)
                .await?;
            if wire.len() > request.user_ids.len() * 64 {
                return Err(invalid());
            }
            remaining -= wire.len();
            exact_fields(".tinkle.v1.BatchGetDailyAvailabilityResponse", &wire)?;
            let rows = p::BatchGetDailyAvailabilityResponse::decode(&*wire)
                .map_err(|_| invalid())?
                .availability;
            if rows.len() != request.user_ids.len() {
                return Err(invalid());
            }
            for (row, author) in rows.into_iter().zip(request.user_ids) {
                if row.user_id != author
                    || row.has_active_dailies != row.next_expiry_at.is_some()
                    || row.has_unseen_dailies && !row.has_active_dailies
                {
                    return Err(invalid());
                }
                self.facts.push(Fact::Availability {
                    author,
                    expires: row
                        .next_expiry_at
                        .map(|t| timestamp(Some(t)).map(|v| v.seconds))
                        .transpose()?,
                    unseen: row.has_unseen_dailies,
                });
            }
        }
        for scope in self.items {
            client.publication_owner(pass)?;
            let reply = match scope {
                Scope::Post(post_id) => {
                    client
                        .update_rpc(rpc::GET_POST, &p::GetPostRequest { post_id })
                        .await
                }
                Scope::Daily(daily_id) => {
                    client
                        .update_rpc(rpc::GET_DAILY, &p::GetDailyRequest { daily_id })
                        .await
                }
                Scope::Availability(_) => return Err(invalid()),
            };
            let wire = match reply {
                Err(
                    e @ TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                        code: crate::ErrorCode::NotFound | crate::ErrorCode::PermissionDenied,
                        ..
                    }),
                ) if !e.is_unknown_outcome() => {
                    // A definitive miss must also suppress same-page disclosures.
                    let owner = client.publication_owner(pass)?;
                    // Keep the page facts for equal-revision conflict checks.
                    // The durable withholding floor suppresses their projection.
                    let minimum = self
                        .facts
                        .iter()
                        .filter_map(|f| match f {
                            Fact::Item(v) if v.scope == scope => Some(v.revision),
                            _ => None,
                        })
                        .max()
                        .unwrap_or_default();
                    let (kind, id) = match scope {
                        Scope::Daily(id) => {
                            // The negative transaction hides the tray too.
                            // Rearm its existing sweep, never infer a new ring.
                            client
                                .call_generation
                                .as_ref()
                                .ok_or_else(invalid)?
                                .daily_revision
                                .fetch_add(1, Ordering::SeqCst);
                            (crate::publications::Kind::Daily, id)
                        }
                        Scope::Post(id) => (crate::publications::Kind::Post, id),
                        Scope::Availability(_) => return Err(invalid()),
                    };
                    client.stop_publication_viewer(kind, id).await;
                    let caller = client.background_clone();
                    pos = client
                        .cloud_db(move |db| {
                            pos.withhold_publication(db, scope, minimum, || {
                                caller.check_owner_read(Some(owner)).is_ok()
                            })
                        })
                        .await?;
                    continue;
                }
                result => result?,
            };
            remaining = remaining.checked_sub(wire.len()).ok_or_else(invalid)?;
            if wire.len() > 256 * 1024 {
                return Err(invalid());
            }
            let fact = match scope {
                Scope::Post(id) => {
                    exact_fields(".tinkle.v1.GetPostResponse", &wire)?;
                    let v = p::GetPostResponse::decode(&*wire)
                        .map_err(|_| invalid())?
                        .post
                        .filter(|v| v.post_id == id)
                        .ok_or_else(invalid)?;
                    post(v, &pass.principal, true)?
                }
                Scope::Daily(id) => {
                    exact_fields(".tinkle.v1.GetDailyResponse", &wire)?;
                    let v = p::GetDailyResponse::decode(&*wire)
                        .map_err(|_| invalid())?
                        .daily
                        .filter(|v| v.daily_id == id)
                        .ok_or_else(invalid)?;
                    daily_snapshot(v, &pass.principal, true)?
                }
                Scope::Availability(_) => return Err(invalid()),
            };
            self.facts.push(fact);
        }
        let repair = quiet && requested == 0 && !self.facts.is_empty();
        pos.stage_publications(self.facts).map_err(|_| invalid())?;
        if repair {
            let owner = client.publication_owner(pass)?;
            let caller = client.background_clone();
            let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
            pos = client
                .cloud_db(move |db| {
                    pos.refresh_publications(db, || {
                        !live.is_closed()
                            && !admission_changed(&admission)
                            && caller.check_owner_read(Some(owner)).is_ok()
                    })?;
                    Ok(pos)
                })
                .await?;
        }
        Ok(pos)
    }
}

/// A terminal refresh can finish without polling. Use the same bounded repair
/// as a quiet poll, on the original, not-yet-fenced polling position.
pub(super) async fn rebuild(
    client: &Client,
    pass: &Pass,
    pos: Position,
) -> Result<Position, TinkleError> {
    let pos = client.publication_fence(pos, pass).await?;
    Requests::default().reconcile(client, pass, pos).await
}

/// A full batch is not proof of exhaustion. Recheck the durable selectors
/// after commit, before the supervisor declares the round complete.
pub(super) async fn more_due(client: &Client, pass: &Pass) -> Result<bool, TinkleError> {
    let pos = client.position(pass).await?;
    let pos = client.publication_fence(pos, pass).await?;
    Ok(!pos.due_availability().map_err(|_| invalid())?.0.is_empty()
        || !pos.due_publications().map_err(|_| invalid())?.is_empty())
}

impl Client {
    fn publication_owner(&self, pass: &Pass) -> Result<i64, TinkleError> {
        let owner = self.check_owner_read(None)?;
        if pass.principal != format!("user:{owner}")
            || self
                .call_generation
                .as_ref()
                .and_then(|g| g.account_incarnation.get())
                .is_some_and(|&cache| cache != pass.incarnation)
        {
            return Err(invalid());
        }
        Ok(owner)
    }

    pub(super) async fn publication_fence(
        &self,
        pos: Position,
        pass: &Pass,
    ) -> Result<Position, TinkleError> {
        let owner = self.publication_owner(pass)?;
        let generation = self.call_generation.as_ref().ok_or_else(invalid)?;
        let (session, _) = self
            .session_state
            .preference_epoch(generation)
            .ok_or_else(invalid)?;
        let caller = self.background_clone();
        self.cloud_db(move |db| {
            pos.fence_publications(db, session, || caller.check_owner_read(Some(owner)).is_ok())
        })
        .await
    }

    pub(super) async fn withdraw_publications(
        &self,
        pos: Position,
        pass: &Pass,
        entries: &[p::Update],
    ) -> Result<Position, TinkleError> {
        let mut items = Vec::new();
        let mut all = false;
        let mut post_changed = false;
        let mut daily_changed = false;
        for change in entries.iter().filter_map(|u| u.change.as_ref()) {
            match change {
                Change::DailyChanged(_)
                | Change::DailySeenChanged(_)
                | Change::PrivacyChanged(_) => daily_changed = true,
                Change::PostChanged(_) => post_changed = true,
                Change::DailyRemoved(x) if x.daily_id > 0 && x.revision > 0 => {
                    items.push((Scope::Daily(x.daily_id), Some(x.revision)));
                }
                Change::PostRemoved(x) if x.post_id > 0 && x.revision > 0 => {
                    items.push((Scope::Post(x.post_id), Some(x.revision)));
                }
                Change::PostLikesChanged(x) if x.post_id > 0 => {
                    items.push((Scope::Post(x.post_id), None));
                }
                Change::DailyAvailabilityChanged(x) if x.user_id > 0 => {
                    items.push((Scope::Availability(x.user_id), None));
                }
                Change::DailyRemoved(_) | Change::DailyAvailabilityChanged(_) => {
                    daily_changed = true
                }
                Change::ReconciliationRequired(_)
                | Change::PeerBlockChanged(_)
                | Change::ContactsChanged(_) => all = true,
                _ => {}
            }
        }
        let owner = self.publication_owner(pass)?;
        self.invalidate_publication_viewers(entries).await;
        if !all && !post_changed && !daily_changed && items.is_empty() {
            return Ok(pos);
        }
        let caller = self.background_clone();
        self.cloud_db(move |db| {
            pos.withdraw_publications(db, &items, all, daily_changed, || {
                caller.check_owner_read(Some(owner)).is_ok()
            })
        })
        .await
    }

    // Each pull reads its own selector's durable clock. No replay of cached values,
    // including on a late subscription, a new Returning session or after expiry.
    #[cfg(test)]
    async fn publication_revision(
        &self,
        pass: &Pass,
        scope: Scope,
        last: Option<i64>,
    ) -> Result<i64, TinkleError> {
        let mut wake = self.sqlite_storage().ok_or_else(invalid)?.chat_wakes();
        loop {
            self.publication_owner(pass)?;
            wake.borrow_and_update();
            let original = pass.clone();
            let deployment = self.recipient_deployment().await?;
            let clock = self
                .cloud_db(move |db| {
                    original
                        .position(db, &deployment)?
                        .publication_clock(db, scope)
                })
                .await?;
            self.publication_owner(pass)?;
            if Some(clock) != last {
                return Ok(clock);
            }
            tokio::select! {
                _ = wake.changed() => {},
                _ = sleep(Duration::from_millis(250)) => {},
            }
        }
    }
}

#[cfg(test)]
#[path = "publications_tests.rs"]
mod tests;
