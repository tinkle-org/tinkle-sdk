//! The protected viewer's tray is an ordered observation, never a set of
//! author IDs supplied by a screen or permission to open a publication.
use super::*;
use crate::service_catalog::mutation_response::exact_fields;
use tinkle_sdk_schema::methods::socialservice as rpc;
use tinkle_sdk_storage::daily_tray::LocalDailyBadge;

pub(super) fn now() -> Result<i64, TinkleError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| invalid())?
        .as_millis()
        .try_into()
        .map_err(|_| invalid())
}

fn badge(row: &p::DailyAvailability) -> Result<LocalDailyBadge, TinkleError> {
    let t = row.next_expiry_at.ok_or_else(invalid)?;
    if row.user_id <= 0
        || !row.has_active_dailies
        || !(1..=253402300799).contains(&t.seconds)
        || !(0..1_000_000_000).contains(&t.nanos)
    {
        return Err(invalid());
    }
    let expires = t.seconds * 1000 + i64::from(t.nanos / 1_000_000);
    if expires <= now()? {
        return Err(invalid());
    }
    Ok(LocalDailyBadge {
        user_id: row.user_id,
        unseen: row.has_unseen_dailies,
        expires_at_millis: expires,
    })
}

struct Feed<'a> {
    client: &'a Client,
    owner: i64,
    revision: u64,
    remaining: usize,
    deadlines: std::collections::HashMap<i64, prost_types::Timestamp>,
}

impl Feed<'_> {
    async fn read<T: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
        output: &str,
    ) -> Result<T, TinkleError> {
        let g = self.client.call_generation.as_ref().ok_or_else(invalid)?;
        self.client.check_owner_read(Some(self.owner))?;
        if g.daily_revision.load(Ordering::SeqCst) != self.revision {
            return Err(invalid());
        }
        let bytes = Zeroizing::new(self.client.update_rpc(method, request).await?);
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(invalid)?;
        if bytes.len() > 16 * 1024 {
            return Err(invalid());
        }
        exact_fields(output, &bytes)?;
        T::decode(bytes.as_slice()).map_err(|_| invalid())
    }

    async fn collect(&mut self) -> Result<Vec<LocalDailyBadge>, TinkleError> {
        let mut rows = Vec::new();
        let mut authors = HashSet::new();
        let mut tokens = HashSet::new();
        let mut page_token = None;
        loop {
            let page: p::ListDailyFeedResponse = self
                .read(
                    rpc::LIST_DAILY_FEED,
                    &p::ListDailyFeedRequest {
                        page_size: Some(100),
                        page_token,
                    },
                    ".tinkle.v1.ListDailyFeedResponse",
                )
                .await?;
            if page.authors.len() > 100 {
                return Err(invalid());
            }
            for row in page.authors {
                let value = badge(&row)?;
                if !authors.insert(value.user_id) {
                    return Err(invalid());
                }
                self.deadlines
                    .insert(value.user_id, row.next_expiry_at.ok_or_else(invalid)?);
                rows.push(value);
            }
            let Some(next) = page.next_page_token else {
                break;
            };
            if !(1..=1024).contains(&next.len())
                || tokens.len() >= 9
                || !tokens.insert(next.clone())
            {
                return Err(invalid());
            }
            page_token = Some(next);
        }
        // A late withdrawal or changed earliest expiry makes even the
        // original group ordering untrustworthy. Never publish a prefix.
        for chunk in rows.chunks_mut(100) {
            let reply: p::BatchGetDailyAvailabilityResponse = self
                .read(
                    rpc::BATCH_GET_DAILY_AVAILABILITY,
                    &p::BatchGetDailyAvailabilityRequest {
                        user_ids: chunk.iter().map(|r| r.user_id).collect(),
                    },
                    ".tinkle.v1.BatchGetDailyAvailabilityResponse",
                )
                .await?;
            if reply.availability.len() != chunk.len() {
                return Err(invalid());
            }
            for (source, current) in chunk.iter_mut().zip(reply.availability) {
                let value = badge(&current)?;
                if source.user_id != value.user_id
                    || source.expires_at_millis != value.expires_at_millis
                    || self.deadlines.get(&source.user_id) != current.next_expiry_at.as_ref()
                {
                    return Err(invalid());
                }
                source.unseen = value.unseen;
            }
        }
        Ok(rows)
    }
}

#[derive(Default)]
pub(in crate::client::cloud) struct DailySweep {
    loaded: bool,
    unsupported: HashSet<&'static str>,
    expires: Option<i64>,
    retry: Option<Instant>,
}

impl DailySweep {
    pub(in crate::client::cloud) async fn turn(
        &mut self,
        client: &Client,
        pass: &Pass,
    ) -> Result<Status, TinkleError> {
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        let Some(profile) = g.profile.get() else {
            return Ok(Status::CaughtUp);
        };
        if g.daily_unsupported.load(Ordering::SeqCst) {
            return Ok(Status::Failed);
        }
        if self.retry.is_some_and(|t| Instant::now() < t) {
            return Ok(Status::Failed);
        }
        if self.loaded
            && !g.daily_pending()
            && self.expires.is_none_or(|t| now().is_ok_and(|n| n < t))
        {
            return Ok(Status::CaughtUp);
        }
        let owner = client.check_owner_read(Some(profile.owner))?;
        if pass.principal != format!("user:{owner}")
            || g.account_incarnation.get() != Some(&pass.incarnation)
            || profile.revoked.is_cancelled()
        {
            return Err(invalid());
        }
        let session = client
            .session_state
            .preference_epoch(g)
            .ok_or_else(invalid)?
            .0;
        let revision = g.daily_revision.load(Ordering::SeqCst);
        g.bind_display();
        let original = pass.clone();
        let deployment = client.recipient_deployment().await?;
        let account = profile.account_digest();
        let dirty = g.daily_pending();
        let caller = client.background_clone();
        let scope = client
            .cloud_db(move |db| {
                let capture = || {
                    db.daily_tray_scope(
                        &original.principal,
                        &deployment,
                        &account,
                        original.incarnation,
                    )
                };
                let scope = capture()?;
                if dirty {
                    scope.withdraw(db, || caller.check_owner_read(Some(owner)).is_ok())?;
                    capture()
                } else {
                    Ok(scope)
                }
            })
            .await?;
        let mut reader = Feed {
            client,
            owner,
            revision,
            deadlines: Default::default(),
            remaining: 256 * 1024,
        };
        let result = timeout(
            PAGE_TIME,
            Box::pin(async {
                let rows = reader.collect().await?;
                let lists = Some(
                    super::publications::social::refresh(
                        client,
                        pass,
                        revision,
                        &rows,
                        &reader.deadlines,
                        &mut self.unsupported,
                    )
                    .await?,
                );
                Ok::<_, TinkleError>((rows, lists))
            }),
        )
        .await;
        let (rows, lists) = match result {
            Ok(Ok(rows)) => rows,
            failure => {
                self.retry = Some(Instant::now() + RETRY);
                if let Ok(Err(error)) = failure {
                    if matches!(
                        error.code(),
                        crate::ErrorCode::PermissionDenied | crate::ErrorCode::Unauthenticated
                    ) && client.session_state.denied()
                    {
                        client
                            .withdraw_denied_read(owner, move |db, current| {
                                scope.withdraw(db, current)
                            })
                            .await?;
                        return Err(invalid());
                    }
                    if error.code() == crate::ErrorCode::Unimplemented {
                        g.daily_unsupported.store(true, Ordering::SeqCst);
                    }
                }
                let caller = client.background_clone();
                client
                    .cloud_db(move |db| {
                        scope.withdraw(db, || caller.check_owner_read(Some(owner)).is_ok())
                    })
                    .await?;
                return Ok(Status::Failed);
            }
        };
        let expires = rows.iter().map(|r| r.expires_at_millis).min();
        let caller = client.background_clone();
        let socket = g.clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        client
            .cloud_db(move |db| {
                scope.commit_publications(
                    db,
                    session,
                    &rows,
                    lists,
                    || {
                        !live.is_closed()
                            && socket.daily_revision.load(Ordering::SeqCst) == revision
                            && caller
                                .session_state
                                .preference_epoch(&socket)
                                .is_some_and(|v| v.0 == session)
                            && caller.check_cloud_generation().is_ok()
                            && caller.check_owner_read(Some(owner)).is_ok()
                    },
                    || socket.daily_confirmed.store(revision, Ordering::SeqCst),
                )
            })
            .await?;
        self.expires = expires;
        self.loaded = true;
        self.retry = None;
        Ok(Status::CaughtUp)
    }
}
