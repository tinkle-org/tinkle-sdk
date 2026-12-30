//! A single session-local contributor page and exact lookup. Only fencing
//! metadata is shared with other database connections, never the RPC cursor.
use super::inventory::{check_scope, now};
use super::{status, CacheScopeChanged, IntentConflict, Room, StatusRead};
use crate::{MessageCacheFence, Storage, StorageError};
use rusqlite::{OptionalExtension, Transaction, TransactionBehavior};
use std::collections::HashMap;

#[cfg(test)]
mod tests;

const PAGE_SIZE: usize = 25;
const MAX_TOKEN_BYTES: usize = 4096;

/// One authorized room revision. Absence from a page is not a negative lookup.
#[derive(Clone, PartialEq, Eq)]
pub struct ContributorWindow {
    pub revision: u64,
    pub page: Option<ContributorPage>,
    pub lookup: Option<(i64, bool)>,
    /// Exclusive Unix deadline in seconds, shared by both lanes.
    pub expires_at: i64,
}

/// The opaque continuation stays in Rust. Callers select it by local basis.
#[derive(Clone, PartialEq, Eq)]
pub struct ContributorPage {
    pub basis: i64,
    pub user_ids: Vec<i64>,
    pub next: String,
}

impl std::fmt::Debug for ContributorPage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContributorPage")
            .field("count", &self.user_ids.len())
            .field("has_next", &!self.next.is_empty())
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ContributorWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContributorWindow")
            .field("revision", &self.revision)
            .field("page", &self.page)
            .field("has_lookup", &self.lookup.is_some())
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Zero starts over; a positive basis consumes only the current continuation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ContributorRequest {
    Page(i64),
    Lookup(i64),
}

/// A response to the exact selector captured before dispatch.
pub enum ContributorReply {
    Page {
        revision: u64,
        user_ids: Vec<i64>,
        next: String,
        basis: i64,
    },
    Lookup {
        revision: u64,
        boosting: bool,
    },
}

/// Single-use room, socket and window proof, including an outstanding first read.
pub struct ContributorRead {
    status: StatusRead,
    lease: [u8; 16],
    generation: i64,
    request: ContributorRequest,
    prior: Option<CachedWindow>,
}

pub(crate) type ContributorCache = HashMap<(String, String, Room), CachedWindow>;

#[derive(Clone)]
pub(crate) struct CachedWindow {
    published: i64,
    incarnation: u64,
    stream: u64,
    lease: [u8; 16],
    // Exclusive lower bound of the sorted page, not an accumulated ID list.
    after: i64,
    window: ContributorWindow,
}

/// A late socket retirement must not withdraw another socket's published
/// window. In particular, pending and published may name different sockets.
pub(super) fn withdraw(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    room: Option<(bool, i64)>,
    lease: Option<[u8; 16]>,
) -> Result<(), StorageError> {
    tx.execute(
        "UPDATE boost_contributors_v1 SET generation=generation+(?5 IS NULL OR pending IS ?5),
            pending=CASE WHEN ?5 IS NULL OR pending=?5 THEN NULL ELSE pending END,
            published=CASE WHEN ?5 IS NULL OR lease=?5 THEN NULL ELSE published END,
            expires=CASE WHEN ?5 IS NULL OR lease=?5 THEN NULL ELSE expires END,
            lease=CASE WHEN ?5 IS NULL OR lease=?5 THEN NULL ELSE lease END
         WHERE principal=?1 AND source=?2 AND (?3 IS NULL OR (channel=?3 AND room=?4))
           AND (?5 IS NULL OR lease=?5 OR pending=?5)",
        (
            principal,
            source,
            room.map(|r| r.0),
            room.map(|r| r.1),
            lease,
        ),
    )?;
    Ok(())
}

impl Storage {
    /// Drop the local copies after a committed room withdrawal. Other writers'
    /// invalidations are detected against the durable grant on the next read.
    pub(super) fn discard_contributors(
        &self,
        principal: &str,
        source: &str,
        room: Option<(bool, i64)>,
        floor: u64,
        lease: Option<[u8; 16]>,
    ) {
        if let Ok(mut cache) = self.contributors.lock() {
            cache.retain(|(p, s, r), entry| {
                p != principal
                    || s != source
                    || room.is_some_and(|key| r.parts() != key)
                    || if floor > 0 {
                        entry.window.revision >= floor
                    } else {
                        lease.is_some_and(|value| value != entry.lease)
                    }
            });
        }
    }

    pub(super) fn discard_expired_contributors(&self, cutoff: i64) {
        if let Ok(mut cache) = self.contributors.lock() {
            cache.retain(|_, entry| entry.window.expires_at > cutoff);
        }
    }

    /// Fence the request before I/O. Register the socket so even a retirement
    /// before the first successful read can invalidate this proof.
    pub fn contributor_read(
        &self,
        principal: &str,
        source: &str,
        room: Room,
        lease: [u8; 16],
        request: ContributorRequest,
    ) -> Result<ContributorRead, StorageError> {
        if matches!(request, ContributorRequest::Page(n) if n < 0)
            || matches!(request, ContributorRequest::Lookup(id) if id <= 0)
        {
            return Err(StorageError::InvalidInput(
                "invalid contributor selector".into(),
            ));
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let status = StatusRead::capture(&tx, principal, source, room)?;
        let prior = self.contributor_window(&tx, &status.scope, source, room, lease)?;
        if let ContributorRequest::Page(basis) = request {
            if basis > 0
                && !prior
                    .as_ref()
                    .and_then(|w| w.window.page.as_ref())
                    .is_some_and(|p| p.basis == basis && !p.next.is_empty())
            {
                return Err(IntentConflict);
            }
        }
        let (channel, id) = room.parts();
        let generation = tx.query_row(
            "INSERT INTO boost_contributors_v1(principal,source,channel,room,pending) VALUES(?,?,?,?,?)
             ON CONFLICT(principal,source,channel,room) DO UPDATE SET
                generation=generation+(pending IS NOT excluded.pending),pending=excluded.pending
             RETURNING generation",
            (principal, source, channel, id, lease),
            |r| r.get(0),
        )?;
        tx.commit()?;
        Ok(ContributorRead {
            status,
            lease,
            generation,
            request,
            prior,
        })
    }

    /// Read only the in-memory window still backed by the exact durable grant.
    pub fn local_contributors(
        &self,
        principal: &str,
        source: &str,
        room: Room,
        lease: [u8; 16],
    ) -> Result<Option<ContributorWindow>, StorageError> {
        check_scope(principal, source)?;
        let (_, id) = status::checked_room(room)?;
        self.observe_boosts(principal, Some(source), |tx| {
            let scope = Self::message_scope_tx(tx, principal, &format!("target:room:{id}"))?;
            Ok(self
                .contributor_window(tx, &scope, source, room, lease)?
                .map(|entry| entry.window))
        })
    }

    fn contributor_window(
        &self,
        tx: &Transaction<'_>,
        scope: &MessageCacheFence,
        source: &str,
        room: Room,
        lease: [u8; 16],
    ) -> Result<Option<CachedWindow>, StorageError> {
        let mut cache = self.contributors.lock().map_err(|_| CacheScopeChanged)?;
        let key = (scope.principal.clone(), source.into(), room);
        let Some(entry) = cache.get(&key) else {
            return Ok(None);
        };
        if !scope.valid
            || scope.generation != entry.stream
            || scope.incarnation != entry.incarnation
        {
            cache.remove(&key);
            return Ok(None);
        }
        let (channel, id) = room.parts();
        let live: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM boost_contributors_v1 c
             JOIN boost_status_v1 s USING(principal,source,channel,room)
             WHERE c.principal=? AND c.source=? AND c.channel=? AND c.room=? AND c.lease=?
               AND c.published=? AND c.revision=? AND c.revision=s.floor
               AND c.expires=? AND c.expires>unixepoch())",
            (
                &scope.principal,
                source,
                channel,
                id,
                entry.lease,
                entry.published,
                entry.window.revision.to_be_bytes(),
                entry.window.expires_at,
            ),
            |r| r.get(0),
        )?;
        if !live {
            cache.remove(&key);
            return Ok(None);
        }
        Ok((entry.lease == lease).then(|| entry.clone()))
    }

    /// A contributor denial conveys no evidence against the room aggregate.
    pub fn withdraw_contributors(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        room: Room,
        lease: [u8; 16],
    ) -> Result<(), StorageError> {
        check_scope(principal, source)?;
        let parts = status::checked_room(room)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        withdraw(&tx, principal, source, Some(parts), Some(lease))?;
        tx.commit()?;
        self.discard_contributors(principal, source, Some(parts), 0, Some(lease));
        Ok(())
    }
}

impl ContributorRead {
    /// Original principal wipe fence for the SDK's admission check.
    pub fn incarnation(&self) -> u64 {
        self.status.incarnation()
    }

    /// Only a continuation request carries an opaque token.
    pub fn next_token(&self) -> &str {
        if matches!(self.request, ContributorRequest::Page(n) if n > 0) {
            self.prior
                .as_ref()
                .and_then(|w| w.window.page.as_ref())
                .map_or("", |p| p.next.as_str())
        } else {
            ""
        }
    }

    /// Original room revision and exclusive Unix deadline for the final dispatch check.
    pub fn continuation_scope(&self) -> Option<(u64, i64)> {
        if self.next_token().is_empty() {
            return None;
        }
        self.prior
            .as_ref()
            .map(|entry| (entry.window.revision, entry.window.expires_at))
    }

    /// Publish under the original proof. The connection guard spans both the
    /// SQL commit and the in-memory swap; rolled-back grants never replace data.
    pub fn commit(
        self,
        db: &Storage,
        reply: ContributorReply,
        expires_at: i64,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let prior_deadline = self.prior.as_ref().map(|w| w.window.expires_at);
        let (window, after) = merge(self.request, self.prior, reply, expires_at)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        self.status.check(&tx)?;
        let p = &self.status.scope.principal;
        let source = &self.status.source;
        let room = self.status.room;
        let (channel, id) = room.parts();
        let published = tx
            .query_row(
                "UPDATE boost_contributors_v1 SET generation=generation+1,published=generation+1,
                lease=?5,revision=?6,expires=?7
             WHERE principal=?1 AND source=?2 AND channel=?3 AND room=?4
               AND pending=?5 AND generation=?8 RETURNING published",
                (
                    p,
                    source,
                    channel,
                    id,
                    self.lease,
                    window.revision.to_be_bytes(),
                    window.expires_at,
                    self.generation,
                ),
                |r| r.get(0),
            )
            .optional()?
            .ok_or(CacheScopeChanged)?;
        status::record_floor(&tx, p, source, room, window.revision)?;
        let mut cache = db.contributors.lock().map_err(|_| CacheScopeChanged)?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        let instant = now()?;
        if instant >= expires_at || prior_deadline.is_some_and(|end| instant >= end) {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        cache.retain(|_, entry| entry.window.expires_at > instant);
        cache.insert(
            (self.status.scope.principal, self.status.source, room),
            CachedWindow {
                published,
                incarnation: self.status.scope.incarnation,
                stream: self.status.scope.generation,
                lease: self.lease,
                after,
                window,
            },
        );
        Ok(())
    }
}

/// A page proves presence for its IDs and covers (after, last], or the
/// entire remaining suffix if terminal. Never synthesize a lookup from it.
fn contradicts(page: &ContributorPage, after: i64, (id, boosting): (i64, bool)) -> bool {
    if id == after || page.user_ids.contains(&id) {
        return !boosting;
    }
    boosting
        && id > after
        && (page.next.is_empty() || page.user_ids.last().is_some_and(|&last| id <= last))
}

fn merge(
    request: ContributorRequest,
    prior: Option<CachedWindow>,
    reply: ContributorReply,
    expires_at: i64,
) -> Result<(ContributorWindow, i64), StorageError> {
    let revision = match &reply {
        ContributorReply::Page { revision, .. } | ContributorReply::Lookup { revision, .. } => {
            *revision
        }
    };
    if revision == 0 || expires_at <= 0 {
        return Err(StorageError::InvalidInput(
            "invalid contributor grant".into(),
        ));
    }
    let (mut window, mut after) = prior
        .filter(|w| w.window.revision == revision)
        .map(|entry| (entry.window, entry.after))
        .unwrap_or((
            ContributorWindow {
                revision,
                page: None,
                lookup: None,
                expires_at,
            },
            0,
        ));
    match (request, reply) {
        (
            ContributorRequest::Page(previous),
            ContributorReply::Page {
                user_ids,
                next,
                basis,
                ..
            },
        ) => {
            if basis <= 0
                || user_ids.len() > PAGE_SIZE
                || next.len() > MAX_TOKEN_BYTES
                || user_ids.windows(2).any(|pair| pair[0] >= pair[1])
                || (user_ids.is_empty() && (!next.is_empty() || previous > 0))
                || window.page.as_ref().is_some_and(|page| page.basis == basis)
            {
                return Err(IntentConflict);
            }
            after = if previous > 0 {
                let page = window.page.as_ref().ok_or(IntentConflict)?;
                if page.basis != previous || page.next.is_empty() || page.next == next {
                    return Err(IntentConflict);
                }
                *page.user_ids.last().ok_or(IntentConflict)?
            } else {
                0
            };
            let page = ContributorPage {
                basis,
                user_ids,
                next,
            };
            if page.user_ids.first().is_some_and(|&first| first <= after)
                || window
                    .lookup
                    .is_some_and(|lookup| contradicts(&page, after, lookup))
            {
                return Err(IntentConflict);
            }
            window.page = Some(page);
        }
        (ContributorRequest::Lookup(id), ContributorReply::Lookup { boosting, .. }) => {
            if window.lookup == Some((id, !boosting))
                || window
                    .page
                    .as_ref()
                    .is_some_and(|p| contradicts(p, after, (id, boosting)))
            {
                return Err(IntentConflict);
            }
            window.lookup = Some((id, boosting));
        }
        _ => return Err(IntentConflict),
    }
    window.expires_at = if window.page.is_some() && window.lookup.is_some() {
        expires_at.min(window.expires_at)
    } else {
        expires_at
    };
    Ok((window, after))
}
