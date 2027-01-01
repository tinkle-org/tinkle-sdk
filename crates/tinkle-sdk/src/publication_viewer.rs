//! The live pump owns the channel. Typed replies can briefly upgrade its weak
//! sender; neither the ordinary event queue nor a retired manager can replay a signal.
use super::{Client, Initiator, TinkleError};
use crate::{publications::Kind, SessionAuthorization};
use prost::Message;
use std::{
    future::Future,
    sync::{Arc, Mutex},
};
use tinkle_sdk_schema::proto::update::Change;
use tinkle_sdk_schema::{methods::socialservice, proto as p};
use tinkle_sdk_storage::updates::publications::Scope;
use tokio::sync::broadcast;

#[path = "publication_viewer/access.rs"]
pub(super) mod access;
pub(crate) use access::PublicationFile;

#[derive(Clone, Copy)]
enum Invalidation {
    Item(Kind, i64),
    Removed(Kind, i64, u64),
    All,
}

impl Invalidation {
    fn affects(self, target: Scope) -> bool {
        match self {
            Self::Item(kind, id) | Self::Removed(kind, id, _) => scope(kind, id) == target,
            Self::All => true,
        }
    }
}

fn scope(kind: Kind, id: i64) -> Scope {
    match kind {
        Kind::Daily => Scope::Daily(id),
        Kind::Post => Scope::Post(id),
    }
}

// Live hints request a fresh tray; their payloads cannot supply author rows.
pub(super) fn daily_tray_hint(payload: &[u8]) -> bool {
    let mut any = prost_types::Any::default();
    let _ = any.merge(payload);
    matches!(
        any.type_url.as_str(),
        "type.googleapis.com/tinkle.v1.DailyChanged"
            | "type.googleapis.com/tinkle.v1.DailyRemoved"
            | "type.googleapis.com/tinkle.v1.DailyAvailabilityChanged"
            | "type.googleapis.com/tinkle.v1.DailySeenChanged"
            | "type.googleapis.com/tinkle.v1.PostChanged"
            | "type.googleapis.com/tinkle.v1.PostRemoved"
            | "type.googleapis.com/tinkle.v1.PostLikesChanged"
            | "type.googleapis.com/tinkle.v1.ContactsChanged"
            | "type.googleapis.com/tinkle.v1.PrivacyChanged"
            | "type.googleapis.com/tinkle.v1.PeerBlockChanged"
            | "type.googleapis.com/tinkle.v1.ReconciliationRequired"
    )
}

impl crate::liveness::LiveGeneration {
    pub(crate) fn daily_changes(&self, entries: &[p::Update]) {
        if entries.iter().any(|u| {
            matches!(
                u.change,
                Some(
                    Change::DailyChanged(_)
                        | Change::DailyRemoved(_)
                        | Change::DailySeenChanged(_)
                        | Change::DailyAvailabilityChanged(_)
                        | Change::ReconciliationRequired(_)
                        | Change::ContactsChanged(_)
                        | Change::PeerBlockChanged(_)
                        | Change::PrivacyChanged(_)
                        | Change::PostChanged(_)
                        | Change::PostRemoved(_)
                        | Change::PostLikesChanged(_)
                )
            )
        }) {
            self.daily_revision
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

// Push and reply updates produce the same body-free signal. Only a recognized
// but unusable publication update counts as loss; ignore unrelated siblings.
fn invalidation(change: &Change) -> Option<Invalidation> {
    let item = match change {
        Change::DailyRemoved(v) => Some((Kind::Daily, v.daily_id, v.revision)),
        Change::PostRemoved(v) => Some((Kind::Post, v.post_id, v.revision)),
        Change::DailyChanged(v) => v
            .daily
            .as_ref()
            .map(|d| (Kind::Daily, d.daily_id, d.revision)),
        Change::PostChanged(v) => v.post.as_ref().map(|p| (Kind::Post, p.post_id, p.revision)),
        Change::ReconciliationRequired(_)
        | Change::ContactsChanged(_)
        | Change::PeerBlockChanged(_)
        | Change::PrivacyChanged(_) => return Some(Invalidation::All),
        _ => return None,
    };
    Some(match item {
        Some((kind, id, rev))
            if id > 0
                && rev > 0
                && matches!(change, Change::DailyRemoved(_) | Change::PostRemoved(_)) =>
        {
            Invalidation::Removed(kind, id, rev)
        }
        Some((kind, id, revision)) if id > 0 && revision > 0 => Invalidation::Item(kind, id),
        _ => Invalidation::All,
    })
}

// Only exact leaf bindings. In particular, the unversioned Update URL is ambiguous
// and the versioned call/dialog envelopes belong to other domains.
fn decode(payload: &[u8]) -> Option<Invalidation> {
    // A truncated envelope can still identify its exact URL. Never target a
    // single viewer from a partial value, or search opaque bytes for a URL.
    let mut any = prost_types::Any::default();
    if any.merge(payload).is_err() {
        any.value.clear();
    }
    let bytes = any.value.as_slice();
    let change = match any.type_url.as_str() {
        "type.googleapis.com/tinkle.v1.DailyRemoved" => {
            p::DailyRemoved::decode(bytes).map(Change::DailyRemoved)
        }
        "type.googleapis.com/tinkle.v1.PostRemoved" => {
            p::PostRemoved::decode(bytes).map(Change::PostRemoved)
        }
        "type.googleapis.com/tinkle.v1.DailyChanged" => {
            p::DailyChanged::decode(bytes).map(Change::DailyChanged)
        }
        "type.googleapis.com/tinkle.v1.PostChanged" => {
            p::PostChanged::decode(bytes).map(Change::PostChanged)
        }
        "type.googleapis.com/tinkle.v1.ReconciliationRequired"
        | "type.googleapis.com/tinkle.v1.ContactsChanged"
        | "type.googleapis.com/tinkle.v1.PeerBlockChanged"
        | "type.googleapis.com/tinkle.v1.PrivacyChanged" => {
            return Some(Invalidation::All);
        }
        _ => return None,
    };
    change
        .as_ref()
        .map_or(Some(Invalidation::All), invalidation)
}

#[derive(Clone)]
pub(super) struct Inbox {
    owner: i64,
    epoch: u64,
    cache: Option<u64>,
    pending: Arc<Mutex<PendingBatches>>,
    sender: broadcast::WeakSender<Invalidation>,
}

#[derive(Default)]
struct PendingBatches {
    active: Vec<Arc<[Invalidation]>>,
    failed: bool,
}

impl Inbox {
    fn fenced(&self, target: Scope) -> bool {
        let Ok(pending) = self.pending.lock() else {
            return true;
        };
        pending.failed
            || pending
                .active
                .iter()
                .any(|batch| batch.iter().any(|hint| hint.affects(target)))
    }
}

/// Withhold deliveries until negative evidence commits. On cancellation or failure
/// revoke existing watches and leave this socket fenced until replacement.
struct PendingRemoval<'a> {
    inbox: &'a Inbox,
    batch: Arc<[Invalidation]>,
    committed: bool,
}

impl Drop for PendingRemoval<'_> {
    fn drop(&mut self) {
        {
            let mut pending = self.inbox.pending.lock().unwrap_or_else(|e| e.into_inner());
            // Identical concurrent replies must each release only their own fence.
            pending
                .active
                .retain(|batch| !Arc::ptr_eq(batch, &self.batch));
            pending.failed |= !self.committed;
        }
        if !self.committed {
            if let Some(sender) = self.inbox.sender.upgrade() {
                let _ = sender.send(Invalidation::All);
            }
        }
    }
}

pub(super) struct Pump {
    sender: broadcast::Sender<Invalidation>,
    dropped: u64,
}

impl Pump {
    pub(super) fn new() -> Self {
        Self {
            sender: broadcast::Sender::new(32),
            dropped: 0,
        }
    }

    pub(super) fn inbox(&self, owner: i64, epoch: u64, cache: Option<u64>) -> Inbox {
        Inbox {
            owner,
            epoch,
            cache,
            pending: Arc::default(),
            sender: self.sender.downgrade(),
        }
    }

    pub(super) async fn next(
        &mut self,
        conn: &Initiator,
        generation: &crate::liveness::LiveGeneration,
    ) -> Option<Vec<u8>> {
        loop {
            let (payload, (dropped, _)) = conn.next_notification_with_loss().await;
            if dropped != self.dropped {
                self.dropped = dropped;
                generation.activity.clear();
                generation.invalidate_profile();
                generation.account_updates.all();
                let _ = self.sender.send(Invalidation::All);
                // A loss-only wake isn't EOF; still dispatch any accompanying payload.
                if payload.is_none() {
                    continue;
                }
            }
            return payload;
        }
    }
}

impl Client {
    pub(super) async fn publication_hint(&self, payload: &[u8]) {
        if let Some(hint) = decode(payload) {
            self.stop_publication_viewers(std::iter::once(hint)).await;
        }
    }

    /// Forward only the original typed reply on its still-active Returning scope.
    pub(crate) async fn invalidate_publication_viewers(&self, entries: &[p::Update]) {
        if let Some(g) = self
            .bound_transfer_generation()
            .filter(|g| self.session_state.active_on(g))
        {
            g.daily_changes(entries);
        }
        let hints = entries
            .iter()
            .filter_map(|entry| invalidation(entry.change.as_ref()?));
        self.stop_publication_viewers(hints).await;
    }

    /// Stop the old viewer before an edit or deletion can reach the server.
    /// This is not a deletion floor or an assertion that the command committed.
    pub(crate) async fn stop_publication_viewer(&self, kind: Kind, id: i64) {
        self.stop_publication_viewers(std::iter::once(Invalidation::Item(kind, id)))
            .await;
    }

    async fn stop_publication_viewers(&self, mut hints: impl Iterator<Item = Invalidation>) {
        let Some(first) = hints.next() else { return };
        let Some(generation) = &self.call_generation else {
            return;
        };
        let guard = self.live.read().await;
        let Some(live) = guard.as_ref() else { return };
        let Some(inbox) = &live.publications else {
            return;
        };
        // The inbox is installed only for the matching ACTIVE owner and principal.
        if !Arc::ptr_eq(generation, &live.generation)
            || self.transfer_application_fence().ok()
                != Some((inbox.epoch, generation.source_revision))
            || !self.session_state.active_on(generation)
            || live.handle.conn.is_closed()
        {
            return;
        }
        let inbox = inbox.clone();
        drop(guard);
        let hints: Arc<[Invalidation]> = std::iter::once(first).chain(hints).collect();
        // Do not let a gap, a detached observer or a failed send hide a later removal.
        let pending = if self.sqlite.is_some()
            && hints.iter().any(|h| matches!(h, Invalidation::Removed(..)))
        {
            inbox
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .active
                .push(hints.clone());
            let mut pending = PendingRemoval {
                inbox: &inbox,
                batch: hints.clone(),
                committed: false,
            };
            if self.persist_removals(&inbox, &hints).await.is_err() {
                return;
            }
            pending.committed = true;
            Some(pending)
        } else {
            None
        };
        if let Some(sender) = inbox.sender.upgrade() {
            for &hint in hints.iter() {
                let _ = sender.send(hint);
            }
        }
        drop(pending);
    }

    async fn persist_removals(
        &self,
        inbox: &Inbox,
        hints: &[Invalidation],
    ) -> Result<(), TinkleError> {
        let owner = inbox.owner;
        let cache = inbox.cache.ok_or_else(unavailable)?;
        let deployment = self.recipient_deployment().await?;
        let caller = self.background_clone();
        let removals: Vec<_> = hints
            .iter()
            .filter_map(|&hint| match hint {
                Invalidation::Removed(kind, id, revision) => Some((scope(kind, id), revision)),
                _ => None,
            })
            .collect();
        self.cloud_db(move |db| {
            db.record_publication_removals(
                &format!("user:{owner}"),
                cache,
                &deployment,
                &removals,
                || caller.check_owner_read(Some(owner)).is_ok(),
            )
        })
        .await
    }

    /// Arm a one-shot stop signal **before** the exact GetDaily/GetPost and file reads.
    /// Registration is synchronous. Drop the future to detach just this viewer.
    /// On error or completion, withhold pending results, stop using the body and discard
    /// the body's media, previews and file references. Reopen only after fresh checks.
    /// Silence never proves access or extends the Daily's expiry. Only an exact
    /// read checked against the durable removal floor can authorize delivery.
    pub fn watch_publication_invalidation(
        &self,
        owner: i64,
        kind: Kind,
        id: i64,
    ) -> Result<impl Future<Output = ()> + Send + 'static, TinkleError> {
        self.arm_publication(owner, kind, id)
            .map(|(_, _, watch)| watch)
    }

    fn arm_publication(
        &self,
        owner: i64,
        kind: Kind,
        id: i64,
    ) -> Result<(Client, Inbox, impl Future<Output = ()> + Send + 'static), TinkleError> {
        if owner <= 0 || id <= 0 {
            return Err(unavailable());
        }
        let source = self.retirement.source_changed();
        let auth = self.subscribe_authorization();
        let (epoch, revision) = self.transfer_application_fence()?;
        let live = self.live.try_read().map_err(|_| unavailable())?;
        let live = live.as_ref().ok_or_else(unavailable)?;
        let inbox = live.publications.as_ref().ok_or_else(unavailable)?;
        let mut transport = live.handle.conn.subscribe_close();
        if inbox.owner != owner
            || inbox.epoch != epoch
            || self
                .call_generation
                .as_ref()
                .is_some_and(|g| !Arc::ptr_eq(g, &live.generation))
            || live.handle.conn.is_closed()
        {
            return Err(unavailable());
        }
        let mut events = inbox.sender.upgrade().ok_or_else(unavailable)?.subscribe();
        let closed = live.generation.closed.clone();
        let caller = self
            .for_read_scope(epoch, revision)
            .for_session_generation(live.generation.clone());
        caller.check_call_admission(match kind {
            Kind::Daily => socialservice::GET_DAILY,
            Kind::Post => socialservice::GET_POST,
        })?;
        caller
            .check_owner_read(Some(owner))
            .map_err(|_| unavailable())?;

        Ok((caller, inbox.clone(), async move {
            loop {
                tokio::select! { biased;
                    _ = source.cancelled() => return,
                    _ = closed.cancelled() => return,
                    _ = transport.changed() => return,
                    state = auth.next() => {
                        if !state.is_some_and(|s| s.authorization == SessionAuthorization::Active) {
                            return;
                        }
                    }
                    event = events.recv() => match event {
                        Ok(hint) if !hint.affects(scope(kind, id)) => continue,
                        // Includes lag, sender loss and account-wide reread demand.
                        _ => return,
                    }
                }
            }
        }))
    }
}

fn unavailable() -> TinkleError {
    TinkleError::Subscription("publication viewer unavailable".into())
}

#[cfg(test)]
#[path = "publication_viewer_tests.rs"]
mod tests;
