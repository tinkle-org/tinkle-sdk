//! Connection-local freshness only. Never retain credential, signaling or disclosure bodies.
use crate::{liveness::LiveGeneration, session::SessionCoordinator};
use p::call_presentation_endpoint::Endpoint;
use p::call_reference::Kind;
use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Weak,
};
use std::sync::{Arc, Mutex};
use tinkle_sdk_schema::proto::{self as p, update::Change};

/// History ordering is independent of live call, roster and message revisions.
pub(crate) fn history_entries(
    entries: &[p::CallHistoryEntry],
    owner: i64,
) -> Result<(), crate::TinkleError> {
    use p::target::Kind::{ChatId, UserId};
    let invalid = || crate::TinkleError::Codec("invalid call history".into());
    let time = |value: Option<prost_types::Timestamp>| {
        let t = value.ok_or_else(invalid)?;
        crate::direct_calls::control::timestamp_ms(t)?;
        Ok::<_, crate::TinkleError>((t.seconds, t.nanos))
    };
    let mut seen = std::collections::HashSet::new();
    let mut prior = None;
    for row in entries {
        let reference = row.call.and_then(|r| r.kind).ok_or_else(invalid)?;
        let target = row.target.and_then(|t| t.kind).ok_or_else(invalid)?;
        let (direct, id) = match (reference, target, row.direction) {
            (Kind::CallId(n), UserId(peer @ 1..), 0..=2) if peer != owner => (true, n),
            (Kind::GroupCallId(n), ChatId(1..), 0 | 3) => (false, n),
            _ => return Err(invalid()),
        };
        let end = time(row.ended.and_then(|v| v.ended_at))?;
        let order = (end, direct, id);
        if id <= 0
            || !seen.insert(reference)
            || !matches!(row.media_kind, 1 | 2)
            || end < time(row.created_at)?
            || prior.is_some_and(|p| p <= order)
        {
            return Err(invalid());
        }
        prior = Some(order);
    }
    Ok(())
}

/// A negative invalidates the original waiter, not a future authorized read.
/// The registry holds only weak references to live operations.
#[derive(Default)]
pub(crate) struct Visibility {
    pub(crate) quality: crate::call_history::Measurements,
    pub(crate) access: Arc<tinkle_sdk_storage::updates::calls::LiveAccess>,
    watchers: Mutex<Vec<Weak<Interest>>>,
    lists: AtomicU64,
    groups: AtomicU64,
    published: AtomicU64,
    history_unavailable: AtomicBool,
    active_unavailable: AtomicBool,
}

struct Interest {
    scope: Scope,
    revoked: crate::CancelToken,
}

pub(crate) enum Scope {
    /// The endpoint generation and the local issuance that owns its native effects.
    Media(Kind, u64, u64),
    Native(Kind, Arc<crate::call_media::Pending>),
    DirectEndpoint(i64, u64),
    Participation(Kind),
    Review(i64),
    Joining(i64),
    Snapshot(i64, u64, u64),
    Active(p::GroupCallSession),
    Retiring(p::GroupCallSession),
    PresentationBarrier(Kind),
    Share(Endpoint, String),
    AdmittedShare(Endpoint, String),
    Shares(Kind),
    Stop(Endpoint, String),
    History,
    DeleteHistory,
}

impl Scope {
    fn superseded_by(&self, retired: &p::GroupCallSession) -> bool {
        self.active().is_some_and(|s| {
            s.group_call_id == retired.group_call_id
                && s.participant_id == retired.participant_id
                && s.session_id == retired.session_id
                && s.generation <= retired.generation
        })
    }

    fn call(&self) -> Option<Kind> {
        match self {
            Self::DirectEndpoint(id, _) => Some(Kind::CallId(*id)),
            Self::Participation(k)
            | Self::Shares(k)
            | Self::PresentationBarrier(k)
            | Self::Native(k, _)
            | Self::Media(k, ..) => Some(*k),
            Self::Review(id) | Self::Joining(id) | Self::Snapshot(id, ..) => {
                Some(Kind::GroupCallId(*id))
            }
            Self::Active(s)
            | Self::Retiring(s)
            | Self::Share(Endpoint::Group(s), _)
            | Self::AdmittedShare(Endpoint::Group(s), _)
            | Self::Stop(Endpoint::Group(s), _) => Some(Kind::GroupCallId(s.group_call_id)),
            Self::Share(Endpoint::Direct(s), _)
            | Self::AdmittedShare(Endpoint::Direct(s), _)
            | Self::Stop(Endpoint::Direct(s), _) => Some(Kind::CallId(s.call_id)),
            Self::History | Self::DeleteHistory => None,
        }
    }

    fn active(&self) -> Option<&p::GroupCallSession> {
        match self {
            Self::Active(s)
            | Self::AdmittedShare(Endpoint::Group(s), _)
            | Self::Share(Endpoint::Group(s), _)
            | Self::Stop(Endpoint::Group(s), _) => Some(s),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Watch(Arc<Interest>);

impl Watch {
    pub(crate) fn check(&self) -> Result<(), crate::TinkleError> {
        if self.0.revoked.is_cancelled() {
            return Err(crate::TinkleError::Sync("call visibility changed".into()));
        }
        Ok(())
    }

    pub(crate) async fn revoked(&self) {
        self.0.revoked.cancelled().await;
    }
}

impl Visibility {
    pub(crate) fn group_epoch(&self) -> u64 {
        self.groups.load(Ordering::Acquire)
    }
    pub(crate) fn refresh_groups(&self) {
        self.groups.fetch_add(1, Ordering::AcqRel);
    }
    // An unsupported optional reader is not probed again on this socket.
    pub(crate) fn list_available(&self, history: bool) -> bool {
        let flag = if history {
            &self.history_unavailable
        } else {
            &self.active_unavailable
        };
        !flag.load(Ordering::Acquire)
    }

    pub(crate) fn unavailable(&self, history: bool) {
        let flag = if history {
            &self.history_unavailable
        } else {
            &self.active_unavailable
        };
        flag.store(true, Ordering::Release);
    }

    pub(crate) fn refresh_lists(&self) {
        self.lists.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn list_epoch(&self) -> u64 {
        self.lists.load(Ordering::SeqCst)
    }

    pub(crate) fn lists_pending(&self) -> bool {
        self.list_epoch() != self.published.load(Ordering::SeqCst)
    }

    pub(crate) fn confirm_lists(&self, epoch: u64) {
        self.published.store(epoch, Ordering::SeqCst);
    }

    pub(crate) fn watch_snapshot(&self, call: &p::GroupCall) -> Watch {
        self.watch(Scope::Snapshot(
            call.group_call_id,
            call.revision,
            call.participants_revision,
        ))
    }

    pub(crate) fn watch_group(&self, call: i64) -> Watch {
        self.watch(Scope::Participation(Kind::GroupCallId(call)))
    }

    pub(crate) fn watch(&self, scope: Scope) -> Watch {
        use Scope::*;
        let mut active = self.watchers.lock().unwrap_or_else(|e| e.into_inner());
        let mut blocked = false;
        active.retain(|weak| {
            let Some(w) = weak.upgrade() else {
                return false;
            };
            match (&scope, &w.scope) {
                (PresentationBarrier(id), Share(..) | AdmittedShare(..) | Shares(_))
                    if w.scope.call() == Some(*id) =>
                {
                    w.revoked.cancel()
                }
                (Share(..) | AdmittedShare(..) | Shares(_), PresentationBarrier(id))
                    if scope.call() == Some(*id) =>
                {
                    blocked = true
                }
                (Retiring(a), Retiring(b))
                    if a.group_call_id == b.group_call_id
                        && a.participant_id == b.participant_id
                        && a.session_id == b.session_id =>
                {
                    if a.generation > b.generation {
                        w.revoked.cancel();
                    } else {
                        blocked = true;
                    }
                }
                // A pending Join has no participant ID yet. A concurrent
                // transition requires private readback, never speculative use.
                (Retiring(a), Joining(id) | Shares(Kind::GroupCallId(id)))
                    if a.group_call_id == *id =>
                {
                    w.revoked.cancel()
                }
                (Joining(id) | Shares(Kind::GroupCallId(id)), Retiring(a))
                    if a.group_call_id == *id =>
                {
                    blocked = true
                }
                (Retiring(a), other) if other.superseded_by(a) => w.revoked.cancel(),
                (other, Retiring(a)) if other.superseded_by(a) => blocked = true,
                (History, DeleteHistory) => blocked = true,
                (Share(_, x) | AdmittedShare(_, x), Stop(_, y))
                    if scope.call() == w.scope.call() && x == y =>
                {
                    blocked = true
                }
                (Shares(a), Stop(..) | Share(..)) if Some(*a) == w.scope.call() => blocked = true,
                (DeleteHistory, History) => w.revoked.cancel(),
                (Stop(_, x), Share(_, y) | AdmittedShare(_, y))
                    if scope.call() == w.scope.call() && x == y =>
                {
                    w.revoked.cancel()
                }
                (Stop(..) | Share(..), Shares(b)) if scope.call() == Some(*b) => w.revoked.cancel(),
                _ => {}
            }
            !w.revoked.is_cancelled()
        });
        let full = blocked || active.len() >= 1024;
        let guard = Arc::new(Interest {
            scope,
            revoked: crate::CancelToken::new(),
        });
        if !full {
            active.push(Arc::downgrade(&guard));
        } else {
            guard.revoked.cancel();
        }
        Watch(guard)
    }

    pub(crate) fn revoke(&self, call: Kind) {
        self.invalidate(|w| w.scope.call() == Some(call));
    }

    pub(crate) fn retire_direct_peer(&self, incarnation: u64) {
        self.invalidate(
            |w| matches!(w.scope, Scope::Media(Kind::CallId(_), _, id) if id == incarnation),
        );
    }

    pub(crate) fn retire_group_peer(&self, revision: i64) {
        self.invalidate(|w| matches!(w.scope, Scope::Media(Kind::GroupCallId(_), _, id) if id == revision as u64));
    }

    pub(crate) fn retire_media(&self) {
        self.invalidate(|w| matches!(w.scope, Scope::Media(..) | Scope::Native(..)));
    }

    fn notify_media(&self, call: Kind, notice: crate::call_media::Notice) {
        let active = self.watchers.lock().unwrap_or_else(|e| e.into_inner());
        for item in active.iter().filter_map(Weak::upgrade) {
            if let Scope::Native(key, pending) = &item.scope {
                if call == *key && !item.revoked.is_cancelled() {
                    pending.wake(notice);
                }
            }
        }
    }

    fn invalidate(&self, matches: impl Fn(&Interest) -> bool) {
        self.watchers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|weak| {
                let Some(w) = weak.upgrade() else {
                    return false;
                };
                if matches(&w) {
                    w.revoked.cancel();
                    return false;
                }
                true
            });
    }

    pub(crate) fn reset(&self) {
        self.refresh_groups();
        self.refresh_lists();
        self.invalidate(|_| true);
    }

    pub(crate) fn revoke_shares(&self, call: Kind) {
        self.invalidate(|w| {
            w.scope.call() == Some(call)
                && matches!(
                    w.scope,
                    Scope::Share(..) | Scope::AdmittedShare(..) | Scope::Shares(_)
                )
        });
    }

    /// A collection change received independently of this admission can
    /// supersede it. A receipt's own refresh hint is not a second decision.
    pub(crate) fn share_changes(&self, entries: &[p::Update]) {
        for u in entries {
            if let Some(Change::CallPresentationChanged(v)) = &u.change {
                if let Some(k) = v.call.and_then(|c| c.kind).filter(|_| v.revision > 0) {
                    self.revoke_shares(k);
                }
            }
        }
    }

    pub(crate) fn observe(&self, entries: &[p::Update]) {
        use crate::call_media::Notice;
        for u in entries {
            if matches!(
                &u.change,
                Some(
                    Change::GroupCallChanged(_)
                        | Change::GroupCallParticipantsChanged(_)
                        | Change::GroupCallInvitationChanged(_)
                        | Change::GroupCallStartReminderChanged(_)
                        | Change::GroupCallAccessChanged(_)
                )
            ) {
                self.refresh_groups();
            }
            match &u.change {
                Some(Change::GroupCallAccessChanged(v)) if v.group_call_id > 0 => {
                    self.revoke(Kind::GroupCallId(v.group_call_id))
                }
                Some(Change::GroupCallChanged(v)) => {
                    if let Some(c) = &v.group_call {
                        self.invalidate(|w| matches!(w.scope, Scope::Snapshot(id, rev, roster)
                            if id == c.group_call_id && (rev < c.revision || roster < c.participants_revision)));
                        if c.revision > 0
                            && matches!(
                                c.state,
                                Some(
                                    p::group_call::State::EndedAt(_)
                                        | p::group_call::State::CancelledAt(_)
                                )
                            )
                        {
                            self.invalidate(|w| {
                                w.scope.call() == Some(Kind::GroupCallId(c.group_call_id))
                                    && !matches!(w.scope, Scope::Review(_))
                            });
                        } else if c.revision > 0
                            && (c.media_kind == 1
                                || c.settings.is_some_and(|s| !s.allow_presentation))
                        {
                            self.revoke_shares(Kind::GroupCallId(c.group_call_id));
                        }
                        if c.revision > 0 {
                            self.notify_media(Kind::GroupCallId(c.group_call_id), Notice::Roster);
                        }
                    }
                }
                Some(Change::GroupCallParticipantsChanged(v)) => {
                    self.invalidate(|w| {
                        matches!(w.scope, Scope::Snapshot(id, _, roster)
                        if id == v.group_call_id && roster < v.participants_revision)
                    });
                    if v.participants_revision > 0 {
                        self.notify_media(Kind::GroupCallId(v.group_call_id), Notice::Roster);
                    }
                }
                Some(Change::CallChanged(v)) => {
                    if let Some(c) = &v.call {
                        if c.call_id > 0 && c.revision > 0 {
                            self.refresh_lists();
                            if matches!(c.state, Some(p::call::State::Ended(_))) {
                                self.invalidate(|w| matches!(w.scope,
                                    Scope::DirectEndpoint(id, _) | Scope::Media(Kind::CallId(id), ..)
                                    if id == c.call_id));
                            }
                        }
                        if c.revision > 0
                            && (c.requested_media == 1
                                || matches!(c.state, Some(p::call::State::Ended(_))))
                        {
                            self.revoke_shares(Kind::CallId(c.call_id));
                        }
                        if c.revision > 0 {
                            self.notify_media(Kind::CallId(c.call_id), Notice::Status);
                        }
                    }
                }
                Some(Change::CallConnectionRefreshRequired(v)) => {
                    self.invalidate(|w| {
                        matches!(&w.scope, Scope::Share(Endpoint::Direct(s), _) | Scope::AdmittedShare(Endpoint::Direct(s), _)
                        if v.call_id == s.call_id && v.generation > s.generation)
                            || matches!(w.scope, Scope::Media(Kind::CallId(id), generation, _) | Scope::DirectEndpoint(id, generation)
                            if v.call_id == id && v.generation > generation)
                    });
                }
                Some(Change::CallHistoryChanged(_)) => {
                    self.refresh_lists();
                    self.invalidate(|w| matches!(w.scope, Scope::History))
                }
                Some(Change::CallPresentationChanged(v)) if v.revision > 0 => {
                    if matches!(v.call.and_then(|c| c.kind), Some(Kind::CallId(1..))) {
                        self.refresh_lists();
                    }
                    self.invalidate(|w| matches!(w.scope, Scope::Shares(k) if Some(k) == v.call.and_then(|c| c.kind)));
                    if let Some(call) = v.call.and_then(|c| c.kind) {
                        self.notify_media(call, Notice::Presentations);
                    }
                }
                Some(Change::ReconciliationRequired(_)) => self.reset(),
                _ => {}
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Domain {
    Direct,
    Group,
    Endpoint,
    Roster,
    Invitation,
    Reminder,
    DirectPresentation,
    GroupPresentation,
}

/// Bounded freshness floors, not a cache of authorized objects. Eviction can only cost a reread.
#[derive(Default)]
struct Floors(VecDeque<(Domain, i64, u64, bool)>);

pub(crate) struct CallInbox {
    owner: i64,
    has_cache: bool,
    generation: Arc<LiveGeneration>,
    session: Arc<SessionCoordinator>,
    epoch: u64,
    floors: Mutex<Floors>,
    pub(crate) changed: tokio::sync::Notify,
}

impl CallInbox {
    pub(crate) fn new(
        owner: i64,
        has_cache: bool,
        epoch: u64,
        generation: Arc<LiveGeneration>,
        session: Arc<SessionCoordinator>,
    ) -> Self {
        Self {
            owner,
            has_cache,
            epoch,
            generation,
            session,
            floors: Default::default(),
            changed: Default::default(),
        }
    }
    pub(crate) fn current(&self, epoch: u64, revision: u64) -> bool {
        self.epoch == epoch
            && self.generation.source_revision == revision
            && self.session.active_on(&self.generation)
    }

    pub(crate) fn on_install(&self) {
        if self
            .session
            .replaces_call_connection(&self.generation, self.owner)
        {
            self.changed.notify_one();
        }
    }
    pub(crate) fn apply(&self, entries: &[p::Update], epoch: u64, revision: u64) {
        if !self.current(epoch, revision) {
            return;
        }
        // Recipient pages use observe directly and own their own transaction.
        // A live negative must also fence reads whose watches already dropped.
        if self.has_cache {
            for entry in entries {
                if let Some(Change::GroupCallAccessChanged(v)) = &entry.change {
                    self.generation
                        .call_visibility
                        .access
                        .revoke(v.group_call_id);
                }
            }
        }
        let visibility = &self.generation.call_visibility;
        let mut floors = self.floors.lock().unwrap_or_else(|e| e.into_inner());
        let mut dirty = false;
        for entry in entries {
            // The public inbox coalesces generic invalidations. Its floor
            // cannot suppress a wake for the actual private endpoint.
            use crate::call_media::Notice;
            let (id, generation, effect) = match &entry.change {
                Some(Change::CallSignalsAvailable(v)) => (v.call_id, v.generation, Notice::Signals),
                Some(Change::CallConnectionRefreshRequired(v)) => {
                    (v.call_id, v.generation, Notice::Status)
                }
                _ => {
                    if floors.admit(self.owner, entry) {
                        visibility.observe(std::slice::from_ref(entry));
                        dirty = true;
                    }
                    continue;
                }
            };
            let live = self
                .generation
                .direct_lane
                .lock()
                .ok()
                .and_then(|s| s.upgrade());
            let eligible = live
                .is_some_and(|lane| lane.accepts_notice(id, generation, effect == Notice::Signals));
            // Revocation can synchronously close the issuing lane. Capture
            // eligibility first, but retire even an outstanding preparation.
            visibility.observe(std::slice::from_ref(entry));
            dirty |= floors.admit(self.owner, entry);
            if eligible && !floors.terminal(id) {
                visibility.notify_media(Kind::CallId(id), effect);
            }
        }
        if dirty {
            self.changed.notify_one();
        }
    }
}

impl Floors {
    fn terminal(&self, id: i64) -> bool {
        self.0
            .iter()
            .any(|x| x.0 == Domain::Direct && x.1 == id && x.3)
    }

    /// Reduce one typed change to read demand. Disjoint domains never compare revisions.
    pub(crate) fn admit(&mut self, owner: i64, update: &p::Update) -> bool {
        use Domain::*;
        let Some(change) = &update.change else {
            return false;
        };
        let (domain, id, revision, terminal) = match change {
            Change::CallChanged(v) => {
                let Some(c) = &v.call else { return false };
                if c.state.is_none()
                    || c.caller_id <= 0
                    || c.callee_id <= 0
                    || c.caller_id == c.callee_id
                    || ![c.caller_id, c.callee_id].contains(&owner)
                {
                    return false;
                }
                (
                    Direct,
                    c.call_id,
                    c.revision,
                    matches!(c.state, Some(p::call::State::Ended(_))),
                )
            }
            Change::GroupCallChanged(v) => {
                let Some(c) = &v.group_call else { return false };
                if c.state.is_none()
                    || c.title.len() > 128
                    || !matches!(
                        c.target.and_then(|t| t.room),
                        Some(
                            p::room_query_target::Room::ChatId(1..)
                                | p::room_query_target::Room::ChannelId(1..)
                        )
                    )
                {
                    return false;
                }
                (
                    Group,
                    c.group_call_id,
                    c.revision,
                    matches!(
                        c.state,
                        Some(
                            p::group_call::State::EndedAt(_) | p::group_call::State::CancelledAt(_)
                        )
                    ),
                )
            }
            Change::CallSignalsAvailable(v) => (Endpoint, v.call_id, v.generation, false),
            Change::CallConnectionRefreshRequired(v) => (Endpoint, v.call_id, v.generation, false),
            Change::GroupCallParticipantsChanged(v) => {
                (Roster, v.group_call_id, v.participants_revision, false)
            }
            Change::GroupCallInvitationChanged(v) => {
                let Some(i) = &v.invitation else { return false };
                if i.invitee_user_id != owner || i.group_call_id <= 0 || !(1..=5).contains(&i.state)
                {
                    return false;
                }
                (Invitation, i.invitation_id, i.revision, false)
            }
            Change::GroupCallStartReminderChanged(v) => {
                (Reminder, v.group_call_id, v.revision, false)
            }
            Change::CallPresentationChanged(v) => match v.call.and_then(|c| c.kind) {
                Some(p::call_reference::Kind::CallId(id)) => {
                    (DirectPresentation, id, v.revision, false)
                }
                Some(p::call_reference::Kind::GroupCallId(id)) => {
                    (GroupPresentation, id, v.revision, false)
                }
                None => return false,
            },
            Change::GroupCallAccessChanged(v) => return v.group_call_id > 0,
            Change::CallHistoryChanged(_) => return true,
            _ => return false,
        };
        if id <= 0 || revision == 0 || (domain == Endpoint && self.terminal(id)) {
            return false;
        }
        if let Some(slot) = self.0.iter_mut().find(|x| (x.0, x.1) == (domain, id)) {
            // Multiple new signals can arrive within *one* negotiation generation.
            if slot.3 || revision < slot.2 || (revision == slot.2 && domain != Endpoint) {
                return false;
            }
            slot.2 = revision;
            slot.3 = terminal;
        } else {
            if self.0.len() == 256 {
                self.0.pop_front();
            }
            self.0.push_back((domain, id, revision, terminal));
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revisions_belong_to_the_resource_not_the_socket_or_peer() {
        let mut floors = Floors::default();
        let mut admit = |change| {
            floors.admit(
                42,
                &p::Update {
                    change: Some(change),
                },
            )
        };
        let direct = |callee, rev, state| {
            Change::CallChanged(p::CallChanged {
                call: Some(p::Call {
                    call_id: 7,
                    revision: rev,
                    caller_id: 1,
                    callee_id: callee,
                    state: Some(state),
                    ..Default::default()
                }),
            })
        };
        let ring = p::call::State::Ringing(Default::default());
        assert!(!admit(direct(9, 10, ring)));
        assert!(admit(direct(42, 10, ring)));
        assert!(!admit(direct(42, 9, ring)));
        let signal = |generation| {
            Change::CallSignalsAvailable(p::CallSignalsAvailable {
                call_id: 7,
                generation,
            })
        };
        assert!(admit(signal(2)));
        assert!(admit(signal(2)));
        assert!(!admit(signal(1)));
        assert!(admit(direct(
            42,
            11,
            p::call::State::Ended(Default::default())
        )));
        assert!(!admit(signal(3)));
        assert!(!admit(direct(42, 12, ring)));
        assert!(admit(Change::GroupCallChanged(p::GroupCallChanged {
            group_call: Some(p::GroupCall {
                group_call_id: 7,
                target: Some(p::RoomQueryTarget {
                    room: Some(p::room_query_target::Room::ChatId(17))
                }),
                revision: 1,
                state: Some(p::group_call::State::StartedAt(Default::default())),
                ..Default::default()
            })
        })));
        let roster = |id| {
            Change::GroupCallParticipantsChanged(p::GroupCallParticipantsChanged {
                group_call_id: id,
                participants_revision: 1,
            })
        };
        assert!(admit(roster(7)));
        assert!(!admit(roster(7)));
        assert!(!admit(roster(0)));
        for id in 8..308 {
            assert!(admit(roster(id)));
        }
        assert_eq!(floors.0.len(), 256);
    }
}
