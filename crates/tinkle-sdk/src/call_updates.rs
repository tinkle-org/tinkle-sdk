//! Connection-local freshness only. Never retain credential, signaling or disclosure bodies.
use crate::{liveness::LiveGeneration, session::SessionCoordinator};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tinkle_sdk_schema::proto::{self as p, update::Change};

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
    generation: Arc<LiveGeneration>,
    session: Arc<SessionCoordinator>,
    epoch: u64,
    floors: Mutex<Floors>,
    pub(crate) changed: tokio::sync::Notify,
}

impl CallInbox {
    pub(crate) fn new(
        owner: i64,
        epoch: u64,
        generation: Arc<LiveGeneration>,
        session: Arc<SessionCoordinator>,
    ) -> Self {
        Self {
            owner,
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
        let mut floors = self.floors.lock().unwrap_or_else(|e| e.into_inner());
        let mut dirty = false;
        for entry in entries {
            dirty |= floors.admit(self.owner, entry);
        }
        if dirty {
            self.changed.notify_one();
        }
    }
}

impl Floors {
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
        if id <= 0
            || revision == 0
            || (domain == Endpoint && self.0.iter().any(|x| x.0 == Direct && x.1 == id && x.3))
        {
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
