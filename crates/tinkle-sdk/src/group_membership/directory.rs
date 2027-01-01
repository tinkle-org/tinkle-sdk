use super::*;
use crate::direct_calls::control::timestamp_ms;
use p::group_call::State as Phase;

// Dropping a waiter after dispatch cannot prove the operation failed.
pub(super) struct RepairOnReturn<'a>(pub(super) &'a Coordinator);
impl Drop for RepairOnReturn<'_> {
    fn drop(&mut self) {
        self.0.generation.call_visibility.refresh_groups();
    }
}

#[derive(Clone, Message)]
pub(crate) struct Display {
    #[prost(message, repeated, tag = "1")]
    pub calls: Vec<p::GetGroupCallResponse>,
    #[prost(message, repeated, tag = "2")]
    pub invitations: Vec<p::GroupCallInvitation>,
}

pub struct RoomCall {
    pub call_id: i64,
    pub revision: u64,
    pub title: String,
    pub video: bool,
    pub scheduled_at: Option<i64>,
    pub reminder: Option<bool>,
    pub reminder_revision: Option<u64>,
    pub join_as_listener: bool,
    pub allow_presentation: bool,
}
pub struct LocalRoomCalls {
    pub revision: i64,
    pub calls: Option<Vec<RoomCall>>,
}
pub struct PendingInvitation {
    pub invitation_id: i64,
    pub revision: u64,
    pub inviter_id: i64,
    pub expires_at: i64,
    pub call: RoomCall,
}
pub struct LocalCallInvitations {
    pub revision: i64,
    pub invitations: Option<Vec<PendingInvitation>>,
}

pub enum Edit {
    Reminder {
        revision: u64,
        enabled: bool,
    },
    Title(String),
    Settings {
        join_as_listener: bool,
        allow_presentation: bool,
    },
}

impl Coordinator {
    async fn read_display(&self, id: i64) -> Result<p::GetGroupCallResponse, TinkleError> {
        self.check()?;
        let r = self
            .client
            .calls()
            .get_group_call(p::GetGroupCallRequest { group_call_id: id })
            .await?;
        self.check()?;
        snapshot::validate(r.clone(), id)?;
        Ok(r)
    }

    pub async fn edit_call(&self, id: i64, revision: u64, edit: Edit) -> Result<bool, TinkleError> {
        if id <= 0 || revision == 0 || matches!(&edit,Edit::Title(title) if title.len()>128) {
            return Err(invalid());
        }
        let _lock = self.writer()?;
        let watch = self.watch(id);
        let basis = self.generation.call_visibility.group_epoch();
        let shown = self.read_display(id).await?;
        let before = shown.group_call.ok_or_else(invalid)?;
        if before.revision != revision
            || !matches!(
                before.state,
                Some(Phase::ScheduledFor(_) | Phase::StartedAt(_))
            )
        {
            return Err(stale());
        }
        let policy = self.generation.call_visibility.watch_snapshot(&before);
        if !matches!(edit, Edit::Reminder { .. }) {
            use p::room_query_target::Room;
            let (room, channel) = match before.target.and_then(|t| t.room).ok_or_else(invalid)? {
                Room::ChatId(n) => (n, false),
                Room::ChannelId(n) => (n, true),
            };
            self.management(room, channel, management::LegacyCheck::Unknown)
                .await?
                .check_manager()
                .await?;
        }
        let calls = self.client.calls();
        watch.check()?;
        policy.check()?;
        if self.generation.call_visibility.group_epoch() != basis {
            return Err(stale());
        }
        let _repair = RepairOnReturn(self);
        let sent = match &edit {
            Edit::Reminder {
                revision: r,
                enabled,
            } => {
                if !matches!(before.state, Some(Phase::ScheduledFor(_)))
                    || *r != shown.start_reminder_revision
                {
                    return Err(stale());
                }
                calls
                    .set_group_call_start_reminder(p::SetGroupCallStartReminderRequest {
                        group_call_id: id,
                        enabled: *enabled,
                    })
                    .await
                    .map(|_| ())
            }
            Edit::Title(title) => calls
                .set_group_call_title(p::SetGroupCallTitleRequest {
                    group_call_id: id,
                    title: title.clone(),
                })
                .await
                .map(|_| ()),
            Edit::Settings {
                join_as_listener,
                allow_presentation,
            } => calls
                .update_group_call_settings(p::UpdateGroupCallSettingsRequest {
                    group_call_id: id,
                    expected_revision: revision,
                    settings: Some(p::GroupCallSettings {
                        join_as_listener: *join_as_listener,
                        allow_presentation: *allow_presentation,
                    }),
                })
                .await
                .map(|_| ()),
        };
        if sent.as_ref().is_err_and(|e| !e.is_unknown_outcome()) {
            sent?
        }
        let fresh = self.read_display(id).await?;
        watch.check()?;
        let c = fresh.group_call.ok_or_else(invalid)?;
        if !snapshot::follows(&before, &c)
            || !matches!(c.state, Some(Phase::ScheduledFor(_) | Phase::StartedAt(_)))
        {
            return Err(stale());
        }
        Ok(match edit {
            Edit::Reminder { revision, enabled } => {
                matches!(c.state, Some(Phase::ScheduledFor(_)))
                    && fresh.start_reminder_enabled == enabled
                    && (fresh.start_reminder_revision > revision
                        || fresh.start_reminder_revision == revision
                            && enabled == shown.start_reminder_enabled)
            }
            Edit::Title(title) => c.title == title,
            Edit::Settings {
                join_as_listener,
                allow_presentation,
            } => {
                c.settings
                    == Some(p::GroupCallSettings {
                        join_as_listener,
                        allow_presentation,
                    })
            }
        })
    }

    pub async fn decline_invitation(
        &self,
        call: i64,
        id: i64,
        revision: u64,
    ) -> Result<(), TinkleError> {
        if call <= 0 || id <= 0 || revision == 0 {
            return Err(invalid());
        }
        let _lock = self.writer()?;
        let guard = self.watch(call);
        let basis = self.generation.call_visibility.group_epoch();
        let before = self.read_display(call).await?;
        if !matches!(
            before.group_call.and_then(|c| c.state),
            Some(Phase::ScheduledFor(_) | Phase::StartedAt(_))
        ) || !self
            .client
            .pending_group_invite(self.owner, call, id, revision)
            .await?
        {
            return Err(stale());
        }
        guard.check()?;
        self.check()?;
        if self.generation.call_visibility.group_epoch() != basis {
            return Err(stale());
        }
        let _repair = RepairOnReturn(self);
        let response = self
            .client
            .calls()
            .decline_group_call_invitation(p::DeclineGroupCallInvitationRequest {
                group_call_id: call,
                invitation_id: id,
            })
            .await;
        response?;
        guard.check()?;
        self.check()
    }
}

impl TryFrom<p::GetGroupCallResponse> for RoomCall {
    type Error = TinkleError;
    fn try_from(r: p::GetGroupCallResponse) -> Result<Self, TinkleError> {
        let c = r.group_call.ok_or_else(invalid)?;
        let settings = c.settings.ok_or_else(invalid)?;
        let scheduled_at = match c.state {
            Some(Phase::ScheduledFor(t)) => Some(timestamp_ms(t)?),
            Some(Phase::StartedAt(_)) => None,
            _ => return Err(invalid()),
        };
        Ok(Self {
            call_id: c.group_call_id,
            revision: c.revision,
            title: c.title,
            video: c.media_kind == 2,
            scheduled_at,
            reminder: scheduled_at.map(|_| r.start_reminder_enabled),
            reminder_revision: scheduled_at.map(|_| r.start_reminder_revision),
            join_as_listener: settings.join_as_listener,
            allow_presentation: settings.allow_presentation,
        })
    }
}

impl Display {
    pub(crate) fn checked(self, owner: i64, source: i64) -> Result<Self, TinkleError> {
        use p::room_query_target::Room;
        if self.calls.len() > 1000
            || (source == 0 && self.calls.len() != self.invitations.len())
            || (source != 0 && !self.invitations.is_empty())
        {
            return Err(invalid());
        }
        let mut previous = 0;
        let mut calls = HashSet::new();
        let mut invites = HashSet::new();
        for (idx, r) in self.calls.iter().enumerate() {
            let id = r.group_call.as_ref().ok_or_else(invalid)?.group_call_id;
            let c = snapshot::validate(r.clone(), id)?;
            if id <= 0 || r.last_participant_id != 0 || !calls.insert(id) {
                return Err(invalid());
            }
            if source == 0 {
                let i = &self.invitations[idx];
                if i.invitee_user_id != owner
                    || i.inviter_user_id == owner
                    || i.inviter_user_id <= 0
                    || i.invitation_id <= 0
                    || !invites.insert(i.invitation_id)
                    || i.group_call_id != id
                    || i.revision == 0
                    || i.state != 1
                    || timestamp_ms(i.expires_at.ok_or_else(invalid)?)? as u64
                        <= crate::direct_calls::millis()?
                {
                    return Err(invalid());
                }
            } else {
                let room = if source > 0 {
                    Room::ChatId(source)
                } else {
                    Room::ChannelId(-source)
                };
                if id <= previous || c.target.and_then(|t| t.room) != Some(room) {
                    return Err(invalid());
                }
                previous = id;
            }
        }
        Ok(self)
    }
    pub(crate) fn pending(self) -> Result<Vec<PendingInvitation>, TinkleError> {
        if self.calls.len() != self.invitations.len() {
            return Err(invalid());
        }
        self.invitations
            .into_iter()
            .zip(self.calls)
            .map(|(i, c)| {
                let call = RoomCall::try_from(c)?;
                if call.call_id != i.group_call_id || i.state != 1 {
                    return Err(invalid());
                }
                Ok(PendingInvitation {
                    invitation_id: i.invitation_id,
                    revision: i.revision,
                    inviter_id: i.inviter_user_id,
                    expires_at: timestamp_ms(i.expires_at.ok_or_else(invalid)?)?,
                    call,
                })
            })
            .collect()
    }
}
