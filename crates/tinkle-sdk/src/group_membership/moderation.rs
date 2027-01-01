use super::*;

#[derive(Clone)]
pub struct JoinedMember {
    pub participant_id: i64,
    pub user_id: i64,
    pub revision: u64,
    pub role: i32,
    pub hand_raised: bool,
    pub microphone_restricted: bool,
    pub camera_restricted: bool,
    pub presentation_restricted: bool,
}
#[derive(Clone)]
pub struct JoinedRoom {
    pub room_id: i64,
    pub channel: bool,
    pub call_id: i64,
    pub participant_id: i64,
    pub roster_revision: u64,
    pub members: Vec<JoinedMember>,
}
pub(crate) struct JoinedDisplay {
    pub(super) revision: i64,
    guards: Vec<Watch>,
    room: JoinedRoom,
}

impl Coordinator {
    pub(super) fn display(
        &self,
        revision: i64,
        call: &p::GroupCall,
        facts: &Facts,
        guards: &[Watch],
    ) -> Result<(), TinkleError> {
        use p::room_query_target::Room;
        let (room_id, channel) = match call.target.and_then(|t| t.room).ok_or_else(invalid)? {
            Room::ChatId(id) => (id, false),
            Room::ChannelId(id) => (id, true),
        };
        let members = facts
            .participants
            .iter()
            .map(|p| {
                let bans = p.restrictions.ok_or_else(invalid)?;
                Ok(JoinedMember {
                    participant_id: p.participant_id,
                    user_id: p.user_id,
                    revision: p.revision,
                    role: p.role,
                    hand_raised: p.hand_raised,
                    microphone_restricted: bans.microphone_restricted,
                    camera_restricted: bans.camera_restricted,
                    presentation_restricted: bans.presentation_restricted,
                })
            })
            .collect::<Result<Vec<_>, TinkleError>>()?;
        let room = JoinedRoom {
            room_id,
            channel,
            call_id: call.group_call_id,
            participant_id: facts.session.participant_id,
            roster_revision: call.participants_revision,
            members,
        };
        let mut slot = self.generation.joined_room.lock().map_err(|_| stale())?;
        visible(guards)?;
        if self.generation.group_endpoint.load(Ordering::Acquire) != revision {
            return Err(stale());
        }
        *slot = Some(JoinedDisplay {
            revision,
            room,
            guards: guards.to_vec(),
        });
        Ok(())
    }
}
impl Client {
    /// Endpoint-local roster only. A missing snapshot never initiates recovery.
    pub async fn local_joined_room(
        &self,
        owner: i64,
        call_id: i64,
        participant_id: i64,
    ) -> Result<Option<JoinedRoom>, TinkleError> {
        let caller = self.own_dialog_scope(owner).await?;
        caller.check_owner_read(Some(owner))?;
        let socket = caller.bound_send_generation().ok_or_else(stale)?;
        let mut slot = socket.joined_room.lock().map_err(|_| stale())?;
        let Some(s) = slot.as_ref() else {
            return Ok(None);
        };
        if s.revision != socket.group_endpoint.load(Ordering::Acquire)
            || visible(&s.guards).is_err()
        {
            *slot = None;
            return Ok(None);
        }
        if s.room.call_id != call_id || s.room.participant_id != participant_id {
            return Ok(None);
        }
        caller.check_owner_read(Some(owner))?;
        Ok(Some(s.room.clone()))
    }
}

#[derive(Clone, Copy)]
pub enum ParticipantChange {
    Hand {
        raised: bool,
    },
    Role {
        role: i32,
    },
    Restrictions {
        microphone: bool,
        camera: bool,
        presentation: bool,
    },
    Remove,
}

impl Endpoint {
    pub async fn change_participant(
        &self,
        target: i64,
        revision: u64,
        actor_revision: u64,
        change: ParticipantChange,
    ) -> Result<(), TinkleError> {
        if revision == 0 || actor_revision == 0 || target <= 0 {
            return Err(invalid());
        }
        let _writer = self.c.writer()?;
        let call = self.live().await?;
        if !self.current() {
            return Err(stale());
        }
        let scope = self.c.generation.call_visibility.watch_snapshot(&call);
        let me = self.session.participant_id;
        if (target == me) != matches!(change, ParticipantChange::Hand { .. }) {
            return Err(invalid());
        }
        let ids = if target == me {
            vec![me]
        } else {
            vec![me, target]
        };
        let calls = self.c.client.calls();
        let exact = calls
            .get_group_call_participants(p::GetGroupCallParticipantsRequest {
                group_call_id: call.group_call_id,
                participant_ids: ids.clone(),
            })
            .await?;
        if exact.participants_revision != call.participants_revision
            || !exact.participants.iter().map(|r| r.participant_id).eq(ids)
        {
            return Err(stale());
        }
        let actor = exact.participants.first().ok_or_else(stale)?;
        let row = exact.participants.last().ok_or_else(stale)?;
        if actor.user_id != self.c.owner
            || actor.revision != actor_revision
            || row.revision != revision
            || target != me && (actor.role < 3 || row.role >= actor.role)
        {
            return Err(stale());
        }
        let facts = self
            .c
            .facts(
                &[scope.clone(), self.watch.clone(), self.active.clone()],
                call,
                self.session.clone(),
            )
            .await
            .inspect_err(|_| self.retire())?;
        if !self.current()
            || exact
                .participants
                .iter()
                .any(|r| !facts.participants.contains(r))
        {
            return Err(stale());
        }
        scope.check()?;
        let session = Some(self.session.clone());
        match change {
            ParticipantChange::Hand { raised } => {
                calls
                    .set_group_call_hand_raised(p::SetGroupCallHandRaisedRequest {
                        session,
                        hand_raised: raised,
                    })
                    .await?;
            }
            ParticipantChange::Role { role } => {
                if !(1..actor.role).contains(&role) {
                    return Err(invalid());
                }
                calls
                    .set_group_call_participant_role(p::SetGroupCallParticipantRoleRequest {
                        session,
                        participant_id: target,
                        role,
                    })
                    .await?;
            }
            ParticipantChange::Restrictions {
                microphone,
                camera,
                presentation,
            } => {
                calls
                    .set_group_call_participant_restrictions(
                        p::SetGroupCallParticipantRestrictionsRequest {
                            session,
                            participant_id: target,
                            restrictions: Some(p::GroupCallParticipantRestrictions {
                                microphone_restricted: microphone,
                                camera_restricted: camera,
                                presentation_restricted: presentation,
                            }),
                        },
                    )
                    .await?;
            }
            ParticipantChange::Remove => {
                calls
                    .remove_group_call_participant(p::RemoveGroupCallParticipantRequest {
                        session,
                        participant_id: target,
                    })
                    .await?;
            }
        }
        self.c.generation.call_visibility.refresh_groups();
        if !self.current() {
            return Err(stale());
        }
        Ok(())
    }
}
