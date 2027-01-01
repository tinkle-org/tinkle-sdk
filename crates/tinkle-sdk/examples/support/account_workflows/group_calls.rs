use super::*;
use tinkle_sdk_schema::methods::callsservice as rpc;

fn time(seconds: i64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp { seconds, nanos: 0 })
}
fn scheduled() -> GroupCall {
    GroupCall {
        group_call_id: i64::MAX,
        target: Some(RoomQueryTarget {
            room: Some(room_query_target::Room::ChatId(7)),
        }),
        revision: u64::MAX,
        creator_user_id: 42,
        title: "Planning".into(),
        settings: Some(GroupCallSettings {
            join_as_listener: true,
            allow_presentation: false,
        }),
        created_at: time(100),
        participants_revision: 1,
        media_kind: 2,
        state: Some(group_call::State::ScheduledFor(
            time(4_000_000_000).unwrap(),
        )),
        ..Default::default()
    }
}
#[derive(Default)]
pub(super) struct Observations {
    unsubscribed: bool,
    declined: bool,
    joined: bool,
    left: bool,
    offers: u64,
    reports: u64,
    microphone: Option<String>,
    publishing: bool,
    interrupted: bool,
}

const LIVE: i64 = 17;
const LOCAL: i64 = 3;

fn session() -> GroupCallSession {
    GroupCallSession {
        group_call_id: LIVE,
        participant_id: LOCAL,
        generation: 1,
        session_id: "room-fixture".into(),
    }
}

impl Observations {
    fn local_revision(&self) -> u64 {
        1 + u64::from(self.publishing) + 2 * u64::from(self.interrupted)
    }

    fn live(&self) -> GroupCall {
        let revision =
            3 + self.local_revision() + u64::from(self.joined) + 2 * u64::from(self.left);
        GroupCall {
            group_call_id: LIVE,
            target: Some(RoomQueryTarget {
                room: Some(room_query_target::Room::ChatId(19)),
            }),
            revision,
            creator_user_id: OWNER,
            title: "Meeting".into(),
            settings: Some(Default::default()),
            created_at: time(100),
            participant_count: 2 + u32::from(self.joined),
            participants_revision: revision,
            media_kind: 2,
            state: Some(group_call::State::StartedAt(time(101).unwrap())),
        }
    }

    fn negotiate(&mut self, r: NegotiateGroupCallConnectionRequest) -> Option<HandlerOutcome> {
        if r.session != Some(session()) || r.sequence != self.offers + 1 {
            return None;
        }
        let mut expected = BTreeSet::from([(1, 1), (1, 2), (2, 2)]);
        match r.sequence {
            1 => (),
            2 => {
                expected.insert((LOCAL, 2));
            }
            3 => {
                expected.insert((LOCAL, 1));
            }
            _ => return None,
        }
        for track in &r.tracks {
            if !expected.remove(&(track.participant_id, track.source))
                || !track.presentation_id.is_empty()
            {
                return None;
            }
        }
        let gathered = " typ relay\r\na=end-of-candidates\r\n";
        if !expected.is_empty() || !r.offer_sdp.contains(gathered) {
            return None;
        }
        // Withdraw one camera in the answer, retaining the m-line and MID.
        let mut tracks = r.tracks;
        tracks.retain(|t| r.sequence == 1 || t.participant_id != 2);
        let mut mid = "";
        let mut answer = String::new();
        for line in r.offer_sdp.lines() {
            if let Some(id) = line.strip_prefix("a=mid:") {
                mid = id;
            }
            answer.push_str(match line {
                "a=recvonly" if !tracks.iter().any(|t| t.mid == mid) => "a=inactive",
                "a=recvonly" => "a=sendonly",
                "a=sendonly" => "a=recvonly",
                _ => line,
            });
            answer.push_str("\r\n");
        }
        self.offers = r.sequence;
        self.microphone = tracks
            .iter()
            .find(|t| t.participant_id == LOCAL && t.source == 1)
            .map(|t| t.mid.clone());
        Some(payload(NegotiateGroupCallConnectionResponse {
            session: r.session,
            sequence: r.sequence,
            answer_sdp: answer.replace("192.0.2.1", "192.0.2.2"),
            tracks,
        }))
    }

    pub(super) fn reply(&mut self, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
        Some(match method {
            rpc::JOIN_GROUP_CALL if !self.joined && !self.left => {
                let r = JoinGroupCallRequest::decode(bytes).ok()?;
                if r.group_call_id != LIVE
                    || r.previous_participant_id != 0
                    || r.idempotency_key.is_empty()
                {
                    return None;
                }
                self.joined = true;
                payload(JoinGroupCallResponse {
                    session: Some(session()),
                    ..Default::default()
                })
            }
            rpc::GET_GROUP_CALL_CONNECTION if self.joined => {
                let r = GetGroupCallConnectionRequest::decode(bytes).ok()?;
                if r.group_call_id != LIVE {
                    return None;
                }
                payload(GetGroupCallConnectionResponse {
                    connection: Some(GroupCallConnection {
                        session: Some(session()),
                        relay_only: true,
                        ice_servers: vec![call_connection::IceServer {
                            urls: vec!["turn:fixture.invalid".into()],
                            username: "fixture".into(),
                            credential: "fixture".into(),
                            expires_at: time(4_000_000_000),
                        }],
                    }),
                })
            }
            rpc::LIST_GROUP_CALL_PARTICIPANTS if self.joined => {
                let r = ListGroupCallParticipantsRequest::decode(bytes).ok()?;
                if r.group_call_id != LIVE || r.page_size != 100 || !r.page_token.is_empty() {
                    return None;
                }
                let members = [(1, 51), (2, 73), (LOCAL, OWNER)];
                payload(ListGroupCallParticipantsResponse {
                    participants_revision: self.live().participants_revision,
                    participants: members
                        .map(|(id, user_id)| GroupCallParticipant {
                            group_call_id: LIVE,
                            participant_id: id,
                            user_id,
                            role: if id == LOCAL { 4 } else { 2 },
                            revision: if id == LOCAL {
                                self.local_revision()
                            } else {
                                1
                            },
                            joined_at: time(102 + id),
                            restrictions: Some(GroupCallParticipantRestrictions {
                                microphone_restricted: id == 2,
                                ..Default::default()
                            }),
                            media: Some(GroupCallMediaState {
                                microphone_enabled: id == 1 || id == LOCAL && self.publishing,
                                camera_enabled: id != LOCAL,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })
                        .to_vec(),
                    ..Default::default()
                })
            }
            rpc::LIST_CALL_PRESENTATIONS if self.joined => {
                let r = ListCallPresentationsRequest::decode(bytes).ok()?;
                if r.call?.kind != Some(call_reference::Kind::GroupCallId(LIVE)) {
                    return None;
                }
                payload(ListCallPresentationsResponse {
                    revision: 1,
                    presentations: vec![],
                })
            }
            rpc::NEGOTIATE_GROUP_CALL_CONNECTION if self.joined => {
                return self.negotiate(NegotiateGroupCallConnectionRequest::decode(bytes).ok()?);
            }
            rpc::SET_GROUP_CALL_MEDIA_STATE if self.joined => {
                let r = SetGroupCallMediaStateRequest::decode(bytes).ok()?;
                if r.session != Some(session()) || r.sequence != self.reports + 1 {
                    return None;
                }
                match r.published_mids.as_slice() {
                    [] => {
                        self.interrupted |= self.publishing;
                        self.publishing = false;
                    }
                    [mid] if Some(mid) == self.microphone.as_ref() && !self.interrupted => {
                        self.publishing = true
                    }
                    _ => return None,
                }
                self.reports = r.sequence;
                payload(SetGroupCallMediaStateResponse::default())
            }
            rpc::LEAVE_GROUP_CALL if self.joined && self.interrupted => {
                if LeaveGroupCallRequest::decode(bytes).ok()?.session != Some(session()) {
                    return None;
                }
                self.joined = false;
                self.left = true;
                payload(LeaveGroupCallResponse::default())
            }
            rpc::SET_GROUP_CALL_START_REMINDER => {
                let r = SetGroupCallStartReminderRequest::decode(bytes).ok()?;
                if r.group_call_id != i64::MAX || r.enabled || self.unsubscribed {
                    return None;
                }
                self.unsubscribed = true;
                payload(SetGroupCallStartReminderResponse::default())
            }
            rpc::DECLINE_GROUP_CALL_INVITATION => {
                let r = DeclineGroupCallInvitationRequest::decode(bytes).ok()?;
                if r.group_call_id != i64::MAX || r.invitation_id != i64::MAX - 1 || self.declined {
                    return None;
                }
                self.declined = true;
                payload(DeclineGroupCallInvitationResponse::default())
            }
            rpc::LIST_GROUP_CALLS => {
                let request = ListGroupCallsRequest::decode(bytes).ok()?;
                if request.page_size != 100
                    || !request.page_token.is_empty()
                    || request.target != scheduled().target
                {
                    return None;
                }
                payload(ListGroupCallsResponse {
                    revision: 3,
                    group_calls: vec![scheduled()],
                    ..Default::default()
                })
            }
            rpc::GET_GROUP_CALL => {
                let id = GetGroupCallRequest::decode(bytes).ok()?.group_call_id;
                if id == LIVE {
                    return Some(payload(GetGroupCallResponse {
                        group_call: Some(self.live()),
                        last_participant_id: if self.joined || self.left { LOCAL } else { 0 },
                        ..Default::default()
                    }));
                }
                if id != i64::MAX {
                    return None;
                }
                payload(GetGroupCallResponse {
                    group_call: Some(scheduled()),
                    start_reminder_enabled: !self.unsubscribed,
                    start_reminder_revision: 9 + u64::from(self.unsubscribed),
                    last_participant_id: 0,
                })
            }
            rpc::LIST_GROUP_CALL_INVITATIONS => {
                let request = ListGroupCallInvitationsRequest::decode(bytes).ok()?;
                if request.page_size != 100 || !request.page_token.is_empty() {
                    return None;
                }
                payload(ListGroupCallInvitationsResponse {
                    revision: 8 + u64::from(self.declined),
                    invitations: vec![GroupCallInvitation {
                        group_call_id: i64::MAX,
                        invitation_id: i64::MAX - 1,
                        inviter_user_id: 53,
                        invitee_user_id: OWNER,
                        revision: 1 + u64::from(self.declined),
                        state: if self.declined { 3 } else { 1 },
                        created_at: time(101),
                        expires_at: time(4_000_000_001),
                    }],
                    ..Default::default()
                })
            }
            _ => return None,
        })
    }
}
