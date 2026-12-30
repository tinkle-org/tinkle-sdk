//! Returning-only call fixture. One live group CHAT and one remote publisher.
use prost::Message as Wire;
use serde_json::{json, Value};
use std::{
    sync::Mutex,
    time::{Duration, SystemTime},
};
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{
    methods::{callsservice as c, messagesservice as m},
    proto::*,
};

pub(super) const ROOM: i64 = 9007199254740993;
const REMOTE: i64 = 60;

pub struct Room {
    paired: bool,
    lose_end_reply: bool,
    ended: bool,
    started_at: prost_types::Timestamp,
    ended_at: Option<prost_types::Timestamp>,
    kind: i32,
    joined: bool,
    last: i64,
    seq: u64,
    report: u64,
    tracks: Vec<GroupCallTrack>,
}

fn room() -> Option<RoomQueryTarget> {
    Some(RoomQueryTarget {
        room: Some(room_query_target::Room::ChatId(ROOM)),
    })
}
fn chat() -> Option<Target> {
    Some(Target {
        kind: Some(target::Kind::ChatId(ROOM)),
    })
}
fn now() -> prost_types::Timestamp {
    SystemTime::now().into()
}

fn marker() -> Message {
    Message {
        message_id: 101,
        target: chat(),
        from_id: 71,
        date: Some(prost_types::Timestamp {
            seconds: 1_750_000_000,
            nanos: 0,
        }),
        accept_seq: Some(1),
        body_revision: Some(1),
        message: "Room history marker".into(),
        ..Default::default()
    }
}

// A private Unix socket carries descriptions to the disposable browser peer, never to logs.
#[cfg(unix)]
fn answer(sdp: &str, fresh: bool) -> Option<String> {
    use std::io::{Read, Write};
    let mut sock =
        std::os::unix::net::UnixStream::connect(std::env::var_os("ROOM_PEER_SOCKET")?).ok()?;
    let timeout = Some(Duration::from_secs(12));
    sock.set_read_timeout(timeout).ok()?;
    sock.set_write_timeout(timeout).ok()?;
    serde_json::to_writer(&sock, &json!({"offer":sdp,"fresh":fresh})).ok()?;
    sock.write_all(b"\n").ok()?;
    let mut response = String::new();
    sock.take(262145).read_to_string(&mut response).ok()?;
    (response.starts_with("v=0\r\n") && response.len() <= 262144).then_some(response)
}
#[cfg(not(unix))]
fn answer(_: &str, _: bool) -> Option<String> {
    None
}

impl Room {
    pub fn new(kind: &str) -> Option<Self> {
        Some(Self {
            paired: false,
            lose_end_reply: false,
            ended: false,
            started_at: now(),
            ended_at: None,
            kind: match kind {
                "voice" => 1,
                "video" => 2,
                _ => return None,
            },
            joined: false,
            last: 0,
            seq: 0,
            report: 0,
            tracks: vec![],
        })
    }
    pub fn paired(kind: &str, lose_end_reply: bool) -> Option<Self> {
        let mut room = Self::new(kind)?;
        room.paired = true;
        room.lose_end_reply = lose_end_reply;
        Some(room)
    }
    fn id(&self) -> i64 {
        801 + self.kind as i64
    }
    fn call(&self) -> GroupCall {
        GroupCall {
            group_call_id: self.id(),
            target: room(),
            media_kind: self.kind,
            settings: Some(GroupCallSettings::default()),
            created_at: Some(self.started_at),
            state: Some(self.ended_at.map_or(
                group_call::State::StartedAt(self.started_at),
                group_call::State::EndedAt,
            )),
            revision: 1 + self.last as u64 + self.ended as u64,
            participants_revision: 1 + self.last as u64 + self.ended as u64,
            creator_user_id: 71,
            participant_count: if self.ended {
                0
            } else {
                1 + self.joined as u32
            },
            ..Default::default()
        }
    }
    fn session(&self) -> Option<GroupCallSession> {
        self.joined.then(|| GroupCallSession {
            group_call_id: self.id(),
            participant_id: self.last,
            session_id: format!("incarnation-{}", self.last),
            generation: 1,
        })
    }

    pub fn reply(
        &mut self,
        method: &str,
        bytes: &[u8],
        log: &Mutex<Value>,
    ) -> Option<HandlerOutcome> {
        self.reply_as(method, bytes, log, 42)
    }

    fn reply_as(
        &mut self,
        method: &str,
        bytes: &[u8],
        log: &Mutex<Value>,
        actor: i64,
    ) -> Option<HandlerOutcome> {
        let event = |field: &str, v: Value| {
            let mut log = log.lock().unwrap();
            if log[field].is_null() {
                log[field] = json!([]);
            }
            if log[field].as_array().unwrap().len() < 256 {
                log[field].as_array_mut().unwrap().push(v);
            } else {
                log["room_overflow"] = json!(true);
            }
        };
        if method.starts_with("/tinkle.v1.CallsService/") {
            event("call_attempts", json!(method.rsplit('/').next()?));
        }
        // Count denied dispatches too; the manager has no endpoint or join history.
        if self.paired
            && actor != 42
            && matches!(
                method,
                c::JOIN_GROUP_CALL
                    | c::LEAVE_GROUP_CALL
                    | c::GET_GROUP_CALL_CONNECTION
                    | c::NEGOTIATE_GROUP_CALL_CONNECTION
                    | c::SET_GROUP_CALL_MEDIA_STATE
                    | c::LIST_GROUP_CALL_PARTICIPANTS
            )
        {
            return Some(HandlerOutcome::error(
                syntra_core::ErrorCode::PermissionDenied,
                "not the participant",
            ));
        }
        if method == c::END_GROUP_CALL && (!self.paired || actor != 71) {
            return Some(HandlerOutcome::error(
                syntra_core::ErrorCode::PermissionDenied,
                "not the manager",
            ));
        }
        macro_rules! req {
            ($t:ty) => {
                <$t>::decode(bytes).ok()?
            };
        }
        let result = (|| {
            Some(match method {
                m::GET_CHATS => {
                    (req!(GetChatsRequest).chat_ids == [ROOM]).then_some(())?;
                    GetChatsResponse {
                        chats: vec![Chat {
                            chat_id: ROOM,
                            title: "Fixture room".into(),
                            owner_id: 71,
                            chat_type: 1,
                            participants_count: if self.paired { 3 } else { 2 },
                            ..Default::default()
                        }],
                    }
                    .encode_to_vec()
                }
                m::GET_DIALOGS => {
                    req!(GetDialogsRequest);
                    GetDialogsResponse {
                        dialogs: vec![
                            Dialog {
                                target: chat(),
                                top_message: 101,
                                ..Default::default()
                            },
                            Dialog {
                                target: Some(Target {
                                    kind: Some(target::Kind::UserId(71)),
                                }),
                                ..Default::default()
                            },
                        ]
                        .into_iter()
                        .filter(|dialog| {
                            // The fixture has no self-dialog journal for the manager.
                            dialog.target.as_ref().and_then(|target| target.kind)
                                != Some(target::Kind::UserId(actor))
                        })
                        .collect(),
                        users: vec![User {
                            user_type: Some(user::UserType::Data(user::UserData {
                                id: 71,
                                name: Some("Fixture direct".into()),
                                ..Default::default()
                            })),
                        }],
                        chats: vec![Chat {
                            chat_id: ROOM,
                            title: "Fixture room".into(),
                            owner_id: 71,
                            chat_type: 1,
                            participants_count: if self.paired { 3 } else { 2 },
                            ..Default::default()
                        }],
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                m::GET_HISTORY => {
                    (req!(GetHistoryRequest).target == chat()).then_some(())?;
                    GetHistoryResponse {
                        count: 1,
                        more_available: Some(false),
                        messages: vec![marker()],
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                m::GET_MESSAGES => {
                    let r = req!(GetMessagesRequest);
                    (r.target == chat()).then_some(())?;
                    GetMessagesResponse {
                        messages: if r.message_ids.contains(&101) {
                            vec![marker()]
                        } else {
                            vec![]
                        },
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                m::LIST_MESSAGE_CHANGES => {
                    let r = req!(ListMessageChangesRequest);
                    (r.target == chat()).then_some(())?;
                    ListMessageChangesResponse {
                        last_accept_seq: r.after_accept_seq,
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                c::LIST_ACTIVE_CALLS => ListActiveCallsResponse::default().encode_to_vec(),
                c::LIST_GROUP_CALLS => {
                    (req!(ListGroupCallsRequest).target == room()).then_some(())?;
                    ListGroupCallsResponse {
                        group_calls: if self.ended {
                            vec![]
                        } else {
                            vec![self.call()]
                        },
                        revision: self.call().revision,
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                c::GET_GROUP_CALL => {
                    (req!(GetGroupCallRequest).group_call_id == self.id()).then_some(())?;
                    GetGroupCallResponse {
                        group_call: Some(self.call()),
                        last_participant_id: if actor == 42 { self.last } else { 0 },
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                c::JOIN_GROUP_CALL => {
                    let r = req!(JoinGroupCallRequest);
                    (!self.ended
                        && !self.joined
                        && r.group_call_id == self.id()
                        && r.previous_participant_id == self.last
                        && r.idempotency_key.len() == 36)
                        .then_some(())?;
                    self.last = self.last.max(REMOTE) + 1;
                    self.joined = true;
                    self.seq = 0;
                    self.report = 0;
                    self.tracks.clear();
                    JoinGroupCallResponse {
                        session: self.session(),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                c::GET_GROUP_CALL_CONNECTION => {
                    (self.joined && req!(GetGroupCallConnectionRequest).group_call_id == self.id())
                        .then_some(())?;
                    GetGroupCallConnectionResponse {
                        connection: Some(GroupCallConnection {
                            session: self.session(),
                            relay_only: true,
                            ice_servers: vec![call_connection::IceServer {
                                urls: vec![format!(
                                    "turn:127.0.0.1:{}?transport=tcp",
                                    std::env::var("ROOM_TURN_PORT").ok()?.parse::<u16>().ok()?
                                )],
                                username: "fixture".into(),
                                credential: std::env::var("ROOM_TURN_PASSWORD").ok()?,
                                expires_at: Some(
                                    (SystemTime::now() + Duration::from_secs(300)).into(),
                                ),
                            }],
                        }),
                    }
                    .encode_to_vec()
                }
                c::LIST_GROUP_CALL_PARTICIPANTS => {
                    (self.joined
                        && req!(ListGroupCallParticipantsRequest).group_call_id == self.id())
                    .then_some(())?;
                    ListGroupCallParticipantsResponse {
                        participants: [REMOTE, self.last]
                            .map(|id| GroupCallParticipant {
                                group_call_id: self.id(),
                                participant_id: id,
                                user_id: if id == REMOTE {
                                    if self.paired {
                                        88
                                    } else {
                                        71
                                    }
                                } else {
                                    42
                                },
                                revision: 1,
                                role: 2,
                                joined_at: Some(self.started_at),
                                restrictions: Some(Default::default()),
                                media: Some(GroupCallMediaState {
                                    microphone_enabled: id == REMOTE,
                                    camera_enabled: id == REMOTE && self.kind == 2,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })
                            .to_vec(),
                        participants_revision: self.call().participants_revision,
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                c::NEGOTIATE_GROUP_CALL_CONNECTION => {
                    let r = req!(NegotiateGroupCallConnectionRequest);
                    (self.joined
                        && r.session == self.session()
                        && r.sequence == self.seq + 1
                        && r.offer_sdp.len() <= 262144
                        && r.tracks.len() <= 4
                        && r.tracks.iter().all(|t| {
                            (t.source == 1 || (self.kind == 2 && t.source == 2))
                                && [REMOTE, self.last].contains(&t.participant_id)
                        }))
                    .then_some(())?;
                    let answer_sdp = answer(&r.offer_sdp, self.seq == 0)?;
                    event(
                        "local_sources",
                        json!(r
                            .tracks
                            .iter()
                            .filter(|t| t.participant_id == self.last)
                            .map(|t| t.source)
                            .collect::<Vec<_>>()),
                    );
                    self.seq = r.sequence;
                    self.tracks = r.tracks.clone();
                    NegotiateGroupCallConnectionResponse {
                        answer_sdp,
                        session: r.session,
                        sequence: r.sequence,
                        tracks: r.tracks,
                    }
                    .encode_to_vec()
                }
                c::SET_GROUP_CALL_MEDIA_STATE => {
                    let r = req!(SetGroupCallMediaStateRequest);
                    (self.joined && r.session == self.session() && r.sequence == self.report + 1)
                        .then_some(())?;
                    let published: Option<Vec<_>> = r
                        .published_mids
                        .iter()
                        .map(|mid| {
                            self.tracks
                                .iter()
                                .find(|t| &t.mid == mid && t.participant_id == self.last)
                                .map(|t| t.source)
                        })
                        .collect();
                    event("published_sources", json!(published?));
                    self.report = r.sequence;
                    SetGroupCallMediaStateResponse::default().encode_to_vec()
                }
                c::LEAVE_GROUP_CALL => {
                    (self.joined && req!(LeaveGroupCallRequest).session == self.session())
                        .then_some(())?;
                    self.joined = false;
                    LeaveGroupCallResponse::default().encode_to_vec()
                }
                c::END_GROUP_CALL => {
                    (!self.ended && req!(EndGroupCallRequest).group_call_id == self.id())
                        .then_some(())?;
                    self.ended = true;
                    self.ended_at = Some(now());
                    self.joined = false;
                    self.tracks.clear();
                    EndGroupCallResponse {
                        updates: vec![Update {
                            change: Some(update::Change::GroupCallChanged(GroupCallChanged {
                                group_call: Some(self.call()),
                            })),
                        }],
                    }
                    .encode_to_vec()
                }
                _ => return None,
            })
        })();
        result.map(HandlerOutcome::Payload)
    }
}

pub struct Dispatch<'a> {
    pub method: &'a str,
    pub bytes: &'a [u8],
    pub actor: i64,
    pub socket: u64,
}

fn terminal_notification(call: GroupCall) -> Vec<u8> {
    prost_types::Any {
        type_url: tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),
        value: Update {
            change: Some(update::Change::GroupCallChanged(GroupCallChanged {
                group_call: Some(call),
            })),
        }
        .encode_to_vec(),
    }
    .encode_to_vec()
}

async fn withheld_reply(cancel: syntra_runtime::connection::CancelToken) -> HandlerOutcome {
    cancel.cancelled().await;
    HandlerOutcome::error(
        syntra_core::ErrorCode::Cancelled,
        "withheld fixture response",
    )
}

/// Only A's authenticated End dispatch can produce B's terminal notification.
pub async fn paired_reply(
    room: &Mutex<Room>,
    pair: &super::received_chat::Pair,
    request: Dispatch<'_>,
    log: &Mutex<Value>,
    cancel: syntra_runtime::connection::CancelToken,
) -> Option<HandlerOutcome> {
    let (outcome, terminal, lost) = {
        let mut room = room.lock().unwrap();
        let outcome = room.reply_as(request.method, request.bytes, log, request.actor)?;
        if request.method == c::GET_GROUP_CALL && matches!(outcome, HandlerOutcome::Payload(_)) {
            super::visible_list::event(
                log,
                json!({"room_lookup":room.id(),"ended":room.ended,"socket":request.socket}),
            );
        }
        let terminal = (request.method == c::END_GROUP_CALL
            && matches!(outcome, HandlerOutcome::Payload(_)))
        .then(|| room.call());
        (outcome, terminal, room.lose_end_reply)
    };
    if let Some(call) = terminal {
        use super::visible_list::event;
        event(
            log,
            json!({"room_end":call.group_call_id,"socket":request.socket}),
        );
        let (host, socket) = pair.receiver_host.lock().unwrap().clone();
        let hint = terminal_notification(call);
        let delivered = if let Some(host) = host.upgrade() {
            matches!(
                tokio::time::timeout(Duration::from_secs(5), host.notify(hint)).await,
                Ok(Ok(()))
            )
        } else {
            false
        };
        if !delivered {
            return Some(HandlerOutcome::error(
                syntra_core::ErrorCode::Unavailable,
                "participant notification failed",
            ));
        }
        event(
            log,
            json!({"notify":"GroupCallChanged","socket":socket,"from":request.socket}),
        );
        if lost {
            log.lock().unwrap()["requests"]
                .as_array_mut()
                .unwrap()
                .push(json!(request.method));
            event(
                log,
                json!({"end_reply_dropped":true,"socket":request.socket}),
            );
            // Keep the committed effect but suppress its successful response. No socket loss,
            // mutation retry, background sleeper or unjoined task is needed.
            return Some(withheld_reply(cancel).await);
        }
    }
    Some(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(r: Option<HandlerOutcome>) -> Vec<u8> {
        match r {
            Some(HandlerOutcome::Payload(bytes)) => bytes,
            other => panic!("expected payload, got {other:?}"),
        }
    }
    fn join(room: &mut Room, log: &Mutex<Value>) -> GroupCallSession {
        let req = JoinGroupCallRequest {
            group_call_id: room.id(),
            previous_participant_id: room.last,
            idempotency_key: "019fffff-ffff-7fff-8fff-ffffffffffff".into(),
        };
        JoinGroupCallResponse::decode(
            payload(room.reply_as(c::JOIN_GROUP_CALL, &req.encode_to_vec(), log, 42)).as_slice(),
        )
        .unwrap()
        .session
        .unwrap()
    }

    #[test]
    fn paired_manager_catalog_does_not_advertise_an_unserved_self_dialog() {
        let mut room = Room::paired("voice", false).unwrap();
        let log = Mutex::new(json!({}));
        for actor in [42, 71] {
            let bytes = payload(room.reply_as(m::GET_DIALOGS, &[], &log, actor));
            let response = GetDialogsResponse::decode(bytes.as_slice()).unwrap();
            assert_eq!(response.dialogs[0].target, chat());
            assert!(!response.dialogs.iter().any(|dialog| {
                dialog.target.as_ref().and_then(|target| target.kind)
                    == Some(target::Kind::UserId(actor))
            }));
            assert_eq!(response.dialogs.len(), if actor == 42 { 2 } else { 1 });
        }
    }

    #[test]
    fn paired_room_counts_denied_and_malformed_attempts_before_authorization() {
        let mut room = Room::paired("voice", false).unwrap();
        let log = Mutex::new(json!({}));
        for (actor, method) in [
            (42, c::END_GROUP_CALL),
            (71, c::JOIN_GROUP_CALL),
            (71, c::GET_GROUP_CALL_CONNECTION),
        ] {
            assert!(matches!(
                room.reply_as(method, &[], &log, actor),
                Some(HandlerOutcome::Error {
                    code: syntra_core::ErrorCode::PermissionDenied,
                    ..
                })
            ));
        }
        for bytes in [
            vec![],
            vec![0xff],
            EndGroupCallRequest { group_call_id: 803 }.encode_to_vec(),
        ] {
            assert!(room.reply_as(c::END_GROUP_CALL, &bytes, &log, 71).is_none());
            assert!(!room.ended);
        }
        assert_eq!(
            log.lock().unwrap()["call_attempts"],
            json!([
                "EndGroupCall",
                "JoinGroupCall",
                "GetGroupCallConnection",
                "EndGroupCall",
                "EndGroupCall",
                "EndGroupCall"
            ])
        );
    }

    #[test]
    fn paired_room_leave_rejoin_and_manager_terminal_contract() {
        for kind in ["voice", "video"] {
            let mut room = Room::paired(kind, true).unwrap();
            let log = Mutex::new(json!({}));
            let mut previous = 0;
            for _ in 0..2 {
                let session = join(&mut room, &log);
                assert!(session.participant_id > previous);
                previous = session.participant_id;
                payload(
                    room.reply_as(
                        c::LEAVE_GROUP_CALL,
                        &LeaveGroupCallRequest {
                            session: Some(session),
                        }
                        .encode_to_vec(),
                        &log,
                        42,
                    ),
                );
                assert!(!room.ended);
            }
            assert_eq!(
                log.lock().unwrap()["call_attempts"],
                json!([
                    "JoinGroupCall",
                    "LeaveGroupCall",
                    "JoinGroupCall",
                    "LeaveGroupCall"
                ])
            );
            join(&mut room, &log);
            let get = GetGroupCallRequest {
                group_call_id: room.id(),
            }
            .encode_to_vec();
            for actor in [42, 71] {
                let response = GetGroupCallResponse::decode(
                    payload(room.reply_as(c::GET_GROUP_CALL, &get, &log, actor)).as_slice(),
                )
                .unwrap();
                assert_eq!(
                    response.last_participant_id,
                    if actor == 42 { room.last } else { 0 }
                );
            }
            let revision = room.call().revision;
            let end = EndGroupCallRequest {
                group_call_id: room.id(),
            }
            .encode_to_vec();
            let response = EndGroupCallResponse::decode(
                payload(room.reply_as(c::END_GROUP_CALL, &end, &log, 71)).as_slice(),
            )
            .unwrap();
            assert_eq!(response.updates.len(), 1);
            assert!(!room.joined);
            assert!(room.session().is_none());
            let call = room.call();
            assert_eq!(call.target, super::room());
            assert!(call.revision > revision && call.participant_count == 0);
            assert!(matches!(call.state, Some(group_call::State::EndedAt(_))));
            let tinkle_sdk_schema::sync::Notification::CallUpdate(update) =
                tinkle_sdk_schema::sync::notification(&terminal_notification(call)).unwrap()
            else {
                panic!("terminal must select the current call binding")
            };
            assert!(matches!(
                update.change,
                Some(update::Change::GroupCallChanged(_))
            ));
            let list = ListGroupCallsRequest {
                target: super::room(),
                ..Default::default()
            }
            .encode_to_vec();
            let response = ListGroupCallsResponse::decode(
                payload(room.reply_as(c::LIST_GROUP_CALLS, &list, &log, 71)).as_slice(),
            )
            .unwrap();
            assert!(response.group_calls.is_empty());
            assert!(room.reply_as(c::END_GROUP_CALL, &end, &log, 71).is_none());
            let req = JoinGroupCallRequest {
                group_call_id: room.id(),
                previous_participant_id: room.last,
                idempotency_key: "019fffff-ffff-7fff-8fff-ffffffffffff".into(),
            };
            assert!(room
                .reply_as(c::JOIN_GROUP_CALL, &req.encode_to_vec(), &log, 42)
                .is_none());
            assert_eq!(
                log.lock().unwrap()["call_attempts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|v| *v == "EndGroupCall")
                    .count(),
                2
            );
        }
    }

    #[test]
    fn paired_room_attempt_overflow_is_explicit() {
        let mut room = Room::paired("voice", false).unwrap();
        let log = Mutex::new(json!({}));
        for _ in 0..257 {
            room.reply_as(c::END_GROUP_CALL, &[], &log, 42);
        }
        assert_eq!(log.lock().unwrap()["room_overflow"], true);
    }

    #[tokio::test]
    async fn paired_room_withheld_reply_joins_on_cancellation() {
        let cancel = syntra_runtime::connection::CancelToken::new();
        let mut waiting = Box::pin(withheld_reply(cancel.clone()));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap();
        assert!(matches!(
            result,
            HandlerOutcome::Error {
                code: syntra_core::ErrorCode::Cancelled,
                ..
            }
        ));
    }
}
