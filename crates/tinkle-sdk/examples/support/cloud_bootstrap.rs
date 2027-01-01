//! Two server snapshots, selected at TCP admission, never by a request from the device.
use super::mobile_acceptance::Authority;
use prost::Message as Wire;
use serde_json::{json, Value};
use std::sync::Mutex;
use syntra_core::{secure_channel::Mode, ErrorCode};
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{
    methods::{
        accountservice, authservice as auth, boostsservice, botsservice, callsservice,
        connectionservice, contactsservice, helpservice, messagesservice as m, paymentsservice,
        socialservice, stickersservice, usersservice,
    },
    proto::*,
};
pub enum Transition {
    Disconnect,
    Advance,
}
pub type Link = tokio::sync::mpsc::Sender<(Transition, tokio::sync::oneshot::Sender<Value>)>;

const DM: target::Kind = target::Kind::UserId(71);
const ROOM: target::Kind = target::Kind::ChatId(81);
const PAGE: &str = "older-dialog-page";

fn target(kind: target::Kind) -> Option<Target> {
    Some(Target { kind: Some(kind) })
}
fn scoped(t: Option<Target>) -> Option<target::Kind> {
    t?.kind.filter(|k| matches!(*k, DM | ROOM))
}

fn label(k: target::Kind) -> &'static str {
    if k == DM {
        "Cloud peer"
    } else {
        "Cloud room"
    }
}
fn horizon(k: target::Kind, rev: i64) -> i64 {
    (if k == DM { 8 } else { 27 }) + 5 * (rev - 1)
}

fn rows(k: target::Kind, rev: i64) -> Vec<Message> {
    (101..=101 + rev)
        .rev()
        .filter(|id| !(rev == 2 && k == ROOM && *id == 101))
        .map(|id| Message {
            target: target(k),
            message_id: id,
            from_id: if id == 101 { 42 } else { 71 },
            message: format!("{} message {id}", label(k)),
            accept_seq: Some(id - 100),
            body_revision: Some(1),
            date: Some(prost_types::Timestamp {
                seconds: 1700000000 + id,
                nanos: 0,
            }),
            ..Default::default()
        })
        .collect()
}

fn dialogs(k: target::Kind, rev: i64) -> GetDialogsResponse {
    GetDialogsResponse {
        dialogs: vec![Dialog {
            target: target(k),
            top_message: 101 + rev,
            unread_count: if rev == 1 { 1 } else { 0 },
            pinned: k == DM,
            space_id: 19,
            notification_settings: Some(NotificationSetting {
                enabled: Some(k == DM),
                ..Default::default()
            }),
            read_inbox_max_id: if rev == 1 { 0 } else { 103 },
            read_outbox_max_id: (k == DM).then_some(101),
            draft: (!(k == ROOM && rev == 2)).then(|| DraftMessage {
                message: format!("{} draft {rev}", label(k)),
                ..Default::default()
            }),
            draft_dialog_id: Some(if k == DM { 471 } else { 481 }),
            draft_revision: Some(rev),
            unread_mention_count: Some(i64::from(k == ROOM && rev == 1)),
            unread_reaction_count: Some(0),
        }],
        users: if k == DM {
            vec![User {
                user_type: Some(user::UserType::Data(user::UserData {
                    id: 71,
                    name: Some(label(k).into()),
                    ..Default::default()
                })),
            }]
        } else {
            vec![]
        },
        chats: if k == ROOM {
            vec![Chat {
                chat_id: 81,
                chat_type: 1,
                title: label(k).into(),
                ..Default::default()
            }]
        } else {
            vec![]
        },
        next_cursor: (k == DM).then(|| PAGE.into()),
        ..Default::default()
    }
}

pub(super) fn group_read(method: &str, bytes: &[u8], id: i64, title: &str) -> Option<Vec<u8>> {
    let members = [42, 71]
        .into_iter()
        .map(|user_id| Participant {
            user_id,
            is_admin: user_id == 42,
            ..Default::default()
        })
        .collect();
    match method {
        callsservice::LIST_GROUP_CALLS => {
            let request = ListGroupCallsRequest::decode(bytes).ok()?;
            if request.target?.room != Some(room_query_target::Room::ChatId(id))
                || request.page_size != 100
                || !request.page_token.is_empty()
            {
                return None;
            }
            Some(
                ListGroupCallsResponse {
                    revision: 1,
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        }
        m::GET_CHAT_DETAILS if GetChatDetailsRequest::decode(bytes).ok()?.chat_id == id => Some(
            GetChatDetailsResponse {
                chat_details: Some(ChatDetails {
                    chat: Some(Chat {
                        chat_id: id,
                        chat_type: ChatType::Group as i32,
                        title: title.into(),
                        owner_id: 42,
                        participants_count: 2,
                        ..Default::default()
                    }),
                    participants: members,
                    ..Default::default()
                }),
            }
            .encode_to_vec(),
        ),
        m::GET_ROOM_MEMBERS => {
            let request = GetRoomMembersRequest::decode(bytes).ok()?;
            if request.target?.room != Some(room_query_target::Room::ChatId(id))
                || request.after_user_id != 0
                || request.limit != 100
            {
                return None;
            }
            Some(
                GetRoomMembersResponse {
                    members,
                    next_after_user_id: 0,
                }
                .encode_to_vec(),
            )
        }
        _ => None,
    }
}

fn read(rev: i64, method: &str, bytes: &[u8], event: &mut Value) -> Option<Vec<u8>> {
    Some(match method {
        m::GET_CHAT_DETAILS | m::GET_ROOM_MEMBERS | callsservice::LIST_GROUP_CALLS => {
            group_read(method, bytes, 81, label(ROOM))?
        }
        m::BATCH_GET_MESSAGE_REACTIONS => {
            let req = BatchGetMessageReactionsRequest::decode(bytes).ok()?;
            scoped(req.target)?;
            BatchGetMessageReactionsResponse::default().encode_to_vec()
        }
        m::GET_RECENT_REACTIONS => {
            GetRecentReactionsRequest::decode(bytes).ok()?;
            GetRecentReactionsResponse::default().encode_to_vec()
        }
        boostsservice::GET_BOOST_STATUS => {
            let req = GetBoostStatusRequest::decode(bytes).ok()?;
            if req.target?.room != Some(room_query_target::Room::ChatId(81)) {
                return None;
            }
            GetBoostStatusResponse {
                revision: 1,
                active_boost_count: 0,
                shared_pin_limit: 2,
            }
            .encode_to_vec()
        }
        m::GET_ROOM_ONLINE_COUNT => {
            let req = GetRoomOnlineCountRequest::decode(bytes).ok()?;
            if req.target?.room != Some(room_query_target::Room::ChatId(81)) {
                return None;
            }
            GetRoomOnlineCountResponse::default().encode_to_vec()
        }
        m::GET_DIALOGS => {
            let req = GetDialogsRequest::decode(bytes).ok()?;
            let k = match req.cursor.as_deref().unwrap_or("") {
                "" => DM,
                PAGE => ROOM,
                _ => return None,
            };
            event["page"] = json!(if k == DM { 1 } else { 2 });
            dialogs(k, rev).encode_to_vec()
        }
        m::GET_HISTORY => {
            let req = GetHistoryRequest::decode(bytes).ok()?;
            let k = scoped(req.target)?;
            event["target"] = json!(label(k));
            event["offset"] = json!(req.offset_id);
            let mut page = rows(k, rev)
                .into_iter()
                .filter(|m| req.offset_id.is_none_or(|id| m.message_id < id));
            let messages: Vec<_> = page.by_ref().take(1).collect();
            let more = page.next().is_some();
            GetHistoryResponse {
                count: rows(k, rev).len() as i32,
                offset_id_offset: messages.last().filter(|_| more).map(|m| m.message_id),
                messages,
                more_available: Some(more),
                ..Default::default()
            }
            .encode_to_vec()
        }
        m::GET_MESSAGES => {
            let req = GetMessagesRequest::decode(bytes).ok()?;
            let k = scoped(req.target)?;
            GetMessagesResponse {
                messages: rows(k, rev)
                    .into_iter()
                    .filter(|m| req.message_ids.contains(&m.message_id))
                    .collect(),
                ..Default::default()
            }
            .encode_to_vec()
        }
        m::LIST_MESSAGE_CHANGES => {
            let req = ListMessageChangesRequest::decode(bytes).ok()?;
            let k = scoped(req.target)?;
            event["target"] = json!(label(k));
            event["after"] = json!(req.after_accept_seq);
            let end = horizon(k, rev);
            let changes = if rev == 2 && k == ROOM && req.after_accept_seq < end - 1 {
                vec![TargetChange {
                    message_id: 101,
                    accept_seq: end - 1,
                    kind: TargetChangeKind::Revoked as i32,
                    message_revision: Some(2),
                    ..Default::default()
                }]
            } else {
                vec![]
            };
            ListMessageChangesResponse {
                changes,
                last_accept_seq: end.max(req.after_accept_seq),
                more_available: Some(false),
            }
            .encode_to_vec()
        }
        helpservice::GET_APP_CONFIG => {
            let hash = 900 + rev as u32;
            let req = GetAppConfigRequest::decode(bytes).ok()?;
            event["hash"] = json!(req.hash);
            GetAppConfigResponse {
                hash,
                config: (req.hash != Some(hash)).then(|| AppConfigData {
                    features: vec![FeatureFlag {
                        name: "cloud_fixture_flag".into(),
                        enabled: rev == 2,
                        ..Default::default()
                    }],
                    settings: vec![AppSetting {
                        key: "fixture_generation".into(),
                        value: rev.to_string(),
                    }],
                }),
            }
            .encode_to_vec()
        }
        helpservice::GET_CONFIG => {
            GetConfigRequest::decode(bytes).ok()?;
            GetConfigResponse {
                expires: 60,
                dc_options: vec![DataCenterOption {
                    id: rev as i32,
                    ip_address: "192.0.2.1".into(),
                    port: 443,
                }],
            }
            .encode_to_vec()
        }
        _ => return None,
    })
}

pub fn reply(
    rev: i64,
    authority: &Authority,
    mode: Mode,
    method: &str,
    bytes: &[u8],
    log: &Mutex<Value>,
) -> HandlerOutcome {
    let mut event = json!({"rev":rev,"name":tinkle_sdk_schema::methods::ALL_METHODS.iter().find(|e| e.0 == method).map_or("unknown",|e|e.0.rsplit('/').next().unwrap()),"returning":mode == Mode::Returning});
    let result = match method {
        usersservice::GET_USER_COMPLETE
            if mode == Mode::Returning
                && authority.active()
                && GetUserCompleteRequest::decode(bytes).is_ok_and(|request| {
                    request.user_id > 0 && request.user_id != authority.account()
                }) =>
        {
            HandlerOutcome::error(ErrorCode::Unimplemented, "outside cloud fixture model")
        }
        auth::SEND_CODE
        | auth::SIGN_IN
        | auth::RESUME_ENROLLMENT
        | auth::ACTIVATE_ENROLLMENT
        | connectionservice::KEEP_ALIVE
        | helpservice::GET_UPDATE_INFO
        | helpservice::GET_SUPPORT
        | helpservice::GET_INVITE_TEXT
        | helpservice::GET_TERMS_OF_SERVICE_UPDATE
        | helpservice::GET_COUNTRY_LIST
        | helpservice::GET_TIMEZONE_LIST
        | usersservice::GET_USER_COMPLETE
        | accountservice::GET_SESSIONS
        | boostsservice::GET_BOOST_CONFIGURATION
        | boostsservice::GET_MY_BOOSTS
        | botsservice::LIST_OWNED_BOTS
        | paymentsservice::GET_MY_ENTITLEMENTS
        | paymentsservice::LIST_PAYMENTS
        | socialservice::LIST_DAILY_FEED
        | socialservice::LIST_POSTS
        | socialservice::LIST_POST_FEED
        | socialservice::LIST_DAILY_ARCHIVE
        | stickersservice::GET_INSTALLED_PACKS
        | stickersservice::GET_OWNED_PACKS
        | stickersservice::GET_ARCHIVED_PACKS
        | stickersservice::GET_RECENT_STICKERS
        | stickersservice::GET_FAVORITE_STICKERS
        | callsservice::LIST_CALL_HISTORY
        | callsservice::LIST_GROUP_CALL_INVITATIONS
        | callsservice::LIST_ACTIVE_CALLS => authority.reply(mode, method, bytes),
        m::GET_POLL_RESULTS
        | accountservice::GET_PRIVACY
        | accountservice::GET_NOTIFICATION_SETTINGS
        | accountservice::GET_CONTENT_SETTINGS
        | accountservice::GET_PROFILE_PHOTOS
        | contactsservice::GET_CONTACTS
        | contactsservice::GET_BLOCKED
        | contactsservice::GET_SAVED
        | usersservice::GET_USERS
            if mode == Mode::Returning && authority.active() =>
        {
            // This fixture models chat state, not account projections. Do not revoke ACTIVE.
            HandlerOutcome::error(ErrorCode::Unimplemented, "outside cloud fixture model")
        }
        _ => (mode == Mode::Returning && authority.active())
            .then(|| read(rev, method, bytes, &mut event))
            .flatten()
            .map(HandlerOutcome::Payload)
            .unwrap_or_else(|| {
                HandlerOutcome::error(ErrorCode::PermissionDenied, "outside cloud fixture scope")
            }),
    };
    if method != connectionservice::KEEP_ALIVE {
        event["ok"] = json!(matches!(result, HandlerOutcome::Payload(_)));
        let mut trace = log.lock().unwrap();
        if trace["cloud"].is_null() {
            trace["cloud"] = json!([]);
        }
        let events = trace["cloud"].as_array_mut().unwrap();
        if events.len() < 256 {
            events.push(event);
        } else {
            trace["cloud_overflow"] = json!(true);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn history_is_scoped_and_revocation_does_not_disclose_a_body() {
        for (kind, expected) in [
            (DM, Some(1)),
            (ROOM, Some(0)),
            (target::Kind::ChatId(82), None),
        ] {
            let req = GetMessagesRequest {
                target: target(kind),
                message_ids: vec![101],
            };
            let result = read(2, m::GET_MESSAGES, &req.encode_to_vec(), &mut json!({}));
            assert_eq!(
                result.map(|b| GetMessagesResponse::decode(&*b).unwrap().messages.len()),
                expected
            );
        }
    }
}
