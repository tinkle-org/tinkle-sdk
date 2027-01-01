//! One owner, two targets with overlapping message ids. Only the peer's encrypted
//! SendMessage can add the DM head. Catalog order and unread are server values.
use prost::Message as Wire;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{
    methods::{boostsservice, callsservice, messagesservice as m},
    proto::*,
};

const DM: target::Kind = target::Kind::UserId(71);
const ROOM: target::Kind = target::Kind::ChatId(71);
fn target(k: target::Kind) -> Option<Target> {
    Some(Target { kind: Some(k) })
}

pub fn event(log: &Mutex<Value>, e: Value) {
    let mut log = log.lock().unwrap();
    if log["list"].is_null() {
        log["list"] = json!([]);
    }
    let events = log["list"].as_array_mut().unwrap();
    if events.len() < 256 {
        events.push(e);
    } else {
        log["list_overflow"] = json!(true);
    }
}

fn rows(k: target::Kind, sent: Option<&Message>) -> Vec<Message> {
    let ids = if k == DM { 98..=101 } else { 101..=102 };
    let mut rows: Vec<_> = ids
        .rev()
        .map(|id| Message {
            target: target(k),
            message_id: id,
            from_id: 71,
            message: format!(
                "{} {id}",
                if k == DM {
                    "Direct preview"
                } else {
                    "Group preview"
                }
            ),
            date: Some(prost_types::Timestamp {
                seconds: 1_700_000_000 + id - 1,
                nanos: 0,
            }),
            body_revision: Some(1),
            accept_seq: Some(id - 97),
            ..Default::default()
        })
        .collect();
    if k == DM {
        if let Some(sent) = sent {
            rows.insert(0, sent.clone());
        }
    }
    rows
}

pub fn reply(
    method: &str,
    bytes: &[u8],
    sent: Option<&Message>,
    dm_pinned: &AtomicBool,
    log: &Mutex<Value>,
    socket: u64,
) -> Option<HandlerOutcome> {
    let data = (|| {
        Some(match method {
            m::GET_CHAT_DETAILS | m::GET_ROOM_MEMBERS | callsservice::LIST_GROUP_CALLS => {
                super::cloud_bootstrap::group_read(method, bytes, 71, "List group")?
            }
            boostsservice::GET_BOOST_STATUS => {
                let req = GetBoostStatusRequest::decode(bytes).ok()?;
                if req.target?.room != Some(room_query_target::Room::ChatId(71)) {
                    return None;
                }
                GetBoostStatusResponse {
                    revision: 1,
                    active_boost_count: 0,
                    shared_pin_limit: 2,
                }
                .encode_to_vec()
            }
            m::BATCH_GET_MESSAGE_REACTIONS => {
                let req = BatchGetMessageReactionsRequest::decode(bytes).ok()?;
                req.target?.kind.filter(|k| matches!(*k, DM | ROOM))?;
                BatchGetMessageReactionsResponse::default().encode_to_vec()
            }
            m::GET_ROOM_ONLINE_COUNT => {
                let req = GetRoomOnlineCountRequest::decode(bytes).ok()?;
                if req.target?.room != Some(room_query_target::Room::ChatId(71)) {
                    return None;
                }
                GetRoomOnlineCountResponse::default().encode_to_vec()
            }
            m::GET_DIALOGS => {
                let req = GetDialogsRequest::decode(bytes).ok()?;
                if req.cursor.as_deref().is_some_and(|s| !s.is_empty()) || req.space_id.is_some() {
                    return None;
                }
                let pinned = dm_pinned.load(Ordering::SeqCst);
                let order = if pinned || sent.is_some() {
                    [DM, ROOM]
                } else {
                    [ROOM, DM]
                };
                let mut page = GetDialogsResponse {
                    users: vec![User {
                        user_type: Some(user::UserType::Data(user::UserData {
                            id: 71,
                            name: Some("List peer".into()),
                            ..Default::default()
                        })),
                    }],
                    chats: vec![Chat {
                        chat_id: 71,
                        chat_type: 1,
                        title: "List group".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                for k in order {
                    let rows = rows(k, sent);
                    page.dialogs.push(Dialog {
                        target: target(k),
                        top_message: rows[0].message_id,
                        unread_count: rows.len() as i32,
                        pinned: pinned && k == DM,
                        read_outbox_max_id: (k == DM).then_some(0),
                        ..Default::default()
                    });
                    page.messages.push(rows[0].clone());
                }
                event(
                    log,
                    json!({"catalog":if pinned {"pinned"}else if sent.is_some(){"sent"}else{"initial"},"socket":socket}),
                );
                page.encode_to_vec()
            }
            m::GET_HISTORY => {
                let req = GetHistoryRequest::decode(bytes).ok()?;
                let rows = rows(req.target?.kind.filter(|k| matches!(*k, DM | ROOM))?, sent);
                let messages = rows
                    .into_iter()
                    .filter(|m| req.offset_id.is_none_or(|id| m.message_id < id))
                    .collect::<Vec<_>>();
                GetHistoryResponse {
                    count: messages.len() as i32,
                    messages,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::GET_MESSAGES => {
                let req = GetMessagesRequest::decode(bytes).ok()?;
                GetMessagesResponse {
                    messages: rows(req.target?.kind.filter(|k| matches!(*k, DM | ROOM))?, sent)
                        .into_iter()
                        .filter(|m| req.message_ids.contains(&m.message_id))
                        .collect(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::LIST_MESSAGE_CHANGES => {
                let req = ListMessageChangesRequest::decode(bytes).ok()?;
                req.target?.kind.filter(|k| matches!(*k, DM | ROOM))?;
                ListMessageChangesResponse {
                    last_accept_seq: req.after_accept_seq,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::SET_DIALOG_PIN => {
                let req = SetDialogPinRequest::decode(bytes).ok()?;
                if req.target != target(DM) || !req.pinned || dm_pinned.swap(true, Ordering::SeqCst)
                {
                    return None;
                }
                SetDialogPinResponse {
                    updates: vec![Update {
                        change: Some(update::Change::DialogChanged(DialogChanged {
                            target: req.target,
                        })),
                    }],
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    })();
    match method {
        boostsservice::GET_BOOST_STATUS
        | callsservice::LIST_GROUP_CALLS
        | m::BATCH_GET_MESSAGE_REACTIONS
        | m::GET_CHAT_DETAILS
        | m::GET_ROOM_MEMBERS
        | m::GET_ROOM_ONLINE_COUNT
        | m::GET_DIALOGS
        | m::GET_HISTORY
        | m::GET_MESSAGES
        | m::LIST_MESSAGE_CHANGES
        | m::SET_DIALOG_PIN => Some(data.map(HandlerOutcome::Payload).unwrap_or_else(|| {
            HandlerOutcome::error(
                syntra_core::ErrorCode::InvalidArgument,
                "outside list scope",
            )
        })),
        _ => None,
    }
}
