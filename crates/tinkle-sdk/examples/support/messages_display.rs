//! Server-owned wire bodies for the existing single-account Loopback Peer dialog (top id 101).
use super::mobile_acceptance::Authority;
use prost::Message as Wire;
use serde_json::{json, Value};
use std::sync::Mutex;
use syntra_core::{secure_channel::Mode, ErrorCode};
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto::*};

fn peer() -> Option<Target> {
    Some(Target {
        kind: Some(target::Kind::UserId(71)),
    })
}

fn document(id: i64, voice: Option<bool>) -> media::Media {
    media::Media::Document(Document {
        id,
        file_id: 1000 + id,
        size: 8192,
        mime_type: if voice.is_some() {
            "audio/flac"
        } else {
            "application/pdf"
        }
        .into(),
        attributes: voice
            .into_iter()
            .map(|voice_message| MediaAttribute {
                kind: Some(media_attribute::Kind::Audio(AudioMetadata {
                    voice_message,
                    ..Default::default()
                })),
            })
            .collect(),
        ..Default::default()
    })
}

fn rows() -> Vec<Message> {
    use media::Media as M;
    let media = [
        Some(M::Poll(Poll {
            id: 12,
            question: "Which trail should we take?".into(),
            answers: ["North", "South"]
                .map(|text| PollAnswer {
                    text: text.into(),
                    option: text.as_bytes().into(),
                })
                .into(),
            ..Default::default()
        })),
        Some(document(95, None)),
        Some(document(96, Some(false))),
        Some(document(97, Some(true))),
        Some(M::Contact(MessageContact {
            first_name: "Fixture".into(),
            phone_number: "+12025550148".into(),
            ..Default::default()
        })),
        Some(M::Geo(GeoPoint {
            lat: 10.0,
            long: 20.0,
        })),
        None, // Call summary is the whole body.
        None, // Present Media with no recognized oneof arm (as decoded by an older reader).
    ];
    media
        .into_iter()
        .enumerate()
        .rev()
        .map(|(i, media)| {
            let id = 94 + i as i64;
            let date = Some(prost_types::Timestamp {
                seconds: 1700000000 + id,
                nanos: 0,
            });
            Message {
                message_id: id,
                from_id: 71,
                target: peer(),
                accept_seq: Some(id - 93),
                body_revision: Some(1),
                date,
                media: (id != 100).then_some(Media { media }),
                call_summary: (id == 100).then_some(CallMessageSummary {
                    call: Some(CallReference {
                        kind: Some(call_reference::Kind::CallId(200)),
                    }),
                    media_kind: CallMediaKind::Voice as i32,
                    ended: Some(CallEnded {
                        reason: CallEndReason::Completed as i32,
                        ended_at: date,
                        duration_seconds: Some(12),
                    }),
                }),
                ..Default::default()
            }
        })
        .collect()
}

pub fn reply(
    authority: &Authority,
    mode: Mode,
    method: &str,
    bytes: &[u8],
    log: &Mutex<Value>,
) -> HandlerOutcome {
    // Record before dispatch: a denied start/join/download is still a side effect attempt.
    // The bounded set contains only schema method names, never a payload or supplied path.
    let name = tinkle_sdk_schema::methods::ALL_METHODS
        .iter()
        .find(|e| e.0 == method)
        .map_or("unknown", |e| e.0);
    log.lock().unwrap()["display_attempts"][name] = json!(true);
    use tinkle_sdk_schema::methods::{accountservice, contactsservice, usersservice};
    if mode == Mode::Returning
        && matches!(
            method,
            accountservice::GET_PRIVACY
                | accountservice::GET_NOTIFICATION_SETTINGS
                | accountservice::GET_CONTENT_SETTINGS
                | accountservice::GET_PROFILE_PHOTOS
                | contactsservice::GET_CONTACTS
                | contactsservice::GET_BLOCKED
                | contactsservice::GET_SAVED
                | rpc::GET_RECENT_REACTIONS
                | rpc::BATCH_GET_MESSAGE_REACTIONS
                | rpc::GET_POLL_RESULTS
                | usersservice::GET_USERS
                | usersservice::GET_USER_COMPLETE
        )
    {
        // Use the foreground fixture's background-read policy without changing this dialog.
        return super::cloud_bootstrap::reply(1, authority, mode, method, bytes, log);
    }
    if mode != Mode::Returning || !matches!(method, rpc::GET_HISTORY | rpc::GET_MESSAGES) {
        return authority.reply(mode, method, bytes);
    }
    let invalid = || HandlerOutcome::error(ErrorCode::InvalidArgument, "invalid display read");
    if method == rpc::GET_MESSAGES {
        let Ok(r) = GetMessagesRequest::decode(bytes) else {
            return invalid();
        };
        if r.target != peer() {
            return invalid();
        }
        return HandlerOutcome::Payload(
            GetMessagesResponse {
                messages: rows()
                    .into_iter()
                    .filter(|m| r.message_ids.contains(&m.message_id))
                    .collect(),
                ..Default::default()
            }
            .encode_to_vec(),
        );
    }
    let Ok(r) = GetHistoryRequest::decode(bytes) else {
        return invalid();
    };
    if r.target != peer()
        || r.offset_date.is_some()
        || r.add_offset != 0
        || !(1..=100).contains(&r.limit)
    {
        return invalid();
    }
    let mut messages: Vec<_> = rows()
        .into_iter()
        .filter(|m| {
            r.offset_id.is_none_or(|id| m.message_id < id)
                && r.min_id.is_none_or(|id| m.message_id >= id)
                && r.max_id.is_none_or(|id| m.message_id <= id)
        })
        .collect();
    let more = messages.len() > r.limit as usize;
    messages.truncate(r.limit as usize);
    HandlerOutcome::Payload(
        GetHistoryResponse {
            count: 8,
            offset_id_offset: more.then(|| messages.last().unwrap().message_id),
            messages,
            more_available: Some(more),
            ..Default::default()
        }
        .encode_to_vec(),
    )
}
