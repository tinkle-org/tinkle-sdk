//! Shared update selectors and read demand. Admission and progress belong to the caller.
use std::collections::HashSet;
use tinkle_sdk_schema::proto::{self as p, update::Change};

/// Durable sends bypass the service facades. Observe the original live result only,
/// never replay this reducer from a stored receipt or a send-status recovery read.
pub(crate) fn send_dialog_hint(path: &str, bytes: &[u8]) -> Option<Hints> {
    use prost::Message;
    use tinkle_sdk_schema::methods::messagesservice as m;
    if !matches!(path, m::SEND_MESSAGE | m::SEND_MEDIA | m::SEND_ALBUM) {
        return None;
    }
    let frames =
        crate::service_catalog::mutation_response::ordinary_updates(path, bytes, false).ok()?;
    if !frames.is_empty() {
        // A merged target must never identify a dialog to withdraw. Keep independent siblings.
        let entries = frames
            .into_iter()
            .filter_map(|frame| {
                if !frame.is_empty() {
                    tinkle_sdk_schema::sync::validate_update_selectors(frame).ok()?;
                }
                p::Update::decode(frame).ok()
            })
            .collect::<Vec<_>>();
        return Some(hints(&entries));
    }
    let dialogs = match path {
        m::SEND_MESSAGE => p::SendMessageResponse::decode(bytes)
            .ok()?
            .message
            .is_some(),
        m::SEND_MEDIA => p::SendMediaResponse::decode(bytes).ok()?.message.is_some(),
        m::SEND_ALBUM => !p::SendAlbumResponse::decode(bytes)
            .ok()?
            .messages
            .is_empty(),
        _ => return None,
    };
    Some(Hints {
        dialogs,
        ..Default::default()
    })
}

#[derive(Default)]
pub(crate) struct Hints {
    pub config: bool,
    pub sessions: bool,
    pub actions: bool,
    pub journal: bool,
    pub targets: HashSet<String>,
    pub dialogs: bool,
    pub removed: Vec<p::Target>,
}

pub(crate) fn valid_read(x: &p::ReadStateChanged) -> bool {
    crate::services::validate_target(x.target.as_ref()).is_ok()
        && (x.scope == 1
            || x.scope == 2
                && matches!(
                    x.target.and_then(|t| t.kind),
                    Some(p::target::Kind::UserId(_))
                ))
        && x.max_message_id >= 0
        && x.thread_root_id
            .is_none_or(|id| id > 0 && id != x.max_message_id)
        && x.unread_count.is_none_or(|n| n >= 0)
}

pub(crate) fn valid_marker(x: &p::MessageChanged) -> bool {
    let kind = x.change_kind();
    x.message_id > 0
        && x.body_revision > 0
        && kind != p::TargetChangeKind::Unspecified
        && !(x.body_invalidated
            && matches!(
                kind,
                p::TargetChangeKind::Deleted | p::TargetChangeKind::Revoked
            ))
        && (kind == p::TargetChangeKind::Representation) == x.representation_revision.is_some()
        && x.representation_revision != Some(0)
}

pub(crate) fn valid_pins(hint: &p::MessagePinsChanged) -> bool {
    let mut seen = HashSet::new();
    hint.thread_root_id.is_none_or(|id| id > 0)
        && hint.message_ids.len() <= tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST
        && hint.message_ids.iter().all(|&id| id > 0 && seen.insert(id))
}

pub(crate) fn valid_removals(x: &p::MessagesRemoved) -> bool {
    let mut seen = HashSet::new();
    (1..=tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST).contains(&x.removals.len())
        && x.removals.iter().all(|r| {
            r.message_id > 0
                && matches!(r.scope, 1 | 2)
                && r.message_revision.is_none_or(|v| v > 0)
                && seen.insert(r.message_id)
        })
}

pub(crate) fn valid_account_change(change: &Change, owner: Option<i64>) -> bool {
    match change {
        Change::UserChanged(x) => x.user_id > 0,
        Change::PeerBlockChanged(x) => x.user_id > 0 && owner != Some(x.user_id),
        Change::PrivacyChanged(x) => (1..=6).contains(&x.kind),
        Change::NotificationSettingsChanged(x) => {
            x.scopes.len() <= 32 && x.scopes.iter().all(|s| (1..=3).contains(s))
        }
        Change::ProfilePhotosChanged(x) => x.user_id > 0 && owner.is_none_or(|id| x.user_id == id),
        Change::SessionChanged(x) => tinkle_sdk_schema::sync::session_id(&x.session_id),
        _ => true,
    }
}

#[cfg(tinkle_async_actions)]
pub(crate) fn valid_action_sibling(owner: i64, entry: &p::Update) -> bool {
    match &entry.change {
        Some(Change::ConversationAccessChanged(x)) => {
            crate::services::validate_target(x.target.as_ref()).is_ok()
        }
        Some(Change::DialogRemoved(x)) => {
            crate::services::validate_target(x.target.as_ref()).is_ok()
        }
        Some(Change::ChatRemoved(x)) => x.chat_id > 0,
        Some(Change::ChatMembersChanged(x)) => {
            let mut ids = std::collections::HashSet::new();
            x.chat_id > 0
                && x.user_ids.len() <= 100
                && x.user_ids.iter().all(|id| *id > 0 && ids.insert(id))
        }
        Some(Change::ChatMemberPermissionsChanged(x)) => x.chat_id > 0 && x.user_id > 0,
        None | Some(Change::TypingChanged(_) | Change::RoomOnlineCountChanged(_)) => false,
        Some(change) => valid_account_change(change, Some(owner)),
    }
}

#[cfg(tinkle_async_actions)]
#[derive(Default)]
pub(crate) struct PhotoRooms {
    pub removed: Vec<p::Update>,
    pub reads: std::collections::BTreeMap<i64, RoomRead>,
}

#[cfg(tinkle_async_actions)]
#[derive(Default)]
pub(crate) struct RoomRead {
    pub basic: bool,
    pub representations: Vec<p::ChatPhotoRepresentationChanged>,
}

/// A removal vetoes a sibling body regardless of order. It is not a message
/// tombstone, a DM selector, or a permanent loss of conversation access.
#[cfg(tinkle_async_actions)]
pub(crate) fn photo_rooms(entries: &mut Vec<p::Update>) -> Option<PhotoRooms> {
    let mut rooms = PhotoRooms::default();
    let mut denied = HashSet::new();
    for entry in entries.iter() {
        match &entry.change {
            Some(Change::ChatRemoved(x)) if x.chat_id > 0 => {
                rooms.removed.push(entry.clone());
                denied.insert(x.chat_id);
            }
            Some(Change::ConversationAccessChanged(x)) => {
                if let Some(p::target::Kind::ChatId(id)) = x.target.and_then(|t| t.kind) {
                    denied.insert(id);
                }
            }
            Some(Change::ChatChanged(x)) if x.chat_id > 0 => {
                rooms.reads.entry(x.chat_id).or_default().basic = true;
            }
            Some(Change::ChatPhotoRepresentationChanged(x))
                if x.chat_id > 0
                    && x.photo_id > 0
                    && x.main_file_id > 0
                    && x.representation_revision > 0 =>
            {
                rooms
                    .reads
                    .entry(x.chat_id)
                    .or_default()
                    .representations
                    .push(*x);
            }
            _ => {}
        }
    }
    rooms.reads.retain(|id, _| !denied.contains(id));
    entries.retain(|entry| {
        let message = match &entry.change {
            Some(Change::MessageAdded(x)) => &x.message,
            Some(Change::MessageEdited(x)) => &x.message,
            Some(Change::PollChanged(x)) => &x.message,
            Some(Change::MessageReactionsChanged(x)) => &x.message,
            _ => return true,
        };
        !matches!(message.as_ref().and_then(|m| m.target?.kind),
            Some(p::target::Kind::ChatId(id)) if denied.contains(&id))
    });
    (!rooms.removed.is_empty() || !rooms.reads.is_empty()).then_some(rooms)
}

pub(crate) fn hints(entries: &[p::Update]) -> Hints {
    let mut hints = Hints::default();
    let mut removed = HashSet::new();
    let target = |t: Option<&p::Target>| crate::services::validate_target(t).is_ok();
    for entry in entries {
        match entry.change.as_ref() {
            Some(Change::DialogRemoved(x)) => {
                if let Some(t) = x
                    .target
                    .filter(|&t| crate::chats::peer(t).is_some_and(|peer| removed.insert(peer)))
                {
                    hints.dialogs = true;
                    hints.removed.push(t);
                }
            }
            Some(Change::DialogChanged(x)) => hints.dialogs |= target(x.target.as_ref()),
            Some(Change::DraftChanged(x)) => {
                hints.dialogs |=
                    target(x.target.as_ref()) && x.draft_dialog_id > 0 && x.draft_revision >= 0
            }
            Some(Change::ReadStateChanged(x)) => hints.dialogs |= valid_read(x),
            Some(Change::UnreadMentionsChanged(x)) => {
                hints.dialogs |= target(x.target.as_ref()) && x.thread_root_id.is_none_or(|n| n > 0)
            }
            Some(Change::UnreadReactionsChanged(x)) => {
                hints.dialogs |= target(x.target.as_ref()) && x.thread_root_id.is_none_or(|n| n > 0)
            }
            Some(Change::MessageAccepted(x)) => {
                hints.dialogs |=
                    x.message_id > 0 && x.idempotency_key != 0 && target(x.target.as_ref())
            }
            Some(Change::ThreadChanged(x)) => {
                hints.dialogs |= x.thread_root_id > 0 && target(x.target.as_ref())
            }
            Some(Change::ConfigurationChanged(_)) => hints.config = true,
            None | Some(Change::ReconciliationRequired(_)) => hints.journal = true,
            Some(Change::SessionChanged(s))
                if tinkle_sdk_schema::sync::session_id(&s.session_id) =>
            {
                hints.sessions = true
            }
            Some(Change::SendStatusChanged(x))
                if target(x.target.as_ref()) && x.idempotency_key != 0 && x.revision > 0 =>
            {
                hints.actions = true
            }
            Some(Change::ScheduledMessagesChanged(x)) => {
                let mut seen = HashSet::new();
                hints.actions |= target(x.target.as_ref())
                    && x.message_ids.len() <= 100
                    && x.message_ids.iter().all(|&id| id > 0 && seen.insert(id));
            }
            Some(Change::ChatPhotoUpdateChanged(x)) => {
                hints.actions |= x.chat_id > 0 && x.operation_id > 0 && x.revision > 0;
            }
            Some(Change::ChannelPhotoUpdateChanged(x)) => {
                hints.actions |= x.channel_id > 0
                    && x.revision > 0
                    && tinkle_sdk_schema::sync::session_id(&x.request_id);
            }
            Some(Change::ProfilePhotoUpdateChanged(x)) => {
                hints.actions |=
                    x.revision > 0 && tinkle_sdk_schema::sync::session_id(&x.request_id);
            }
            Some(Change::AssetChangeChanged(x)) => {
                hints.actions |= x.asset_id.is_none_or(|id| id > 0)
                    && x.revision > 0
                    && tinkle_sdk_schema::sync::session_id(&x.request_id);
            }
            Some(change) => {
                let body_target = |m: &Option<p::Message>| {
                    m.as_ref()
                        .filter(|m| m.message_id > 0)
                        .and_then(|m| m.target)
                };
                let t = match change {
                    Change::HistoryChanged(x) => x.target,
                    Change::ConversationAccessChanged(x) => x.target,
                    Change::MessageChanged(x) if valid_marker(x) => x.target,
                    Change::MessagesRemoved(x) if valid_removals(x) => x.target,
                    Change::MessagePinsChanged(x) if valid_pins(x) => x.target,
                    Change::MessageAdded(x) => body_target(&x.message),
                    Change::MessageEdited(x) => body_target(&x.message),
                    Change::PollChanged(x) => body_target(&x.message),
                    Change::MessageReactionsChanged(x) => body_target(&x.message),
                    _ => None,
                };
                if let Some(key) = t.and_then(|t| crate::client::target_key_of(&t).ok()) {
                    hints.targets.insert(key);
                }
            }
        }
    }
    hints.dialogs |= hints.journal || !hints.targets.is_empty();
    hints
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn send_hints_ignore_merged_selectors_and_coalesce_valid_removals() {
        use crate::session_review_tests::mutation_response::{joined, message, scalar};
        use tinkle_sdk_schema::methods::messagesservice as m;
        let good = message(15, message(1, scalar(2, 7)));
        let bad = message(15, message(1, joined([scalar(1, 7), scalar(2, 8)])));
        for (path, tag) in [(m::SEND_MESSAGE, 4), (m::SEND_MEDIA, 5), (m::SEND_ALBUM, 5)] {
            let bytes = joined([message(tag, &good), message(tag, &bad), message(tag, &good)]);
            let h = send_dialog_hint(path, &bytes).unwrap();
            assert_eq!(
                h.removed,
                [p::Target {
                    kind: Some(p::target::Kind::ChatId(7))
                }]
            );
            assert!(!send_dialog_hint(path, &[]).unwrap().dialogs);
        }
    }
    #[test]
    fn mixed_siblings_request_reads_without_applying_payloads() {
        let invalid = p::Update {
            change: Some(Change::SessionChanged(p::SessionChanged {
                session_id: "bad".into(),
            })),
        };
        let history = p::Update {
            change: Some(Change::HistoryChanged(p::HistoryChanged {
                target: Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(42)),
                }),
            })),
        };
        let valid = p::Update {
            change: Some(Change::SessionChanged(p::SessionChanged {
                session_id: "22222222-2222-4222-8222-222222222222".into(),
            })),
        };
        assert!(!hints(std::slice::from_ref(&invalid)).sessions);
        let r = p::SetDraftResponse {
            updates: vec![
                invalid,
                history.clone(),
                history,
                valid,
                p::Update::default(),
            ],
        };
        let h = hints(tinkle_sdk_schema::tinkle_response_updates!(
            SetDraftResponse,
            r
        ));
        assert!(h.sessions && h.journal && !h.actions);
    }
}
