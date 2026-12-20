//! Coalesce typed mutation-response invalidations. This reducer has no write
//! access to the cache, enrollment or outgoing queue. Unknown cases need reads.
use tinkle_sdk_schema::proto::{self as p, update::Change};

/// Durable sends bypass the service facades. Observe the original live result only,
/// never replay this reducer from a stored receipt or a send-status recovery read.
pub(crate) fn send_dialog_hint(path: &str, bytes: &[u8]) -> Option<Hints> {
    use prost::Message;
    use tinkle_sdk_schema::methods::messagesservice as m;
    let (entries, body) = match path {
        m::SEND_MESSAGE => {
            let r = p::SendMessageResponse::decode(bytes).ok()?;
            (r.updates, r.message.is_some())
        }
        m::SEND_MEDIA => {
            let r = p::SendMediaResponse::decode(bytes).ok()?;
            (r.updates, r.message.is_some())
        }
        m::SEND_ALBUM => {
            let r = p::SendAlbumResponse::decode(bytes).ok()?;
            (r.updates, !r.messages.is_empty())
        }
        _ => return None,
    };
    let mut demand = hints(&entries);
    demand.dialogs |= entries.is_empty() && body;
    Some(demand)
}

#[derive(Default)]
pub(crate) struct Hints {
    pub config: bool,
    pub sessions: bool,
    pub actions: bool,
    pub journal: bool,
    pub targets: std::collections::HashSet<String>,
    pub dialogs: bool,
    pub removed: Vec<p::Target>,
}

pub(crate) fn hints(entries: &[p::Update]) -> Hints {
    let mut hints = Hints::default();
    let target = |t: Option<&p::Target>| crate::services::validate_target(t).is_ok();
    for entry in entries {
        match entry.change.as_ref() {
            Some(Change::DialogRemoved(x)) if target(x.target.as_ref()) => {
                hints.dialogs = true;
                if let Some(t) = x.target {
                    hints.removed.push(t);
                }
            }
            Some(Change::DialogChanged(x)) => hints.dialogs |= target(x.target.as_ref()),
            Some(Change::DraftChanged(x)) => {
                hints.dialogs |=
                    target(x.target.as_ref()) && x.draft_dialog_id > 0 && x.draft_revision >= 0
            }
            Some(Change::ReadStateChanged(x)) => {
                hints.dialogs |= target(x.target.as_ref())
                    && x.max_message_id >= 0
                    && matches!(x.scope, 1 | 2)
                    && x.thread_root_id.is_none_or(|n| n > 0)
            }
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
                if target(x.target.as_ref()) && x.idempotency_key != 0 =>
            {
                hints.actions = true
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
                    Change::MessageChanged(x) if x.message_id > 0 && x.body_revision > 0 => {
                        x.target
                    }
                    Change::MessagesRemoved(x)
                        if !x.removals.is_empty()
                            && x.removals.len() <= 100
                            && x.removals.iter().all(|r| r.message_id > 0) =>
                    {
                        x.target
                    }
                    Change::MessagePinsChanged(x) => x.target,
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
