//! Only the owner dialog is shared. Authentication and session RPCs use the caller's enrollment.
use super::{mobile_acceptance::Authority, received_chat::Pair, visible_list::event};
use prost::Message;
use serde_json::{json, Value};
use std::sync::Mutex;
use syntra_core::{secure_channel::Mode, ErrorCode};
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{methods::messagesservice as m, proto::*};

impl Pair {
    pub async fn owner_reply(
        &self,
        device: &Authority,
        method: &str,
        bytes: &[u8],
        log: &Mutex<Value>,
        socket: u64,
        second: bool,
    ) -> HandlerOutcome {
        if device.account() != self.receiver.account()
            || !device.active()
            || method == m::SEND_MESSAGE
        {
            return HandlerOutcome::error(
                ErrorCode::PermissionDenied,
                "not an owner dialog operation",
            );
        }
        if !matches!(method, m::SET_DRAFT | m::GET_DIALOGS | m::MARK_HISTORY_READ) {
            return device.reply(Mode::Returning, method, bytes);
        }
        let result = self.receiver.reply(Mode::Returning, method, bytes);
        let HandlerOutcome::Payload(ref body) = result else {
            return result;
        };
        let (kind, payload) = match method {
            m::GET_DIALOGS => {
                let page = GetDialogsResponse::decode(body.as_slice()).unwrap();
                let d = &page.dialogs[0];
                event(
                    log,
                    json!({"owner_dialog":[d.draft_dialog_id,d.draft_revision,Some(d.read_inbox_max_id),Some(i64::from(d.unread_count))],"socket":socket}),
                );
                return result;
            }
            m::SET_DRAFT => {
                let r = SetDraftRequest::decode(bytes).unwrap();
                (
                    "DraftChanged",
                    DraftChanged {
                        target: r.target,
                        draft: r.draft,
                        draft_dialog_id: r.expected_dialog_id.unwrap(),
                        draft_revision: r.expected_draft_revision.unwrap() + 1,
                    }
                    .encode_to_vec(),
                )
            }
            _ => {
                let r = MarkHistoryReadRequest::decode(bytes).unwrap();
                (
                    "ReadStateChanged",
                    ReadStateChanged {
                        target: r.target,
                        scope: ReadScope::Inbox as i32,
                        max_message_id: r.max_id,
                        unread_count: Some(0),
                        thread_root_id: None,
                    }
                    .encode_to_vec(),
                )
            }
        };
        let (host, peer) = if second {
            &self.receiver_host
        } else {
            &self.second_host
        }
        .lock()
        .unwrap()
        .clone();
        let hint = prost_types::Any {
            type_url: format!("type.googleapis.com/tinkle.v1.{kind}"),
            value: payload,
        };
        if let Some(host) = host.upgrade() {
            if host.notify(hint.encode_to_vec()).await.is_ok() {
                event(log, json!({"notify":kind,"socket":peer,"from":socket}));
                return result;
            }
        }
        HandlerOutcome::error(ErrorCode::Unavailable, "owner peer not connected")
    }
}
