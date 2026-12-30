//! A second, pre-enrolled Returning client for the iOS received-chat fixture.
//! Only a verified sender's SendMessage can commit a row or notify the receiver.
use super::mobile_acceptance::Authority;
use prost::Message as Wire;
use std::sync::{Arc, Mutex, Weak};
use syntra_core::secure_channel::{Context, Error, KeyStore, Secret32};
use syntra_runtime::{HandlerOutcome, Host};
use tinkle_sdk::{
    Client, ClientConfig, ClientInfo, Enrollment, InMemoryCursorStore, ServerTrust, TrustSource,
};
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto::*};

pub struct Pair {
    pub(super) receiver: Authority,
    trust: ServerTrust,
    port: u16,
    sender_key: Secret32,
    sender_handle: [u8; 8],
    pub receiver_host: Mutex<(Weak<Host>, u64)>,
    pub second_host: Mutex<(Weak<Host>, u64)>,
    received: Mutex<Option<Message>>,
    list: bool,
    dm_pinned: std::sync::atomic::AtomicBool,
    revoked: std::sync::atomic::AtomicBool,
}

fn user(id: i64) -> Option<Target> {
    Some(Target {
        kind: Some(target::Kind::UserId(id)),
    })
}

impl KeyStore for Pair {
    fn lookup(&self, context: &Context) -> Result<Secret32, Error> {
        if self.is_sender(context) {
            Ok(Secret32::new(*self.sender_key.expose()))
        } else {
            self.receiver.lookup(context)
        }
    }
}

impl Pair {
    pub fn new(receiver: Authority, pin: [u8; 32], port: u16, list: bool) -> Arc<Self> {
        Arc::new(Self {
            receiver,
            port,
            trust: ServerTrust {
                server_public_key: pin,
                server_key_id: 7,
                scope: "tinkle-mobile-fixture".into(),
            },
            sender_key: Secret32::new(rand::random()),
            sender_handle: rand::random(),
            receiver_host: Default::default(),
            second_host: Default::default(),
            received: Default::default(),
            list,
            dm_pinned: Default::default(),
            revoked: Default::default(),
        })
    }
    pub fn is_sender(&self, context: &Context) -> bool {
        context.epoch == 1 && context.handle == self.sender_handle
    }

    async fn sender(&self) -> anyhow::Result<Client> {
        let status = DeviceEnrollmentStatus {
            operation_id: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa".into(),
            session_id: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb".into(),
            handle: self.sender_handle.to_vec().into(),
            enrollment_epoch: 1,
            account_auth_epoch: 1,
            user_id: 71,
            scope: DeviceKeyScope::Account as i32,
            state: DeviceEnrollmentState::Active as i32,
            expires_at: Some(prost_types::Timestamp {
                seconds: 253402300799,
                nanos: 0,
            }),
        };
        let mut config = ClientConfig::new(
            "127.0.0.1",
            ClientInfo::new(
                "reference".into(),
                "rust".into(),
                "1".into(),
                "1".into(),
                "1".into(),
                Default::default(),
            )?,
        );
        config.primary_port = self.port;
        config.fallback_port = None;
        let client = Client::new(
            config,
            TrustSource::Returning {
                trust: self.trust.clone(),
                enrollment: Enrollment::from_active_status(*self.sender_key.expose(), &status)?,
            },
            InMemoryCursorStore::new(),
        );
        client.connect().await?;
        Ok(client)
    }

    pub async fn remove(&self) -> anyhow::Result<i32> {
        let client = self.sender().await?;
        let reply = client
            .messages()
            .delete_messages(DeleteMessagesRequest {
                target: user(42),
                message_ids: vec![100, 102],
                revoke: Some(true),
            })
            .await;
        client.close().await;
        Ok(reply?.deleted_count)
    }

    pub async fn send(&self, text: &str) -> anyhow::Result<i64> {
        anyhow::ensure!(text.starts_with("Reference ") && text.len() < 100);
        let client = self.sender().await?;
        let sent = client
            .messages()
            .send_message(SendMessageRequest {
                target: user(42),
                message: text.into(),
                idempotency_key: 1234,
                ..Default::default()
            })
            .await;
        client.close().await;
        Ok(sent?
            .message
            .ok_or_else(|| anyhow::anyhow!("missing send receipt"))?
            .message_id)
    }

    pub async fn sender_reply(
        &self,
        method: &str,
        bytes: &[u8],
        log: &Mutex<serde_json::Value>,
        app_sender: Option<&Authority>,
    ) -> Option<HandlerOutcome> {
        if let Some(owner) = app_sender {
            if method != rpc::SEND_MESSAGE {
                return Some(owner.reply(
                    syntra_core::secure_channel::Mode::Returning,
                    method,
                    bytes,
                ));
            }
        }
        if method == rpc::DELETE_MESSAGES && !self.list {
            let req = DeleteMessagesRequest::decode(bytes).ok()?;
            if req.target != user(42)
                || req.message_ids != [100, 102]
                || req.revoke != Some(true)
                || self.received.lock().unwrap().is_none()
            {
                return None;
            }
            let host = self.receiver_host.lock().unwrap().0.upgrade()?;
            let already = self.revoked.swap(true, std::sync::atomic::Ordering::SeqCst);
            let hint = prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.MessageChanged".into(),
                value: MessageChanged {
                    target: user(71),
                    message_id: 102,
                    body_revision: 2,
                    change_kind: TargetChangeKind::Revoked as i32,
                    ..Default::default()
                }
                .encode_to_vec(),
            };
            host.notify(hint.encode_to_vec()).await.ok()?;
            return Some(HandlerOutcome::Payload(
                DeleteMessagesResponse {
                    deleted_count: if already { 0 } else { 2 },
                    updates: vec![],
                }
                .encode_to_vec(),
            ));
        }
        if method != rpc::SEND_MESSAGE {
            return None;
        }
        let req = SendMessageRequest::decode(bytes).ok()?;
        if req.target != user(42) || req.idempotency_key == 0 {
            return None;
        }
        let (host, socket) = {
            let r = self.receiver_host.lock().unwrap();
            (r.0.upgrade()?, r.1)
        };
        let msg = Message {
            message_id: 102,
            from_id: 71,
            target: user(71),
            message: req.message,
            accept_seq: Some(if self.list { 8 } else { 3 }),
            body_revision: Some(1),
            date: Some(prost_types::Timestamp {
                seconds: 1700000102,
                nanos: 0,
            }),
            ..Default::default()
        };
        {
            let mut received = self.received.lock().unwrap();
            if received.is_some() {
                return None;
            }
            *received = Some(msg.clone());
        }
        // New messages are discovered from history, not fabricated edit-journal rows.
        let hint = prost_types::Any {
            type_url: "type.googleapis.com/tinkle.v1.MessageAdded".into(),
            value: MessageAdded {
                message: Some(msg.clone()),
            }
            .encode_to_vec(),
        };
        host.notify(hint.encode_to_vec()).await.ok()?;
        if self.list {
            super::visible_list::event(
                log,
                serde_json::json!({"notify":"MessageAdded","socket":socket}),
            );
        }
        let outgoing = Message {
            target: user(42),
            ..msg
        };
        if let Some(owner) = app_sender {
            owner.record_outgoing(outgoing.clone());
        }
        Some(HandlerOutcome::Payload(
            SendMessageResponse {
                message: Some(outgoing),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    }

    pub fn list_reply(
        &self,
        method: &str,
        bytes: &[u8],
        log: &Mutex<serde_json::Value>,
        socket: u64,
    ) -> Option<HandlerOutcome> {
        super::visible_list::reply(
            method,
            bytes,
            self.received.lock().unwrap().as_ref(),
            &self.dm_pinned,
            log,
            socket,
        )
    }

    pub fn receiver_read(&self, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
        let sent = self.received.lock().unwrap().clone();
        let initial = Message {
            message_id: 101,
            accept_seq: Some(2),
            body_revision: Some(1),
            from_id: 71,
            target: user(71),
            message: "Only in fixture history".into(),
            date: Some(prost_types::Timestamp {
                seconds: 1700000101,
                nanos: 0,
            }),
            ..Default::default()
        };
        let older = Message {
            message_id: 100,
            accept_seq: Some(1),
            message: "Older reference message".into(),
            ..initial.clone()
        };
        let revoked = self.revoked.load(std::sync::atomic::Ordering::SeqCst);
        let rows = sent
            .into_iter()
            .chain([initial, older])
            .filter(|m| !revoked || m.message_id == 101);
        Some(HandlerOutcome::Payload(match method {
            rpc::LIST_MESSAGE_CHANGES => {
                let r = ListMessageChangesRequest::decode(bytes).ok()?;
                if r.target != user(71) {
                    return None;
                }
                ListMessageChangesResponse {
                    changes: [100, 102]
                        .into_iter()
                        .enumerate()
                        .filter_map(|(i, message_id)| {
                            let accept_seq = 3 + i as i64;
                            (revoked && accept_seq > r.after_accept_seq).then(|| TargetChange {
                                message_id,
                                accept_seq,
                                kind: TargetChangeKind::Revoked as i32,
                                message_revision: Some(2),
                                ..Default::default()
                            })
                        })
                        .collect(),
                    last_accept_seq: if revoked { 4 } else { 0 },
                    more_available: Some(false),
                }
                .encode_to_vec()
            }
            rpc::GET_HISTORY => {
                let req = GetHistoryRequest::decode(bytes).ok()?;
                if req.target != user(71) {
                    return None;
                }
                let more = !revoked && req.offset_id.is_none();
                let messages: Vec<_> = rows
                    .filter(|m| {
                        req.offset_id
                            .map_or(m.message_id >= 101, |id| m.message_id < id)
                    })
                    .collect();
                GetHistoryResponse {
                    count: messages.len() as i32,
                    messages,
                    more_available: Some(more),
                    offset_id_offset: more.then_some(101),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::GET_MESSAGES => {
                let r = GetMessagesRequest::decode(bytes).ok()?;
                if r.target != user(71) {
                    return None;
                }
                GetMessagesResponse {
                    messages: rows
                        .filter(|m| r.message_ids.contains(&m.message_id))
                        .collect(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            _ => return None,
        }))
    }
}
