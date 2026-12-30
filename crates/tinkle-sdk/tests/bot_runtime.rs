//! Scripted encrypted peer. Every dial is paired with a specific expected mode.
#![cfg(not(target_arch = "wasm32"))]
#[allow(dead_code)]
mod support;

use async_trait::async_trait;
use prost::Message;
use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Context, KeyStore, Mode, Secret32},
    ErrorCode,
};
use syntra_net::tcp::HostHandle;
use tinkle_sdk::{bot_runtime::*, SecretBlob, SecureStoreError};
use tinkle_sdk_schema::{
    methods::{
        authservice as auth, botsservice as bots, connectionservice::KEEP_ALIVE,
        messagesservice as dm,
    },
    proto as p,
};
use tokio::net::TcpListener;

const TOKEN: &str = " fixture credential \n";
const BOT: i64 = 17;
const HUMAN: i64 = 19;

fn token() -> BotToken {
    BotToken::new(TOKEN.into()).unwrap()
}

#[derive(Default)]
struct State {
    version: u64,
    stored: Option<Vec<u8>>,
    fail_write: bool,
    calls: Vec<String>,
    capability: Vec<u8>,
    issued: Option<p::DeviceEnrollment>,
    active: Option<p::DeviceEnrollment>,
    denial: Option<ErrorCode>,
    corrupt: bool,
    reuse_rotation_key: bool,
    schedule: (p::MessageScheduledState, Option<i32>),
    non_bot: bool,
    advance_revision: bool,
    retired: bool,
    pause: bool,
    keep_alive_reply: Option<Result<Vec<u8>, ErrorCode>>,
}

#[derive(Default)]
struct Authority {
    state: Mutex<State>,
    received: tokio::sync::Notify,
}

#[async_trait]
impl BotStore for Authority {
    async fn load(&self) -> Result<BotSnapshot, SecureStoreError> {
        let s = self.state.lock().unwrap();
        Ok(BotSnapshot {
            revision: s.version,
            record: s.stored.clone().map(SecretBlob::new),
        })
    }

    async fn replace(
        &self,
        expected: u64,
        record: Option<&SecretBlob>,
    ) -> Result<(), SecureStoreError> {
        let mut s = self.state.lock().unwrap();
        if s.version != expected || std::mem::take(&mut s.fail_write) {
            return Err(SecureStoreError);
        }
        s.stored = record.map(|blob| {
            assert!(!blob
                .expose_secret()
                .windows(TOKEN.len())
                .any(|part| part == TOKEN.as_bytes()));
            blob.expose_secret().to_vec()
        });
        s.version += 1;
        Ok(())
    }
}

impl KeyStore for Authority {
    fn lookup(&self, ctx: &Context) -> Result<Secret32, secure_channel::Error> {
        let s = self.state.lock().unwrap();
        let e = s
            .active
            .as_ref()
            .filter(|e| {
                !s.retired && e.handle.as_ref() == ctx.handle && e.enrollment_epoch == ctx.epoch
            })
            .ok_or(secure_channel::Error::Authentication)?;
        // No Returning attempt while only STAGED has been acknowledged.
        let bytes = s.stored.as_ref().unwrap();
        let status = status(e).encode_to_vec();
        assert!(bytes.windows(status.len()).any(|part| part == status));
        Ok(Secret32::new(
            e.authorization_key.as_ref().try_into().unwrap(),
        ))
    }
}

fn status(e: &p::DeviceEnrollment) -> p::DeviceEnrollmentStatus {
    p::DeviceEnrollmentStatus {
        operation_id: e.operation_id.clone(),
        session_id: e.session_id.clone(),
        handle: e.handle.clone(),
        enrollment_epoch: e.enrollment_epoch,
        scope: e.scope,
        expires_at: e.expires_at,
        state: e.state,
        user_id: e.user_id,
        account_auth_epoch: e.account_auth_epoch,
    }
}

fn launch() -> p::BotLaunchTarget {
    p::BotLaunchTarget {
        target: Some(p::bot_launch_target::Target::CommandList(Default::default())),
    }
}

fn scope() -> Option<p::BotCommandScope> {
    Some(p::BotCommandScope {
        scope: Some(p::bot_command_scope::Scope::DirectChats(Default::default())),
    })
}

impl State {
    fn stage(&mut self, id: String, secret: &[u8], epoch: u64) -> p::DeviceEnrollment {
        let bytes = self.stored.as_ref().unwrap();
        assert_eq!(id.len(), 36);
        assert_eq!(secret.len(), 32);
        assert!(bytes.windows(id.len()).any(|part| part == id.as_bytes()));
        assert!(bytes.windows(32).any(|part| part == secret));
        if let Some(existing) = &self.issued {
            if existing.operation_id == id {
                assert!(self.capability == secret);
                return existing.clone();
            }
            assert!(self.capability != secret);
        }
        let e = p::DeviceEnrollment {
            operation_id: id,
            session_id: "11111111-2222-4333-8444-555555555555".into(),
            authorization_key: rand::random::<[u8; 32]>().to_vec().into(),
            handle: epoch.to_be_bytes().to_vec().into(),
            enrollment_epoch: epoch,
            user_id: BOT,
            account_auth_epoch: u64::MAX,
            scope: p::DeviceKeyScope::Account as i32,
            state: p::DeviceEnrollmentState::Staged as i32,
            expires_at: Some(prost_types::Timestamp {
                seconds: 4_102_444_800,
                nanos: 0,
            }),
        };
        self.issued = Some(e.clone());
        self.capability = secret.to_vec();
        e
    }

    fn rpc(
        &mut self,
        req: RpcRequest,
        returning: bool,
        initialized: bool,
    ) -> Result<Vec<u8>, ErrorCode> {
        self.calls.push(req.method.clone());
        let method = req.method.as_str();
        assert_eq!(initialized, !returning || method == KEEP_ALIVE);
        assert_eq!(
            returning,
            !matches!(
                method,
                auth::SIGN_IN_BOT
                    | auth::RESUME_ENROLLMENT
                    | auth::ACTIVATE_ENROLLMENT
                    | auth::GET_ENROLLMENT_DISPOSITION
            )
        );
        if let Some(code) = self.denial {
            return Err(code);
        }
        if self.retired && method != auth::GET_ENROLLMENT_DISPOSITION {
            return Err(ErrorCode::Unauthenticated);
        }
        let b = req.payload.as_slice();
        if method != auth::SIGN_IN_BOT {
            assert!(!b.windows(TOKEN.len()).any(|part| part == TOKEN.as_bytes()));
        }
        let corrupt = self.corrupt;
        if std::mem::take(&mut self.advance_revision) {
            self.version += 1;
        }
        Ok(match method {
            auth::SIGN_IN_BOT => {
                let r = p::SignInBotRequest::decode(b).unwrap();
                assert!(r.bot_token == TOKEN || r.bot_token == "replacement");
                let mut e = self.stage(r.operation_id, &r.resume_secret, 1);
                if corrupt {
                    e.authorization_key = vec![8; 32].into();
                }
                p::SignInBotResponse {
                    bot: Some(p::User {
                        user_type: Some(p::user::UserType::Data(p::user::UserData {
                            id: BOT,
                            bot: Some(!self.non_bot),
                            ..Default::default()
                        })),
                    }),
                    enrollment: Some(e),
                }
                .encode_to_vec()
            }
            auth::RESUME_ENROLLMENT => {
                let r = p::ResumeEnrollmentRequest::decode(b).unwrap();
                assert!(self.capability == r.resume_secret.as_ref());
                assert!(self.issued.as_ref().unwrap().operation_id == r.operation_id);
                p::ResumeEnrollmentResponse {
                    enrollment: self.issued.clone(),
                }
                .encode_to_vec()
            }
            auth::ACTIVATE_ENROLLMENT => {
                let r = p::ActivateEnrollmentRequest::decode(b).unwrap();
                let e = self.issued.as_mut().unwrap();
                assert!(
                    self.capability == r.resume_secret.as_ref()
                        && e.operation_id == r.operation_id
                        && e.session_id == r.session_id
                        && e.enrollment_epoch == r.enrollment_epoch
                        && e.handle == r.handle
                        && e.scope == r.scope
                );
                assert!(self
                    .stored
                    .as_ref()
                    .unwrap()
                    .windows(32)
                    .any(|part| part == e.authorization_key.as_ref()));
                e.state = p::DeviceEnrollmentState::Active as i32;
                self.active = Some(e.clone());
                let mut confirmed = status(e);
                if corrupt {
                    confirmed.user_id += 1;
                }
                p::ActivateEnrollmentResponse {
                    enrollment: Some(confirmed),
                }
                .encode_to_vec()
            }
            auth::ROTATE_ENROLLMENT => {
                let r = p::RotateEnrollmentRequest::decode(b).unwrap();
                let epoch = self.active.as_ref().unwrap().enrollment_epoch + 1;
                let mut e = self.stage(r.operation_id, &r.resume_secret, epoch);
                if self.reuse_rotation_key {
                    e.authorization_key = self.active.as_ref().unwrap().authorization_key.clone();
                }
                if corrupt {
                    e.account_auth_epoch -= 1;
                }
                p::RotateEnrollmentResponse {
                    enrollment: Some(e),
                }
                .encode_to_vec()
            }
            auth::GET_ENROLLMENT_DISPOSITION => {
                let mut reference = p::GetEnrollmentDispositionRequest::decode(b)
                    .unwrap()
                    .reference
                    .unwrap();
                let expected = self.active.as_ref().or(self.issued.as_ref()).unwrap();
                assert!(
                    reference.session_id == expected.session_id
                        && reference.handle == expected.handle
                        && reference.enrollment_epoch == expected.enrollment_epoch
                        && reference.scope == expected.scope
                        && reference.account_auth_epoch == expected.account_auth_epoch
                );
                if corrupt {
                    reference.enrollment_epoch += 1;
                }
                p::GetEnrollmentDispositionResponse {
                    reference: Some(reference),
                    disposition: if self.retired {
                        p::DeviceEnrollmentDisposition::Retired
                    } else {
                        p::DeviceEnrollmentDisposition::Unknown
                    } as i32,
                }
                .encode_to_vec()
            }
            KEEP_ALIVE => {
                assert_eq!(p::KeepAliveRequest::decode(b).unwrap().sequence, 1);
                if let Some(reply) = self.keep_alive_reply.take() {
                    return reply;
                }
                p::KeepAliveResponse { sequence: 1 }.encode_to_vec()
            }
            bots::GET_COMMANDS => {
                let r = p::GetCommandsRequest::decode(b).unwrap();
                assert!(r.bot_id == 0 && r.scope == scope() && r.language_tag == "en");
                vec![]
            }
            bots::SET_COMMANDS => {
                let r = p::SetCommandsRequest::decode(b).unwrap();
                assert!(r.bot_id == 0 && r.scope == scope());
                p::SetCommandsResponse {
                    success: true,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            bots::CLEAR_COMMANDS => {
                assert_eq!(p::ClearCommandsRequest::decode(b).unwrap().bot_id, 0);
                p::ClearCommandsResponse {
                    success: true,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            bots::GET_BOT_PROFILE => {
                assert_eq!(p::GetBotProfileRequest::decode(b).unwrap().bot_id, 0);
                vec![]
            }
            bots::UPDATE_BOT_PROFILE => {
                assert_eq!(p::UpdateBotProfileRequest::decode(b).unwrap().bot_id, 0);
                p::UpdateBotProfileResponse {
                    success: true,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            bots::GET_LAUNCH_TARGET => {
                assert!(b.is_empty());
                p::GetLaunchTargetResponse {
                    launch_target: Some(launch()),
                }
                .encode_to_vec()
            }
            bots::SET_LAUNCH_TARGET => {
                let r = p::SetLaunchTargetRequest::decode(b).unwrap();
                assert!(r.bot_id == 0 && r.user_id == 0 && r.launch_target == Some(launch()));
                p::SetLaunchTargetResponse {
                    success: true,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            bots::SET_REQUESTED_GROUP_SCOPES => {
                let r = p::SetRequestedGroupScopesRequest::decode(b).unwrap();
                assert!(r.bot_id == 0 && r.admin_scopes.is_some());
                p::SetRequestedGroupScopesResponse {
                    success: true,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            bots::SET_REQUESTED_BROADCAST_SCOPES => {
                let r = p::SetRequestedBroadcastScopesRequest::decode(b).unwrap();
                assert!(r.bot_id == 0 && r.admin_scopes.is_some());
                p::SetRequestedBroadcastScopesResponse {
                    success: true,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            dm::SEND_MESSAGE => {
                let r = p::SendMessageRequest::decode(b).unwrap();
                assert_eq!(r.target.unwrap().kind, Some(p::target::Kind::UserId(HUMAN)));
                assert!(
                    r.schedule_date.is_none()
                        && r.clear_draft.is_none()
                        && r.clear_draft_revision.is_none()
                        && r.clear_draft_dialog_id.is_none()
                        && r.message == "hello"
                        && r.idempotency_key == 42
                );
                p::SendMessageResponse {
                    updates: vec![p::Update {
                        change: Some(p::update::Change::MessageAccepted(p::MessageAccepted {
                            message_id: 88,
                            target: r.target,
                            idempotency_key: if corrupt { 41 } else { 42 },
                        })),
                    }],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            dm::GET_MESSAGES => {
                let r = p::GetMessagesRequest::decode(b).unwrap();
                assert_eq!(r.target.unwrap().kind, Some(p::target::Kind::UserId(HUMAN)));
                assert_eq!(r.message_ids, vec![88]);
                p::GetMessagesResponse {
                    messages: vec![p::Message {
                        target: r.target,
                        message_id: if corrupt { 89 } else { 88 },
                        from_id: HUMAN,
                        accept_seq: Some(1),
                        scheduled_state: self.schedule.0 as i32,
                        schedule_date: self.schedule.1,
                        message: "hi".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            _ => panic!("unexpected bot method"),
        })
    }
}

struct Peer(TcpListener, Arc<Authority>);
impl Peer {
    async fn new() -> Self {
        Self(
            TcpListener::bind("127.0.0.1:0").await.unwrap(),
            Default::default(),
        )
    }
    fn client(&self) -> BotHost {
        BotHost::new(
            support::config(self.0.local_addr().unwrap()),
            support::trust(),
            self.1.clone(),
        )
        .unwrap()
    }
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.1.state.lock().unwrap()
    }
    async fn accept(&self, returning: bool) -> HostHandle {
        let mut security = support::server_security();
        if returning {
            security.mode = Mode::Returning;
            security.store = Some(self.1.clone());
        }
        let authority = self.1.clone();
        support::accept_with_metadata(
            self.0.accept().await.unwrap().0,
            security,
            move |r, _, labels| {
                let authority = authority.clone();
                async move {
                    let (result, pause) = {
                        let mut s = authority.state.lock().unwrap();
                        (
                            s.rpc(r, returning, labels.is_some()),
                            std::mem::take(&mut s.pause),
                        )
                    };
                    if pause {
                        authority.received.notify_one();
                        std::future::pending::<()>().await;
                    }
                    let outcome = match result {
                        Ok(bytes) => Outcome::Payload(bytes),
                        Err(code) => Outcome::Error(RpcError {
                            code: code as i32,
                            message: TOKEN.into(),
                        }),
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    }

    async fn bootstrap<T>(&self, action: impl Future<Output = T>) -> T {
        let (result, host) = tokio::join!(action, self.accept(false));
        host.close().await;
        result
    }

    async fn activate(&self, bot: &mut BotHost) -> HostHandle {
        let (result, (bootstrap, returning)) = tokio::join!(bot.activate(), async {
            (self.accept(false).await, self.accept(true).await)
        });
        assert_eq!(result.unwrap(), BOT);
        bootstrap.close().await;
        returning
    }
}

async fn bounded(flow: impl Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(20), Box::pin(flow))
        .await
        .unwrap()
}

async fn wait_closed(host: &HostHandle) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !host.is_closed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("bot must retire this connection without an explicit close");
}

#[tokio::test]
async fn rejected_pin_never_sends_a_credential_or_falls_back() {
    bounded(async {
        let peer = Peer::new().await;
        let mut trust = support::trust();
        trust.server_public_key = secure_channel::generate_server_key().unwrap().1;
        let mut bot = BotHost::new(
            support::config(peer.0.local_addr().unwrap()),
            trust,
            peer.1.clone(),
        )
        .unwrap();
        let (result, rejected) = tokio::join!(bot.sign_in_bot(token()), async {
            let stream = peer.0.accept().await.unwrap().0;
            assert!(peer.state().stored.is_some());
            support::accept(stream, |_, _| async {
                panic!("unexpected application request")
            })
            .await
        });
        assert!(rejected.is_err());
        assert_eq!(result, Err(BotError::Transport));
        assert_eq!(bot.resume().await, Err(BotError::Transport));
        assert_eq!(
            bot.checkpoint().await.unwrap(),
            Some(BotCheckpoint::Pending)
        );
        assert_eq!(peer.client().checkpoint().await, Err(BotError::Storage));
    })
    .await
}

#[tokio::test]
async fn credential_denial_outage_malformed_identity_and_stale_retirement_are_not_cleanup() {
    bounded(async {
        let peer = Peer::new().await;
        let mut bot = peer.client();
        for (code, expected) in [
            (ErrorCode::Unavailable, BotError::Unavailable),
            (ErrorCode::Unauthenticated, BotError::Denied),
        ] {
            peer.state().denial = Some(code);
            let error = peer.bootstrap(bot.sign_in_bot(token())).await.unwrap_err();
            assert_eq!(error, expected);
            assert!(!format!("{error:?} {error}").contains(TOKEN));
            assert_eq!(peer.state().version, 1);
        }
        peer.state().denial = None;
        peer.state().non_bot = true;
        assert_eq!(
            peer.bootstrap(bot.sign_in_bot(token())).await,
            Err(BotError::InvalidReply)
        );
        assert_eq!(
            bot.checkpoint().await.unwrap(),
            Some(BotCheckpoint::Pending)
        );
        peer.state().non_bot = false;
        peer.bootstrap(bot.sign_in_bot(token())).await.unwrap();
        peer.state().retired = true;
        assert_eq!(peer.bootstrap(bot.activate()).await, Err(BotError::Denied));
        assert_eq!(peer.bootstrap(bot.resume()).await, Err(BotError::Denied));
        peer.state().advance_revision = true;
        assert_eq!(
            peer.bootstrap(bot.observe_retirement()).await,
            Err(BotError::Storage)
        );
        assert_eq!(bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Staged));
        assert!(peer.bootstrap(bot.observe_retirement()).await.unwrap());
        assert_eq!(bot.checkpoint().await.unwrap(), None);
    })
    .await
}

#[tokio::test]
async fn protected_exact_retry_rotation_and_retirement() {
    bounded(async {
        let peer = Peer::new().await;
        let mut bot = peer.client();
        peer.state().fail_write = true;
        assert_eq!(bot.sign_in_bot(token()).await, Err(BotError::Storage));
        assert_eq!(bot.checkpoint().await.unwrap(), None);
        peer.bootstrap(bot.sign_in_bot(token())).await.unwrap();
        assert_eq!(bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Staged));
        assert_eq!(bot.restore().await, Err(BotError::Conflict));
        assert_eq!(
            bot.sign_in_bot(BotToken::new("changed".into()).unwrap())
                .await,
            Err(BotError::Conflict)
        );
        assert_eq!(bot.get_launch_target().await, Err(BotError::NotAdmitted));
        peer.bootstrap(bot.sign_in_bot(token())).await.unwrap();
        peer.state().corrupt = true;
        assert_eq!(
            peer.bootstrap(bot.sign_in_bot(token())).await,
            Err(BotError::InvalidReply)
        );
        assert_eq!(
            peer.bootstrap(bot.activate()).await,
            Err(BotError::InvalidReply)
        );
        assert_eq!(bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Staged));
        peer.state().corrupt = false;
        peer.state().fail_write = true;
        assert_eq!(peer.bootstrap(bot.activate()).await, Err(BotError::Storage));
        assert_eq!(bot.get_launch_target().await, Err(BotError::NotAdmitted));
        assert_eq!(
            peer.bootstrap(bot.resume()).await.unwrap(),
            BotCheckpoint::Active
        );
        let mut bot = peer.client();
        let (id, (bootstrap, host)) = tokio::join!(bot.restore(), async {
            (peer.accept(false).await, peer.accept(true).await)
        });
        bootstrap.close().await;
        assert_eq!(id.unwrap(), BOT);
        peer.state().corrupt = true;
        assert_eq!(bot.rotate().await, Err(BotError::InvalidReply));
        assert_eq!(
            bot.checkpoint().await.unwrap(),
            Some(BotCheckpoint::Pending)
        );
        host.close().await;
        peer.state().corrupt = false;
        assert_eq!(
            peer.bootstrap(bot.resume()).await.unwrap(),
            BotCheckpoint::Staged
        );
        let rotation = peer.state().issued.as_ref().unwrap().operation_id.clone();
        let (retry, prior_host) = tokio::join!(bot.rotate(), peer.accept(true));
        retry.unwrap();
        prior_host.close().await;
        assert!(peer.state().issued.as_ref().unwrap().operation_id == rotation);
        let host = peer.activate(&mut bot).await;
        assert_eq!(peer.state().active.as_ref().unwrap().enrollment_epoch, 2);
        assert!(!peer.bootstrap(bot.observe_retirement()).await.unwrap());
        host.close().await;
        assert_eq!(bot.get_launch_target().await, Err(BotError::NotAdmitted));
        peer.state().retired = true;
        peer.state().corrupt = true;
        assert_eq!(
            peer.bootstrap(bot.observe_retirement()).await,
            Err(BotError::InvalidReply)
        );
        assert_eq!(bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Active));
        peer.state().corrupt = false;
        assert_eq!(peer.bootstrap(bot.restore()).await, Err(BotError::Retired));
        assert_eq!(bot.checkpoint().await.unwrap(), None);
        assert_eq!(bot.restore().await, Err(BotError::Conflict));
    })
    .await
}

#[tokio::test]
async fn rotation_requires_a_new_key_and_handle_even_on_recovery() {
    bounded(async {
        let peer = Peer::new().await;
        let mut bot = peer.client();
        peer.bootstrap(bot.sign_in_bot(token())).await.unwrap();
        let host = peer.activate(&mut bot).await;
        peer.state().reuse_rotation_key = true;
        assert_eq!(bot.rotate().await, Err(BotError::InvalidReply));
        host.close().await;
        assert_eq!(
            bot.checkpoint().await.unwrap(),
            Some(BotCheckpoint::Pending)
        );
        let original = {
            let mut s = peer.state();
            let old = s.active.as_ref().unwrap().handle.clone();
            std::mem::replace(&mut s.issued.as_mut().unwrap().handle, old)
        };
        assert_eq!(
            peer.bootstrap(bot.resume()).await,
            Err(BotError::InvalidReply)
        );
        assert_eq!(
            bot.checkpoint().await.unwrap(),
            Some(BotCheckpoint::Pending)
        );
        peer.state().issued.as_mut().unwrap().handle = original;
        assert_eq!(
            peer.bootstrap(bot.resume()).await.unwrap(),
            BotCheckpoint::Staged
        );
        assert_eq!(bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Staged));
    })
    .await
}

#[tokio::test]
async fn interrupted_rotation_probes_only_the_predecessor_and_preserves_pending_work() {
    bounded(async {
        let peer = Peer::new().await;
        let mut bot = peer.client();
        peer.bootstrap(bot.sign_in_bot(token())).await.unwrap();
        let host = peer.activate(&mut bot).await;
        peer.state().pause = true;
        tokio::select! {
            _ = bot.rotate() => panic!("lost rotation unexpectedly completed"),
            _ = peer.1.received.notified() => {}
        }
        bot.close().await.unwrap();
        host.close().await;
        drop(bot);

        let mut bot = peer.client();
        let version = peer.state().version;
        assert!(!peer.bootstrap(bot.observe_retirement()).await.unwrap());
        peer.state().retired = true;
        assert_eq!(peer.bootstrap(bot.resume()).await, Err(BotError::Denied));
        peer.state().corrupt = true;
        assert_eq!(
            peer.bootstrap(bot.observe_retirement()).await,
            Err(BotError::InvalidReply)
        );
        peer.state().corrupt = false;
        assert!(peer.bootstrap(bot.observe_retirement()).await.unwrap());
        assert_eq!(peer.state().version, version);
        assert_eq!(
            bot.checkpoint().await.unwrap(),
            Some(BotCheckpoint::Pending)
        );
        assert_eq!(bot.get_launch_target().await, Err(BotError::NotAdmitted));
    })
    .await
}

#[tokio::test]
async fn cancelled_delivery_recovers_without_token_and_never_enters_a_human_session() {
    bounded(async {
        let peer = Peer::new().await;
        let mut bot = peer.client();
        peer.state().pause = true;
        let ((), host) = tokio::join!(
            async {
                tokio::select! {
                    _ = bot.sign_in_bot(token()) => panic!("lost reply unexpectedly completed"),
                    _ = peer.1.received.notified() => {}
                }
            },
            peer.accept(false)
        );
        assert_eq!(
            bot.checkpoint().await.unwrap(),
            Some(BotCheckpoint::Pending)
        );
        wait_closed(&host).await;
        // Recover on the same owner without asking the host to close the abandoned RPC.
        for (code, expected) in [
            (ErrorCode::Unavailable, BotError::Unavailable),
            (ErrorCode::Unauthenticated, BotError::Denied),
        ] {
            peer.state().denial = Some(code);
            let error = peer.bootstrap(bot.resume()).await.unwrap_err();
            assert_eq!(error, expected);
            assert!(!format!("{error:?} {error}").contains(TOKEN));
            assert_eq!(
                bot.checkpoint().await.unwrap(),
                Some(BotCheckpoint::Pending)
            );
        }
        host.close().await;
        peer.state().denial = None;
        peer.state().fail_write = true;
        assert_eq!(peer.bootstrap(bot.resume()).await, Err(BotError::Storage));
        assert_eq!(
            bot.checkpoint().await.unwrap(),
            Some(BotCheckpoint::Pending)
        );
        assert_eq!(
            peer.bootstrap(bot.resume()).await.unwrap(),
            BotCheckpoint::Staged
        );
        let host = peer.activate(&mut bot).await;
        assert_eq!(
            peer.state().calls,
            [
                auth::SIGN_IN_BOT,
                auth::RESUME_ENROLLMENT,
                auth::RESUME_ENROLLMENT,
                auth::RESUME_ENROLLMENT,
                auth::RESUME_ENROLLMENT,
                auth::ACTIVATE_ENROLLMENT,
                KEEP_ALIVE
            ]
        );
        peer.state().retired = true;
        assert_eq!(bot.get_launch_target().await, Err(BotError::Denied));
        assert_eq!(bot.get_launch_target().await, Err(BotError::NotAdmitted));
        assert_eq!(bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Active));
        bot.close().await.unwrap();
        host.close().await;
        peer.state().retired = false;
        let prior = peer.state().issued.as_ref().unwrap().operation_id.clone();
        peer.bootstrap(
            bot.sign_in_after_token_replacement(BotToken::new("replacement".into()).unwrap()),
        )
        .await
        .unwrap();
        assert!(peer.state().issued.as_ref().unwrap().operation_id != prior);
        let replacement = peer.state().issued.as_ref().unwrap().operation_id.clone();
        peer.bootstrap(
            bot.sign_in_after_token_replacement(BotToken::new("replacement".into()).unwrap()),
        )
        .await
        .unwrap();
        assert!(peer.state().issued.as_ref().unwrap().operation_id == replacement);
        assert_eq!(bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Staged));
    })
    .await
}

#[tokio::test]
async fn failed_first_returning_reply_retires_connection_without_admission() {
    bounded(async {
        let peer = Peer::new().await;
        let mut bot = peer.client();
        peer.bootstrap(bot.sign_in_bot(token())).await.unwrap();
        let host = peer.activate(&mut bot).await;
        bot.close().await.unwrap();
        host.close().await;

        for (reply, expected) in [
            (
                Err(ErrorCode::PermissionDenied),
                BotError::Rejected(ErrorCode::PermissionDenied),
            ),
            // A duplicate sequence would still decode to 1, but is invalid inner wire.
            (Ok(vec![8, 1, 8, 1]), BotError::InvalidReply),
            (Ok(vec![8, 2]), BotError::InvalidReply),
        ] {
            let before = peer.state().calls.len();
            peer.state().keep_alive_reply = Some(reply);
            let (result, (bootstrap, returning)) = tokio::join!(bot.restore(), async {
                (peer.accept(false).await, peer.accept(true).await)
            });
            assert_eq!(result, Err(expected));
            assert_eq!(bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Active));
            assert_eq!(bot.get_launch_target().await, Err(BotError::NotAdmitted));
            assert_eq!(
                &peer.state().calls[before..],
                [auth::GET_ENROLLMENT_DISPOSITION, KEEP_ALIVE]
            );
            wait_closed(&returning).await;
            returning.close().await;
            bootstrap.close().await;
        }

        let (result, (bootstrap, returning)) = tokio::join!(bot.restore(), async {
            (peer.accept(false).await, peer.accept(true).await)
        });
        assert_eq!(result.unwrap(), BOT);
        assert_eq!(bot.get_launch_target().await.unwrap(), launch());
        bot.close().await.unwrap();
        returning.close().await;
        bootstrap.close().await;
    })
    .await
}

#[tokio::test]
async fn exact_dm_reads_require_consistent_delivery_metadata() {
    use p::MessageScheduledState::{NotScheduled, Pending, Sent, Unspecified};
    bounded(async {
        let peer = Peer::new().await;
        let mut bot = peer.client();
        peer.bootstrap(bot.sign_in_bot(token())).await.unwrap();
        let host = peer.activate(&mut bot).await;
        for schedule in [
            (Unspecified, Some(1)),
            (NotScheduled, Some(1)),
            (Pending, Some(1)),
            (Sent, None),
            (Sent, Some(0)),
            (Sent, Some(-1)),
        ] {
            peer.state().schedule = schedule;
            assert!(matches!(
                bot.get_messages(HUMAN, vec![88]).await,
                Err(BotError::InvalidReply)
            ));
        }
        for schedule in [(NotScheduled, None), (Sent, Some(1))] {
            peer.state().schedule = schedule;
            let messages = bot.get_messages(HUMAN, vec![88]).await.unwrap();
            assert_eq!(messages.len(), 1);
            assert!((messages[0].scheduled_state(), messages[0].schedule_date) == schedule);
        }
        bot.close().await.unwrap();
        host.close().await;
    })
    .await
}

#[tokio::test]
async fn self_only_settings_immediate_text_and_exact_dm_disclosure() {
    bounded(async {
        let peer = Peer::new().await;
        let mut bot = peer.client();
        peer.bootstrap(bot.sign_in_bot(token())).await.unwrap();
        let host = peer.activate(&mut bot).await;
        let before = peer.state().calls.len();
        for id in [-1, BOT, HUMAN] {
            assert_eq!(
                bot.get_commands(p::GetCommandsRequest {
                    bot_id: id,
                    scope: scope(),
                    ..Default::default()
                })
                .await,
                Err(BotError::Invalid)
            );
            assert_eq!(
                bot.get_bot_profile(p::GetBotProfileRequest {
                    bot_id: id,
                    ..Default::default()
                })
                .await,
                Err(BotError::Invalid)
            );
        }
        assert_eq!(
            bot.get_commands(Default::default()).await,
            Err(BotError::Invalid)
        );
        assert_eq!(
            bot.update_bot_profile(Default::default()).await,
            Err(BotError::Invalid)
        );
        assert_eq!(
            bot.send_text(BOT, "hello".into(), 42).await,
            Err(BotError::Invalid)
        );
        assert_eq!(
            bot.send_text(HUMAN, "hello".into(), 0).await,
            Err(BotError::Invalid)
        );
        for ids in [vec![], vec![0], vec![88, 88], (1..=101).collect()] {
            assert_eq!(bot.get_messages(HUMAN, ids).await, Err(BotError::Invalid));
        }
        assert_eq!(peer.state().calls.len(), before);
        assert!(bot
            .set_commands(p::SetCommandsRequest {
                scope: scope(),
                commands: vec![p::BotCommand {
                    name: "help".into(),
                    description: "Help".into()
                }],
                ..Default::default()
            })
            .await
            .unwrap());
        assert!(bot
            .get_commands(p::GetCommandsRequest {
                scope: scope(),
                language_tag: "en".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .is_empty());
        assert!(bot
            .clear_commands(p::ClearCommandsRequest {
                scope: scope(),
                ..Default::default()
            })
            .await
            .unwrap());
        bot.get_bot_profile(Default::default()).await.unwrap();
        assert!(bot
            .update_bot_profile(p::UpdateBotProfileRequest {
                display_name: Some("Helper".into()),
                ..Default::default()
            })
            .await
            .unwrap());
        assert!(bot.set_launch_target(launch()).await.unwrap());
        assert_eq!(bot.get_launch_target().await.unwrap(), launch());
        assert!(bot
            .set_requested_group_scopes(Default::default())
            .await
            .unwrap());
        assert!(bot
            .set_requested_broadcast_scopes(Default::default())
            .await
            .unwrap());
        assert_eq!(
            bot.send_text(HUMAN, "hello".into(), 42).await.unwrap(),
            Some(88)
        );
        assert_eq!(
            bot.get_messages(HUMAN, vec![88]).await.unwrap()[0].message_id,
            88
        );
        peer.state().corrupt = true;
        assert_eq!(
            bot.send_text(HUMAN, "hello".into(), 42).await,
            Err(BotError::InvalidReply)
        );
        assert_eq!(
            bot.get_messages(HUMAN, vec![88]).await,
            Err(BotError::InvalidReply)
        );
        peer.state().denial = Some(ErrorCode::PermissionDenied);
        let denied = BotError::Rejected(ErrorCode::PermissionDenied);
        assert_eq!(bot.send_text(HUMAN, "hello".into(), 42).await, Err(denied));
        assert_eq!(bot.get_messages(HUMAN, vec![88]).await, Err(denied));
        peer.state().version += 1;
        assert_eq!(bot.get_launch_target().await, Err(BotError::Storage));
        bot.close().await.unwrap();
        host.close().await;
    })
    .await
}
