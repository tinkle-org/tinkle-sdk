//! Per-test encrypted peer. Each expected dial is joined to the SDK action
//! that owns it; there is no accept loop, global account, or background server.
use super::{session_store::Retained, support};
use prost::Message;
use std::{
    future::Future,
    sync::{Arc, Mutex, OnceLock},
};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Context, KeyStore, Mode, Secret32},
    ErrorCode,
};
use syntra_net::tcp::HostHandle;
use tinkle_sdk::{Client, InMemoryCursorStore, SecretBlob, SessionAuthorization};
use tinkle_sdk_schema::{
    methods::{accountservice as account, authservice as auth, connectionservice::KEEP_ALIVE},
    proto as p,
};
use tokio::net::TcpListener;

pub(super) const PHONE: &str = "+12025550147";
pub(super) const OTHER_PHONE: &str = "+12025550148";

struct Record {
    delivery: p::DeviceEnrollment,
    labels: p::ClientInfo,
    capability: SecretBlob,
    unconfirmed: bool,
    retired: bool,
}

impl Record {
    fn active(&self) -> bool {
        !self.retired && self.delivery.state() == p::DeviceEnrollmentState::Active
    }

    fn reference(&self) -> p::DeviceEnrollmentReference {
        let e = &self.delivery;
        p::DeviceEnrollmentReference {
            session_id: e.session_id.clone(),
            handle: e.handle.clone(),
            enrollment_epoch: e.enrollment_epoch,
            scope: e.scope,
            account_auth_epoch: e.account_auth_epoch,
        }
    }

    fn session(&self, current: bool) -> p::Session {
        p::Session {
            id: self.delivery.session_id.clone(),
            current,
            unconfirmed: self.unconfirmed,
            device_model: self.labels.device_model.clone(),
            platform: self.labels.platform.clone(),
            system_version: self.labels.os_version.clone(),
            app_version: self.labels.app_version.clone(),
            app_build: self.labels.app_build.clone(),
            ..Default::default()
        }
    }
}

#[derive(Default)]
struct State {
    records: Vec<Record>,
    denied: Vec<p::DeviceEnrollmentReference>,
    logouts: usize,
    probes: usize,
    first_methods: Vec<String>,
}

/// Lookup selects a record, not an authenticated principal. Only the encrypted
/// Returning handler may use that index, after Syntra verifies the key proof.
struct Keys {
    state: Arc<Mutex<State>>,
    selected: OnceLock<usize>,
    first: OnceLock<()>,
}

impl KeyStore for Keys {
    fn lookup(&self, ctx: &Context) -> Result<Secret32, secure_channel::Error> {
        let mut state = self.state.lock().unwrap();
        let (index, record) = state
            .records
            .iter()
            .enumerate()
            .find(|(_, r)| {
                r.delivery.handle.as_ref() == ctx.handle && r.delivery.enrollment_epoch == ctx.epoch
            })
            .ok_or(secure_channel::Error::Authentication)?;
        if !record.active() {
            let reference = record.reference();
            state.denied.push(reference);
            return Err(secure_channel::Error::Authentication);
        }
        assert_eq!(*self.selected.get_or_init(|| index), index);
        Ok(Secret32::new(
            record
                .delivery
                .authorization_key
                .as_ref()
                .try_into()
                .unwrap(),
        ))
    }
}

type Reply = Result<Vec<u8>, ErrorCode>;

impl State {
    fn stage(
        &mut self,
        operation_id: String,
        capability: &[u8],
        user_id: i64,
        previous: Option<usize>,
        unconfirmed: bool,
    ) -> p::DeviceEnrollment {
        assert_eq!(capability.len(), 32);
        let number = self.records.len() + 1;
        let (session_id, enrollment_epoch) = match previous {
            Some(index) => {
                let old = &self.records[index].delivery;
                (old.session_id.clone(), old.enrollment_epoch + 1)
            }
            None => (format!("11111111-2222-4333-8444-{number:012}"), 1),
        };
        let delivery = p::DeviceEnrollment {
            operation_id,
            session_id,
            authorization_key: rand::random::<[u8; 32]>().to_vec().into(),
            handle: (number as u64).to_be_bytes().to_vec().into(),
            enrollment_epoch,
            scope: p::DeviceKeyScope::Account as i32,
            state: p::DeviceEnrollmentState::Staged as i32,
            user_id,
            account_auth_epoch: 1,
            expires_at: Some(prost_types::Timestamp {
                seconds: 4_102_444_800,
                nanos: 0,
            }),
        };
        self.records.push(Record {
            delivery: delivery.clone(),
            labels: Default::default(),
            capability: SecretBlob::new(capability.to_vec()),
            unconfirmed,
            retired: false,
        });
        delivery
    }

    fn bootstrap(&mut self, req: RpcRequest) -> Reply {
        let bytes = req.payload.as_slice();
        match req.method.as_str() {
            auth::SEND_CODE => {
                let r = p::SendCodeRequest::decode(bytes).unwrap();
                assert!(matches!(r.phone_number.as_str(), PHONE | OTHER_PHONE));
                Ok(p::SendCodeResponse {
                    verification_id: "fixture-challenge".into(),
                    code_type: 1,
                    ..Default::default()
                }
                .encode_to_vec())
            }
            auth::SIGN_IN => {
                let r = p::SignInRequest::decode(bytes).unwrap();
                if r.verification_id != "fixture-challenge" || r.code != "123456" {
                    return Err(ErrorCode::Unauthenticated);
                }
                let owner = match r.phone_number.as_str() {
                    PHONE => 42,
                    OTHER_PHONE => 43,
                    _ => return Err(ErrorCode::InvalidArgument),
                };
                let is_new_user = !self.records.iter().any(|r| r.delivery.user_id == owner);
                let enrollment =
                    self.stage(r.operation_id, &r.resume_secret, owner, None, !is_new_user);
                Ok(p::SignInResponse {
                    is_new_user,
                    enrollment: Some(enrollment),
                    user: None,
                }
                .encode_to_vec())
            }
            auth::ACTIVATE_ENROLLMENT => {
                let r = p::ActivateEnrollmentRequest::decode(bytes).unwrap();
                let index = self
                    .records
                    .iter()
                    .position(|record| {
                        let e = &record.delivery;
                        !record.retired
                            && e.operation_id == r.operation_id
                            && e.session_id == r.session_id
                            && e.handle == r.handle
                            && e.enrollment_epoch == r.enrollment_epoch
                            && e.scope == r.scope
                            && record.capability.expose_secret() == r.resume_secret.as_ref()
                    })
                    .ok_or(ErrorCode::Unauthenticated)?;
                for record in &mut self.records {
                    if record.delivery.session_id == r.session_id
                        && record.delivery.enrollment_epoch < r.enrollment_epoch
                    {
                        record.retired = true;
                    }
                }
                let e = &mut self.records[index].delivery;
                e.state = p::DeviceEnrollmentState::Active as i32;
                Ok(p::ActivateEnrollmentResponse {
                    enrollment: Some(p::DeviceEnrollmentStatus {
                        operation_id: e.operation_id.clone(),
                        session_id: e.session_id.clone(),
                        handle: e.handle.clone(),
                        enrollment_epoch: e.enrollment_epoch,
                        scope: e.scope,
                        expires_at: e.expires_at,
                        state: e.state,
                        user_id: e.user_id,
                        account_auth_epoch: e.account_auth_epoch,
                    }),
                }
                .encode_to_vec())
            }
            auth::GET_ENROLLMENT_DISPOSITION => {
                let reference = p::GetEnrollmentDispositionRequest::decode(bytes)
                    .unwrap()
                    .reference
                    .unwrap();
                let retired = self
                    .records
                    .iter()
                    .any(|r| r.retired && r.reference() == reference);
                self.probes += 1;
                Ok(p::GetEnrollmentDispositionResponse {
                    reference: Some(reference),
                    disposition: if retired {
                        p::DeviceEnrollmentDisposition::Retired
                    } else {
                        p::DeviceEnrollmentDisposition::Unknown
                    } as i32,
                }
                .encode_to_vec())
            }
            _ => Err(ErrorCode::Unauthenticated),
        }
    }

    fn returning(&mut self, index: usize, req: RpcRequest) -> Reply {
        let caller = &self.records[index];
        if !caller.active() {
            return Err(ErrorCode::Unauthenticated);
        }
        let owner = caller.delivery.user_id;
        let current = &caller.delivery.session_id;
        let bytes = req.payload.as_slice();
        match req.method.as_str() {
            account::GET_SESSIONS => Ok(p::GetSessionsResponse {
                sessions: self
                    .records
                    .iter()
                    .filter(|r| r.active() && r.delivery.user_id == owner)
                    .map(|r| r.session(r.delivery.session_id == *current))
                    .collect(),
            }
            .encode_to_vec()),
            account::CONFIRM_SESSION => {
                let id = p::ConfirmSessionRequest::decode(bytes).unwrap().session_id;
                if !tinkle_sdk_schema::sync::session_id(&id) {
                    return Err(ErrorCode::InvalidArgument);
                }
                if caller.unconfirmed || id == *current {
                    return Err(ErrorCode::FailedPrecondition);
                }
                let target = self
                    .records
                    .iter_mut()
                    .find(|r| {
                        r.active() && r.delivery.user_id == owner && r.delivery.session_id == id
                    })
                    .ok_or(ErrorCode::NotFound)?;
                target.unconfirmed = false;
                Ok(p::ConfirmSessionResponse {
                    session: Some(target.session(false)),
                    updates: vec![],
                }
                .encode_to_vec())
            }
            account::REVOKE_SESSION | account::REVOKE_SESSIONS | account::LOGOUT => {
                let target = match req.method.as_str() {
                    account::REVOKE_SESSION => {
                        Some(p::RevokeSessionRequest::decode(bytes).unwrap().session_id)
                    }
                    account::LOGOUT => Some(current.clone()),
                    _ => None,
                };
                let current = current.clone();
                let mut revoked = false;
                for record in &mut self.records {
                    let e = &record.delivery;
                    if e.user_id == owner
                        && target
                            .as_ref()
                            .map_or(e.session_id != current, |id| id == &e.session_id)
                    {
                        revoked |= record.active();
                        record.retired = true;
                    }
                }
                match req.method.as_str() {
                    account::LOGOUT => {
                        self.logouts += 1;
                        Ok(p::LogoutResponse {
                            logged_out: revoked,
                        }
                        .encode_to_vec())
                    }
                    account::REVOKE_SESSION => Ok(p::RevokeSessionResponse {
                        revoked,
                        updates: vec![],
                    }
                    .encode_to_vec()),
                    _ => Ok(p::RevokeSessionsResponse {
                        revoked,
                        updates: vec![],
                    }
                    .encode_to_vec()),
                }
            }
            auth::ROTATE_ENROLLMENT => {
                let r = p::RotateEnrollmentRequest::decode(bytes).unwrap();
                let enrollment = self.stage(
                    r.operation_id,
                    &r.resume_secret,
                    owner,
                    Some(index),
                    caller.unconfirmed,
                );
                Ok(p::RotateEnrollmentResponse {
                    enrollment: Some(enrollment),
                }
                .encode_to_vec())
            }
            KEEP_ALIVE => Ok(p::KeepAliveResponse {
                sequence: p::KeepAliveRequest::decode(bytes).unwrap().sequence,
            }
            .encode_to_vec()),
            _ => Err(ErrorCode::Unimplemented),
        }
    }
}

fn result(reply: Reply) -> Frame {
    let outcome = match reply {
        Ok(bytes) => Outcome::Payload(bytes),
        Err(code) => Outcome::Error(RpcError {
            code: code as i32,
            message: "fixture refusal".into(),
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

pub(super) struct Peer {
    listener: TcpListener,
    state: Arc<Mutex<State>>,
}

impl Peer {
    pub async fn new() -> Self {
        Self {
            listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
            state: Default::default(),
        }
    }

    pub fn client(&self) -> Client {
        let mut config = support::config(self.listener.local_addr().unwrap());
        config.client_info = tinkle_sdk::ClientInfo::new(
            "fixture-device".into(),
            "test".into(),
            "18.2".into(),
            "6.0".into(),
            "00142".into(),
            Default::default(),
        )
        .unwrap();
        Client::new(config, support::source(), InMemoryCursorStore::new())
    }

    pub fn logouts(&self) -> usize {
        self.state.lock().unwrap().logouts
    }

    pub fn probes(&self) -> usize {
        self.state.lock().unwrap().probes
    }

    pub fn assert_first_logout(&self) {
        let state = self.state.lock().unwrap();
        assert_eq!(state.first_methods.last().unwrap(), account::LOGOUT);
    }

    pub async fn bootstrap(&self) -> HostHandle {
        let state = self.state.clone();
        let stream = self.listener.accept().await.unwrap().0;
        support::accept(stream, move |req, _| {
            let state = state.clone();
            async move { result(state.lock().unwrap().bootstrap(req)) }
        })
        .await
        .unwrap()
    }

    pub async fn returning(&self) -> Result<HostHandle, syntra_net::Error> {
        let keys = Arc::new(Keys {
            state: self.state.clone(),
            selected: OnceLock::new(),
            first: OnceLock::new(),
        });
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(keys.clone());
        let stream = self.listener.accept().await.unwrap().0;
        support::accept_with_metadata(stream, security, move |req, _, labels| {
            let keys = keys.clone();
            async move {
                let index = *keys.selected.get().unwrap();
                let mut state = keys.state.lock().unwrap();
                if let Some(labels) = labels {
                    assert!(keys.first.set(()).is_ok(), "duplicate InitConnect");
                    state.first_methods.push(req.method.clone());
                    state.records[index].labels = labels;
                }
                result(state.returning(index, req))
            }
        })
        .await
    }

    /// Activation, status-first restore and supervised wake each require a
    /// dedicated Bootstrap connection followed by fresh Returning admission.
    pub async fn install<T>(&self, action: impl Future<Output = T>) -> (T, HostHandle) {
        let (value, (bootstrap, host)) = tokio::join!(action, async {
            let bootstrap = self.bootstrap().await;
            let host = self.returning().await.unwrap();
            (bootstrap, host)
        });
        bootstrap.close().await;
        (value, host)
    }

    /// Installing the old local status is not admission. Require a lookup
    /// rejection for precisely the previously admitted tuple, not just EOF.
    pub async fn reject_stale(&self, old: SecretBlob, expected: &p::DeviceEnrollmentStatus) {
        let client = self.client();
        let (restored, admission) = tokio::join!(
            client.restore_active_enrollment(Arc::new(Retained(old))),
            self.returning()
        );
        assert_eq!(restored.unwrap(), *expected);
        assert!(admission.is_err());
        let denied = self.state.lock().unwrap().denied.pop().unwrap();
        assert_eq!(denied.session_id, expected.session_id);
        assert_eq!(denied.handle, expected.handle);
        assert_eq!(denied.enrollment_epoch, expected.enrollment_epoch);
        assert!(!client.is_connected().await);
        assert_eq!(
            client.session_status().await.authorization,
            SessionAuthorization::Unknown
        );
        client.close().await;
    }
}
