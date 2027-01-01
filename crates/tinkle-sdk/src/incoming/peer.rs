//! Encrypted loopback peer. One Peer is one enrollment across reconnects.
use crate::{
    client::cloud::empty_foreground_reply, session_review_tests::support, Client, Enrollment,
    Storage, TrustSource,
};
use prost::Message as _;
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use syntra_core::{secure_channel as sc, ErrorCode};
use syntra_net::{AuthenticatorFactory, RecoveryAuthenticatorFactory};
use syntra_runtime::{
    recovery::wire::{
        AuthorizationHook as Hook, PageBudget, Principal, ProviderError as Error, ProviderPage,
        ProviderSnapshot, ProviderStream, RecoveryService, RecoverySource, StoredBatch,
    },
    AuthError, Authenticator, FnHandler, HandlerOutcome, Host,
};
use tinkle_sdk_schema::{
    methods::{
        accountservice as account, boostsservice, connectionservice as conn, contactsservice,
        helpservice, messagesservice as messages, updatesservice as updates, usersservice,
    },
    proto::{self as p, DirectMessageRecoveryBaselineReason as Reason},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

const STREAM: &[u8] = b"tinkle.v1/incoming-text/1";
const WAIT: Duration = Duration::from_secs(10);
const KEY: [u8; 32] = [9; 32];

fn selector(bytes: &[u8]) -> Result<Option<Reason>, Error> {
    if bytes == b"tinkle.v1/incoming-text/1/resume" {
        return Ok(None);
    }
    for (prefix, reason) in [
        (
            b"tinkle.v1/incoming-text/1/initial/".as_slice(),
            Reason::Initial,
        ),
        (b"tinkle.v1/incoming-text/1/gap/".as_slice(), Reason::Gap),
    ] {
        if bytes
            .strip_prefix(prefix)
            .is_some_and(|id| id.len() == 16 && id != [0; 16])
        {
            return Ok(Some(reason));
        }
    }
    Err(Error::Unimplemented)
}

#[derive(Clone, Default)]
pub(crate) struct Trace {
    pub methods: Vec<String>,
    pub selectors: Vec<Vec<u8>>,
    pub offers: Vec<(Reason, usize)>,
    /// (requested predecessor, fixed upper), in fixture journal positions.
    pub pages: Vec<(usize, usize)>,
    pub baseline_confirmed: Vec<usize>,
    pub confirmed: Vec<usize>,
    pub lost: Vec<usize>,
}

#[derive(Default)]
pub(crate) struct Controls {
    pub dialog: Option<p::Message>,
    pub update: Option<p::Message>,
    pub edit: Option<(i64, p::Message)>,
    /// Hold one captured lookup reply without blocking other requests on this socket.
    pub hold_lookup: Option<(p::Message, tokio::sync::oneshot::Receiver<()>)>,
    pub denied: bool,
    pub lookup_denied: bool,
    /// Applies to new connections only.
    pub unsupported: bool,
    pub unsupported_stream: bool,
    pub retention_floor: usize,
    pub lose_next_offer: bool,
    pub expire_attempt: bool,
    /// Commit after capturing the next cut but before returning the offer.
    pub arrival_at_offer: Option<p::Message>,
    pub lose_next_confirm: bool,
    pub baseline_bytes: Option<Vec<u8>>,
    pub send: Option<Arc<dyn Fn(p::SendMessageRequest) -> HandlerOutcome + Send + Sync>>,
}

#[derive(Default)]
struct State {
    controls: Controls,
    trace: Trace,
    cuts: HashMap<Vec<u8>, usize>,
    issued: HashSet<usize>,
    journal: Vec<Vec<u8>>,
    connections: Vec<Weak<Connection>>,
}

struct Shared {
    status: p::DeviceEnrollmentStatus,
    state: Mutex<State>,
    changed: Notify,
}

impl Shared {
    fn principal(&self) -> Principal {
        Principal::new(self.status.session_id.clone())
    }

    fn checkpoint(&self, pos: usize) -> Vec<u8> {
        [self.status.handle.as_ref(), &pos.to_be_bytes()].concat()
    }

    fn position(&self, bytes: &[u8]) -> Result<usize, Error> {
        let suffix = bytes
            .strip_prefix(self.status.handle.as_ref())
            .ok_or(Error::FailedPrecondition)?;
        Ok(usize::from_be_bytes(
            suffix.try_into().map_err(|_| Error::FailedPrecondition)?,
        ))
    }

    fn batch(&self, pos: usize, payload: Vec<u8>) -> StoredBatch {
        StoredBatch {
            predecessor: self.checkpoint(pos - 1),
            result: self.checkpoint(pos),
            payload,
            generation: 1,
        }
    }

    fn connections(&self) -> Vec<Arc<Connection>> {
        self.state
            .lock()
            .unwrap()
            .connections
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|c| !c.host.is_closed())
            .collect()
    }
}

pub(crate) struct Peer {
    addr: SocketAddr,
    shared: Arc<Shared>,
    stop: CancellationToken,
    server: JoinHandle<()>,
    publication: tokio::sync::Mutex<()>,
}

impl Peer {
    pub async fn new() -> Self {
        Self::for_user(42).await
    }

    pub async fn for_user(user_id: i64) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shared = Arc::new(Shared {
            status: p::DeviceEnrollmentStatus {
                operation_id: format!("11111111-1111-4111-8111-{id:012x}"),
                session_id: format!("22222222-2222-4222-8222-{id:012x}"),
                handle: id.to_be_bytes().to_vec().into(),
                enrollment_epoch: 1,
                scope: p::DeviceKeyScope::Account as i32,
                state: p::DeviceEnrollmentState::Active as i32,
                user_id,
                account_auth_epoch: 1,
                expires_at: Some(prost_types::Timestamp {
                    seconds: 4_102_444_800,
                    nanos: 0,
                }),
            },
            state: Mutex::default(),
            changed: Notify::new(),
        });
        let stop = CancellationToken::new();
        let server = tokio::spawn(serve(listener, shared.clone(), stop.clone()));
        Self {
            addr,
            shared,
            stop,
            server,
            publication: Default::default(),
        }
    }

    pub fn status(&self) -> &p::DeviceEnrollmentStatus {
        &self.shared.status
    }

    pub fn config(&self) -> crate::ClientConfig {
        support::config(self.addr)
    }

    pub fn returning(&self) -> TrustSource {
        TrustSource::Returning {
            trust: support::trust(),
            enrollment: Enrollment::from_active_status(KEY, self.status()).unwrap(),
        }
    }

    /// Does not connect or choose a synchronization mode.
    pub async fn client(&self, db: Arc<Storage>) -> Client {
        let client = Client::new_sqlite(self.config(), self.returning(), db);
        client.set_principal_user_id(self.status().user_id).await;
        client
    }

    pub fn configure(&self, change: impl FnOnce(&mut Controls)) {
        change(&mut self.shared.state.lock().unwrap().controls);
    }

    pub fn trace(&self) -> Trace {
        self.shared.state.lock().unwrap().trace.clone()
    }

    pub async fn wait(&self, ready: impl Fn(&Trace) -> bool) -> Trace {
        timeout(WAIT, async {
            loop {
                let changed = self.shared.changed.notified();
                let trace = self.trace();
                if ready(&trace) {
                    return trace;
                }
                changed.await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            let t = self.trace();
            panic!(
                "peer timeout: {} selectors, {} offers, {} pages, {} confirmations",
                t.selectors.len(),
                t.offers.len(),
                t.pages.len(),
                t.confirmed.len()
            )
        })
    }

    pub fn append_raw(&self, payload: Vec<u8>) -> usize {
        let mut s = self.shared.state.lock().unwrap();
        assert!(s.journal.len() < 4096 && payload.len() <= 262_144);
        s.journal.push(payload);
        s.journal.len()
    }

    pub fn append(&self, message: p::Message) -> usize {
        self.append_raw(entry(message))
    }

    pub async fn publish(&self, message: p::Message) -> Result<usize, Error> {
        self.publish_raw(entry(message)).await
    }

    /// Commit first. The entry remains replayable even when live delivery fails.
    pub async fn publish_raw(&self, payload: Vec<u8>) -> Result<usize, Error> {
        let _serial = self.publication.lock().await;
        let pos = self.append_raw(payload.clone());
        let batch = self.shared.batch(pos, payload);
        for c in self.shared.connections() {
            if !c.source.subscribed() {
                continue;
            }
            self.shared.state.lock().unwrap().issued.insert(pos);
            timeout(WAIT, async {
                loop {
                    match c
                        .service
                        .publish(&self.shared.principal(), STREAM, batch.clone())
                    {
                        Err(Error::ResourceExhausted) => tokio::task::yield_now().await,
                        result => return result,
                    }
                }
            })
            .await
            .map_err(|_| Error::DeadlineExceeded)??;
        }
        Ok(pos)
    }

    pub async fn notify(&self, message: p::Message) {
        self.notify_leaf(
            "MessageAdded",
            p::MessageAdded {
                message: Some(message),
            }
            .encode_to_vec(),
        )
        .await;
    }

    pub async fn withdraw(&self, target: Option<p::Target>) {
        self.notify_leaf(
            "ConversationAccessChanged",
            p::ConversationAccessChanged { target }.encode_to_vec(),
        )
        .await;
    }

    async fn notify_leaf(&self, name: &str, value: Vec<u8>) {
        let host = self
            .shared
            .connections()
            .into_iter()
            .find(|c| !c.source.subscribed())
            .expect("interactive connection");
        let any = prost_types::Any {
            type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
            value,
        };
        timeout(WAIT, host.host.notify(any.encode_to_vec()))
            .await
            .unwrap()
            .unwrap();
    }

    pub async fn disconnect_stream(&self) {
        for c in self.shared.connections() {
            if c.source.subscribed() {
                c.host.close().await;
            }
        }
    }

    pub async fn close(mut self) {
        self.stop.cancel();
        timeout(WAIT, &mut self.server).await.unwrap().unwrap();
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn added(message: p::Message) -> p::Update {
    p::Update {
        change: Some(p::update::Change::MessageAdded(p::MessageAdded {
            message: Some(message),
        })),
    }
}

fn entry(message: p::Message) -> Vec<u8> {
    p::DirectMessageRecoveryEntry {
        entry: Some(p::direct_message_recovery_entry::Entry::IncomingUpdate(
            added(message),
        )),
    }
    .encode_to_vec()
}

// One source per connection: selector and authorization callbacks cannot bleed
// across concurrent subscriptions on different Returning siblings.
#[derive(Default)]
struct Channel {
    initialized: bool,
    keep_alive_init: bool,
    selector: Option<Vec<u8>>,
    hook: Option<Hook>,
}

struct Source {
    shared: Arc<Shared>,
    channel: Mutex<Channel>,
}

impl Source {
    fn subscribed(&self) -> bool {
        self.channel.lock().unwrap().selector.is_some()
    }

    fn check(&self, principal: &Principal) -> Result<(), Error> {
        if principal != &self.shared.principal()
            || self.shared.state.lock().unwrap().controls.denied
        {
            return Err(Error::PermissionDenied);
        }
        Ok(())
    }
}

impl RecoverySource for Source {
    fn authorize(&self, p: &Principal, bytes: &[u8], hook: Hook) -> Result<(), Error> {
        self.check(p)?;
        if self
            .shared
            .state
            .lock()
            .unwrap()
            .controls
            .unsupported_stream
        {
            return Err(Error::Unimplemented);
        }
        selector(bytes)?;
        let mut channel = self.channel.lock().unwrap();
        if !channel.keep_alive_init {
            return Err(Error::FailedPrecondition);
        }
        channel.hook = Some(hook);
        Ok(())
    }

    fn capture(&self, p: &Principal, bytes: &[u8]) -> Result<ProviderStream, Error> {
        self.check(p)?;
        let reason = selector(bytes)?;
        let mut channel = self.channel.lock().unwrap();
        let mut s = self.shared.state.lock().unwrap();
        let head = s.journal.len();
        let cut = if reason.is_some() {
            if s.controls.expire_attempt && s.cuts.contains_key(bytes) {
                return Err(Error::FailedPrecondition);
            }
            if s.cuts.len() >= 256 && !s.cuts.contains_key(bytes) {
                return Err(Error::ResourceExhausted);
            }
            *s.cuts.entry(bytes.to_vec()).or_insert(head)
        } else {
            head
        };
        channel.selector = Some(bytes.to_vec());
        s.trace.selectors.push(bytes.to_vec());
        self.shared.changed.notify_waiters();
        ProviderStream::new(STREAM.to_vec(), 1, self.shared.checkpoint(cut))
    }

    fn current_generation(&self, p: &Principal, identity: &[u8]) -> Result<u64, Error> {
        self.check(p)?;
        (identity == STREAM)
            .then_some(1)
            .ok_or(Error::FailedPrecondition)
    }

    fn validate_issued(
        &self,
        p: &Principal,
        stream: &ProviderStream,
        cp: &[u8],
    ) -> Result<(), Error> {
        if self.current_generation(p, stream.identity())? != stream.generation() {
            return Err(Error::FailedPrecondition);
        }
        let pos = self.shared.position(cp)?;
        let hook = self.channel.lock().unwrap().hook;
        let mut s = self.shared.state.lock().unwrap();
        if !s.issued.contains(&pos) {
            return Err(Error::FailedPrecondition);
        }
        // The host checks authorization twice, but validates the offered
        // checkpoint only once, after matching it against its delivery queue.
        if let Some(hook @ (Hook::Confirm | Hook::SnapshotConfirm)) = hook {
            let lost = std::mem::take(&mut s.controls.lose_next_confirm);
            if lost {
                s.trace.lost.push(pos);
            } else if hook == Hook::Confirm {
                s.trace.confirmed.push(pos);
            } else {
                s.trace.baseline_confirmed.push(pos);
            }
            self.shared.changed.notify_waiters();
            if lost {
                return Err(Error::Unavailable);
            }
        }
        Ok(())
    }

    fn replay(
        &self,
        p: &Principal,
        stream: &ProviderStream,
        from: &[u8],
        marker: &[u8],
        budget: PageBudget,
    ) -> Result<ProviderPage, Error> {
        self.check(p)?;
        let start = self.shared.position(from)?;
        let upper = self.shared.position(stream.boundary())?;
        let mut s = self.shared.state.lock().unwrap();
        s.trace.pages.push((start, upper));
        self.shared.changed.notify_waiters();
        if start < s.controls.retention_floor {
            return Err(Error::ProviderRetentionMiss);
        }
        if start > upper || upper > s.journal.len() || (!marker.is_empty() && marker != from) {
            return Err(Error::FailedPrecondition);
        }
        let mut remaining = budget.max_entry_total_bytes;
        let mut batches = Vec::new();
        for payload in s.journal[start..upper]
            .iter()
            .take(budget.max_batches.min(2))
        {
            // Include both checkpoints, handle, generation and protobuf overhead.
            let size = payload.len() + 128;
            if size > remaining.min(budget.max_entry_bytes) {
                break;
            }
            remaining -= size;
            batches.push(
                self.shared
                    .batch(start + batches.len() + 1, payload.clone()),
            );
        }
        let end = start + batches.len();
        if start != upper && end == start {
            return Err(Error::ResourceExhausted);
        }
        s.issued.extend(start + 1..=end);
        let result = self.shared.checkpoint(end);
        let next = if end == upper { vec![] } else { result.clone() };
        ProviderPage::new(batches, result, next)
    }

    fn snapshot(&self, p: &Principal, stream: &ProviderStream) -> Result<ProviderSnapshot, Error> {
        self.check(p)?;
        let channel = self.channel.lock().unwrap();
        let key = channel
            .selector
            .as_deref()
            .ok_or(Error::FailedPrecondition)?;
        let reason = selector(key)?.ok_or(Error::FailedPrecondition)?;
        let cut = self.shared.position(stream.boundary())?;
        let mut s = self.shared.state.lock().unwrap();
        if s.cuts.get(key) != Some(&cut) || cut < s.controls.retention_floor {
            return Err(Error::ProviderRetentionMiss);
        }
        s.trace.offers.push((reason, cut));
        s.issued.insert(cut);
        if let Some(body) = s.controls.arrival_at_offer.take() {
            s.journal.push(entry(body));
        }
        self.shared.changed.notify_waiters();
        if std::mem::take(&mut s.controls.lose_next_offer) {
            return Err(Error::Unavailable);
        }
        ProviderSnapshot::new(key.to_vec(), stream.boundary().to_vec(), 1, 256)
    }

    fn snapshot_page(
        &self,
        p: &Principal,
        stream: &ProviderStream,
        snapshot: &ProviderSnapshot,
        index: u32,
    ) -> Result<Vec<u8>, Error> {
        self.check(p)?;
        if index != 0 || stream.boundary() != snapshot.boundary() {
            return Err(Error::FailedPrecondition);
        }
        let reason = selector(snapshot.key())?.ok_or(Error::FailedPrecondition)?;
        let s = self.shared.state.lock().unwrap();
        Ok(s.controls.baseline_bytes.clone().unwrap_or_else(|| {
            p::DirectMessageRecoveryBaseline {
                reason: reason as i32,
            }
            .encode_to_vec()
        }))
    }
}

struct Connection {
    source: Arc<Source>,
    service: Arc<RecoveryService>,
    host: Arc<Host>,
}

struct Keys([u8; 8]);

impl sc::KeyStore for Keys {
    fn lookup(&self, ctx: &sc::Context) -> Result<sc::Secret32, sc::Error> {
        if ctx.mode == sc::Mode::Returning && ctx.handle == self.0 && ctx.epoch == 1 {
            Ok(sc::Secret32::new(KEY))
        } else {
            Err(sc::Error::Authentication)
        }
    }
}

struct Bound(Principal);

impl Authenticator for Bound {
    fn authenticate(&self, credential: &[u8]) -> Result<Principal, AuthError> {
        if credential.is_empty() {
            Ok(self.0.clone())
        } else {
            Err(AuthError::unauthenticated())
        }
    }
}

async fn serve(listener: TcpListener, shared: Arc<Shared>, stop: CancellationToken) {
    let mut workers = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            result = workers.join_next(), if !workers.is_empty() => result.unwrap().unwrap(),
            accepted = listener.accept() => {
                workers.spawn(accept(accepted.unwrap().0, shared.clone(), stop.clone()));
            }
        }
    }
    while let Some(result) = workers.join_next().await {
        result.unwrap();
    }
}

async fn accept(socket: TcpStream, shared: Arc<Shared>, stop: CancellationToken) {
    let mut security = support::server_security();
    security.mode = sc::Mode::Returning;
    let handle: [u8; 8] = shared.status.handle.as_ref().try_into().unwrap();
    security.store = Some(Arc::new(Keys(handle)));
    let principal = shared.principal();
    let factory = move |id: &sc::VerifiedIdentity| -> Result<Arc<dyn Authenticator>, AuthError> {
        let ctx = id.context();
        if ctx.handle != handle || ctx.epoch != 1 || ctx.mode != sc::Mode::Returning {
            return Err(AuthError::unauthenticated());
        }
        Ok(Arc::new(Bound(principal.clone())))
    };
    let source = Arc::new(Source {
        shared: shared.clone(),
        channel: Mutex::default(),
    });
    let service = RecoveryService::new(source.clone(), Default::default()).unwrap();
    let factory: Arc<dyn AuthenticatorFactory> =
        if shared.state.lock().unwrap().controls.unsupported {
            Arc::new(factory)
        } else {
            Arc::new(RecoveryAuthenticatorFactory::new(factory, service.clone()))
        };
    let (registered, ready) = tokio::sync::watch::channel(false);
    let rpc = source.clone();
    let handler = Arc::new(FnHandler(move |method: String, payload: Vec<u8>, _| {
        let rpc = rpc.clone();
        let mut ready = ready.clone();
        async move {
            if ready.wait_for(|v| *v).await.is_err() {
                return HandlerOutcome::error(ErrorCode::Unavailable, "closed");
            }
            let lookup = method == messages::GET_MESSAGES;
            let reply = rpc.rpc(method, payload);
            if lookup {
                let hold = rpc.shared.state.lock().unwrap().controls.hold_lookup.take();
                if let Some((_, release)) = hold {
                    let _ = release.await;
                }
            }
            reply
        }
    }));
    let accepting = syntra_net::tcp::accept_stream(
        socket,
        &security,
        factory,
        handler,
        Default::default(),
        Default::default(),
    );
    let handle = tokio::select! {
        _ = stop.cancelled() => return,
        result = accepting => match result {
            Ok(handle) => handle,
            Err(_) => return, // A cancelled sibling may leave during the handshake.
        }
    };
    let connection = Arc::new(Connection {
        source,
        service,
        host: handle.host.clone(),
    });
    {
        let mut s = shared.state.lock().unwrap();
        s.connections.retain(|c| c.strong_count() > 0);
        s.connections.push(Arc::downgrade(&connection));
    }
    registered.send_replace(true);
    let mut closed = handle.host.subscribe_close();
    tokio::select! {
        _ = stop.cancelled() => (),
        _ = closed.wait_for(|closed| *closed) => (),
    }
    handle.close().await;
}

impl Source {
    fn rpc(&self, method: String, payload: Vec<u8>) -> HandlerOutcome {
        let wrapped = method == conn::INIT_CONNECT;
        let (method, bytes) = if wrapped {
            let init = p::InitConnectRequest::decode(payload.as_slice()).unwrap();
            if init.client.is_none() {
                return HandlerOutcome::error(ErrorCode::InvalidArgument, "client metadata");
            }
            (init.method, init.payload.to_vec())
        } else {
            (method, payload)
        };
        let mut channel = self.channel.lock().unwrap();
        if wrapped == channel.initialized {
            return HandlerOutcome::error(ErrorCode::FailedPrecondition, "initialization");
        }
        let mut s = self.shared.state.lock().unwrap();
        s.trace.methods.push(method.clone());
        self.shared.changed.notify_waiters();
        if method == messages::GET_MESSAGES && s.controls.lookup_denied {
            return HandlerOutcome::error(ErrorCode::PermissionDenied, "not readable");
        }
        if method == messages::SEND_MESSAGE {
            let send = s.controls.send.clone().expect("unexpected send");
            drop(s);
            drop(channel);
            return send(p::SendMessageRequest::decode(bytes.as_slice()).unwrap());
        }
        let reply = if method == conn::KEEP_ALIVE {
            let sequence = p::KeepAliveRequest::decode(bytes.as_slice())
                .unwrap()
                .sequence;
            channel.keep_alive_init |= wrapped && sequence == 1;
            p::KeepAliveResponse { sequence }.encode_to_vec()
        } else if let Some(reply) = s.controls.answer(&self.shared.status, &method, &bytes) {
            reply
        } else {
            return HandlerOutcome::error(ErrorCode::Unimplemented, "fixture method");
        };
        channel.initialized = true;
        HandlerOutcome::Payload(if wrapped {
            p::InitConnectResponse {
                payload: reply.into(),
            }
            .encode_to_vec()
        } else {
            reply
        })
    }
}

impl Controls {
    fn answer(
        &self,
        status: &p::DeviceEnrollmentStatus,
        method: &str,
        bytes: &[u8],
    ) -> Option<Vec<u8>> {
        if let Some(reply) = empty_foreground_reply(method, bytes) {
            return Some(reply);
        }
        let state = |token: &'static [u8]| p::UpdateState {
            checkpoint: token.into(),
        };
        Some(match method {
            updates::GET_UPDATE_STATE => p::GetUpdateStateResponse {
                state: Some(state(b"cut")),
            }
            .encode_to_vec(),
            updates::LIST_UPDATES => {
                use p::list_updates_response::Result::{CaughtUp, Complete};
                let after = p::ListUpdatesRequest::decode(bytes)
                    .unwrap()
                    .after_checkpoint;
                let result = match (&self.update, after.as_ref()) {
                    (Some(body), b"cut") => Complete(p::UpdateBatch {
                        updates: vec![added(body.clone())],
                        next_state: Some(state(b"next")),
                    }),
                    (_, b"cut" | b"next") => CaughtUp(p::UpdateState { checkpoint: after }),
                    _ => return None,
                };
                p::ListUpdatesResponse {
                    result: Some(result),
                }
                .encode_to_vec()
            }
            messages::GET_DIALOGS => p::GetDialogsResponse {
                dialogs: self
                    .dialog
                    .iter()
                    .map(|m| p::Dialog {
                        target: m.target,
                        top_message: m.message_id,
                        unread_count: 1,
                        read_outbox_max_id: matches!(
                            m.target.and_then(|t| t.kind),
                            Some(p::target::Kind::UserId(_))
                        )
                        .then_some(0),
                        ..Default::default()
                    })
                    .collect(),
                messages: self.dialog.iter().cloned().collect(),
                ..Default::default()
            }
            .encode_to_vec(),
            messages::GET_HISTORY => {
                let r = p::GetHistoryRequest::decode(bytes).unwrap();
                p::GetHistoryResponse {
                    messages: self
                        .dialog
                        .iter()
                        .filter(|m| r.target == m.target && r.offset_id.is_none())
                        .cloned()
                        .collect(),
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            messages::GET_MESSAGES => {
                let r = p::GetMessagesRequest::decode(bytes).unwrap();
                p::GetMessagesResponse {
                    messages: self
                        .hold_lookup
                        .as_ref()
                        .map(|(body, _)| body)
                        .or(self.dialog.as_ref())
                        .into_iter()
                        .filter(|m| r.target == m.target && r.message_ids.contains(&m.message_id))
                        .cloned()
                        .collect(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            messages::LIST_MESSAGE_CHANGES => {
                let r = p::ListMessageChangesRequest::decode(bytes).unwrap();
                let mut page = p::ListMessageChangesResponse {
                    last_accept_seq: r.after_accept_seq,
                    more_available: Some(false),
                    ..Default::default()
                };
                if let Some((seq, m)) = self
                    .edit
                    .as_ref()
                    .filter(|(seq, m)| *seq > r.after_accept_seq && m.target == r.target)
                {
                    page.changes.push(p::TargetChange {
                        accept_seq: *seq,
                        message_id: m.message_id,
                        kind: p::TargetChangeKind::Edited as i32,
                        message_revision: m.body_revision,
                        message: Some(m.clone()),
                        ..Default::default()
                    });
                    page.last_accept_seq = *seq;
                }
                page.encode_to_vec()
            }
            messages::GET_RECENT_REACTIONS
            | messages::GET_UNREAD_MENTIONS
            | contactsservice::GET_CONTACTS
            | contactsservice::GET_SAVED
            | contactsservice::GET_BLOCKED => vec![],
            account::GET_SESSIONS => p::GetSessionsResponse {
                sessions: vec![p::Session {
                    id: status.session_id.clone(),
                    current: true,
                    active_date: 1,
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            account::GET_CONTENT_SETTINGS => p::GetContentSettingsResponse {
                settings: Some(Default::default()),
            }
            .encode_to_vec(),
            usersservice::GET_USERS => p::GetUsersResponse {
                users: p::GetUsersRequest::decode(bytes)
                    .unwrap()
                    .users
                    .into_iter()
                    .map(|u| p::User {
                        user_type: Some(p::user::UserType::Data(p::user::UserData {
                            id: u.user_id,
                            name: Some("Peer".into()),
                            ..Default::default()
                        })),
                    })
                    .collect(),
            }
            .encode_to_vec(),
            usersservice::GET_USER_COMPLETE => {
                let id = p::GetUserCompleteRequest::decode(bytes).unwrap().user_id;
                let owner = id == 0 || id == status.user_id;
                p::GetUserCompleteResponse {
                    id: if owner { status.user_id } else { id },
                    name: Some("Peer".into()),
                    phone_number: owner.then(|| "+12025550148".into()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            helpservice::GET_CONFIG => p::GetConfigResponse {
                expires: 300,
                ..Default::default()
            }
            .encode_to_vec(),
            helpservice::GET_APP_CONFIG => p::GetAppConfigResponse {
                hash: 1,
                config: Some(Default::default()),
            }
            .encode_to_vec(),
            boostsservice::GET_BOOST_CONFIGURATION => p::GetBoostConfigurationResponse {
                extra_shared_pins: 2,
            }
            .encode_to_vec(),
            _ => return None,
        })
    }
}

#[tokio::test]
async fn provider_binds_attempts_and_checkpoints_to_one_consumer() {
    let peer = Peer::new().await;
    let source = Source {
        shared: peer.shared.clone(),
        channel: Mutex::default(),
    };
    let owner = peer.shared.principal();
    let initial = b"tinkle.v1/incoming-text/1/initial/";
    for invalid in [vec![0; 16], vec![1; 15], vec![1; 17]] {
        assert_eq!(
            selector(&[initial.as_slice(), &invalid].concat()),
            Err(Error::Unimplemented)
        );
    }
    let attempt = |prefix: &[u8]| [prefix, &[1; 16]].concat();
    let setup = attempt(initial);
    let first = source.capture(&owner, &setup).unwrap();
    let page = source.snapshot(&owner, &first).unwrap();
    let cp = page.boundary();
    peer.append_raw(vec![0x12, 0]); // advance
    let retry = source.capture(&owner, &setup).unwrap();
    assert_eq!(source.snapshot(&owner, &retry).unwrap().boundary(), cp);
    let gap = source
        .capture(&owner, &attempt(b"tinkle.v1/incoming-text/1/gap/"))
        .unwrap();
    assert_ne!(gap.boundary(), cp);
    let resume = source
        .capture(&owner, b"tinkle.v1/incoming-text/1/resume")
        .unwrap();
    assert_eq!(resume.boundary(), gap.boundary());
    source.validate_issued(&owner, &resume, cp).unwrap();
    assert_eq!(
        source.validate_issued(&Principal::new("other"), &resume, cp),
        Err(Error::PermissionDenied)
    );
    peer.configure(|c| c.retention_floor = 1);
    source.validate_issued(&owner, &resume, cp).unwrap();
    let budget = PageBudget {
        max_batches: 1,
        max_entry_bytes: 1024,
        max_entry_total_bytes: 1024,
    };
    assert_eq!(
        source.replay(&owner, &resume, cp, &[], budget).unwrap_err(),
        Error::ProviderRetentionMiss
    );
    peer.close().await;
}
