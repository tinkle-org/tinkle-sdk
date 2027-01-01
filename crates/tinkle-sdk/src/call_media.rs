//! A single native peer may consume the relay configuration of an admitted endpoint.
//! Claiming it neither joins a call nor authorizes camera, microphone or screen capture.
use crate::{
    call_updates::{Scope as Interest, Watch},
    sending::Scope,
    CancelToken, Client, TinkleError,
};
use std::{
    sync::{atomic::Ordering, Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tinkle_sdk_schema::proto::{call_connection::IceServer, call_reference::Kind};
use tokio::time::Instant;

fn unavailable() -> TinkleError {
    TinkleError::Sync("call media unavailable".into())
}

/// Private input for a relay-only native peer. Never persist or log this value.
pub struct PeerConfiguration {
    pub generation: u64,
    pub video: bool,
    pub relays: Vec<PeerRelay>,
}

pub struct PeerRelay {
    pub urls: Vec<String>,
    pub username: String,
    pub credential: String,
    pub expires_at_millis: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MediaCall {
    Direct { id: i64 },
    Group { id: i64 },
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Notice {
    Status = 1,
    Signals = 2,
    Roster = 4,
    Presentations = 8,
}

/// Coalesced demand for the native effect owner. It carries no connection facts.
pub struct CallEffectChange {
    pub status: bool,
    pub signals: bool,
    pub roster: bool,
    pub presentations: bool,
}

#[derive(Default)]
pub(crate) struct Pending {
    flags: std::sync::atomic::AtomicU8,
    changed: tokio::sync::Notify,
}

impl Pending {
    pub(crate) fn wake(&self, notice: Notice) {
        self.flags.fetch_or(notice as u8, Ordering::Release);
        self.changed.notify_one();
    }

    async fn take(&self) -> CallEffectChange {
        loop {
            let flags = self.flags.swap(0, Ordering::AcqRel);
            if flags != 0 {
                return CallEffectChange {
                    status: flags & Notice::Status as u8 != 0,
                    signals: flags & Notice::Signals as u8 != 0,
                    roster: flags & Notice::Roster as u8 != 0,
                    presentations: flags & Notice::Presentations as u8 != 0,
                };
            }
            self.changed.notified().await;
        }
    }
}

pub struct CallEffectSubscription {
    client: Client,
    owner: i64,
    pending: Arc<Pending>,
    watch: Watch,
    replaced: tokio::sync::watch::Receiver<()>,
    stop: CancelToken,
    reader: tokio::sync::Mutex<()>,
}

impl Client {
    /// Only a selected endpoint may listen. Opening or reading the call list
    /// does not create this subscription or cause a private connection lookup.
    pub async fn subscribe_call_effects(
        &self,
        owner: i64,
        call: MediaCall,
    ) -> Result<CallEffectSubscription, TinkleError> {
        let client = self.own_dialog_scope(owner).await?;
        let replaced = client.read_scope_closed.subscribe();
        let generation = client.bound_transfer_generation().ok_or_else(unavailable)?;
        let key = match call {
            MediaCall::Direct { id } if id > 0 => Kind::CallId(id),
            MediaCall::Group { id } if id > 0 => Kind::GroupCallId(id),
            _ => return Err(unavailable()),
        };
        let pending = Arc::new(Pending::default());
        let watch = generation
            .call_visibility
            .watch(Interest::Native(key, pending.clone()));
        let selected = match call {
            MediaCall::Direct { id } => {
                client.direct_commands(owner).await?.selected().await? == Some(id)
            }
            MediaCall::Group { id } => {
                client.group_membership(owner).await?.selected().await? == Some(id)
            }
        };
        if !selected || replaced.has_changed().unwrap_or(true) {
            return Err(unavailable());
        }
        watch.check()?;
        client.check_read_owner(owner)?;
        Ok(CallEffectSubscription {
            client: client.background_clone(),
            owner,
            pending,
            watch,
            replaced,
            stop: CancelToken::new(),
            reader: Default::default(),
        })
    }
}

impl CallEffectSubscription {
    pub fn stop(&self) {
        self.stop.cancel();
    }

    pub async fn next(&self) -> Result<Option<CallEffectChange>, TinkleError> {
        let _guard = self.reader.try_lock().map_err(|_| unavailable())?;
        let socket = self
            .client
            .bound_transfer_generation()
            .ok_or_else(unavailable)?;
        let gone = self.client.owner_gone();
        let mut replaced = self.replaced.clone();
        let change = tokio::select! {
            biased;
            _ = self.stop.cancelled() => return Ok(None),
            _ = socket.closed.cancelled() => return Ok(None),
            _ = gone.cancelled() => return Ok(None),
            _ = self.watch.revoked() => return Ok(None),
            _ = replaced.changed() => return Ok(None),
            next = self.pending.take() => next,
        };
        self.watch.check()?;
        self.client.check_read_owner(self.owner)?;
        if self.stop.is_cancelled()
            || socket.closed.is_cancelled()
            || replaced.has_changed().unwrap_or(true)
        {
            return Ok(None);
        }
        Ok(Some(change))
    }
}

pub(crate) enum Endpoint {
    Direct(u64),
    Group(i64, Watch),
}

/// Owned by the installed lane, not by the platform waiter.
pub(crate) struct PeerOwner(pub(crate) Arc<CallMediaTicket>);

impl Drop for PeerOwner {
    fn drop(&mut self) {
        self.0.revoke();
    }
}

/// A native authorization for exactly one peer, never an application identifier.
pub struct CallMediaTicket {
    client: Client,
    store: Arc<Scope>,
    owner: i64,
    call: Kind,
    endpoint: Endpoint,
    scope: Watch,
    replaced: tokio::sync::watch::Receiver<()>,
    stop: CancelToken,
    handoff: Instant,
    expires: Instant,
    expires_at: SystemTime,
    input: Mutex<Option<PeerConfiguration>>,
}

impl PeerOwner {
    pub(crate) fn issue(
        client: &Client,
        store: Arc<Scope>,
        owner: i64,
        endpoint: Endpoint,
        call: Kind,
        generation: u64,
        media: (bool, &[IceServer]),
    ) -> Result<Self, TinkleError> {
        let (video, servers) = media;
        let socket = client.bound_transfer_generation().ok_or_else(unavailable)?;
        let incarnation = match (&endpoint, call) {
            (Endpoint::Direct(id), Kind::CallId(_)) => *id,
            (Endpoint::Group(id, _), Kind::GroupCallId(_)) => *id as u64,
            _ => return Err(unavailable()),
        };
        let scope = socket
            .call_visibility
            .watch(Interest::Media(call, generation, incarnation));
        scope.check()?;
        let relays = servers
            .iter()
            .map(|row| {
                let expires_at_millis = crate::direct_calls::control::timestamp_ms(
                    row.expires_at.ok_or_else(unavailable)?,
                )?;
                Ok(PeerRelay {
                    urls: row.urls.clone(),
                    username: row.username.clone(),
                    credential: row.credential.clone(),
                    expires_at_millis,
                })
            })
            .collect::<Result<Vec<_>, TinkleError>>()?;
        let deadline = relays
            .iter()
            .map(|r| r.expires_at_millis)
            .min()
            .ok_or_else(unavailable)?;
        let expires_at = UNIX_EPOCH
            .checked_add(Duration::from_millis(deadline as u64))
            .ok_or_else(unavailable)?;
        let now = Instant::now();
        let remaining = expires_at
            .duration_since(SystemTime::now())
            .map_err(|_| unavailable())?;
        let expires = now.checked_add(remaining).ok_or_else(unavailable)?;
        Ok(Self(Arc::new(CallMediaTicket {
            client: client.background_clone(),
            store,
            owner,
            call,
            endpoint,
            scope,
            replaced: client.read_scope_closed.subscribe(),
            stop: CancelToken::new(),
            handoff: (now + Duration::from_secs(60)).min(expires),
            expires,
            expires_at,
            input: Mutex::new(Some(PeerConfiguration {
                generation,
                video,
                relays,
            })),
        })))
    }
}

impl CallMediaTicket {
    fn valid(&self) -> bool {
        let Some(socket) = self.client.bound_transfer_generation() else {
            return false;
        };
        if self.stop.is_cancelled()
            || socket.closed.is_cancelled()
            || self.client.owner_gone().is_cancelled()
            || self.replaced.has_changed().unwrap_or(true)
            || self.scope.check().is_err()
            || self.store.check().is_err()
            || self.client.check_owner_read(Some(self.owner)).is_err()
            || Instant::now() >= self.expires
            || SystemTime::now() >= self.expires_at
        {
            return false;
        }
        match &self.endpoint {
            Endpoint::Direct(key) => socket.direct_peer.load(Ordering::Acquire) == *key,
            Endpoint::Group(key, active) => {
                active.check().is_ok() && socket.group_endpoint.load(Ordering::Acquire) == *key
            }
        }
    }

    /// Claim on the exact client and call whose endpoint produced the ticket.
    /// A foreign attempt cannot consume the original host's opportunity.
    pub fn claim(
        &self,
        client: &Client,
        owner: i64,
        call: MediaCall,
    ) -> Result<PeerConfiguration, TinkleError> {
        let call = match call {
            MediaCall::Direct { id } => Kind::CallId(id),
            MediaCall::Group { id } => Kind::GroupCallId(id),
        };
        let source = client.session_generation()?;
        if owner != self.owner
            || call != self.call
            || Instant::now() >= self.handoff
            || !self
                .client
                .bound_transfer_generation()
                .is_some_and(|g| Arc::ptr_eq(&source, g))
            || !self.valid()
        {
            return Err(unavailable());
        }
        let grant = self
            .input
            .lock()
            .map_err(|_| unavailable())?
            .take()
            .ok_or_else(unavailable)?;
        if !self.valid() || Instant::now() >= self.handoff {
            return Err(unavailable());
        }
        Ok(grant)
    }

    /// Check immediately before publishing an effect and after a suspended permission prompt.
    pub fn current(&self) -> bool {
        self.input.lock().is_ok_and(|slot| slot.is_none()) && self.valid()
    }

    pub fn revoke(&self) {
        self.stop.cancel();
        self.input.lock().unwrap_or_else(|e| e.into_inner()).take();
    }

    /// No polling or JS event is required to stop the native owner.
    pub async fn revoked(&self) {
        if self.current() {
            if let Some(socket) = self.client.bound_transfer_generation() {
                let mut replaced = self.replaced.clone();
                let gone = self.client.owner_gone();
                let membership = async {
                    match &self.endpoint {
                        Endpoint::Group(_, watch) => watch.revoked().await,
                        Endpoint::Direct(_) => std::future::pending().await,
                    }
                };
                tokio::select! {
                    _ = self.stop.cancelled() => {},
                    _ = socket.closed.cancelled() => {},
                    _ = gone.cancelled() => {},
                    _ = self.scope.revoked() => {},
                    _ = membership => {},
                    _ = replaced.changed() => {},
                    _ = tokio::time::sleep_until(self.expires) => {},
                }
            }
        }
        self.revoke();
    }
}
