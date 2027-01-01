//! Incoming text DMs are an independently negotiated stream, not a source of
//! journal positions or proof that the account scan has completed.
use super::{
    cloud::SyncScope, CancelToken, Client, Initiator, LiveGeneration, Ordering, SyncManager,
    TinkleError, TrustSource,
};
use crate::{cache_read::closed, Storage};
use sha2::{Digest, Sha256};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tinkle_sdk_storage::{
    incoming::{Consumer, Inbox, Phase},
    StorageError,
};
use tokio::{
    sync::{watch, Mutex},
    time::sleep,
};
use wire::{Binding, Failure, Recipient, Stream};

#[path = "incoming/lane.rs"]
mod lane;
pub(super) use lane::Lane;
#[cfg(test)]
#[path = "incoming/peer.rs"]
pub(crate) mod peer;
#[cfg(test)]
#[path = "incoming/tests.rs"]
mod tests;
#[path = "incoming/wire.rs"]
pub(crate) mod wire;

/// A trusted host may assert first use only for a genuinely new consumer.
/// Always resume after a restart, including when local progress was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectMessageStart {
    NewConsumer,
    Resume,
}

/// Describes only the negotiated incoming text stream. Read committed bodies
/// through the normal chat queries and observe their revisions separately.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DirectMessageRecoveryState {
    #[default]
    Unavailable,
    Connecting,
    CatchingUp,
    Ready,
    /// The server cannot cover an interval, or the installation lost its position.
    Gap,
    Failed,
}

use DirectMessageRecoveryState as State;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirectMessageRecoveryStatus {
    pub state: DirectMessageRecoveryState,
    /// Local decision identity, only present for `Gap`. Not a checkpoint.
    pub gap_id: Option<i64>,
}

type Status = DirectMessageRecoveryStatus;

#[derive(Default)]
pub(super) struct Controller {
    // A cache wipe or stop cannot turn a known enrollment back into first use.
    activation: Arc<Mutex<Option<String>>>,
    active: watch::Sender<Option<Arc<Registration>>>,
}

impl Controller {
    pub(super) fn stop(&self) {
        self.active.send_replace(None);
    }
}

struct Registration {
    owner: i64,
    cache: u64,
    epoch: u64,
    // A foreground interval can end without replacing this enrollment.
    // A reinstallation, even for the same user, requires a new opt-in.
    enrollment: Weak<crate::authorization::SecretCell>,
    expires: Option<prost_types::Timestamp>,
    scope: Vec<u8>,
    inbox: Inbox,
    status: watch::Sender<(Weak<LiveGeneration>, Status)>,
}

impl Registration {
    fn matches(&self, client: &Client, owner: i64, cache: u64) -> bool {
        let Ok(source) = client.trust_source.try_read() else {
            return false;
        };
        let TrustSource::Returning { enrollment, .. } = &*source else {
            return false;
        };
        self.owner == owner
            && self.cache == cache
            && client
                .transfer_application_fence()
                .is_ok_and(|(epoch, _)| epoch == self.epoch)
            && self
                .enrollment
                .ptr_eq(&Arc::downgrade(&enrollment.secret()))
            && crate::enrollment::unexpired(self.expires)
    }

    fn publish(&self, generation: &Arc<LiveGeneration>, state: State, gap_id: Option<i64>) {
        self.status
            .send_replace((Arc::downgrade(generation), Status { state, gap_id }));
    }

    fn status(&self, client: &Client) -> Status {
        let (generation, status) = self.status.borrow().clone();
        if generation
            .upgrade()
            .is_some_and(|g| client.session_state.active_on(&g))
            && !client.retirement.has_pending_loss()
            && !client.is_locally_suspended()
        {
            status
        } else {
            Status::default()
        }
    }
}

impl Client {
    /// Opt the admitted installation into recovery alongside its running
    /// foreground scan. Only the status subscription reports readiness.
    pub async fn start_direct_message_recovery(
        &self,
        owner: i64,
        start: DirectMessageStart,
    ) -> Result<(), TinkleError> {
        let scope = SyncScope::capture(self, owner)?;
        let mut previous = self.incoming.activation.clone().lock_owned().await;
        let generation = self.session_generation()?;
        let cache = scope.cache().await?;
        let caller = scope.client.for_session_generation(generation.clone());
        caller.check_owner_read(Some(owner))?;
        if !self.foreground_sync_enabled()
            || self
                .sup_state
                .lock()
                .await
                .handle
                .as_ref()
                .is_none_or(|h| h.is_finished())
        {
            return Err(TinkleError::Sync("foreground sync required".into()));
        }
        let installed = self.incoming.active.borrow().clone();
        if let Some(registration) = installed.filter(|r| r.matches(&caller, owner, cache)) {
            let inbox = registration.inbox.clone();
            scope.read(move |db, _| inbox.record(db).map(drop)).await?;
            // Signal only the registration we inspected. A stop during the
            // database read must never reinstall that registration.
            let mut admitted = false;
            self.incoming.active.send_if_modified(|slot| {
                admitted = slot.as_ref().is_some_and(|r| Arc::ptr_eq(r, &registration))
                    && scope.check().is_ok()
                    && caller.check_owner_read(Some(owner)).is_ok();
                admitted
                    && matches!(
                        registration.status(&caller).state,
                        State::Unavailable | State::Failed
                    )
            });
            return admitted.then_some(()).ok_or_else(closed);
        }
        let (session, expires, enrollment) = {
            let source = caller.trust_source.read().await;
            let TrustSource::Returning { trust, enrollment } = &*source else {
                return Err(closed());
            };
            if trust.outbox_namespace() != caller.cloud_namespace
                || !crate::enrollment::unexpired(enrollment.expires_at)
            {
                return Err(closed());
            }
            let id = enrollment.session_id.as_deref().ok_or_else(closed)?;
            (
                format!("{:x}", Sha256::digest(id.as_bytes())),
                enrollment.expires_at,
                Arc::downgrade(&enrollment.secret()),
            )
        };
        let repairs = caller.recipient_deployment().await?;
        let binding = format!("{}:human:{owner}:{session}", caller.cloud_namespace).into_bytes();
        let (epoch, _) = caller.transfer_application_fence()?;
        let first = previous.as_ref() != Some(&session) && start == DirectMessageStart::NewConsumer;
        let check = caller.background_clone();
        let (inbox, phase, _activation) = caller
            .cloud_db(move |db| {
                let inbox = Inbox::claim(
                    db,
                    owner,
                    &check.cloud_namespace,
                    Consumer::Human {
                        session: &session,
                        repairs: &repairs,
                    },
                    cache,
                    first,
                    || check.check_owner_read(Some(owner)).is_ok(),
                )?;
                // Keep the first-use decision serialized with the committed
                // claim, even if the caller stops awaiting this transaction.
                *previous = Some(session);
                let phase = inbox.record(db)?.phase;
                Ok((inbox, phase, previous))
            })
            .await?;
        let registration = Arc::new(Registration {
            owner,
            cache,
            epoch,
            enrollment,
            expires,
            scope: binding,
            inbox,
            status: Default::default(),
        });
        if let Phase::Gap(id) = phase {
            registration.publish(&generation, State::Gap, Some(id));
        } else {
            registration.publish(&generation, State::Connecting, None);
        }
        let supervisor = self.sup_state.lock().await;
        if supervisor.handle.as_ref().is_none_or(|h| h.is_finished()) {
            return Err(closed());
        }
        self.incoming
            .active
            .send_if_modified(|current| {
                if scope.check().is_err() || caller.check_owner_read(Some(owner)).is_err() {
                    return false;
                }
                *current = Some(registration);
                true
            })
            .then_some(())
            .ok_or_else(closed)
    }

    /// Accept only the gap shown for this installation. The result means the
    /// decision is durable, not that missed arrivals have been recovered.
    pub async fn accept_direct_message_gap(
        &self,
        owner: i64,
        gap_id: i64,
    ) -> Result<(), TinkleError> {
        let scope = SyncScope::capture(self, owner)?;
        let _activation = self.incoming.activation.lock().await;
        let cache = scope.cache().await?;
        let registration = self
            .incoming
            .active
            .borrow()
            .clone()
            .filter(|r| r.matches(self, owner, cache))
            .ok_or_else(closed)?;
        let generation = self.session_generation()?;
        let caller = scope.client.for_session_generation(generation.clone());
        caller.check_owner_read(Some(owner))?;
        if gap_id <= 0 || registration.status(&caller).gap_id != Some(gap_id) {
            return Err(TinkleError::Sync("direct message gap changed".into()));
        }
        let current = registration.clone();
        let check = caller.background_clone();
        let changed = self.incoming.active.clone();
        caller
            .cloud_db(move |db| {
                current.inbox.accept_gap(db, gap_id, || {
                    changed
                        .borrow()
                        .as_ref()
                        .is_some_and(|r| Arc::ptr_eq(r, &current))
                        && check.check_owner_read(Some(owner)).is_ok()
                        && crate::enrollment::unexpired(current.expires)
                })?;
                // Keep the wake with the committing writer, even on waiter cancellation.
                changed.send_if_modified(|slot| {
                    if !slot.as_ref().is_some_and(|r| Arc::ptr_eq(r, &current)) {
                        return false;
                    }
                    current.publish(&generation, State::Connecting, None);
                    true
                });
                Ok(())
            })
            .await?;
        scope.check()
    }

    /// Observe the latest state without requesting a connection, a repair or an acknowledgment.
    pub async fn subscribe_direct_message_recovery(
        &self,
        owner: i64,
    ) -> Result<DirectMessageRecoverySubscription, TinkleError> {
        let scope = SyncScope::capture(self, owner)?;
        let cache = scope.cache().await?;
        Ok(DirectMessageRecoverySubscription {
            scope,
            cache,
            last: Mutex::default(),
            stop: CancelToken::new(),
        })
    }

    pub(super) async fn supervise_incoming(&self) {
        let mut selected = self.incoming.active.subscribe();
        loop {
            let active = selected.borrow_and_update().clone();
            let Some(active) = active else {
                let _ = selected.changed().await;
                continue;
            };
            let Some(generation) = self.session_generation().ok().filter(|g| {
                !self.is_locally_suspended()
                    && g.source_revision == self.retirement.revision()
                    && active.matches(self, active.owner, active.cache)
            }) else {
                tokio::select! {
                    _ = selected.changed() => {},
                    _ = sleep(Duration::from_millis(500)) => {},
                }
                continue;
            };
            let caller = self
                .for_application_scope(active.epoch, generation.source_revision)
                .for_session_generation(generation.clone());
            let lane = self
                .live
                .read()
                .await
                .as_ref()
                .filter(|s| Arc::ptr_eq(&s.generation, &generation))
                .map(|s| s.incoming.clone());
            let Some(lane) = lane else { continue };
            let source = self.retirement.source_changed();
            tokio::select! { biased;
                _ = selected.changed() => {},
                _ = generation.closed.cancelled() => {},
                _ = source.cancelled() => {},
                _ = Box::pin(caller.run_incoming(&generation, &active, &lane)) => {},
            }
            lane.shutdown().await;
        }
    }

    async fn run_incoming(&self, g: &Arc<LiveGeneration>, active: &Registration, lane: &Lane) {
        let mut retry = Duration::from_millis(500);
        loop {
            if !crate::enrollment::unexpired(active.expires) || self.session_state.denied() {
                active.publish(g, State::Unavailable, None);
                std::future::pending::<()>().await;
            }
            let failure = match self.incoming_round(g, active, lane).await {
                Ok(()) => return,
                Err(failure) => failure,
            };
            let status = match failure {
                Failure::Unavailable => State::Unavailable,
                Failure::Gap => State::Gap,
                _ => State::Failed,
            };
            if status != State::Gap {
                active.publish(g, status, None);
            }
            lane.shutdown().await;
            if matches!(
                failure,
                Failure::Unavailable | Failure::Denied | Failure::Gap
            ) {
                std::future::pending::<()>().await;
            }
            sleep(retry).await;
            retry = (retry * 2).min(Duration::from_secs(30));
        }
    }

    async fn incoming_round(
        &self,
        g: &Arc<LiveGeneration>,
        active: &Registration,
        lane: &Lane,
    ) -> Result<(), Failure> {
        let db = self.sqlite_storage().ok_or(Failure::Storage)?;
        self.check_owner_read(Some(active.owner))
            .map_err(|_| Failure::Retry)?;
        // An outstanding decision needs no network reader or message
        // admission. In particular, a concurrent scan cannot hide the gap.
        let inbox = active.inbox.clone();
        let phase = self
            .cloud_db(move |db| Ok(inbox.record(db)?.phase))
            .await
            .map_err(|_| Failure::Storage)?;
        if let Phase::Gap(id) = phase {
            active.publish(g, State::Gap, Some(id));
            return Err(Failure::Gap);
        }
        let manager = self.live_mgr().await.map_err(|_| Failure::Retry)?;
        let (_, proof) = self
            .live_message_scope(Some(active.owner))
            .await
            .map_err(|_| Failure::Storage)?
            .filter(|(_, proof)| proof.incarnation() == active.cache)
            .ok_or(Failure::Storage)?;
        let binding = Arc::new(Binding {
            db: wire::Database::Human(db),
            inbox: active.inbox.clone(),
            owner: active.owner,
            scope: active.scope.clone(),
            recipient: Recipient::Human {
                client: Box::new(self.background_clone()),
                proof,
                manager,
                expires: active.expires,
            },
        });
        active.publish(g, State::Connecting, None);
        let conn = lane.open(self, active.owner).await?;
        active.publish(g, State::CatchingUp, None);
        let run = async {
            let mut stream = Stream::open(conn.clone(), binding.clone()).await?;
            self.check_owner_read(Some(active.owner))
                .map_err(|_| Failure::Retry)?;
            active.publish(g, State::Ready, None);
            loop {
                stream.receive().await?;
            }
        };
        let result = tokio::select! { biased;
            failure = lane::heartbeat(self, active, conn.clone()) => Err(failure),
            result = Box::pin(run) => result,
        };
        if result == Err(Failure::Gap) {
            let id = binding.gap().await?;
            active.publish(g, State::Gap, Some(id));
        }
        result
    }
}

/// One independent, latest-value observer. A detached observer never stops recovery.
pub struct DirectMessageRecoverySubscription {
    scope: SyncScope,
    cache: u64,
    last: Mutex<Option<Status>>,
    stop: CancelToken,
}

impl DirectMessageRecoverySubscription {
    pub fn stop(&self) {
        self.stop.cancel();
    }

    pub async fn next(&self) -> Result<Option<DirectMessageRecoveryStatus>, TinkleError> {
        let mut close = self.scope.close.clone();
        let gone = self.scope.client.owner_gone();
        let revoked = self.scope.authority.revoked();
        let changed = self.scope.client.retirement.source_changed();
        let result = tokio::select! { biased;
            _ = self.stop.cancelled() => return Ok(None),
            _ = gone.cancelled() => return Ok(None),
            _ = revoked.cancelled() => return Ok(None),
            _ = changed.cancelled() => return Ok(None),
            _ = close.changed() => return Ok(None),
            r = self.pull() => r,
        };
        match result {
            Err(TinkleError::SignedOut | TinkleError::Sync(_)) => {
                self.stop();
                Ok(None)
            }
            r => r.map(Some),
        }
    }

    async fn pull(&self) -> Result<Status, TinkleError> {
        let mut last = self.last.try_lock().map_err(|_| {
            TinkleError::Subscription("recovery status pull already pending".into())
        })?;
        let c = &self.scope.client;
        let mut selected = c.incoming.active.subscribe();
        let mut authorization = c.session_state.authorization_changes();
        let mut commits = self.scope.cache_wakes()?;
        loop {
            commits.borrow_and_update();
            let active = selected
                .borrow_and_update()
                .clone()
                .filter(|r| r.matches(c, self.scope.owner, self.cache));
            let wake = active.as_ref().map(|r| r.status.subscribe());
            let binding = active.clone();
            let cache = self
                .scope
                .read(move |db, principal| {
                    if let Some(binding) = binding {
                        binding.inbox.record(db)?;
                    }
                    db.cache_principal_incarnation(principal)
                })
                .await?;
            if cache != self.cache || self.stop.is_cancelled() {
                return Err(closed());
            }
            if selected.has_changed().unwrap_or(true)
                || active
                    .as_ref()
                    .is_some_and(|r| !crate::enrollment::unexpired(r.expires))
            {
                continue;
            }
            let status = active.as_ref().map(|r| r.status(c)).unwrap_or_default();
            self.scope.check()?;
            if *last != Some(status) {
                *last = Some(status);
                return Ok(status);
            }
            tokio::select! {
                _ = selected.changed() => {},
                _ = commits.changed() => {},
                _ = authorization.changed() => {},
                _ = async {
                    if let Some(mut wake) = wake {
                        let _ = wake.changed().await;
                    } else {
                        std::future::pending().await
                    }
                } => {},
                _ = async {
                    let Some(expiry) = active.as_ref().and_then(|r| r.expires) else {
                        return std::future::pending::<()>().await;
                    };
                    let end = std::time::UNIX_EPOCH
                        + Duration::new(expiry.seconds as u64, expiry.nanos as u32);
                    sleep(end.duration_since(std::time::SystemTime::now()).unwrap_or_default()).await;
                } => {},
            }
        }
    }
}
