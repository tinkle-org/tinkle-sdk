//! Account admission outlives a socket; scan evidence and demand never do.
use super::*;
use crate::authorization::EnrollmentEpoch;
use crate::cache_read::{closed, read_db};
use tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS;
use tokio::sync::{watch, Mutex};

pub(in crate::client) struct Scope {
    pub(in crate::client) client: Client,
    pub(in crate::client) owner: i64,
    pub(in crate::client) authority: EnrollmentEpoch,
    pub(in crate::client) close: watch::Receiver<()>,
    reading: Arc<Mutex<()>>,
}

impl Scope {
    pub(in crate::client) fn capture(client: &Client, owner: i64) -> Result<Self, TinkleError> {
        let close = client.read_scope_closed.subscribe();
        let authority = client.authorization.generation()?;
        let (epoch, revision) = client.transfer_application_fence()?;
        let scope = Self {
            client: client.for_read_scope(epoch, revision),
            owner,
            authority,
            close,
            reading: Arc::default(),
        };
        scope.check()?;
        Ok(scope)
    }

    pub(in crate::client) fn check(&self) -> Result<(), TinkleError> {
        let c = &self.client;
        self.authority.check(c)?;
        c.transfer_application_fence()?;
        let _install = c
            .enrollment_lock
            .try_read()
            .map_err(|_| TinkleError::SecureStore)?;
        let source = c.trust_source.try_read().map_err(|_| closed())?;
        if self.owner <= 0
            || !matches!(&*source, TrustSource::Returning { enrollment, .. }
                if enrollment.active_user_id == Some(self.owner))
            || c.session_state.denied()
            || c.owner_gone().is_cancelled()
            || self.close.has_changed().unwrap_or(true)
        {
            return Err(TinkleError::SignedOut);
        }
        drop(source);
        c.cache_read_admission(GET_DIALOGS, &format!("user:{}", self.owner))
    }

    pub(in crate::client) async fn cache(&self) -> Result<u64, TinkleError> {
        self.read(|db, principal| db.cache_principal_incarnation(principal))
            .await
    }

    pub(in crate::client) fn cache_wakes(&self) -> Result<watch::Receiver<()>, TinkleError> {
        Ok(self
            .client
            .sqlite_storage()
            .ok_or_else(closed)?
            .chat_wakes())
    }

    pub(in crate::client) async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Storage, &str) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, TinkleError> {
        let db = self
            .client
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("sync requires SQLite".into()))?;
        let owner = self.owner;
        // A cancelled pull can leave its blocking read running.
        let permit = self.reading.clone().lock_owned().await;
        let cache = read_db(move || {
            let _permit = permit;
            read(&db, &format!("user:{owner}"))
        })
        .await?;
        self.check()?;
        Ok(cache)
    }
}

/// One independent latest-value observer. Does not own the supervisor or transport.
pub struct SyncStatusSubscription {
    scope: Scope,
    cache: u64,
    delivered: Mutex<Option<Status>>,
    stop: CancelToken,
}

impl Client {
    /// Wake the running foreground scan for this installed owner. Success means
    /// demand was accepted, not that any read or commit has completed.
    pub async fn request_sync(&self, owner: i64) -> Result<(), TinkleError> {
        let scope = Scope::capture(self, owner)?;
        let socket = self.session_generation()?;
        if !self.transport_ok.load(Ordering::SeqCst) || self.is_locally_suspended() {
            return Err(TinkleError::NotConnected("sync offline".into()));
        }
        let cache = scope.cache().await?;
        let sup = self.sup_state.lock().await;
        if !self.foreground_sync_enabled() || sup.handle.as_ref().is_none_or(|h| h.is_finished()) {
            return Err(TinkleError::Sync(
                "foreground supervisor unavailable".into(),
            ));
        }
        let live = self.live.try_read().map_err(|_| closed())?;
        scope.check()?;
        let live = live
            .as_ref()
            .filter(|l| {
                Arc::ptr_eq(&socket, &l.generation) && self.transport_ok.load(Ordering::SeqCst)
            })
            .ok_or_else(|| TinkleError::NotConnected("sync connection retired".into()))?;
        self.for_session_generation(socket)
            .check_owner_read(Some(owner))?;
        let mut accepted = false;
        live.sync_mgr.cloud_status.send_if_modified(|state| {
            accepted = state.cache.is_none_or(|current| current == cache);
            let changed = accepted && !state.requested;
            state.requested |= accepted;
            changed
        });
        accepted.then_some(()).ok_or_else(closed)
    }

    /// Observe the installed owner's scan without starting or waking it.
    pub async fn subscribe_sync_status(
        &self,
        owner: i64,
    ) -> Result<SyncStatusSubscription, TinkleError> {
        let scope = Scope::capture(self, owner)?;
        Ok(SyncStatusSubscription {
            cache: scope.cache().await?,
            scope,
            delivered: Mutex::default(),
            stop: CancelToken::new(),
        })
    }

    /// Current generation only. An idle journal or initialized local cache is not proof.
    pub async fn cloud_sync_status(&self) -> Status {
        let Ok(socket) = self.session_generation() else {
            return Status::Unknown;
        };
        let caller = self.for_session_generation(socket.clone());
        let Ok(owner) = caller.check_owner_read(None) else {
            return Status::Unknown;
        };
        let Ok(scope) = Scope::capture(self, owner) else {
            return Status::Unknown;
        };
        let Ok(cache) = scope.cache().await else {
            return Status::Unknown;
        };
        let Ok(live) = self.live.try_read() else {
            return Status::Unknown;
        };
        if scope.check().is_err() {
            return Status::Unknown;
        }
        self.scan_status(
            live.as_ref()
                .filter(|l| Arc::ptr_eq(&socket, &l.generation)),
            cache,
        )
    }

    // A live account hint can arrive after the terminal SQLite commit without
    // changing either dialog hint. Recheck the read owners even for a mailbox
    // value that has already been published.
    pub(super) fn protected_reads_pending(&self, g: &Arc<LiveGeneration>) -> bool {
        g.call_visibility.access.pending()
            || g.profile.get().is_some_and(|profile| {
                !profile.withdrawals.settled()
                    || !profile.current(profile.revision())
                    || !g.account_updates.current(g.account_updates.revision())
                    || g.cloud.confirmation().is_none()
                    || !self
                        .session_state
                        .preference_epoch(g)
                        .is_some_and(|(_, n)| self.session_state.review_current(g, n))
            })
    }

    fn scan_status(&self, live: Option<&Live>, cache: u64) -> Status {
        let Some(live) = live else {
            return Status::Unknown;
        };
        let mgr = &live.sync_mgr;
        // Read the pass proof before the state: a replacement writes Scanning
        // before installing its proof, never crediting it with an earlier result.
        let (state, proof) = {
            let Ok(proof) = mgr.cloud_admission.lock() else {
                return Status::Unknown;
            };
            (*mgr.cloud_status.borrow(), proof.clone())
        };
        if !self.foreground_sync_enabled()
            || !self.config_owner_current()
            || self.is_locally_suspended()
            || !self.transport_ok.load(Ordering::SeqCst)
            // Loss suspends scan evidence, not the installed account's observer.
            || self.retirement.has_pending_loss()
            || !self.session_state.active_on(&live.generation)
            || live.generation.source_revision != self.retirement.revision()
            || state.cache.is_some_and(|current| current != cache)
        {
            return Status::Unknown;
        }
        let current = (
            mgr.cloud_hints.load(Ordering::SeqCst),
            live.generation.dialogs.revision(),
        );
        if state.status == Status::CaughtUp
            && (state.requested
                || state.hint != current
                || proof
                    .as_ref()
                    .is_some_and(|p| !matches!(*p.original.borrow(), Mode::Scan | Mode::Off))
                    && (self.protected_reads_pending(&live.generation)
                        || live.generation.sticker_work_pending()
                        || live.generation.daily_pending()
                        || live.generation.billing_pending()
                        || live.generation.profile.get().is_some()
                            && live.generation.call_visibility.lists_pending())
                || proof.is_none_or(|proof| {
                    !proof.still_authorized(&self.for_session_generation(live.generation.clone()))
                }))
        {
            Status::CatchingUp
        } else {
            state.status
        }
    }
}

impl SyncStatusSubscription {
    /// Latest snapshot first, then distinct changes. Only one pull may wait.
    /// None permanently ends this observer. Dropping a pull consumes nothing.
    pub async fn next(&self) -> Result<Option<Status>, TinkleError> {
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
            result = self.pull() => result,
        };
        match result {
            Err(TinkleError::SignedOut | TinkleError::Sync(_)) => {
                self.stop();
                Ok(None)
            }
            other => other.map(Some),
        }
    }

    async fn pull(&self) -> Result<Status, TinkleError> {
        let mut last = self
            .delivered
            .try_lock()
            .map_err(|_| TinkleError::Subscription("sync status pull already pending".into()))?;
        let c = &self.scope.client;
        let mut authorization = c.session_state.authorization_changes();
        let mut cache = self.scope.cache_wakes()?;
        loop {
            cache.borrow_and_update();
            if self.scope.cache().await? != self.cache {
                return Err(closed());
            }
            let mut admission = c.foreground_sync.subscribe();
            let wake = {
                let Ok(live) = c.live.try_read() else {
                    // Wait out installation before reading the cache proof again.
                    drop(c.live.read().await);
                    continue;
                };
                let wake = live.as_ref().map(|l| l.sync_mgr.cloud_status.subscribe());
                let status = c.scan_status(live.as_ref(), self.cache);
                self.scope.check()?;
                if self.stop.is_cancelled() {
                    return Err(closed());
                }
                if *last != Some(status) {
                    *last = Some(status);
                    return Ok(status);
                }
                wake
            };
            // Socket replacement and a wipe through another database handle
            // can invalidate the snapshot without touching this scan's mailbox.
            tokio::select! {
                _ = cache.changed() => {},
                _ = authorization.changed() => {},
                _ = async {
                    if let Some(mut wake) = wake {
                        let _ = wake.changed().await;
                    } else {
                        std::future::pending().await
                    }
                } => {},
                _ = async {
                    if *last == Some(Status::CaughtUp) {
                        admission::wait_for_withdrawal(admission).await;
                    } else {
                        let _ = admission.changed().await;
                    }
                } => {},
            }
        }
    }

    /// Wake a pending pull without affecting other observers or sync.
    pub fn stop(&self) {
        self.stop.cancel();
    }
}

#[cfg(test)]
#[path = "sync_status_tests.rs"]
mod tests;
