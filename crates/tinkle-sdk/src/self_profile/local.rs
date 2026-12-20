use super::{
    checked_profile, retired, Account, CancelToken, Client, Message, SelfProfile, TinkleError,
    TrustSource, GET_USER_COMPLETE,
};
use crate::{
    cache_read::read_db, liveness::LiveGeneration, retirement::RetainedEnrollment, Storage,
};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tinkle_sdk_schema::proto::{update::Change, Update};
use tinkle_sdk_storage::self_profile::{ProfileRow, ProfileSlot};
use tokio::sync::{watch, Mutex};

fn profile_key(binding: &RetainedEnrollment, incarnation: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(binding.reference.encode_to_vec());
    hash.update(incarnation.as_bytes());
    format!("{:x}", hash.finalize())
}

struct Scope {
    client: Client,
    principal: String,
    binding: Arc<RetainedEnrollment>,
    db: Arc<Storage>,
    close: watch::Receiver<()>,
    runtime: Option<RuntimeProof>,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct RuntimeProof {
    token: String,
    cache: u64,
}

pub(crate) async fn account_scope(client: &Client, owner: i64) -> Result<String, TinkleError> {
    let scope = Scope::capture(client).await?;
    if scope.binding.user_id != owner {
        return Err(retired());
    }
    let (key, cache) = scope.key(None).await?;
    #[cfg(test)]
    if let Ok((checked, resume)) = super::ACCOUNT_SCOPE_HOLD.try_with(Clone::clone) {
        checked.notify_one();
        resume.notified().await;
    }
    if let Some(profile) = scope.binding.profile.get() {
        if profile.key != key {
            return Err(retired());
        }
        if client
            .bound_transfer_generation()
            .and_then(|g| g.account_incarnation.get())
            .is_some_and(|&expected| cache != expected)
        {
            return Err(retired());
        }
        if !profile.withdrawals.settled() {
            crate::account_sync::Withdrawals::retry_current(profile);
            profile.withdrawals.ready().await?;
            // A wipe or namespace reset during the drain need not alter the in-memory scope.
            let (current, _) = scope.key(Some(cache)).await?;
            if current != key || !profile.withdrawals.settled() {
                return Err(retired());
            }
        }
    }
    scope.check()?;
    Ok(account_digest(
        &scope.binding.trust.outbox_namespace(),
        &key,
    ))
}

fn account_digest(deployment: &str, key: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(deployment);
    hash.update(key);
    format!("{:x}", hash.finalize())
}

impl Scope {
    async fn capture(client: &Client) -> Result<Self, TinkleError> {
        let (epoch, revision) = client.transfer_application_fence()?;
        let close = client.read_scope_closed.subscribe();
        // Do not observe a new installation until its host permit has been released.
        let _install = client.enrollment_lock.lock().await;
        let source = client.trust_source.try_read().map_err(|_| retired())?;
        let TrustSource::Returning { trust, enrollment } = &*source else {
            return Err(retired());
        };
        let owner = enrollment.active_user_id.ok_or_else(retired)?;
        let binding = client
            .retirement
            .push_enrollment(trust, owner, enrollment.binding())
            .ok_or_else(retired)?;
        if client
            .authorization
            .store_revision(binding.store.as_ref())
            .is_none()
        {
            return Err(TinkleError::SecureStore);
        }
        let runtime = binding
            .profile
            .get()
            .map(|p| p.runtime())
            .transpose()?
            .flatten();
        Ok(Self {
            client: client.for_read_scope(epoch, revision),
            principal: format!("user:{owner}"),
            binding,
            db: client
                .sqlite_storage()
                .ok_or_else(|| TinkleError::CursorStore("profile requires SQLite".into()))?,
            close,
            runtime,
        })
    }

    fn check(&self) -> Result<(), TinkleError> {
        let client = &self.client;
        client.cache_read_admission(GET_USER_COMPLETE, &self.principal)?;
        if client.is_locally_suspended()
            || client.owner_gone().is_cancelled()
            || client.retirement.has_pending_loss()
            || client.session_state.denied()
            || client.bound_transfer_generation().is_some_and(|g| {
                g.source_revision != client.retirement.revision()
                    || !client.session_state.active_on(g)
            })
            || !client.retirement.permits_push(&self.binding)
            || self.close.has_changed().unwrap_or(true)
            || self
                .binding
                .profile
                .get()
                .map(|p| p.runtime())
                .transpose()?
                .flatten()
                != self.runtime
        {
            return Err(retired());
        }
        Ok(())
    }

    // A protected-store reset can replace the same user without a local source change.
    async fn key(&self, expected_cache: Option<u64>) -> Result<(String, u64), TinkleError> {
        self.check()?;
        let binding = &self.binding;
        let snapshot =
            tokio::time::timeout(Duration::from_secs(10), binding.store.namespace_snapshot())
                .await
                .map_err(|_| TinkleError::SecureStore)?
                .map_err(|_| TinkleError::SecureStore)?
                .ok_or(TinkleError::SecureStore)?;
        let authority = &self.client.authorization;
        if snapshot.has_pending
            || snapshot.cleanup_pending
            || !authority.only_namespace(&snapshot.incarnation)
            || !authority.matches_namespace(
                binding.store.as_ref(),
                &snapshot.incarnation,
                &snapshot.revision,
            )
        {
            return Err(TinkleError::SecureStore);
        }
        let active = snapshot.active.as_ref().ok_or(TinkleError::SecureStore)?;
        let (trust, status) = crate::enrollment::retained_metadata(active)?;
        crate::enrollment::validate_status(&status)?;
        if trust != binding.trust
            || status.user_id != binding.user_id
            || crate::retirement::reference(&status) != binding.reference
        {
            return Err(TinkleError::SecureStore);
        }
        self.check()?;
        let key = profile_key(binding, &snapshot.incarnation);
        let db = self.db.clone();
        let principal = self.principal.clone();
        let deployment = binding.trust.outbox_namespace();
        let digest = account_digest(&deployment, &key);
        let enrollment = key.clone();
        let runtime = self.runtime.clone();
        // A runtime is armed before receiving hints. Unclean reopen withdraws before any local read.
        let guard = self.client.checkpoint_save.clone().lock_owned().await;
        self.check()?;
        let cache = read_db(move || {
            let _guard = guard;
            if let Some(proof) = runtime {
                db.check_account_runtime(
                    &principal,
                    &deployment,
                    &enrollment,
                    &proof.token,
                    proof.cache,
                )?;
                Ok(proof.cache)
            } else {
                let cache = db.cache_principal_incarnation(&principal)?;
                if expected_cache.is_some_and(|expected| expected != cache) {
                    return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
                }
                db.recover_account_runtime(&principal, &deployment, &enrollment, &digest, cache)?;
                Ok(cache)
            }
        })
        .await?;
        self.check()?;
        Ok((key, cache))
    }

    async fn slot(&self, key: &str) -> Result<ProfileSlot, TinkleError> {
        let db = self.db.clone();
        let principal = self.principal.clone();
        let deployment = self.binding.trust.outbox_namespace();
        let key = key.to_owned();
        read_db(move || db.profile_slot(&principal, &deployment, &key)).await
    }

    async fn read(&self) -> Result<ProfileSlot, TinkleError> {
        let (key, cache) = self.key(None).await?;
        let slot = self.slot(&key).await?;
        let mut hints = self.binding.profile.get().map(|p| p.state.subscribe());
        loop {
            if let Some(rx) = &mut hints {
                rx.wait_for(|(requested, cleared)| requested == cleared)
                    .await
                    .map_err(|_| retired())?;
            }
            let current = self.slot(&key).await?;
            let (current_key, _) = self.key(Some(cache)).await?;
            if current_key != key || current.incarnation != slot.incarnation {
                return Err(retired());
            }
            if hints
                .as_ref()
                .is_some_and(|rx| rx.has_changed().unwrap_or(true))
            {
                continue;
            }
            if self
                .binding
                .profile
                .get()
                .is_some_and(|profile| profile.failed.load(std::sync::atomic::Ordering::Acquire))
            {
                return Err(TinkleError::CursorStore(
                    "profile invalidation failed".into(),
                ));
            }
            return Ok(current);
        }
    }
}

impl Account<'_> {
    pub(crate) async fn owner_details(&self, owner: i64) -> Result<crate::LocalUser, TinkleError> {
        let scope = Scope::capture(self.client).await?;
        if scope.binding.user_id != owner {
            return Err(retired());
        }
        let Some(row) = scope.read().await?.row else {
            return Ok(crate::LocalUser::Unknown { user_id: owner });
        };
        let profile = checked_profile(owner, row.phone, row.display_name)?;
        Ok(crate::LocalUser::Visible {
            profile: Box::new(crate::contact_reads::UserProfile {
                user_id: owner,
                name: Some(profile.display_name),
                phone_number: Some(profile.phone),
                username: row.username,
                about: row.about,
                photo: None,
                verified: None,
                premium: None,
                fake: None,
                scam: None,
                bot: None,
                deleted: None,
                presence: None,
            }),
        })
    }

    /// Read only committed owner data. None means unknown, not signed out.
    pub async fn local_self_profile(&self) -> Result<Option<SelfProfile>, TinkleError> {
        let scope = Scope::capture(self.client).await?;
        scope
            .read()
            .await?
            .row
            .map(|row| checked_profile(scope.binding.user_id, row.phone, row.display_name))
            .transpose()
    }

    /// Observe the current cache incarnation without starting synchronization.
    pub async fn subscribe_self_profile(&self) -> Result<SelfProfileSubscription, TinkleError> {
        let scope = Scope::capture(self.client).await?;
        Ok(SelfProfileSubscription {
            incarnation: scope.read().await?.incarnation,
            scope,
            delivered: Mutex::new(None),
            stop: CancelToken::new(),
        })
    }
}

/// Independent coalescing revision stream. Re-read local_self_profile on change.
pub struct SelfProfileSubscription {
    scope: Scope,
    incarnation: u64,
    delivered: Mutex<Option<i64>>,
    stop: CancelToken,
}

impl SelfProfileSubscription {
    /// Initial revision (zero on a new cache), then committed changes. None ends the stream.
    pub async fn next(&self) -> Result<Option<i64>, TinkleError> {
        let mut delivered = self
            .delivered
            .try_lock()
            .map_err(|_| TinkleError::Subscription("profile pull already pending".into()))?;
        let mut wake = self.scope.db.chat_wakes();
        let mut close = self.scope.close.clone();
        let client = &self.scope.client;
        let changed = client.retirement.source_changed();
        let gone = client.owner_gone();
        loop {
            wake.borrow_and_update();
            let read = async {
                let slot = self.scope.read().await?;
                if slot.incarnation != self.incarnation {
                    return Err(retired());
                }
                if *delivered == Some(slot.revision) {
                    // Other connections do not share this handle's wake channel.
                    tokio::select! { _ = wake.changed() => (), _ = tokio::time::sleep(Duration::from_secs(2)) => () }
                    return Ok(None);
                }
                Ok(Some(slot.revision))
            };
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Ok(None),
                _ = gone.cancelled() => return Ok(None),
                _ = changed.cancelled() => return Ok(None),
                _ = close.changed() => return Ok(None),
                _ = client.authorization.revoked.cancelled() => return Ok(None),
                result = read => match result {
                    Ok(None) => continue,
                    Ok(value) => { *delivered = value; return Ok(value); }
                    Err(e) => {
                        self.stop();
                        return match e {
                            TinkleError::NotConnected(_) | TinkleError::SignedOut | TinkleError::Sync(_) => Ok(None),
                            _ => Err(e),
                        };
                    }
                }
            }
        }
    }

    /// Stop this consumer only.
    pub fn stop(&self) {
        self.stop.cancel();
    }
}

/// Invalidation can only remove data. Its writer survives the originating socket.
pub(crate) struct ProfileDemand {
    pub(crate) owner: i64,
    pub(crate) db: Arc<Storage>,
    pub(crate) withdrawals: crate::account_sync::Withdrawals,
    deployment: String,
    key: String,
    pub(crate) revoked: CancelToken,
    pub(crate) checkpoint: Arc<Mutex<()>>,
    failed: std::sync::atomic::AtomicBool,
    // Requested and processed invalidation generations, respectively.
    state: watch::Sender<(u64, u64)>,
    runtime: std::sync::Mutex<(Option<RuntimeProof>, usize)>,
    #[cfg(test)]
    pub(crate) finalizing: tokio::sync::Notify,
}

impl ProfileDemand {
    pub(crate) async fn negative_ready(&self) -> Result<(), TinkleError> {
        let mut state = self.state.subscribe();
        state
            .wait_for(|(requested, cleared)| requested == cleared)
            .await
            .map_err(|_| retired())?;
        if self.failed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(TinkleError::CursorStore(
                "profile invalidation failed".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn runtime(&self) -> Result<Option<RuntimeProof>, TinkleError> {
        self.runtime
            .lock()
            .map(|v| v.0.clone())
            .map_err(|_| retired())
    }

    // Caller has joined the producers and excludes rebinding with connect_lock.
    pub(crate) async fn finish_runtime(
        self: &Arc<Self>,
        expected: RuntimeProof,
    ) -> Result<(), TinkleError> {
        self.withdrawals.ready().await?;
        #[cfg(test)]
        self.finalizing.notify_one();
        let guard = self.checkpoint.clone().lock_owned().await;
        let profile = self.clone();
        read_db(move || {
            let _guard = guard;
            let mut runtime = profile
                .runtime
                .lock()
                .map_err(|_| tinkle_sdk_storage::StorageError::CacheScopeChanged)?;
            let (requested, cleared) = *profile.state.borrow();
            if runtime.0.as_ref() != Some(&expected)
                || runtime.1 != 0
                || requested != cleared
                || !profile.withdrawals.settled()
                || profile.failed.load(std::sync::atomic::Ordering::Acquire)
            {
                return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
            }
            profile.db.finish_account_runtime(
                &format!("user:{}", profile.owner),
                &profile.deployment,
                &profile.key,
                &expected.token,
                expected.cache,
            )?;
            runtime.0 = None;
            Ok(())
        })
        .await
    }

    pub(crate) fn account_digest(&self) -> String {
        account_digest(&self.deployment, &self.key)
    }
}

pub(crate) struct AccountProducer(Arc<ProfileDemand>);

impl Drop for AccountProducer {
    fn drop(&mut self) {
        if let Ok(mut runtime) = self.0.runtime.lock() {
            runtime.1 = runtime.1.saturating_sub(1);
        }
    }
}

impl Client {
    // Caller-owned replies can outlive the socket task joined by stop().
    pub(crate) fn account_producer(&self) -> Result<Option<AccountProducer>, TinkleError> {
        let Some(profile) = self
            .retirement
            .current()
            .and_then(|b| b.profile.get().cloned())
        else {
            return Ok(None);
        };
        let mut runtime = profile.runtime.lock().map_err(|_| retired())?;
        if runtime.0.is_none() || self.owner_gone().is_cancelled() {
            return Err(retired());
        }
        runtime.1 = runtime.1.checked_add(1).ok_or_else(retired)?;
        drop(runtime);
        Ok(Some(AccountProducer(profile)))
    }
}

impl LiveGeneration {
    pub(crate) fn profile_hint(&self, entries: &[Update]) {
        self.activity.withdraw(entries);
        let Some(profile) = self.profile.get() else {
            return;
        };
        self.account_updates.hints(entries);
        if entries.iter().any(|entry| match &entry.change {
            Some(Change::UserChanged(user)) => user.user_id == profile.owner,
            Some(Change::ReconciliationRequired(_)) => true,
            _ => false,
        }) {
            self.invalidate_profile();
        }
    }

    pub(crate) fn invalidate_profile(&self) {
        let Some(profile) = self.profile.get().cloned() else {
            return;
        };
        let mut start = false;
        profile.state.send_modify(|(requested, cleared)| {
            start = requested == cleared;
            *requested = requested.wrapping_add(1);
        });
        if !start {
            return;
        }
        tokio::task::spawn_blocking(move || {
            let principal = format!("user:{}", profile.owner);
            loop {
                let _checkpoint = profile.checkpoint.blocking_lock();
                let demand = profile.state.borrow().0;
                if profile.revoked.is_cancelled() {
                    profile.state.send_modify(|state| state.1 = state.0);
                    return;
                }
                let cleared =
                    profile
                        .db
                        .invalidate_profile(&principal, &profile.deployment, &profile.key);
                profile
                    .failed
                    .store(cleared.is_err(), std::sync::atomic::Ordering::Release);
                let mut done = false;
                profile.state.send_modify(|state| {
                    state.1 = demand;
                    done = state.0 == demand;
                });
                if done {
                    return;
                }
            }
        });
    }
}

impl Client {
    pub(crate) async fn bind_profile_demand(
        &self,
        generation: &LiveGeneration,
        owner: Option<i64>,
    ) -> Result<(), TinkleError> {
        let (Some(db), Some(binding)) = (self.sqlite_storage(), self.retirement.current()) else {
            return Ok(());
        };
        if Some(binding.user_id) != owner || !self.retirement.permits_push(&binding) {
            return Ok(());
        }
        let Some(incarnation) = self.authorization.store_incarnation(binding.store.as_ref()) else {
            return Ok(());
        };
        let principal = format!("user:{}", binding.user_id);
        let storage = db.clone();
        let cache = read_db(move || storage.cache_principal_incarnation(&principal)).await?;
        if generation.source_revision != self.retirement.revision()
            || !self.retirement.permits_push(&binding)
        {
            return Err(retired());
        }
        let profile = binding.profile.get_or_init(|| {
            Arc::new(ProfileDemand {
                owner: binding.user_id,
                db,
                withdrawals: Default::default(),
                deployment: binding.trust.outbox_namespace(),
                key: profile_key(&binding, &incarnation),
                revoked: self.authorization.revoked.clone(),
                checkpoint: self.checkpoint_save.clone(),
                failed: Default::default(),
                state: Default::default(),
                runtime: Default::default(),
                #[cfg(test)]
                finalizing: Default::default(),
            })
        });
        let proof = RuntimeProof {
            token: format!("{:032x}", rand::random::<u128>()),
            cache,
        };
        let guard = self.checkpoint_save.clone().lock_owned().await;
        profile.runtime.lock().map_err(|_| retired())?.0 = Some(proof.clone());
        let demand = profile.clone();
        read_db(move || {
            let _guard = guard;
            demand.db.begin_account_runtime(
                &format!("user:{}", demand.owner),
                &demand.deployment,
                &demand.key,
                &demand.account_digest(),
                &proof.token,
                proof.cache,
            )
        })
        .await?;
        crate::account_sync::Withdrawals::retry(profile, cache);
        let _ = generation.account_incarnation.set(cache);
        let _ = generation.profile.set(profile.clone());
        Ok(())
    }

    pub(crate) async fn profile_loop(&self, generation: &Arc<LiveGeneration>, owner: i64) {
        let Some(profile) = generation.profile.get() else {
            return;
        };
        // A slow background profile repair must not own InitConnect ahead of
        // startup session review. Its parent cancels this wait on disconnect.
        let Ok((_, initialized)) = self.live_conn().await else {
            return;
        };
        initialized.first_dispatch.notified().await;
        let mut hints = profile.state.subscribe();
        let mut retry = Duration::from_secs(1);
        loop {
            let (demand, cleared) = *hints.borrow_and_update();
            if demand != cleared {
                if hints.changed().await.is_err() {
                    return;
                }
                continue;
            }
            let result = tokio::select! { biased;
                _ = hints.changed() => continue,
                result = self.refresh_profile(owner, generation, demand) => result,
            };
            if result.is_ok() {
                retry = Duration::from_secs(1);
                if hints.changed().await.is_err() {
                    return;
                }
            } else if !self.session_state.active_on(generation)
                || self.transfer_application_fence().is_err()
            {
                return;
            } else {
                tokio::select! { _ = hints.changed() => (), _ = tokio::time::sleep(retry) => () }
                retry = (retry * 2).min(Duration::from_secs(60));
            }
        }
    }

    async fn refresh_profile(
        &self,
        owner: i64,
        generation: &Arc<LiveGeneration>,
        demand: u64,
    ) -> Result<(), TinkleError> {
        let scope = Arc::new(Scope::capture(self).await?);
        self.check_owner_read(Some(owner))?;
        let (key, cache) = scope.key(None).await?;
        let slot = scope.slot(&key).await?;
        let row = match self.account().fetch_owner().await {
            Ok((profile, details)) => Some(ProfileRow {
                phone: profile.phone,
                display_name: profile.display_name,
                username: details.username,
                about: details.about,
            }),
            Err(e) if e.code() == syntra_core::ErrorCode::NotFound && !e.is_unknown_outcome() => {
                None
            }
            // A withheld or malformed projection cannot preserve a previously visible phone.
            Err(e @ TinkleError::Codec(_)) => {
                if slot.row.is_some() && scope.key(Some(cache)).await?.0 == key {
                    scope.commit(slot, None, generation, demand).await?;
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        if scope.key(Some(cache)).await?.0 != key {
            return Err(retired());
        }
        scope.commit(slot, row, generation, demand).await
    }
}

impl Scope {
    async fn commit(
        self: &Arc<Self>,
        slot: ProfileSlot,
        row: Option<ProfileRow>,
        generation: &Arc<LiveGeneration>,
        demand: u64,
    ) -> Result<(), TinkleError> {
        let guard = self.client.checkpoint_save.clone().lock_owned().await;
        let scope = self.clone();
        let generation = generation.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _socket = scope.client.cloud_commit_guard()?;
            scope.check()?;
            let profile = generation.profile.get().ok_or_else(retired)?;
            if profile.state.borrow().0 != demand {
                return Err(retired());
            }
            scope
                .db
                .commit_profile(slot, row)
                .map_err(|_| TinkleError::CursorStore("profile commit failed".into()))?;
            profile
                .failed
                .store(false, std::sync::atomic::Ordering::Release);
            Ok(())
        })
        .await
        .map_err(|_| TinkleError::CursorStore("profile worker failed".into()))?
    }
}
