//! Local invalidations for the installed account's directory and preferences.
use crate::{
    authorization::EnrollmentEpoch, cache_read::read_db, client::self_profile::account_scope,
    CancelToken, Client, Storage, TinkleError,
};
use std::sync::Arc;
use tinkle_sdk_storage::StorageError;
use tokio::sync::{watch, Mutex};

/// Independent local clocks, not server cursors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccountRevision {
    /// Latest committed directory revision.
    pub directory: i64,
    /// Latest committed preferences revision.
    pub preferences: i64,
}

/// Observes one account scope and cache incarnation without starting sync.
pub struct AccountRevisionSubscription {
    client: Client,
    owner: i64,
    scope: String,
    principal: String,
    authority: EnrollmentEpoch,
    close: watch::Receiver<()>,
    db: Arc<Storage>,
    incarnation: u64,
    delivered: Mutex<Option<AccountRevision>>,
    reading: Arc<Mutex<()>>,
    stop: CancelToken,
}

impl Client {
    /// Observe committed account changes using only local storage.
    pub async fn subscribe_account_revisions(
        &self,
        owner: i64,
    ) -> Result<AccountRevisionSubscription, TinkleError> {
        let close = self.read_scope_closed.subscribe();
        let authority = self.authorization.generation()?;
        let (epoch, revision) = self.transfer_application_fence()?;
        let client = self.for_read_scope(epoch, revision);
        let scope = account_scope(&client, owner).await?;
        let db = client
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("account revisions require SQLite".into()))?;
        let principal = format!("user:{owner}");
        let store = db.clone();
        let key = principal.clone();
        let incarnation = read_db(move || store.cache_principal_incarnation(&key)).await?;
        let subscription = AccountRevisionSubscription {
            client,
            owner,
            scope,
            principal,
            authority,
            close,
            db,
            incarnation,
            delivered: Mutex::default(),
            reading: Arc::default(),
            stop: CancelToken::new(),
        };
        subscription.check_scope().await?;
        Ok(subscription)
    }
}

impl AccountRevisionSubscription {
    /// Return the current clocks first, then coalesce changes. One pull may wait;
    /// dropping it consumes nothing. None permanently ends this observer.
    pub async fn next(&self) -> Result<Option<AccountRevision>, TinkleError> {
        let mut close = self.close.clone();
        let gone = self.client.owner_gone();
        let revoked = self.authority.revoked();
        let source = self.client.retirement.source_changed();
        let result = tokio::select! { biased;
            _ = self.stop.cancelled() => return Ok(None),
            _ = gone.cancelled() => return Ok(None),
            _ = revoked.cancelled() => return Ok(None),
            _ = source.cancelled() => return Ok(None),
            _ = close.changed() => return Ok(None),
            result = self.pull() => result,
        };
        match result {
            Err(TinkleError::SignedOut | TinkleError::Sync(_) | TinkleError::NotConnected(_)) => {
                self.stop();
                Ok(None)
            }
            other => other.map(Some),
        }
    }

    /// Wake a pending pull and idempotently stop only this observer.
    pub fn stop(&self) {
        self.stop.cancel();
    }

    fn check_fences(&self) -> Result<(), TinkleError> {
        self.authority.check(&self.client)?;
        self.client.transfer_application_fence()?;
        if self.stop.is_cancelled()
            || self.client.owner_gone().is_cancelled()
            || self.close.has_changed().unwrap_or(true)
        {
            return Err(TinkleError::Sync("account observer closed".into()));
        }
        Ok(())
    }

    async fn check_scope(&self) -> Result<(), TinkleError> {
        self.check_fences()?;
        if account_scope(&self.client, self.owner).await? != self.scope {
            return Err(TinkleError::Sync("account scope changed".into()));
        }
        self.check_fences()
    }

    // A cancelled pull must not queue another worker while SQLite is still busy.
    async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Storage, &str) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, TinkleError> {
        let permit = self.reading.clone().lock_owned().await;
        let db = self.db.clone();
        let principal = self.principal.clone();
        let incarnation = self.incarnation;
        read_db(move || {
            let _permit = permit;
            let value = f(&db, &principal)?;
            if db.cache_principal_incarnation(&principal)? != incarnation {
                return Err(StorageError::CacheScopeChanged);
            }
            Ok(value)
        })
        .await
    }

    async fn pull(&self) -> Result<AccountRevision, TinkleError> {
        let mut last = self.delivered.try_lock().map_err(|_| {
            TinkleError::Subscription("account revision pull already pending".into())
        })?;
        let mut wake = self.db.chat_wakes();
        let mut authorization = self.client.session_state.authorization_changes();
        loop {
            self.check_scope().await?;
            wake.borrow_and_update();
            let scope = self.scope.clone();
            let current = self
                .read(move |db, principal| {
                    Ok(AccountRevision {
                        directory: db.directory_revision(principal, &scope)?,
                        preferences: db.preference_revision(principal, &scope)?,
                    })
                })
                .await?;
            self.check_scope().await?;
            if *last != Some(current) {
                // The protected-store check can suspend across a cache wipe.
                self.read(|_, _| Ok(())).await?;
                self.check_fences()?;
                *last = Some(current);
                return Ok(current);
            }
            tokio::select! {
                _ = wake.changed() => {},
                _ = authorization.changed() => {},
            }
        }
    }
}
