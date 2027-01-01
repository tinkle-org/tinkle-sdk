//! Principal-local invalidations. SQLite owns the latest value even with no waiters.
use super::{closed, read_db};
use crate::{
    authorization::EnrollmentEpoch, CancelToken, Client, Storage, TinkleError, TrustSource,
};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS;
use tinkle_sdk_storage::StorageError;
use tokio::sync::{watch, Mutex};

/// Shared admission for snapshots and their observer, including offline reads.
pub(crate) struct ChatScope {
    pub(super) principal: String,
    pub(super) owner: i64,
    method: &'static str,
    authority: EnrollmentEpoch,
    fence: (u64, u64),
    close: watch::Receiver<()>,
}

impl ChatScope {
    pub(crate) async fn retired(&self, client: &Client) {
        let mut close = self.close.clone();
        let gone = client.owner_gone();
        let revoked = self.authority.revoked();
        let source = client.retirement.source_changed();
        tokio::select! {
            _ = gone.cancelled() => {},
            _ = revoked.cancelled() => {},
            _ = source.cancelled() => {},
            _ = close.changed() => {},
        }
    }

    pub(super) fn admission(&self) -> (u64, u64, u64) {
        (self.authority.generation, self.fence.0, self.fence.1)
    }

    pub(crate) fn capture(
        client: &Client,
        owner: i64,
        method: &'static str,
    ) -> Result<Self, TinkleError> {
        Ok(Self {
            close: client.read_scope_closed.subscribe(),
            authority: client.authorization.generation()?,
            fence: client.transfer_application_fence()?,
            principal: format!("user:{owner}"),
            owner,
            method,
        })
    }

    pub(crate) fn check(&self, client: &Client) -> Result<String, TinkleError> {
        if client.session_state.denied() || client.retirement.has_pending_loss() {
            return Err(closed());
        }
        self.check_identity(client)
    }

    // A denial can itself queue loss observation. This check never grants read admission.
    pub(super) fn check_identity(&self, client: &Client) -> Result<String, TinkleError> {
        let _install = client
            .enrollment_lock
            .try_read()
            .map_err(|_| TinkleError::SecureStore)?;
        if client.is_locally_suspended() {
            return Err(closed());
        }
        client.cache_read_admission(self.method, &self.principal)?;
        let source = client.trust_source.try_read().map_err(|_| closed())?;
        let TrustSource::Returning { trust, enrollment } = &*source else {
            return Err(TinkleError::SignedOut);
        };
        if self.owner <= 0 || enrollment.active_user_id != Some(self.owner) {
            return Err(TinkleError::SignedOut);
        }
        if self.fence != client.transfer_application_fence()?
            || client.owner_gone().is_cancelled()
            || self.close.has_changed().unwrap_or(true)
        {
            return Err(closed());
        }
        self.authority.check(client)?;
        Ok(trust.outbox_namespace())
    }
}

/// Reread the owner's chat snapshots. This is neither a delta nor a replay cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChatRevision {
    pub revision: i64,
}

/// An independent observer of one installed account and cache incarnation.
pub struct ChatRevisionSubscription {
    client: Client,
    scope: ChatScope,
    source: String,
    db: Arc<Storage>,
    incarnation: u64,
    wake: watch::Receiver<()>,
    delivered: Mutex<(Option<i64>, Option<u128>)>,
    reading: Arc<Mutex<()>>,
    stop: CancelToken,
}

impl Client {
    /// Observe committed changes across the owner's chat list, histories and outbox.
    /// No connection, conversation tracking or sync work is started.
    pub async fn subscribe_chat_revisions(
        &self,
        owner: i64,
    ) -> Result<ChatRevisionSubscription, TinkleError> {
        let scope = ChatScope::capture(self, owner, GET_DIALOGS)?;
        let source = scope.check(self)?;
        let db = self
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("chat revisions require SQLite".into()))?;
        let wake = db.chat_wakes();
        let store = db.clone();
        let principal = scope.principal.clone();
        let incarnation = read_db(move || store.cache_principal_incarnation(&principal)).await?;
        if scope.check(self)? != source {
            return Err(closed());
        }
        Ok(ChatRevisionSubscription {
            client: self.for_read_scope(scope.fence.0, scope.fence.1),
            scope,
            source,
            db,
            incarnation,
            wake,
            delivered: Mutex::default(),
            reading: Arc::default(),
            stop: CancelToken::new(),
        })
    }
}

impl ChatRevisionSubscription {
    /// First pull returns the latest revision (including zero); later pulls may skip
    /// intermediate commits. Only one pull may wait. Cancellation consumes nothing.
    /// None ends this handle; discard its scope's snapshots and do not resubscribe
    /// until the current account has been admitted again.
    pub async fn next(&self) -> Result<Option<ChatRevision>, TinkleError> {
        let result = tokio::select! { biased;
            _ = self.stop.cancelled() => return Ok(None),
            _ = self.scope.retired(&self.client) => return Ok(None),
            result = self.pull() => result,
        };
        match result {
            Err(TinkleError::SignedOut | TinkleError::Sync(_)) => {
                self.stop();
                Ok(None)
            }
            other => other,
        }
    }

    fn check(&self) -> Result<(), TinkleError> {
        if self.stop.is_cancelled() || self.scope.check(&self.client)? != self.source {
            return Err(closed());
        }
        Ok(())
    }

    // Dropping a future cannot interrupt SQLite. Keep the permit with the blocking
    // read so repeated cancellation never queues a second one for this handle.
    async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Storage, &str, u64) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, TinkleError> {
        let permit = self.reading.clone().lock_owned().await;
        let db = self.db.clone();
        let principal = self.scope.principal.clone();
        let incarnation = self.incarnation;
        read_db(move || {
            let _permit = permit;
            f(&db, &principal, incarnation)
        })
        .await
    }

    async fn pull(&self) -> Result<Option<ChatRevision>, TinkleError> {
        let mut last = self
            .delivered
            .try_lock()
            .map_err(|_| TinkleError::Subscription("chat revision pull already pending".into()))?;
        let mut wake = self.wake.clone();
        let mut authorization = self.client.session_state.authorization_changes();
        #[cfg(test)]
        let mut first_probe = true;
        loop {
            self.check()?;
            // Mark hints seen *before* the read. A commit during it remains observable.
            wake.borrow_and_update();
            let session = self
                .client
                .session_generation()
                .ok()
                .and_then(|g| self.client.session_state.preference_epoch(&g).map(|v| v.0));
            let retired = last.1.filter(|&old| Some(old) != session);
            let seen = last.0;
            let (revision, deadline) = self
                .read(move |db, p, i| {
                    if let Some(original) = retired {
                        db.retire_call_session(p, original)?;
                        db.retire_daily_session(p, original)?;
                        db.retire_billing_session(p, original)?;
                        db.retire_community_session(p, original)?;
                    }
                    db.chat_observation(p, i, seen)
                })
                .await?;
            last.1 = session;
            #[cfg(test)]
            if first_probe {
                first_probe = false;
                super::snapshots::tests::after_selection().await;
            }
            if let Some(revision) = revision {
                if self
                    .read(move |db, p, i| db.chat_revision(p, i, Some(revision)))
                    .await?
                    .is_some()
                {
                    continue;
                }
                self.check()?;
                last.0 = Some(revision);
                return Ok(Some(ChatRevision { revision }));
            }
            let expiry = async {
                let Some(millis) = deadline else {
                    return std::future::pending::<()>().await;
                };
                let at = UNIX_EPOCH + Duration::from_millis(millis.max(0) as u64);
                tokio::time::sleep(at.duration_since(SystemTime::now()).unwrap_or_default()).await;
            };
            tokio::select! {
                _ = wake.changed() => {},
                _ = authorization.changed() => {},
                _ = expiry => {},
            }
        }
    }

    /// Idempotently release this observer's pending pull, without stopping sync.
    pub fn stop(&self) {
        self.stop.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{liveness::LiveGeneration, session_review_tests::support, Enrollment};
    use tinkle_sdk_schema::proto as p;

    const ROOM: &str = "target:room:7";

    async fn offline() -> Client {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let c = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            db.clone(),
        );
        c.set_principal_user_id(42).await;
        let message = p::Message {
            target: Some(crate::client::parse_target_key(ROOM).unwrap()),
            message_id: 8,
            from_id: 7,
            accept_seq: Some(1),
            message: "private".into(),
            ..Default::default()
        };
        let ops = crate::cache_projector::project_message_to_ops(ROOM, &message).unwrap();
        db.apply_journal_page_fenced("user:42", ROOM, &ops, 1, 0)
            .unwrap();
        let socket = LiveGeneration::new(true, c.retirement.revision());
        c.session_state.network(socket.clone(), true);
        c.session_state.authentication(true);
        c.session_state.network(socket, false);
        assert!(!c.session_state.denied());
        c
    }

    fn deny(c: &Client) {
        let socket = LiveGeneration::new(true, c.retirement.revision());
        c.session_state.network(socket.clone(), true);
        c.session_state.authentication(true);
        c.session_state.denial(socket);
        assert!(c.session_state.denied());
        assert!(!c.retirement.has_pending_loss());
    }

    #[tokio::test]
    async fn denial_without_observer_blocks_one_shot_reads_but_not_disconnect() {
        let c = offline().await;
        assert_eq!(c.local_dialogs(42, 1).await.unwrap().len(), 1);
        assert_eq!(c.local_history(42, ROOM.into(), 1).await.unwrap().len(), 1);
        deny(&c);
        assert!(c.local_dialogs(42, 1).await.is_err());
        assert!(c.local_history(42, ROOM.into(), 1).await.is_err());
    }

    #[tokio::test]
    async fn denial_without_observer_stops_held_snapshot_and_revision_not_identity() {
        use crate::chats::snapshots::tests::HOLD;
        let c = offline().await;
        let observer = c.subscribe_chat_revisions(42).await.unwrap();
        let gates = (Arc::default(), Arc::default());
        let read = HOLD.scope(gates.clone(), c.chat_history_snapshot(42, ROOM.into(), 1));
        tokio::pin!(read);
        tokio::select! {
            _ = gates.0.notified() => {},
            _ = &mut read => panic!("snapshot escaped selection"),
        }
        deny(&c);
        gates.1.notify_one();
        assert!(observer.scope.check_identity(&c).is_ok());
        assert!(read.await.is_err());
        assert_eq!(observer.next().await.unwrap(), None);
        assert!(c.subscribe_chat_revisions(42).await.is_err());
    }
}
