//! The recovery profile owns a dedicated notification route. Its version does
//! not select the application format: only subscription to this exact stream does.
use super::*;
use crate::bot_runtime::BotStore;
use futures_util::FutureExt;
use std::sync::Mutex;
use syntra_core::{proto::RecoveryBatch, ErrorCode};
use syntra_runtime::recovery::{
    persistence::{
        DurableRecord, ExpectedPosition, PersistenceError, PersistenceScope, RecoveryPersistence,
    },
    wire::RecoveryLimits,
    wire_client::{
        Negotiation, RecoveryClient, RecoveryClientError, RecoveryEvent, SubscribeIntent,
    },
};
use tinkle_sdk_schema::{
    direct_messages,
    proto::{DirectMessageRecoveryBaselineReason as Reason, Message},
};
use tinkle_sdk_storage::{
    incoming::{Delivery, Position, Record},
    BotInboxDatabase, DialogCacheFence,
};
use tokio::time::timeout;

const STREAM: &[u8] = b"tinkle.v1/incoming-text/1";
const STEP: Duration = Duration::from_secs(5);
const MAX_REPLAY_PAGES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    Unavailable,
    Denied,
    Invalid,
    Storage,
    Retry,
    Gap,
}

impl From<RecoveryClientError> for Failure {
    fn from(error: RecoveryClientError) -> Self {
        use RecoveryClientError::*;
        match error {
            RecoveryUnavailable | Rpc(ErrorCode::Unimplemented) => Self::Unavailable,
            Rpc(ErrorCode::Unauthenticated | ErrorCode::PermissionDenied) => Self::Denied,
            StaleGeneration => Self::Gap,
            InvalidState | Unconfirmed => Self::Invalid,
            Persistence(_) | CommitUnknown | WorkerStopped => Self::Storage,
            _ => Self::Retry,
        }
    }
}

pub(crate) enum Recipient {
    Human {
        client: Box<Client>,
        proof: DialogCacheFence,
        manager: Arc<SyncManager>,
        expires: Option<prost_types::Timestamp>,
    },
    Bot {
        store: Arc<dyn BotStore>,
        version: u64,
        expires: Option<prost_types::Timestamp>,
    },
}

pub(crate) enum Database {
    Human(Arc<Storage>),
    Bot(BotInboxDatabase),
}

pub(crate) struct Binding {
    pub(crate) db: Database,
    pub(crate) inbox: Inbox,
    pub(crate) owner: i64,
    pub(crate) scope: Vec<u8>,
    pub(crate) recipient: Recipient,
}

impl Binding {
    pub(crate) fn storage(&self) -> &Storage {
        match &self.db {
            Database::Human(db) => db,
            Database::Bot(db) => db.storage(),
        }
    }

    fn current(&self) -> bool {
        match &self.recipient {
            Recipient::Human {
                client, expires, ..
            } => {
                crate::enrollment::unexpired(*expires)
                    && client.pending_message_withdrawals.load(Ordering::SeqCst) == 0
                    && client.check_owner_read(Some(self.owner)).is_ok()
            }
            Recipient::Bot { expires, .. } => {
                self.inbox.active() && crate::enrollment::unexpired(*expires)
            }
        }
    }

    async fn authorize(&self) -> Result<(), Failure> {
        if let Recipient::Bot { store, version, .. } = &self.recipient {
            let slot = timeout(STEP, store.load())
                .await
                .map_err(|_| Failure::Storage)?
                .map_err(|_| Failure::Storage)?;
            if slot.revision != *version || slot.record.is_none() {
                return Err(Failure::Denied);
            }
        }
        self.current().then_some(()).ok_or(Failure::Retry)
    }

    pub(crate) async fn record(self: &Arc<Self>) -> Result<Record, Failure> {
        let binding = self.clone();
        crate::cache_read::read_db(move || binding.inbox.record(binding.storage()))
            .await
            .map_err(|_| Failure::Storage)
    }

    pub(crate) async fn gap(self: &Arc<Self>) -> Result<i64, Failure> {
        self.authorize().await?;
        let record = self.record().await?;
        let binding = self.clone();
        crate::cache_read::read_db(move || {
            binding
                .inbox
                .require_gap(binding.storage(), &record, || binding.current())
        })
        .await
        .map_err(|_| Failure::Storage)
    }
}

// SQLite holds the actual projections, never a duplicate body in a checkpoint
// log. Only the baseline reason and its fixed cut are stream-local state.
fn state(pos: &Position) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(1 + pos.baseline.len());
    bytes.push(pos.reason as u8);
    bytes.extend_from_slice(&pos.baseline);
    bytes
}

fn durable(pos: Position) -> DurableRecord {
    DurableRecord {
        generation: pos.generation,
        application_state: state(&pos),
        checkpoint: pos.checkpoint,
    }
}

enum Change {
    Install(Reason, [u8; 16]),
    Entry(Option<Box<Message>>),
}

struct Offer {
    before: Option<Position>,
    after: Position,
    change: Change,
}

struct Store {
    binding: Arc<Binding>,
    pending: Mutex<Option<Offer>>,
    stopped: CancelToken,
    conn: Initiator,
}

#[derive(Clone)]
struct Persistence(Arc<Store>);

impl Store {
    fn current(&self) -> bool {
        !self.stopped.is_cancelled() && !self.conn.is_closed() && self.binding.current()
    }

    fn check(&self, scope: &PersistenceScope) -> Result<(), PersistenceError> {
        if !self.current()
            || scope.principal_scope() != self.binding.scope
            || scope.stable_stream() != STREAM
        {
            return Err(PersistenceError::Conflict);
        }
        Ok(())
    }

    fn offer(
        &self,
        before: Option<Position>,
        after: Position,
        change: Change,
    ) -> Result<Vec<u8>, Failure> {
        let mut pending = self.pending.lock().map_err(|_| Failure::Storage)?;
        if pending.is_some() || !self.current() {
            return Err(Failure::Invalid);
        }
        let bytes = state(&after);
        *pending = Some(Offer {
            before,
            after,
            change,
        });
        Ok(bytes)
    }
}

fn persistence_error(error: StorageError) -> PersistenceError {
    match error {
        StorageError::CacheScopeChanged | StorageError::IntentConflict => {
            PersistenceError::Conflict
        }
        StorageError::Unavailable(_) => PersistenceError::CommitUnknown,
        _ => PersistenceError::Corrupt,
    }
}

impl RecoveryPersistence for Persistence {
    fn load(&self, scope: &PersistenceScope) -> Result<Option<DurableRecord>, PersistenceError> {
        self.0.check(scope)?;
        let b = &self.0.binding;
        let loaded = b.inbox.record(b.storage()).map_err(persistence_error)?;
        self.0.check(scope)?;
        Ok(loaded.position.map(durable))
    }

    fn commit(
        &mut self,
        scope: &PersistenceScope,
        expected: Option<&ExpectedPosition>,
        record: DurableRecord,
    ) -> Result<(), PersistenceError> {
        let store = &self.0;
        store.check(scope)?;
        let b = &store.binding;
        let human = match &b.recipient {
            Recipient::Human { client, .. } => Some(client),
            Recipient::Bot { .. } => None,
        };
        // Syntra calls the native store on a blocking worker. A dropped waiter
        // cannot release this lease while a database write is in flight.
        let _commit = human.map(|c| c.checkpoint_save.blocking_lock());
        let _socket = human
            .map(|c| c.cloud_commit_guard())
            .transpose()
            .map_err(|_| PersistenceError::Conflict)?;
        let offer = store
            .pending
            .lock()
            .map_err(|_| PersistenceError::Unavailable)?
            .take();
        let Some(offer) = offer else {
            return if self.load(scope)?.as_ref() == Some(&record) {
                Ok(())
            } else {
                Err(PersistenceError::Conflict)
            };
        };
        if offer
            .before
            .as_ref()
            .map(|p| (p.generation, p.checkpoint.as_slice()))
            != expected.map(|p| (p.generation, p.checkpoint.as_slice()))
            || record != durable(offer.after.clone())
        {
            return Err(PersistenceError::Conflict);
        }
        let ops;
        let delivery = match (&offer.change, &b.recipient) {
            (Change::Install(reason, id), _) => Delivery::Baseline(*reason, *id),
            (Change::Entry(None), _) => Delivery::Advance,
            (Change::Entry(Some(m)), Recipient::Bot { .. }) => Delivery::Bot(m),
            (Change::Entry(Some(m)), Recipient::Human { client, proof, .. }) => {
                ops = crate::cache_projector::project_addition(b.owner, &client.cloud_namespace, m)
                    .map_err(|_| PersistenceError::Corrupt)?;
                Delivery::Human(proof, &ops)
            }
        };
        store.check(scope)?;
        let refresh = b
            .inbox
            .commit(
                b.storage(),
                offer.before.as_ref(),
                &offer.after,
                delivery,
                || store.current(),
            )
            .map_err(persistence_error)?;
        store.check(scope)?;
        if let Recipient::Human {
            client, manager, ..
        } = &b.recipient
        {
            if refresh {
                let generation = client
                    .bound_transfer_generation()
                    .ok_or(PersistenceError::Conflict)?;
                manager.cloud_hints.fetch_add(1, Ordering::SeqCst);
                generation.dialogs.hint(&[]);
            }
        }
        Ok(())
    }
}

/// Stop-and-wait: one offered entry, one transaction and one confirmation.
pub(crate) struct Stream {
    store: Arc<Store>,
    client: RecoveryClient<Persistence>,
    handle: Vec<u8>,
    position: Option<Position>,
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.store.stopped.cancel();
    }
}

impl Stream {
    #[cfg(test)]
    pub(crate) fn queue(&self) -> syntra_runtime::recovery::wire_client::InboxCounts {
        self.client.inbox().counts()
    }

    pub(crate) async fn open(conn: Initiator, binding: Arc<Binding>) -> Result<Self, Failure> {
        binding.authorize().await?;
        let record = binding.record().await?;
        if matches!(record.phase, Phase::Gap(_)) {
            return Err(Failure::Gap);
        }
        let limits = RecoveryLimits {
            subscriptions_per_connection: 1,
            queued_messages_per_stream: 32,
            // Replay and early live entries share the same bounded inbox.
            // Reserve room for framing and a concurrent live suffix.
            replay_batches: 16,
            replay_bytes: 240 * 1024,
            snapshot_pages: 1,
            reply_retries: 1,
            ..Default::default()
        };
        let store = Arc::new(Store {
            binding: binding.clone(),
            pending: Mutex::default(),
            stopped: CancelToken::new(),
            conn: conn.clone(),
        });
        let client = RecoveryClient::new(
            conn,
            binding.scope.clone(),
            Persistence(store.clone()),
            limits,
        )?;
        let mut stream = Self {
            store,
            client,
            handle: vec![],
            position: record.position.clone(),
        };
        if matches!(
            stream.client.negotiate().await?,
            Negotiation::RecoveryUnavailable
        ) {
            return Err(Failure::Unavailable);
        }
        if let Phase::Setup(reason, id) = record.phase {
            stream.install(record, reason, id).await?;
        }
        timeout(Duration::from_secs(60), stream.resume())
            .await
            .map_err(|_| Failure::Retry)??;
        Ok(stream)
    }

    async fn install(
        &mut self,
        record: Record,
        reason: Reason,
        id: [u8; 16],
    ) -> Result<(), Failure> {
        let intent = match reason {
            Reason::Initial => b"/initial/".as_slice(),
            Reason::Gap => b"/gap/".as_slice(),
            _ => return Err(Failure::Invalid),
        };
        let selector = [STREAM, intent, &id].concat();
        let sub = self
            .client
            .subscribe(
                selector,
                STREAM.to_vec(),
                SubscribeIntent::SnapshotCurrentGeneration,
            )
            .await
            .map_err(subscription_failure)?;
        if sub.restored != self.position.clone().map(durable) {
            return Err(Failure::Storage);
        }
        let response = sub.response;
        let handle = &response.subscription_handle;
        // Persist the first provider cut before another request can fail.
        let cut = response.catchup_boundary;
        let generation = response.generation;
        let b = self.store.binding.clone();
        let original = cut.clone();
        let pinned = crate::cache_read::read_db(move || {
            b.inbox
                .pin_offer(b.storage(), &record, generation, &original, || b.current())
        })
        .await
        .map_err(|_| Failure::Storage)?;
        if !pinned {
            return Err(Failure::Gap);
        }
        let descriptor = self
            .client
            .snapshot_offer(handle)
            .await
            .map_err(|e| operation_failure(&mut self.client, handle, e))?;
        if descriptor.total_pages != 1 || descriptor.boundary_checkpoint != cut {
            return Err(Failure::Invalid);
        }
        self.client
            .snapshot_fetch(handle, 0)
            .await
            .map_err(|e| operation_failure(&mut self.client, handle, e))?;
        let bytes = self.client.snapshot_bytes(handle)?;
        match direct_messages::baseline(&bytes) {
            Ok(received) if received == reason => (),
            Ok(Reason::Gap) => return Err(Failure::Gap),
            _ => return Err(Failure::Invalid),
        }
        let pos = Position {
            generation,
            baseline: cut.clone(),
            checkpoint: cut,
            reason,
        };
        self.store.binding.authorize().await?;
        let state = self.store.offer(
            self.position.clone(),
            pos.clone(),
            Change::Install(reason, id),
        )?;
        self.client
            .install_and_confirm(handle, state)
            .await
            .map_err(|e| operation_failure(&mut self.client, handle, e))?;
        self.position = Some(pos);
        // Setup retries are pinned to an earlier cut. A fresh subscription
        // covers the intervening suffix even if there was never a live socket.
        self.client.unsubscribe(handle).await?;
        self.handle = response.subscription_handle;
        Ok(())
    }

    async fn resume(&mut self) -> Result<(), Failure> {
        self.store.binding.authorize().await?;
        let sub = self
            .client
            .subscribe(
                [STREAM, b"/resume"].concat(),
                STREAM.to_vec(),
                SubscribeIntent::ResumeDurable,
            )
            .await
            .map_err(subscription_failure)?;
        if sub.restored.is_none() || sub.restored != self.position.clone().map(durable) {
            return Err(Failure::Storage);
        }
        let upper = sub.response.catchup_boundary;
        let old = std::mem::replace(&mut self.handle, sub.response.subscription_handle);
        if !old.is_empty() {
            // Unsubscribe retires its own handle locally. Never interpret that
            // terminal event as a gap or completion for the new subscription.
            match timeout(STEP, self.client.next_event())
                .await
                .map_err(|_| Failure::Retry)??
            {
                RecoveryEvent::RecoveryNeeded { handle, .. } if handle == old => (),
                _ => return Err(Failure::Invalid),
            }
        }
        // Stop even a responsive, advancing peer at a finite round budget.
        // A later subscription starts at the last applied position.
        for index in 0..MAX_REPLAY_PAGES {
            let page = self
                .client
                .replay_page(&self.handle)
                .await
                .map_err(|e| operation_failure(&mut self.client, &self.handle, e))?;
            for _ in 0..page.batch_payloads.len() {
                timeout(STEP, self.receive())
                    .await
                    .map_err(|_| Failure::Retry)??;
            }
            let current = self.position.as_ref().ok_or(Failure::Invalid)?;
            if current.checkpoint != page.result_checkpoint {
                return Err(Failure::Invalid);
            }
            if page.continuation_marker.is_empty() {
                if current.checkpoint != upper {
                    return Err(Failure::Invalid);
                }
                break;
            }
            if index + 1 == MAX_REPLAY_PAGES {
                return Err(Failure::Retry);
            }
            tokio::task::yield_now().await;
        }
        match timeout(STEP, self.client.next_event())
            .await
            .map_err(|_| Failure::Retry)??
        {
            RecoveryEvent::CaughtUp { handle } if handle == self.handle => {
                self.store.binding.authorize().await
            }
            other => Err(control(other)),
        }
    }

    pub(crate) async fn receive(&mut self) -> Result<(), Failure> {
        match self.client.next_event().await? {
            RecoveryEvent::Batch { batch } => self.apply(batch).await,
            other => Err(control(other)),
        }
    }

    async fn apply(&mut self, batch: RecoveryBatch) -> Result<(), Failure> {
        let prior = self.position.as_ref().ok_or(Failure::Invalid)?;
        if batch.subscription_handle != self.handle
            || batch.generation != prior.generation
            || batch.predecessor_checkpoint != prior.checkpoint
            || batch.result_checkpoint == prior.checkpoint
        {
            return Err(Failure::Invalid);
        }
        let message = direct_messages::entry(&batch.batch_payload, self.store.binding.owner)
            .map_err(|_| Failure::Invalid)?;
        if let Some(body) = &message {
            if crate::services::entities(&body.message, &body.entities).is_err()
                || body.reply_to.as_ref().is_some_and(|reply| {
                    crate::services::entities(&reply.quote_text, &reply.quote_entities).is_err()
                })
                || !crate::chats::engagement::valid_engagement(body)
            {
                return Err(Failure::Invalid);
            }
        }
        let next = Position {
            checkpoint: batch.result_checkpoint,
            ..prior.clone()
        };
        self.store.binding.authorize().await?;
        let state = self.store.offer(
            Some(prior.clone()),
            next.clone(),
            Change::Entry(message.map(Box::new)),
        )?;
        self.client
            .persist_and_confirm(&self.handle, state)
            .await
            .map_err(|e| operation_failure(&mut self.client, &self.handle, e))?;
        self.position = Some(next);
        Ok(())
    }
}

fn subscription_failure(error: RecoveryClientError) -> Failure {
    // On this binding a rejected start position or an expired attempt cannot
    // select a replacement cut. The consumer must report a gap first.
    match error {
        RecoveryClientError::Rpc(ErrorCode::FailedPrecondition) => Failure::Gap,
        other => other.into(),
    }
}

fn operation_failure(
    client: &mut RecoveryClient<Persistence>,
    expected: &[u8],
    error: RecoveryClientError,
) -> Failure {
    // A retention control can precede its RPC result. Only a matching provider
    // signal justifies a gap; local overflow and interrupted requests resume.
    if matches!(
        error,
        RecoveryClientError::RecoveryNeeded
            | RecoveryClientError::Rpc(ErrorCode::FailedPrecondition)
    ) {
        match client.next_event().now_or_never() {
            Some(Ok(
                RecoveryEvent::SnapshotRequired { handle }
                | RecoveryEvent::RecoveryNeeded {
                    handle,
                    next_generation: Some(_),
                    ..
                },
            )) if handle == expected => return Failure::Gap,
            _ => (),
        }
    }
    error.into()
}

fn control(event: RecoveryEvent) -> Failure {
    match event {
        RecoveryEvent::SnapshotRequired { .. }
        | RecoveryEvent::RecoveryNeeded {
            next_generation: Some(_),
            ..
        } => Failure::Gap,
        RecoveryEvent::RecoveryNeeded { .. } => Failure::Retry,
        _ => Failure::Invalid,
    }
}
