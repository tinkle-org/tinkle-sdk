//! One durable consumer per recipient in a protected database. An empty database
//! is not evidence of first use. Positions are opaque, including after a gap.
use super::*;
use rusqlite::TransactionBehavior::Immediate;
use std::sync::Arc;
use tinkle_sdk_schema::proto::{DirectMessageRecoveryBaselineReason as Reason, Message};
use StorageError::CacheScopeChanged;

pub mod bot;

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS incoming_stream_v1(
            principal TEXT PRIMARY KEY, deployment TEXT NOT NULL, consumer TEXT NOT NULL, repair_scope TEXT,
            db TEXT NOT NULL, cache INTEGER NOT NULL, worker BLOB NOT NULL CHECK(length(worker)=16),
            gap INTEGER CHECK(gap>0), attempt BLOB CHECK(length(attempt)=16),
            setup INTEGER CHECK(setup IN (1,2)), offered BLOB, offered_generation BLOB,
            reason INTEGER CHECK(reason IN (1,2)), baseline BLOB, generation BLOB, checkpoint BLOB,
            CHECK((attempt IS NULL)=(setup IS NULL) AND (gap IS NULL OR setup IS NULL)),
            CHECK((offered IS NULL)=(offered_generation IS NULL) AND (offered IS NULL OR setup IS NOT NULL)),
            CHECK((checkpoint IS NULL)=(reason IS NULL) AND (baseline IS NULL)=(reason IS NULL)
                AND (generation IS NULL)=(reason IS NULL)),
            CHECK(checkpoint IS NOT NULL OR setup IS NOT NULL OR gap IS NOT NULL));
         CREATE TABLE IF NOT EXISTS incoming_arrivals_v1(
            principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
            message_id INTEGER NOT NULL CHECK(message_id>0), accept_seq INTEGER NOT NULL CHECK(accept_seq>0),
            PRIMARY KEY(principal,deployment,target,message_id)) WITHOUT ROWID;",
    )?;
    tx.execute_batch(bot::SCHEMA)?;
    Ok(())
}

/// A write lease, not a credential. Claiming a replacement retires earlier workers,
/// including one still awaiting an application write on another connection.
#[derive(Clone)]
pub struct Inbox {
    principal: String,
    deployment: String,
    consumer: String,
    repairs: Option<String>,
    worker: [u8; 16],
    cache: u64,
    bot_current: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

pub enum Consumer<'a> {
    Human {
        session: &'a str,
        repairs: &'a str,
    },
    /// A local retirement flag. Must not perform I/O or reenter storage.
    Bot(Arc<dyn Fn() -> bool + Send + Sync>),
}

#[derive(Clone, PartialEq, Eq)]
pub enum Phase {
    Setup(Reason, [u8; 16]),
    Gap(i64),
    Resume,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Position {
    pub generation: u64,
    pub checkpoint: Vec<u8>,
    pub reason: Reason,
    pub baseline: Vec<u8>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Record {
    pub phase: Phase,
    pub position: Option<Position>,
}

pub enum Delivery<'a> {
    Baseline(Reason, [u8; 16]),
    Human(&'a DialogCacheFence, &'a CacheOps),
    Bot(&'a Message),
    Advance,
}

fn reason(n: i32) -> Result<Reason, StorageError> {
    match Reason::try_from(n) {
        Ok(r @ (Reason::Initial | Reason::Gap)) => Ok(r),
        _ => Err(CacheScopeChanged),
    }
}

fn valid_position(generation: u64, checkpoint: &[u8]) -> bool {
    generation != 0 && (1..=4096).contains(&checkpoint.len())
}

impl Inbox {
    /// `fresh` requires affirmative first-use evidence from the host. Never
    /// allocate a second setup attempt on reconnect or over a retained position.
    pub fn claim(
        db: &Storage,
        owner: i64,
        deployment: &str,
        consumer: Consumer<'_>,
        cache: u64,
        fresh: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let principal = format!("user:{owner}");
        check_account_principal(&principal)?;
        let (consumer, repairs, bot_current) = match consumer {
            Consumer::Human { session, repairs }
                if valid_account_scope_key(session) && valid_account_scope_key(repairs) =>
            {
                (format!("human:{session}"), Some(repairs.to_owned()), None)
            }
            Consumer::Human { .. } => return Err(CacheScopeChanged),
            Consumer::Bot(check) => ("bot".to_owned(), None, Some(check)),
        };
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        bot_database::require_inbox_purpose(&tx, bot_current.is_some())?;
        if !valid_account_scope_key(deployment)
            || Storage::cache_incarnation(&tx, &principal)? != cache
        {
            return Err(CacheScopeChanged);
        }
        let database = Storage::authored_database_id(&tx)?;
        let worker = tx.query_row(
            "INSERT INTO incoming_stream_v1(principal,deployment,consumer,db,cache,worker,gap,attempt,setup)
             VALUES(?1,?2,?3,?4,?5,randomblob(16),
                CASE WHEN NOT ?6 THEN 1+(random() & 4611686018427387903) END,
                CASE WHEN ?6 THEN randomblob(16) END, CASE WHEN ?6 THEN 1 END)
             ON CONFLICT(principal) DO UPDATE SET worker=excluded.worker
                WHERE deployment=excluded.deployment AND consumer=excluded.consumer
                AND db=excluded.db AND cache=excluded.cache
             RETURNING worker",
            params![principal, deployment, consumer, database, i64::try_from(cache).map_err(|_| CacheScopeChanged)?, fresh],
            |r| r.get(0),
        ).optional()?.ok_or(CacheScopeChanged)?;
        let inbox = Self {
            principal,
            deployment: deployment.to_owned(),
            consumer,
            repairs,
            worker,
            cache,
            bot_current,
        };
        inbox.read(&tx)?;
        if let Some(repairs) = &inbox.repairs {
            // Rotation keeps the session ID but changes the installation key
            // used by the foreground repair queue. Transfer demand, never access.
            tx.execute(
                "INSERT INTO message_repairs_v1(principal,deployment,target,pass)
                 SELECT r.principal,?2,r.target,NULL FROM message_repairs_v1 r
                 JOIN incoming_stream_v1 i ON i.principal=r.principal AND i.repair_scope=r.deployment
                 WHERE r.principal=?1 AND i.repair_scope<>?2 AND r.target GLOB 'target:user:*'
                 ON CONFLICT(principal,deployment,target) DO UPDATE SET pass=NULL",
                params![inbox.principal, repairs],
            )?;
            tx.execute(
                "UPDATE incoming_stream_v1 SET repair_scope=?2 WHERE principal=?1",
                params![inbox.principal, repairs],
            )?;
        }
        if !current() || !inbox.active() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(inbox)
    }

    pub fn active(&self) -> bool {
        self.bot_current.as_ref().is_none_or(|check| check())
    }

    fn check_bot(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        if self.repairs.is_some() {
            return Err(CacheScopeChanged);
        }
        self.read(tx).map(drop)
    }

    fn read(&self, tx: &Transaction<'_>) -> Result<Record, StorageError> {
        if !self.active() || Storage::cache_incarnation(tx, &self.principal)? != self.cache {
            return Err(CacheScopeChanged);
        }
        bot_database::require_inbox_purpose(tx, self.bot_current.is_some())?;
        let mut query = tx.prepare(
            "SELECT gap,attempt,setup,reason,baseline,generation,checkpoint FROM incoming_stream_v1
             WHERE principal=?1 AND deployment=?2 AND consumer=?3 AND worker=?4 AND cache=?5
             AND db=(SELECT value FROM meta WHERE key='authored_database_id')",
        )?;
        let mut rows = query.query(params![
            self.principal,
            self.deployment,
            self.consumer,
            self.worker,
            i64::try_from(self.cache).map_err(|_| CacheScopeChanged)?
        ])?;
        let r = rows.next()?.ok_or(CacheScopeChanged)?;
        let position = if let Some(n) = r.get::<_, Option<i32>>(3)? {
            let pos = Position {
                reason: reason(n)?,
                baseline: r.get(4)?,
                generation: u64::from_be_bytes(r.get(5)?),
                checkpoint: r.get(6)?,
            };
            if !valid_position(pos.generation, &pos.checkpoint)
                || !valid_position(pos.generation, &pos.baseline)
            {
                return Err(CacheScopeChanged);
            }
            Some(pos)
        } else {
            None
        };
        let phase = match (r.get(0)?, r.get(1)?, r.get(2)?) {
            (Some(id), None, None) if id > 0 => Phase::Gap(id),
            (None, Some(attempt), Some(n)) if attempt != [0; 16] => {
                let reason = reason(n)?;
                if reason == Reason::Initial && position.is_some() {
                    return Err(CacheScopeChanged);
                }
                Phase::Setup(reason, attempt)
            }
            (None, None, None) if position.is_some() => Phase::Resume,
            _ => return Err(CacheScopeChanged),
        };
        Ok(Record { phase, position })
    }

    pub fn record(&self, db: &Storage) -> Result<Record, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.read(&tx)
    }

    /// Remember the decision even if the process exits before the application sees it.
    pub fn require_gap(
        &self,
        db: &Storage,
        expected: &Record,
        current: impl FnOnce() -> bool,
    ) -> Result<i64, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        if self.read(&tx)? != *expected {
            return Err(CacheScopeChanged);
        }
        let id = tx.query_row(
            "UPDATE incoming_stream_v1 SET gap=coalesce(gap,1+(random() & 4611686018427387903)),
                setup=NULL,attempt=NULL,offered=NULL,offered_generation=NULL WHERE principal=? RETURNING gap",
            [&self.principal], |r| r.get(0),
        )?;
        if !current() || !self.active() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(id)
    }

    /// Only the displayed local decision may reserve a reset. No checkpoint changes yet.
    pub fn accept_gap(
        &self,
        db: &Storage,
        id: i64,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        if id <= 0 || self.read(&tx)?.phase != Phase::Gap(id) {
            return Err(CacheScopeChanged);
        }
        tx.execute("UPDATE incoming_stream_v1 SET gap=NULL,setup=2,attempt=randomblob(16) WHERE principal=?", [&self.principal])?;
        if !current() || !self.active() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Pin an offer before fetching its body. An uncertain attempt cannot move
    /// the cut even if a different descriptor arrives after a reconnect.
    pub fn pin_offer(
        &self,
        db: &Storage,
        expected: &Record,
        generation: u64,
        cut: &[u8],
        current: impl FnOnce() -> bool,
    ) -> Result<bool, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        if !valid_position(generation, cut)
            || !matches!(expected.phase, Phase::Setup(..))
            || self.read(&tx)? != *expected
        {
            return Err(CacheScopeChanged);
        }
        let pinned = tx.execute(
            "UPDATE incoming_stream_v1 SET offered=?1,offered_generation=?2 WHERE principal=?3
             AND (offered IS NULL OR (offered=?1 AND offered_generation=?2))",
            params![cut, generation.to_be_bytes(), self.principal],
        )? == 1;
        if !current() || !self.active() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(pinned)
    }

    /// Validate the predecessor under the same write lock as the projection.
    /// Return whether to wake the human repair owner after commit. A filtered
    /// prefix never names a hidden item or implies a removal.
    pub fn commit(
        &self,
        db: &Storage,
        expected: Option<&Position>,
        next: &Position,
        delivery: Delivery<'_>,
        current: impl FnOnce() -> bool,
    ) -> Result<bool, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let record = self.read(&tx)?;
        if !valid_position(next.generation, &next.checkpoint)
            || record.position.as_ref() != expected
        {
            return Err(CacheScopeChanged);
        }
        let mut refresh = false;
        match delivery {
            Delivery::Baseline(reason, attempt) => {
                if record.phase != Phase::Setup(reason, attempt) || reason != next.reason
                    || next.baseline != next.checkpoint || !tx.query_row(
                        "SELECT offered IS ?1 AND offered_generation IS ?2 FROM incoming_stream_v1 WHERE principal=?3",
                        params![next.checkpoint, next.generation.to_be_bytes(), self.principal], |r| r.get::<_,bool>(0),
                    )? {
                    return Err(CacheScopeChanged);
                }
                if let (Reason::Gap, Some(repairs)) = (reason, &self.repairs) {
                    reconcile(&tx, &self.principal, repairs)?;
                    refresh = true;
                }
            }
            entry => {
                let old = expected.ok_or(CacheScopeChanged)?;
                if record.phase != Phase::Resume
                    || next.generation != old.generation
                    || next.checkpoint == old.checkpoint
                    || next.reason != old.reason
                    || next.baseline != old.baseline
                {
                    return Err(CacheScopeChanged);
                }
                match (entry, &self.repairs) {
                    (Delivery::Human(proof, ops), Some(repairs)) => {
                        refresh = self.project(&tx, proof, repairs, ops)?;
                    }
                    (Delivery::Bot(m), None)
                        if tinkle_sdk_schema::direct_messages::incoming(m, self.owner()?) =>
                    {
                        bot::enqueue(&tx, self, m)?
                    }
                    (Delivery::Advance, _) => (),
                    _ => return Err(CacheScopeChanged),
                }
            }
        }
        tx.execute(
            "UPDATE incoming_stream_v1 SET attempt=NULL,setup=NULL,offered=NULL,offered_generation=NULL,
             reason=?1,baseline=?2,generation=?3,checkpoint=?4 WHERE principal=?5",
            params![next.reason as i32, next.baseline, next.generation.to_be_bytes(), next.checkpoint, self.principal],
        )?;
        if !current() || !self.active() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(refresh)
    }

    fn owner(&self) -> Result<i64, StorageError> {
        self.principal
            .strip_prefix("user:")
            .and_then(|s| s.parse().ok())
            .ok_or(CacheScopeChanged)
    }

    fn project(
        &self,
        tx: &Transaction<'_>,
        proof: &DialogCacheFence,
        repairs: &str,
        ops: &CacheOps,
    ) -> Result<bool, StorageError> {
        let [m] = ops.messages.as_slice() else {
            return Err(CacheScopeChanged);
        };
        let p = &self.principal;
        let target = &m.conversation_key;
        let scope = Storage::dialog_scope_tx(tx, p)?;
        let revision = ops.message_body_revisions.first().map_or(0, |&(_, r)| r);
        if !matches!(proof.message_admission, MessageAdmission::Live { .. })
            || proof.snapshot.principal != *p
            || proof.snapshot.database_id != scope.snapshot.database_id
            || proof.incarnation != self.cache
            || ops.incoming_text.as_ref() != Some(&self.deployment)
            || !ops.remove_messages.is_empty()
            || !ops.body_invalidations.is_empty()
            || !ops.dialogs.is_empty()
            || !ops.users.is_empty()
            || !ops.chats.is_empty()
            || !ops.read_state_scopes.is_empty()
            || !ops.entity_files.is_empty()
            || !ops.replace_entity_files.is_empty()
            || !proof.permits_body(tx, &scope, target, m.message_id, revision)?
        {
            return Err(CacheScopeChanged);
        }
        let fence = Storage::message_scope_tx(tx, p, target)?;
        let visible = Storage::apply_page_tx(
            tx,
            p,
            target,
            ops,
            fence.generation,
            CacheWrite::Update(&fence),
        )?;
        if visible.is_empty() {
            let removed = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM message_tombstones WHERE principal=? AND conversation_key=? AND message_id=?)",
                params![p, target, m.message_id],
                |r| r.get::<_, bool>(0),
            )?;
            return removed.then_some(false).ok_or(CacheScopeChanged);
        }
        if chat_queries::revision(tx, p)? == scope.revision {
            return Ok(false);
        }
        tx.execute("INSERT INTO message_repairs_v1 VALUES(?,?,?,NULL)
            ON CONFLICT(principal,deployment,target) DO UPDATE SET pass=NULL WHERE pass IS NOT NULL",
            params![p,repairs,target])?;
        Ok(true)
    }
}

/// Only an authoritative dialog refresh supplies absolute unread state. A first
/// arrival invalidates the old count once; duplicates and body edits never add to it.
pub(super) fn record_arrival(
    tx: &Transaction<'_>,
    p: &str,
    source: &str,
    target: &str,
    ops: &CacheOps,
    visible: &[i64],
) -> Result<(), StorageError> {
    let [m] = ops.messages.as_slice() else {
        return Err(CacheScopeChanged);
    };
    if !valid_account_scope_key(source)
        || m.from_id <= 0
        || m.from_id != m.peer_id
        || m.peer_kind != "user"
        || target != format!("target:user:{}", m.from_id)
        || p == format!("user:{}", m.from_id)
        || !matches!(m.accept_seq, Some(1..))
    {
        return Err(CacheScopeChanged);
    }
    if visible.is_empty() {
        return Ok(());
    }
    let key = params![p, source, target, m.message_id, m.accept_seq];
    let added = tx.execute(
        "INSERT INTO incoming_arrivals_v1 VALUES(?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
        key,
    )?;
    if added == 0 {
        if !tx.query_row(
            "SELECT accept_seq=?5 FROM incoming_arrivals_v1 WHERE principal=?1 AND deployment=?2 AND target=?3 AND message_id=?4",
            key, |r|r.get::<_,bool>(0),
        )? { return Err(StorageError::IntentConflict); }
    } else {
        tx.execute(
            "UPDATE dialogs SET read_state_pending=1 WHERE principal=?1 AND peer_kind='user' AND peer_id=?2
             AND read_state_pending=0 AND NOT EXISTS(
                SELECT 1 FROM messages WHERE principal=?1 AND conversation_key=?3 AND message_id=dialogs.top_message AND accept_seq>=?4)",
            params![p,m.peer_id,target,m.accept_seq],
        )?;
    }
    Ok(())
}

fn reconcile(tx: &Transaction<'_>, p: &str, repairs: &str) -> Result<(), StorageError> {
    tx.execute(
        "INSERT INTO message_repairs_v1(principal,deployment,target,pass)
         SELECT ?1,?2,target,NULL FROM (
             SELECT stream AS target FROM stream_state WHERE principal=?1 AND valid AND stream GLOB 'target:user:*'
             UNION SELECT 'target:user:'||peer_id FROM dialogs WHERE principal=?1 AND peer_kind='user'
             UNION SELECT DISTINCT conversation_key FROM messages WHERE principal=?1 AND conversation_key GLOB 'target:user:*')
         WHERE true ON CONFLICT(principal,deployment,target) DO UPDATE SET pass=NULL", params![p,repairs])?;
    tx.execute("DELETE FROM dialog_coverage WHERE principal=?", [p])?;
    tx.execute(
        "DELETE FROM history_pages WHERE principal=? AND conversation_key GLOB 'target:user:*'",
        [p],
    )?;
    tx.execute(
        "UPDATE dialogs SET read_state_pending=1 WHERE principal=? AND peer_kind='user'",
        [p],
    )?;
    Ok(())
}

#[cfg(test)]
fn test_bot_db() -> (tempfile::TempDir, BotInboxDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let db = create_bot_inbox(&dir.path().join("bot.sqlite")).unwrap();
    (dir, db)
}

#[cfg(test)]
fn test_bot(db: &Storage) -> Inbox {
    Inbox::claim(
        db,
        42,
        "test",
        Consumer::Bot(Arc::new(|| true)),
        db.cache_principal_incarnation("user:42").unwrap(),
        true,
        || true,
    )
    .unwrap()
}

#[cfg(test)]
mod tests;
