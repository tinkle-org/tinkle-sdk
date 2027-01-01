//! Installation-local recipient progress, separate from all per-target journals.
use super::*;
use crate::cloud::Pass;

mod benefits;
#[doc(hidden)]
pub mod bots;
#[doc(hidden)]
pub mod calls;
mod channel;
pub use channel::{ChannelReads, ChannelRepair};
mod engagement;
mod history;
pub use engagement::{EngagementRead, EngagementRefresh, ReactionIntent};
#[doc(hidden)]
pub use history::DialogRefresh;
mod messages;
#[doc(hidden)]
pub mod publications;
mod reactions;
pub use reactions::{ReactionScope, RecentReaction, RecentReactions};
mod representations;
pub use representations::Representation;
#[doc(hidden)]
pub mod rooms;
mod settlement;
pub use settlement::Acceptances;
mod stickers;
pub use stickers::{
    LocalOwnedSticker, LocalSticker, LocalStickerLibrary, LocalStickerPack,
    LocalStickerPackPreview, StickerCollectionRead, StickerDiscovery, StickerPackCollection,
    StickerPackDetails, StickerPackRows, StickerPackSearch, StickerPackWindow, StickerRefresh,
    StickerSearchRows, StickerSearchWindow,
};
mod threads;
pub use threads::{ThreadAdvance, ThreadCipher, ThreadRefresh, ThreadWork};
mod account;
pub use account::AccountWithdrawal;
pub(crate) use account::Installation;
mod visual_jobs;
pub(crate) use visual_jobs::check_assets;
pub use visual_jobs::VisualJobs;

pub(super) fn install(tx: &Transaction<'_>, upgrade_catalog: bool) -> Result<(), StorageError> {
    tx.execute_batch("
CREATE TABLE IF NOT EXISTS projection_generations(
    principal TEXT PRIMARY KEY, generation INTEGER NOT NULL CHECK(typeof(generation)='integer' AND generation>0));
CREATE TABLE IF NOT EXISTS body_read_epochs(
    principal TEXT NOT NULL, target TEXT NOT NULL, epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0),
    PRIMARY KEY(principal,target));
CREATE TABLE IF NOT EXISTS conversation_quarantine(
    principal TEXT NOT NULL, target TEXT NOT NULL, PRIMARY KEY(principal,target));
CREATE TABLE IF NOT EXISTS recipient_updates_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
    checkpoint BLOB NOT NULL CHECK(length(checkpoint) BETWEEN 1 AND 16384),
    pending INTEGER NOT NULL CHECK(pending IN (0,1,2)), partial INTEGER NOT NULL CHECK(partial IN (0,1)),
    sessions INTEGER NOT NULL, config INTEGER NOT NULL, actions INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment));
CREATE TABLE IF NOT EXISTS recipient_round_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    checkpoint BLOB NOT NULL CHECK(length(checkpoint) BETWEEN 1 AND 16384),
    PRIMARY KEY(principal,deployment,checkpoint),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS recipient_targets_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    PRIMARY KEY(principal,deployment,target));
CREATE TABLE IF NOT EXISTS recipient_discovery_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, source TEXT NOT NULL,
    armed_pass INTEGER, exhausted_pass INTEGER,
    created_at INTEGER NOT NULL DEFAULT (unixepoch()), updated_at INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY(principal,deployment),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE) WITHOUT ROWID;")?;
    engagement::install(tx)?;
    tx.execute_batch(messages::SCHEMA)?;
    tx.execute_batch(channel::SCHEMA)?;
    tx.execute_batch(threads::SCHEMA)?;
    tx.execute_batch(account::SCHEMA)?;
    tx.execute_batch(history::SCHEMA)?;
    stickers::migrate_clocks(tx)?;
    if upgrade_catalog && tx.table_exists(None, "sticker_lists_v1")? {
        stickers::install(tx)?;
    }
    // Cover legacy upserts, including chat aliases and snapshot revalidation.
    for (table, target) in [
        ("stream_state", "NEW.stream"),
        ("dialogs", "'target:'||CASE NEW.peer_kind WHEN 'chat' THEN 'room' ELSE NEW.peer_kind END||':'||NEW.peer_id"),
        ("messages", "NEW.conversation_key"),
        ("message_files", "NEW.conversation_key"),
        ("chats", "'target:room:'||NEW.chat_id"),
        ("users", "'target:user:'||NEW.user_id"),
        ("entity_files", "'target:'||CASE NEW.kind WHEN 'chat' THEN 'room' ELSE NEW.kind END||':'||NEW.entity_id"),
    ] {
        let valid = if table == "stream_state" { "NEW.valid=1 AND" } else { "" };
        for op in ["INSERT", "UPDATE"] {
            tx.execute_batch(&format!("CREATE TRIGGER IF NOT EXISTS quarantine_{table}_{op} BEFORE {op} ON {table}
                WHEN {valid} EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=NEW.principal AND target=({target}))
                BEGIN SELECT RAISE(ABORT,'conversation requires reauthorization'); END;"))?;
        }
    }
    Ok(())
}

/// Retire the entire prior conversation projection, not the account incarnation,
/// journals, pending commands, terminal removals or nonterminal revision floors.
fn invalidate_projection(tx: &Transaction<'_>, p: &str) -> Result<(), StorageError> {
    let floor = Storage::generation_floor(tx, p)?;
    tx.execute(
        "INSERT INTO projection_generations VALUES(?1,
        max(?2,COALESCE((SELECT max(generation) FROM stream_state WHERE principal=?1),0))+1)
        ON CONFLICT(principal) DO UPDATE SET generation=excluded.generation",
        params![p, floor as i64],
    )?;
    // Retire any retained baseline, but keep unfinished supervisor builds bound.
    tx.execute(
        "DELETE FROM recipient_discovery_v1 WHERE principal=? AND deployment IN
         (SELECT deployment FROM recipient_updates_v1 WHERE principal=? AND pending<>1)",
        [p, p],
    )?;
    tx.execute(
        "UPDATE recipient_discovery_v1 SET armed_pass=NULL,exhausted_pass=NULL,updated_at=unixepoch()
         WHERE principal=?",
        [p],
    )?;
    // Do not let stale overlap win merely because the previous body was evicted.
    tx.execute(
        "INSERT INTO message_body_floors(principal,conversation_key,message_id,minimum_revision)
        SELECT principal,conversation_key,message_id,body_revision FROM messages
        WHERE principal=? AND body_revision>0
        ON CONFLICT(principal,conversation_key,message_id) DO UPDATE SET
        minimum_revision=max(minimum_revision,excluded.minimum_revision)",
        [p],
    )?;
    for table in [
        // Even an empty projection can have a completed scan, or a held continuation.
        "dialog_coverage",
        "history_pages",
        "engagement_refresh_v1",
        "chat_unread",
        "message_files",
        "messages",
        "dialogs",
        "users",
        "chats",
        "entity_provenance",
        "cloud_work",
    ] {
        tx.execute(&format!("DELETE FROM {table} WHERE principal=?"), [p])?;
    }
    tx.execute(
        "DELETE FROM entity_files WHERE principal=? AND kind IN ('user','chat')",
        [p],
    )?;
    Storage::bump_search_revision(tx, p)?;
    Ok(())
}

/// A cut is unusable until the post-cut scan finishes. A refresh is a durable
/// obligation accompanying an already applied batch, not an outstanding RPC.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Pending {
    None = 0,
    Build = 1,
    Refresh = 2,
}

/// Sealed request proof. Do not format or log the opaque recipient token.
pub struct Position {
    history_repair: Option<i64>,
    dialog_refresh: Option<Box<DialogRefresh>>,
    installation: Option<Installation>,
    sticker_serial: i64,
    withdrawn: std::collections::HashSet<String>,
    discovery_source: Option<String>,
    retain_discovery: bool,
    owners: Option<ReadOwners>,
    rebuild_config: bool,
    inventory_source: Option<String>,
    thread_stage: Option<threads::Stage>,
    benefits: Option<Box<benefits::Reads>>,
    bots: Option<Box<bots::Batch>>,
    calls: Option<Box<calls::Batch>>,
    publications: Option<Box<publications::Batch>>,
    rooms: Option<Box<rooms::Batch>>,
    pass: Pass,
    deployment: String,
    proof: DialogCacheFence,
    revision: i64,
    checkpoint: Vec<u8>,
    pending: Pending,
    partial: bool,
    demand: Demand,
}

struct ReadOwners {
    config: std::sync::Arc<cloud_config::ConfigProof>,
    account: String,
    session: String,
}

/// Coalesced rereads, never command outcomes. Their owners also read on every fresh generation.
#[derive(Default, Clone, Copy)]
pub struct Demand {
    pub sessions: bool,
    pub config: bool,
    pub actions: bool,
}

/// Ordered projections and bounded work for the following scan. No wire responses retained.
#[derive(Default)]
pub struct Applied {
    /// Negative-only domain changes and durable repair, never replayed account values.
    pub account: Option<AccountWithdrawal>,
    /// Fresh history heads read after quarantine, never replayed page bodies.
    pub restored: Vec<(String, CacheOps)>,
    /// Conclusive history reads that disclosed no body. Never authorize hydration.
    pub hidden: Vec<String>,
    /// Sender identities only; independent of any body projection on the page.
    pub accepted: Option<Acceptances>,
    /// Original visual action receipts, never the optional current bodies.
    pub visual: Option<VisualJobs>,
    /// Current entity representation rechecks, never file access capabilities.
    pub representations: Vec<Representation>,
    /// Authorized catalog reads bound to this recipient position.
    pub stickers: Option<Box<StickerRefresh>>,
    /// None leaves this installation's collection alone. Some replaces it, even if empty.
    pub recent_reactions: Option<RecentReactions>,
    pub threads: Vec<ThreadRefresh>,
    pub unread: Vec<unread::Request>,
    pub messages: Vec<(String, CacheOps)>,
    pub targets: Vec<String>,
    /// Room identities to recheck if local metadata identifies a channel.
    pub exact: Vec<(String, i64)>,
    pub absent: Vec<(String, i64)>,
    pub refresh: bool,
    pub demand: Demand,
}

impl Applied {
    /// Any page carrying unresolved work requires a fresh pass, including after restart.
    pub fn needs_refresh(&self) -> bool {
        self.refresh
            || self.account.is_some()
            || !self.restored.is_empty()
            || !self.targets.is_empty()
            || !self.unread.is_empty()
            || !self.exact.is_empty()
            || self.demand.sessions
            || self.demand.config
            || self.demand.actions
    }
}

/// Exactly one transition per response, or completion of a previously recorded scan.
pub enum Transition<'a> {
    Cut(&'a [u8]),
    Reset(&'a [u8]),
    /// Bind a domain rebuild to the same initial/reset cut.
    AccountCut {
        next: &'a [u8],
        account: &'a AccountWithdrawal,
    },
    AccountReset {
        next: &'a [u8],
        account: &'a AccountWithdrawal,
    },
    Scanned,
    /// Scan completion with the Help worker's proof and current session stamp.
    ConfigScanned {
        proof: &'a cloud_config::ConfigProof,
        session: Option<&'a str>,
    },
    /// A caught-up reply repeating the applied position carries no changes.
    Unchanged,
    Page {
        next: &'a [u8],
        partial: bool,
        applied: &'a Applied,
    },
}

impl Pass {
    /// Capture the current position and the global pre-request projection fence together.
    pub fn position(&self, db: &Storage, deployment: &str) -> Result<Position, StorageError> {
        self.capture_position(db, deployment, None)
    }

    /// Only the trusted supervisor supplies these two independently held identities.
    pub fn protected_position(
        &self,
        db: &Storage,
        deployment: &str,
        account: &str,
        database: &str,
    ) -> Result<Position, StorageError> {
        self.capture_position(
            db,
            deployment,
            Some(Installation {
                account: account.into(),
                database: database.into(),
            }),
        )
    }

    fn capture_position(
        &self,
        db: &Storage,
        deployment: &str,
        installation: Option<Installation>,
    ) -> Result<Position, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check(&tx)?;
        let p = &self.principal;
        let proof = Storage::dialog_scope_tx(&tx, p)?;
        if proof.incarnation != self.incarnation || deployment.is_empty() {
            return Err(StorageError::CacheScopeChanged);
        }
        let row = tx
            .query_row(
                "SELECT revision,checkpoint,pending,partial,sessions,config,actions
             FROM recipient_updates_v1 WHERE principal=? AND deployment=?",
                params![p, deployment],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, Vec<u8>>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get(3)?,
                        Demand {
                            sessions: r.get(4)?,
                            config: r.get(5)?,
                            actions: r.get(6)?,
                        },
                    ))
                },
            )
            .optional()?;
        if let Some(view) = &installation {
            view.check(&tx, self, deployment, row.is_some())?;
        }
        let (revision, checkpoint, pending, partial, demand) = row.unwrap_or_default();
        let pending = match pending {
            0 => Pending::None,
            1 => Pending::Build,
            2 => Pending::Refresh,
            _ => return Err(StorageError::Corrupt("invalid recipient work".into())),
        };
        Ok(Position {
            history_repair: None,
            dialog_refresh: None,
            installation,
            sticker_serial: stickers::catalog_clock(&tx, p, deployment)?,
            withdrawn: Default::default(),
            discovery_source: None,
            retain_discovery: false,
            owners: None,
            rebuild_config: false,
            inventory_source: None,
            thread_stage: None,
            benefits: None,
            bots: None,
            calls: None,
            publications: None,
            rooms: None,
            pass: self.clone(),
            deployment: deployment.into(),
            proof,
            revision,
            checkpoint,
            pending,
            partial,
            demand,
        })
    }
}

impl Position {
    /// Bind supervisor builds to the provisioned dialog source, distinct from
    /// the installation key. Reapply on resume for cuts predating this binding.
    pub fn require_discovery(mut self, source: String) -> Self {
        self.discovery_source = Some(source);
        self
    }

    /// Opt in alongside [`Self::require_discovery`] at build completion. Keep
    /// the source-bound scan for [`Pass::begin_incremental`] only after a
    /// settled page from that source. This is not proof of remote coverage.
    pub fn retain_discovery_for_incremental(mut self) -> Self {
        self.retain_discovery = true;
        self
    }

    /// Attach the current socket's persisted read identities to a supervisor commit.
    pub fn with_read_owners(
        mut self,
        config: std::sync::Arc<cloud_config::ConfigProof>,
        account: String,
        session: String,
    ) -> Self {
        self.owners = Some(ReadOwners {
            config,
            account,
            session,
        });
        self
    }

    // Check under the same write lock that retires work or accepts a terminal
    // page. Queue selection, including an empty bounded batch, is not evidence.
    fn check_read_owners(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        let Some(source) = &self.discovery_source else {
            return Ok(());
        };
        let p = &self.pass.principal;
        cloud_config::check_repairs(tx, p, &self.deployment, source)?;
        if let Some(owners) = &self.owners {
            owners.config.check_row(tx, p, source)?;
            let current: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM account_preferences_v1 WHERE principal=?1 AND scope=?2
                 AND slot=12 AND generation=?3 AND payload IS NOT NULL)
                 AND NOT EXISTS(SELECT 1 FROM recipient_account_scope_v1 WHERE principal=?1
                 AND deployment=?4 AND (scope<>?2 OR profile_deployment<>?5))",
                params![p, owners.account, owners.session, self.deployment, source],
                |r| r.get(0),
            )?;
            if !current {
                return Err(StorageError::CacheScopeChanged);
            }
        } else if self.demand.sessions || tx.query_row::<bool, _, _>(
            "SELECT EXISTS(SELECT 1 FROM recipient_account_scope_v1 WHERE principal=? AND deployment=?)",
            params![p, self.deployment], |r| r.get(0),
        )? {
            // An enrolled installation cannot fall back to a conversation-only scan.
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    // Install when the supervisor binds a build: cloud tables are installed after
    // the recipient schema. A journal write may invalidate local coverage without
    // undoing the fact that this pass exhausted the unfiltered remote list.
    fn bind_discovery(&self, tx: &Transaction<'_>, source: &str) -> Result<(), StorageError> {
        if !valid_account_scope_key(source) {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute(
            "DELETE FROM recipient_history_scans_v1 WHERE principal=? AND deployment=?",
            params![self.pass.principal, self.deployment],
        )?;
        tx.execute_batch(
            "CREATE TRIGGER IF NOT EXISTS recipient_new_pass AFTER UPDATE OF pass ON cloud_scan BEGIN
               UPDATE recipient_discovery_v1 SET armed_pass=NULL,exhausted_pass=NULL,updated_at=unixepoch()
               WHERE principal=NEW.principal; END;
             CREATE TRIGGER IF NOT EXISTS recipient_new_list AFTER INSERT ON dialog_coverage BEGIN
               UPDATE recipient_discovery_v1 SET exhausted_pass=NULL,updated_at=unixepoch()
               WHERE principal=NEW.principal; END;
             CREATE TRIGGER IF NOT EXISTS recipient_list_end AFTER UPDATE OF active ON dialog_coverage
             WHEN OLD.active=1 AND NEW.active=0 BEGIN
               UPDATE recipient_discovery_v1 SET updated_at=unixepoch(),exhausted_pass=armed_pass
               WHERE principal=NEW.principal AND source=NEW.source
                 AND armed_pass=(SELECT pass FROM cloud_scan WHERE principal=NEW.principal); END;",
        )?;
        if tx.execute(
            "INSERT INTO recipient_discovery_v1(principal,deployment,source,armed_pass) VALUES(?,?,?,?)
             ON CONFLICT(principal,deployment) DO UPDATE SET armed_pass=excluded.armed_pass,
             exhausted_pass=NULL,updated_at=unixepoch() WHERE source=excluded.source",
            params![self.pass.principal, self.deployment, source, self.pass.id],
        )? != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// Arm a new unfiltered list after a previous invalidation. This creates
    /// no recipient position and awards no credit for already completed work.
    #[doc(hidden)]
    pub fn begin_rediscovery(
        &self,
        db: &Storage,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let source = self
            .discovery_source
            .as_deref()
            .ok_or(StorageError::CacheScopeChanged)?;
        if !self.retain_discovery || self.checkpoint().is_none() {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        self.bind_discovery(&tx, source)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Arm a pre-existing build before discovery, including after a version upgrade.
    pub fn resume_discovery(&self, db: &Storage) -> Result<(), StorageError> {
        let source = self
            .discovery_source
            .as_deref()
            .ok_or(StorageError::CacheScopeChanged)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        if self.pending != Pending::Build {
            return Err(StorageError::CacheScopeChanged);
        }
        self.bind_discovery(&tx, source)?;
        if let Some(source) = &self.inventory_source {
            self.bind_inventory_build(&tx, source)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn check_discovery(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        let exhausted: Option<bool> = tx
            .query_row(
                "SELECT armed_pass IS ?3 AND exhausted_pass IS ?3 AND (?4 IS NULL OR source=?4)
                 FROM recipient_discovery_v1 WHERE principal=?1 AND deployment=?2",
                params![
                    self.pass.principal,
                    self.deployment,
                    self.pass.id,
                    self.discovery_source
                ],
                |r| r.get(0),
            )
            .optional()?;
        // Only standalone storage transitions have neither a binding nor a supervisor.
        if !exhausted.unwrap_or(self.discovery_source.is_none()) {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// Finishing local work is not the terminal poll for a replacement list.
    /// An exact history repair retains its earlier settled list instead.
    #[doc(hidden)]
    pub fn awaiting_discovery_poll(&self, db: &Storage) -> Result<bool, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        Ok(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_discovery_v1
             WHERE principal=?1 AND deployment=?2 AND source=?3 AND armed_pass=?4)",
            params![
                self.pass.principal,
                self.deployment,
                self.discovery_source,
                self.pass.id
            ],
            |r| r.get(0),
        )?)
    }

    /// Include the paired Help read in an enrolled account cut or reset.
    pub fn rebuild_config(mut self, required: bool) -> Self {
        self.rebuild_config = required;
        self
    }

    /// Local demand identity; not a remote checkpoint or a configuration version.
    pub fn config_revision(&self) -> (u64, i64) {
        (self.pass.incarnation, self.revision)
    }

    /// A missing position or a pending build cannot be used for polling.
    pub fn checkpoint(&self) -> Option<&[u8]> {
        (self.revision != 0 && self.pending != Pending::Build).then_some(&self.checkpoint)
    }

    /// Outstanding work. Only a build prevents polling from this position.
    pub fn pending(&self) -> Pending {
        self.pending
    }
    /// The original local scan owner, for independently fenced read workers.
    #[doc(hidden)]
    pub fn scan_pass(&self) -> &Pass {
        &self.pass
    }
    /// Whether an interrupted refresh must continue the same bounded round.
    pub fn partial(&self) -> bool {
        self.partial
    }

    /// Reissue after interruption, before clearing pending work.
    pub fn demand(&self) -> Demand {
        self.demand
    }

    /// Inspect the first batch of pending targets, including unlisted conversations.
    pub fn targets(&self, db: &Storage) -> Result<Vec<String>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.target_batch(&tx, "")
    }

    fn target_batch(&self, tx: &Transaction<'_>, after: &str) -> Result<Vec<String>, StorageError> {
        self.check_owner(tx)?;
        let mut stmt = tx.prepare(
            "SELECT target FROM recipient_targets_v1 WHERE principal=? AND deployment=? AND target>?
             ORDER BY target LIMIT 100",
        )?;
        let rows = stmt.query_map(params![self.pass.principal, self.deployment, after], |r| {
            r.get(0)
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Queue one key range. The continuation belongs to this pass only; after
    /// interruption start over from the durable obligations, not the last key.
    pub fn admit_targets(&self, db: &Storage, after: &str) -> Result<Option<String>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut targets = self.target_batch(&tx, after)?;
        self.pass.enqueue(&tx, targets.iter(), 0)?;
        tx.commit()?;
        Ok(if targets.len() == 100 {
            targets.pop()
        } else {
            None
        })
    }

    fn check_owner(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        self.pass.check(tx)?;
        if let Some(view) = &self.installation {
            view.check(tx, &self.pass, &self.deployment, self.revision != 0)?;
        }
        let p = &self.pass.principal;
        let current_revision: Option<i64> = tx
            .query_row(
                "SELECT revision FROM recipient_updates_v1 WHERE principal=? AND deployment=?",
                params![p, self.deployment],
                |r| r.get(0),
            )
            .optional()?;
        if current_revision.unwrap_or_default() != self.revision
            || Storage::cache_incarnation(tx, p)? != self.proof.incarnation
            || Storage::search_snapshot(tx, p)?.database_id != self.proof.snapshot.database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// Negative evidence is independent of the page commit. Concurrent hydration
    /// must be purged, not used to reject the quarantine as a stale projection.
    pub fn quarantine(
        self,
        db: &Storage,
        targets: &[String],
        current: impl FnOnce() -> bool,
    ) -> Result<Option<Self>, StorageError> {
        self.quarantine_page(db, targets, None, current)
    }

    /// Only a byte-identical replay can carry unrelated thread work through
    /// the new withdrawal fence. Every withdrawal still retires prior readers.
    pub fn quarantine_page(
        mut self,
        db: &Storage,
        targets: &[String],
        page: Option<&[u8; 32]>,
        current: impl FnOnce() -> bool,
    ) -> Result<Option<Self>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let p = &self.pass.principal;
        if self.checkpoint().is_none() || !(1..=100).contains(&targets.len()) {
            return Err(StorageError::CacheScopeChanged);
        }
        let unchanged = Storage::dialog_scope_tx(&tx, p)? == self.proof;
        let mut replay = unchanged;
        self.withdrawn.clear();
        for target in targets {
            check_target_key(target)?;
            if !self.withdrawn.insert(target.clone()) {
                continue;
            }
            // Another withdrawal while already hidden must invalidate a pending read too.
            replay &= tx.execute(
                "INSERT OR IGNORE INTO conversation_quarantine VALUES(?,?)",
                params![p, target],
            )? == 0;
            let floor = Storage::generation_floor(&tx, p)?;
            tx.execute("INSERT INTO stream_state(principal,stream,valid,generation) VALUES(?1,?2,0,?3+1)
                ON CONFLICT(principal,stream) DO UPDATE SET valid=0,generation=max(COALESCE(generation,0),?3)+1",params![p,target,floor as i64])?;
            tx.execute(
                "INSERT INTO message_body_floors(principal,conversation_key,message_id,minimum_revision)
                 SELECT principal,conversation_key,message_id,body_revision FROM messages
                 WHERE principal=? AND conversation_key=? AND body_revision>0
                 ON CONFLICT(principal,conversation_key,message_id) DO UPDATE SET
                 minimum_revision=max(minimum_revision,excluded.minimum_revision)",
                params![p, target],
            )?;
            Storage::purge_target_content(&tx, p, target)?;
            Storage::bump_search_revision(&tx, p)?;
            tx.execute(
                "DELETE FROM entity_provenance WHERE principal=?1 AND (stream=?2 OR
                 'target:'||CASE kind WHEN 'chat' THEN 'room' ELSE kind END||':'||entity_id=?2)",
                params![p, target],
            )?;
            tx.execute(
                "DELETE FROM chats WHERE principal=? AND 'target:room:'||chat_id=?",
                params![p, target],
            )?;
            tx.execute(
                "DELETE FROM users WHERE principal=? AND 'target:user:'||user_id=?",
                params![p, target],
            )?;
            tx.execute("DELETE FROM entity_files WHERE principal=? AND 'target:'||CASE kind WHEN 'chat' THEN 'room' ELSE kind END||':'||entity_id=?",params![p,target])?;
        }
        // A participant projection may have been visible only through the withdrawn room.
        for (table, kind, id) in [("users", "user", "user_id"), ("chats", "chat", "chat_id")] {
            tx.execute(&format!("DELETE FROM {table} WHERE principal=?1 AND NOT EXISTS(
                SELECT 1 FROM entity_provenance WHERE principal=?1 AND kind=?2 AND entity_id={table}.{id})"),params![p,kind])?;
        }
        tx.execute("DELETE FROM entity_files WHERE principal=?1 AND kind IN ('user','chat') AND NOT EXISTS(
            SELECT 1 FROM entity_provenance e WHERE e.principal=?1 AND e.kind=entity_files.kind AND e.entity_id=entity_files.entity_id)",[p])?;
        // Eviction must win a race with hydration, but that race still prevents
        // us from applying unrelated positive data from the original page.
        let proof = Storage::dialog_scope_tx(&tx, p)?;
        self.quarantine_threads(&tx, page.filter(|_| replay), &proof)?;
        self.proof = proof;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(unchanged.then_some(self))
    }

    fn restore_head(
        tx: &Transaction<'_>,
        p: &str,
        target: &str,
        ops: &CacheOps,
    ) -> Result<(), StorageError> {
        check_target_key(target)?;
        let generation = Storage::message_scope_tx(tx, p, target)?
            .generation
            .checked_add(1)
            .and_then(|g| i64::try_from(g).ok())
            .ok_or(StorageError::CacheScopeChanged)?;
        let [head] = ops.messages.as_slice() else {
            return Err(StorageError::CacheScopeChanged);
        };
        if !matches!(head.accept_seq, Some(1..))
            || ops.message_body_revisions.len() != 1
            || !ops.dialogs.is_empty()
            || !ops.chats.is_empty()
            || !ops.users.is_empty()
            || !ops.entity_files.is_empty()
            || !ops.replace_entity_files.is_empty()
            || !ops.read_state_scopes.is_empty()
            || !ops.body_invalidations.is_empty()
            || !ops.remove_messages.is_empty()
            || tx.execute(
                "DELETE FROM conversation_quarantine WHERE principal=? AND target=?",
                params![p, target],
            )? != 1
            || tx.execute(
                "UPDATE stream_state SET valid=1,generation=? WHERE principal=? AND stream=? AND valid=0",
                params![generation, p, target],
            )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let scope = Storage::message_scope_tx(tx, p, target)?;
        let visible = Storage::apply_page_tx(
            tx,
            p,
            target,
            ops,
            scope.generation,
            CacheWrite::Update(&scope),
        )?;
        if visible != [head.message_id] {
            return Err(StorageError::CacheScopeChanged);
        }
        // Old history offsets describe the withdrawn snapshot, not today's visibility.
        tx.execute(
            "DELETE FROM cloud_work WHERE principal=? AND target=?",
            params![p, target],
        )?;
        Ok(())
    }

    /// Recheck ownership after SQLite waits and before commit. An interrupted scan
    /// keeps its work; a failed projection cannot leave a prefix or a new token.
    pub fn commit(
        &self,
        db: &Storage,
        change: Transition<'_>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let p = &self.pass.principal;
        // A reset withdraws all disclosures, including hydration racing the RPC.
        // Positive application and scan completion still require the exact projection.
        if !matches!(
            change,
            Transition::Reset(_) | Transition::AccountReset { .. }
        ) && Storage::dialog_scope_tx(&tx, p)? != self.proof
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut demand = Demand::default();
        let mut scoped = false;
        let rebuild_account = match &change {
            Transition::AccountCut { account, .. } | Transition::AccountReset { account, .. } => {
                Some(*account)
            }
            _ => None,
        };
        if rebuild_account.is_some_and(|a| {
            !a.contacts || !a.blocked || !a.all_users || !a.profile || a.slots != (1..=12).collect()
        }) {
            return Err(StorageError::InvalidInput(
                "incomplete recipient account rebuild".into(),
            ));
        }
        // Only a partial page continues a round. A scan can span a restart and
        // must not discard the evidence needed to reject a repeated token.
        match &change {
            Transition::Page { next, partial, .. } => {
                let repeated: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM recipient_round_v1
                     WHERE principal=? AND deployment=? AND checkpoint=?)",
                    params![p, self.deployment, next],
                    |r| r.get(0),
                )?;
                if repeated || *next == self.checkpoint {
                    return Err(StorageError::CacheScopeChanged);
                }
                if *partial {
                    // Bound a peer that keeps supplying distinct continuation tokens.
                    let full: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM recipient_round_v1
                         WHERE principal=? AND deployment=? LIMIT 1 OFFSET 2047)",
                        params![p, self.deployment],
                        |r| r.get(0),
                    )?;
                    if full {
                        return Err(StorageError::InvalidInput(
                            "recipient round too long".into(),
                        ));
                    }
                    tx.execute(
                        "INSERT INTO recipient_round_v1 VALUES(?,?,?)",
                        params![p, self.deployment, self.checkpoint],
                    )?;
                }
            }
            Transition::Reset(next) | Transition::AccountReset { next, .. }
                if *next == self.checkpoint =>
            {
                return Err(StorageError::CacheScopeChanged);
            }
            _ => {}
        }
        if matches!(
            change,
            Transition::Page { partial: false, .. }
                | Transition::Unchanged
                | Transition::Reset(_)
                | Transition::AccountReset { .. }
        ) {
            tx.execute(
                "DELETE FROM recipient_round_v1 WHERE principal=? AND deployment=?",
                params![p, self.deployment],
            )?;
        }
        let (next, pending, partial) = match change {
            Transition::Cut(next) | Transition::AccountCut { next, .. } if self.revision == 0 => {
                invalidate_projection(&tx, p)?;
                reactions::clear(&tx, self)?;
                (next, Pending::Build, false)
            }
            Transition::Reset(next) | Transition::AccountReset { next, .. }
                if self.checkpoint().is_some() =>
            {
                invalidate_projection(&tx, p)?;
                reactions::clear(&tx, self)?;
                if rebuild_account.is_none() {
                    account::reset(&tx, self)?;
                }
                demand = self.demand;
                tx.execute(
                    "DELETE FROM recipient_targets_v1 WHERE principal=? AND deployment=?",
                    params![p, self.deployment],
                )?;
                (next, Pending::Build, false)
            }
            Transition::Scanned | Transition::ConfigScanned { .. }
                if self.pending != Pending::None =>
            {
                if self.pending == Pending::Refresh {
                    if let Some(renewal) = &self.dialog_refresh {
                        self.publish_dialog_refresh(&tx, renewal)?;
                    }
                    scoped = self.finish_history_repair(&tx)?;
                    if !scoped && self.retain_discovery && self.discovery_source.is_some() {
                        // Preserve only a *new* exhausted list. A later
                        // terminal poll must still settle its recipient cut.
                        scoped = tx.query_row(
                            "SELECT EXISTS(SELECT 1 FROM recipient_discovery_v1
                             WHERE principal=?1 AND deployment=?2 AND source=?3
                             AND armed_pass=?4 AND exhausted_pass=?4)",
                            params![p, self.deployment, self.discovery_source, self.pass.id],
                            |r| r.get(0),
                        )?;
                    }
                }
                if self.pending == Pending::Build {
                    self.check_discovery(&tx)?;
                    self.finish_inventory_build(&tx)?;
                    self.finish_call_build(&tx)?;
                    self.finish_room_build(&tx)?;
                    self.finish_bot_build(&tx)?;
                }
                self.check_read_owners(&tx)?;
                // A legacy action wake lost the original selector. A scan alone
                // cannot prove that the corresponding status was ever read.
                if self.demand.actions && !self.demand.config {
                    return Err(StorageError::CacheScopeChanged);
                }
                if self.demand.config {
                    let Transition::ConfigScanned { proof, session } = change else {
                        return Err(StorageError::CacheScopeChanged);
                    };
                    proof.verify(
                        &tx,
                        p,
                        &self.deployment,
                        self.revision,
                        self.demand,
                        session,
                    )?;
                }
                account::finish(&tx, self)?;
                let unfinished: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM cloud_work WHERE principal=?1 AND pass=?2 AND due>=0)
                     OR EXISTS(SELECT 1 FROM recipient_targets_v1 t WHERE principal=?1 AND deployment=?3
                       AND (SELECT count(*) FROM cloud_work w WHERE w.principal=?1 AND w.pass=?2 AND w.target=t.target AND w.due<0)<>2)",
                    params![p,self.pass.id,self.deployment],|r|r.get(0))?;
                if unfinished {
                    return Err(StorageError::CacheScopeChanged);
                }
                tx.execute(
                    "DELETE FROM recipient_targets_v1 WHERE principal=? AND deployment=?",
                    params![p, self.deployment],
                )?;
                (self.checkpoint.as_slice(), Pending::None, self.partial)
            }
            Transition::Unchanged if self.checkpoint().is_some() && self.withdrawn.is_empty() => {
                if self.pending == Pending::None {
                    self.check_read_owners(&tx)?;
                }
                // A quote may expire without a new server position. Publish
                // only the freshly fenced observation, never retire pending work.
                if let Some(reads) = &self.benefits {
                    reads.commit(&tx, self)?;
                }
                demand = self.demand;
                (self.checkpoint.as_slice(), self.pending, false)
            }
            Transition::Page {
                next,
                partial,
                applied,
            } if self.checkpoint().is_some() => {
                if let Some(basis) = self.history_repair {
                    if partial {
                        return Err(StorageError::CacheScopeChanged);
                    }
                    self.enqueue_history_repair(&tx, applied, basis)?;
                    scoped = true;
                }
                if applied.messages.len() > 100
                    || applied.restored.len() + applied.hidden.len() > 100
                    || applied.targets.len() > 100
                    || applied.absent.len() > 100
                {
                    return Err(StorageError::InvalidInput("oversized update work".into()));
                }
                if let Some(account) = &applied.account {
                    account.apply(&tx, self)?;
                }
                // A new position at the same checkpoint must not adopt a held head.
                let mut seen = std::collections::HashSet::new();
                if applied.hidden.len() + applied.restored.len() != self.withdrawn.len()
                    || applied
                        .hidden
                        .iter()
                        .chain(applied.restored.iter().map(|(key, _)| key))
                        .any(|t| !self.withdrawn.contains(t) || !seen.insert(t))
                {
                    return Err(StorageError::CacheScopeChanged);
                }
                for (target, ops) in &applied.restored {
                    Self::restore_head(&tx, p, target, ops)?;
                }
                for (target, ops) in &applied.messages {
                    if !ops.messages.is_empty() && self.withdrawn.contains(target) {
                        return Err(StorageError::CacheScopeChanged);
                    }
                    if applied.hidden.contains(target) {
                        messages::hidden_removals(&tx, p, target, ops)?;
                        continue;
                    }
                    let scope = Storage::message_scope_tx(&tx, p, target)?;
                    Storage::apply_page_tx(
                        &tx,
                        p,
                        target,
                        ops,
                        scope.generation,
                        CacheWrite::Update(&scope),
                    )?;
                }
                if let Some(accepted) = &applied.accepted {
                    accepted.settle(&tx, &self.pass)?;
                }
                if let Some(visual) = &applied.visual {
                    visual.settle(&tx, self)?;
                }
                if let Some(reads) = &self.benefits {
                    reads.commit(&tx, self)?;
                }
                if let Some(batch) = &self.bots {
                    batch.commit(&tx, self)?;
                }
                if let Some(batch) = &self.calls {
                    batch.commit(&tx, self)?;
                }
                if let Some(stickers) = &applied.stickers {
                    stickers.commit(&tx, self)?;
                }
                if let Some(batch) = &self.publications {
                    batch.commit(&tx, self)?;
                }
                threads::commit(&tx, self, &applied.threads)?;
                channel::enqueue(&tx, p, &self.deployment, &applied.exact)?;
                unread::enqueue(&tx, &self.pass.principal, &self.deployment, &applied.unread)?;
                // Retire sibling requests too: unread workers cannot claim quarantined targets.
                for target in &applied.hidden {
                    self.pass
                        .finish_hidden_target(&tx, &self.deployment, target)?;
                }
                if let Some(reactions) = &applied.recent_reactions {
                    reactions.replace(&tx, self)?;
                }
                Storage::hide_dialogs(&tx, p, &applied.absent)?;
                representations::commit(&tx, self, &applied.representations)?;
                if let Some(batch) = &self.rooms {
                    batch.commit(&tx, self)?;
                }
                for target in applied
                    .targets
                    .iter()
                    .filter(|t| !applied.hidden.contains(t))
                    .chain(applied.restored.iter().map(|(key, _)| key))
                {
                    check_target_key(target)?;
                    tx.execute(
                        "INSERT OR IGNORE INTO recipient_targets_v1 VALUES(?,?,?)",
                        params![p, self.deployment, target],
                    )?;
                }
                demand = applied.demand;
                if self.pending == Pending::Refresh {
                    demand.sessions |= self.demand.sessions;
                    demand.actions |= self.demand.actions;
                    demand.config |= self.demand.config;
                }
                let pending = if self.pending == Pending::Refresh || applied.needs_refresh() {
                    Pending::Refresh
                } else {
                    if !partial {
                        self.check_read_owners(&tx)?;
                    }
                    Pending::None
                };
                (next, pending, partial)
            }
            _ => return Err(StorageError::CacheScopeChanged),
        };
        if self.rebuild_config && pending == Pending::Build {
            demand.config = true;
            demand.sessions |= rebuild_account.is_some();
        }
        let revision = self
            .revision
            .checked_add(1)
            .ok_or(StorageError::CacheScopeChanged)?;
        tx.execute(
            "INSERT INTO recipient_updates_v1 VALUES(?,?,?,?,?,?,?,?,?)
            ON CONFLICT(principal,deployment) DO UPDATE SET revision=excluded.revision,
            checkpoint=excluded.checkpoint,pending=excluded.pending,partial=excluded.partial,
            sessions=excluded.sessions,config=excluded.config,actions=excluded.actions",
            params![
                p,
                self.deployment,
                revision,
                next,
                pending as i64,
                partial,
                demand.sessions,
                demand.config,
                demand.actions
            ],
        )?;
        if let Some(account) = rebuild_account {
            account.apply(&tx, self)?;
        }
        if let Some(view) = &self.installation {
            if self.revision == 0 {
                view.bind_cut(&tx, self)?;
            }
        }
        if pending == Pending::Build {
            if let Some(source) = &self.inventory_source {
                self.bind_inventory_build(&tx, source)?;
            }
            if let Some(source) = &self.discovery_source {
                self.bind_discovery(&tx, source)?;
            }
        } else if scoped
            || (pending == Pending::Refresh
                && self.retain_discovery
                && (matches!(change, Transition::Unchanged)
                    || matches!(change, Transition::Page { applied, .. } if !applied.needs_refresh()))
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM recipient_discovery_v1
                     WHERE principal=?1 AND deployment=?2 AND armed_pass=?3 AND source=?4)
                     OR EXISTS(SELECT 1 FROM recipient_history_scans_v1
                     WHERE principal=?1 AND deployment=?2 AND pending=1 AND scan=?3)",
                    params![p, self.deployment, self.pass.id, self.discovery_source],
                    |r| r.get::<_, bool>(0),
                )?)
        {
            // An intervening quiet poll cannot release or erase the in-flight
            // replacement list or a scoped obligation on the original list.
        } else if (self.pending == Pending::Build && !self.retain_discovery)
            || self.discovery_source.is_none()
            || self.pending == Pending::Refresh
            || pending == Pending::Refresh
        {
            // A refresh can finish without a new discovery. Never let it
            // resurrect the old proof merely by draining the repair queue.
            tx.execute(
                "DELETE FROM recipient_discovery_v1 WHERE principal=? AND deployment=?",
                params![p, self.deployment],
            )?;
        } else {
            // A standalone or differently bound transition cannot carry the
            // baseline forward. Only a terminal page can disarm the original
            // build; never credit a later pass with having scanned the list.
            tx.execute(
                "DELETE FROM recipient_discovery_v1 WHERE principal=? AND deployment=? AND source IS NOT ?",
                params![p, self.deployment, self.discovery_source],
            )?;
            if pending == Pending::None
                && !partial
                && matches!(change, Transition::Page { .. } | Transition::Unchanged)
            {
                tx.execute(
                    "UPDATE recipient_discovery_v1 SET armed_pass=NULL,updated_at=unixepoch()
                     WHERE principal=? AND deployment=? AND armed_pass=? AND exhausted_pass=armed_pass",
                    params![p, self.deployment, self.pass.id],
                )?;
            }
        }
        if !current()
            || self
                .calls
                .as_ref()
                .is_some_and(|batch| !batch.live_current())
        {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const USER: &str = "user:1";
    const ROOM: &str = "target:room:42";

    fn start(db: &Storage, id: i64) -> Pass {
        let pass = Pass {
            id,
            principal: USER.into(),
            incarnation: db.principal_cache_incarnation(USER).unwrap(),
        };
        pass.begin(db).unwrap();
        pass
    }

    #[test]
    fn recent_reactions_replace_reopen_rollback_reset_and_wipe_are_scoped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let pass = start(&db, 1);
        let other = Pass {
            principal: "user:2".into(),
            ..pass.clone()
        };
        other.begin(&db).unwrap();
        let populated = Applied {
            recent_reactions: Some(
                RecentReactions::new(vec![RecentReaction::Plain {
                    emoticon: "⭐".into(),
                }])
                .unwrap(),
            ),
            ..Default::default()
        };
        for (scope, deployment) in [(&pass, "a"), (&pass, "b"), (&other, "a")] {
            for change in [
                Transition::Cut(b"cut"),
                Transition::Scanned,
                Transition::Page {
                    next: b"one",
                    partial: false,
                    applied: &populated,
                },
            ] {
                scope
                    .position(&db, deployment)
                    .unwrap()
                    .commit(&db, change, || true)
                    .unwrap();
            }
        }
        drop(db);
        let db = open();
        let counts = |principal: &str, deployment: &str| {
            db.lock().unwrap().query_row(
                "SELECT (SELECT count(*) FROM recipient_recent_reactions_v1 WHERE principal=?1 AND deployment=?2),
                        (SELECT count(*) FROM recipient_reaction_items_v1 WHERE principal=?1 AND deployment=?2)",
                params![principal, deployment], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            ).unwrap()
        };
        let position = || pass.position(&db, "a").unwrap();
        let scope = || db.reaction_scope(USER, "a").unwrap();
        let old = scope();
        let empty = Applied {
            recent_reactions: Some(RecentReactions::new(vec![]).unwrap()),
            ..Default::default()
        };
        let replace = |current| {
            position().commit(
                &db,
                Transition::Page {
                    next: b"two",
                    partial: false,
                    applied: &empty,
                },
                || current,
            )
        };
        assert!(replace(false).is_err());
        assert_eq!(position().checkpoint(), Some(b"one".as_slice()));
        assert_eq!(counts(USER, "a"), (1, 1));
        assert!(scope() == old);
        replace(true).unwrap();
        assert_eq!(counts(USER, "a"), (1, 0));
        assert!(scope() != old);
        position()
            .commit(
                &db,
                Transition::Page {
                    next: b"three",
                    partial: true,
                    applied: &populated,
                },
                || true,
            )
            .unwrap();
        let stale = position();
        stale
            .commit(&db, Transition::Reset(b"reset"), || true)
            .unwrap();
        assert_eq!(counts(USER, "a"), (0, 0));
        assert_eq!(counts(USER, "b"), (1, 1));
        let late = || Transition::Page {
            next: b"late",
            partial: false,
            applied: &populated,
        };
        assert!(stale.commit(&db, late(), || true).is_err());
        let held = pass.position(&db, "b").unwrap();
        db.clear_principal(USER).unwrap();
        assert!(held.commit(&db, late(), || true).is_err());
        assert_eq!(counts(USER, "b"), (0, 0));
        assert_eq!(counts("user:2", "a"), (1, 1));
    }

    fn projection() -> CacheOps {
        use crate::tests::{dlg, msg, msg_file};
        CacheOps {
            messages: vec![msg(1)],
            message_body_revisions: vec![(1, 4)],
            message_files: vec![msg_file("target:room:7", 1, "", 71)],
            dialogs: vec![dlg(7, 1)],
            chats: vec![ChatRow {
                chat_id: 7,
                proto: vec![1],
            }],
            ..Default::default()
        }
    }

    #[test]
    fn supervisor_checks_scoped_repairs_for_build_refresh_and_filtered_progress() {
        let db = Storage::open_in_memory().unwrap();
        let pass = start(&db, 1);
        let read = || {
            pass.position(&db, "installation")
                .unwrap()
                .require_discovery("trust".into())
        };
        read()
            .commit(&db, Transition::Cut(b"cut"), || true)
            .unwrap();
        pass.discover_dialogs(&db, "trust", &[], true, false, 0)
            .unwrap();
        let finish = || read().commit(&db, Transition::Scanned, || true);
        let enqueue = |owner, scope| {
            db.lock()
                .unwrap()
                .execute(
                    "INSERT INTO channel_scans_v1(principal,deployment,target,through_seq)
                     VALUES(?,?,?,1)",
                    params![owner, scope, ROOM],
                )
                .unwrap();
        };
        enqueue("user:2", "installation");
        enqueue(USER, "other");
        enqueue(USER, "installation");
        assert!(finish().is_err());
        assert!(read().checkpoint().is_none());
        // An empty acceptance prefix is exhausted by the real selector owner.
        assert!(db
            .next_channel_repair(USER, "installation", 0)
            .unwrap()
            .is_none());
        finish().unwrap();
        let page = |next, refresh| {
            read().commit(
                &db,
                Transition::Page {
                    next,
                    partial: false,
                    applied: &Applied {
                        refresh,
                        ..Default::default()
                    },
                },
                || true,
            )
        };
        enqueue(USER, "installation");
        assert!(page(b"filtered", false).is_err());
        assert_eq!(read().checkpoint(), Some(b"cut".as_slice()));
        page(b"refresh", true).unwrap();
        assert!(finish().is_err());
        assert!(read().pending() == Pending::Refresh);
        assert!(db
            .next_channel_repair(USER, "installation", 0)
            .unwrap()
            .is_none());
        finish().unwrap();
        page(b"filtered", false).unwrap();
        let others: i64 = db
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM channel_scans_v1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(others, 2);
    }

    #[test]
    fn supervisor_build_requires_post_cut_discovery_and_both_target_reads() {
        use crate::cloud::Progress;
        let db = Storage::open_in_memory().unwrap();
        let pass = start(&db, 1);
        let read = || pass.position(&db, "installation").unwrap();
        let finish = || read().commit(&db, Transition::Scanned, || true);
        let list = |source, first, more| pass.discover_dialogs(&db, source, &[], first, more, 0);
        list("trust", true, false).unwrap();
        read()
            .require_discovery("trust".into())
            .commit(&db, Transition::Cut(b"cut"), || true)
            .unwrap();
        assert!(finish().is_err());
        pass.discover(&db, &[], 0).unwrap();
        assert!(finish().is_err());
        list("other", true, false).unwrap();
        assert!(finish().is_err());
        list("trust", true, true).unwrap();
        assert!(finish().is_err());
        let held = read();
        pass.discover_dialogs(&db, "trust", &[(ROOM.into(), 0)], false, false, 0)
            .unwrap();
        let journal = pass.next(&db, 0).unwrap().unwrap();
        assert!(!journal.history && finish().is_err());
        pass.advance(&db, &journal, Progress::Complete, None, 0, None)
            .unwrap();
        let history = pass.next(&db, 0).unwrap().unwrap();
        assert!(history.history && finish().is_err());
        assert!(read().checkpoint().is_none());
        let proof = db.capture_message_scope(USER, ROOM).unwrap();
        pass.advance(
            &db,
            &history,
            Progress::Complete,
            None,
            0,
            Some((&CacheOps::default(), &proof)),
        )
        .unwrap();
        assert!(held.commit(&db, Transition::Scanned, || true).is_err());
        // The page disclosed a peer not in the local projection. Exhausting
        // discovery must not upgrade the resulting incomplete membership proof.
        let coverage = || {
            db.local_dialog_page(USER, "trust", DialogFilter::Space(None), None, None, 1)
                .unwrap()
                .complete
        };
        assert_eq!(coverage(), Some(false));
        assert!(read().commit(&db, Transition::Scanned, || false).is_err());
        finish().unwrap();
        assert_eq!(coverage(), Some(false));
        assert_eq!(read().checkpoint(), Some(b"cut".as_slice()));
    }

    #[test]
    fn interrupted_supervisor_reset_retires_list_and_projection_across_passes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let pass = start(&db, 1);
        let read = || pass.position(&db, "installation").unwrap();
        read()
            .require_discovery("trust".into())
            .commit(&db, Transition::Cut(b"cut"), || true)
            .unwrap();
        pass.discover_dialogs(&db, "trust", &[], true, false, 0)
            .unwrap();
        let target = "target:room:7";
        let ops = projection();
        let held = db.capture_message_scope(USER, target).unwrap();
        db.apply_journal_page_with_scope(USER, target, &ops, 19, &held)
            .unwrap();
        // A target write retired local coverage, not the completed discovery.
        read().commit(&db, Transition::Scanned, || true).unwrap();
        pass.discover_dialogs(&db, "trust", &[], true, true, 0)
            .unwrap();
        read()
            .require_discovery("trust".into())
            .commit(&db, Transition::Reset(b"replacement"), || true)
            .unwrap();
        assert!(pass
            .discover_dialogs(&db, "trust", &[], false, false, 0)
            .is_err());
        assert!(read().commit(&db, Transition::Scanned, || true).is_err());
        pass.discover_dialogs(&db, "trust", &[], true, false, 0)
            .unwrap();
        let late = read();
        drop(db);
        let db = open();
        let next = start(&db, 2);
        let read = || next.position(&db, "installation").unwrap();
        assert!(late.commit(&db, Transition::Scanned, || true).is_err());
        assert!(read().commit(&db, Transition::Scanned, || true).is_err());
        read()
            .require_discovery("trust".into())
            .resume_discovery(&db)
            .unwrap();
        assert!(read().pending() == Pending::Build && read().checkpoint().is_none());
        assert!(read().commit(&db, Transition::Scanned, || true).is_err());
        assert!(db.history_hydration(USER, target, &ops, &held).is_err());
        assert!(db.cached_message_ids(USER, target).unwrap().is_empty());
        assert!(db.local_dialog_heads(USER, 1).unwrap().is_empty());
        assert!(db.list_message_files(USER, target, 1).unwrap().is_empty());
        assert_eq!(db.load_journal(USER, target).unwrap(), Some(19));
        next.discover_dialogs(&db, "trust", &[], true, false, 0)
            .unwrap();
        read().commit(&db, Transition::Scanned, || true).unwrap();
        assert_eq!(read().checkpoint(), Some(b"replacement".as_slice()));
    }

    #[test]
    fn reset_fences_overlapping_hydration_and_empty_rebuild_preserves_intents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reset");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let pass = start(&db, 1);
        let read = || pass.position(&db, "a").unwrap();
        read()
            .commit(&db, Transition::Cut(b"initial"), || true)
            .unwrap();
        read().commit(&db, Transition::Scanned, || true).unwrap();
        let reset = read();
        let target = "target:room:7";
        let ops = projection();
        let held = db.capture_message_scope(USER, target).unwrap();
        let unseen = db.capture_message_scope(USER, ROOM).unwrap();
        let job = OutgoingJob {
            job_id: "send-1".into(),
            source: "a".repeat(64),
            target_key: target.into(),
            method: "/tinkle.v1.MessagesService/SendMessage".into(),
            payload: vec![1],
            state: OutgoingState::Prepared,
            response: vec![],
            last_outcome: None,
            revision: 0,
            cache_generation: held.generation(),
            cache_incarnation: held.incarnation(),
        };
        db.insert_outgoing(USER, &job).unwrap();
        db.apply_journal_page_with_scope(USER, target, &ops, 19, &held)
            .unwrap();
        db.apply_journal_page_fenced("user:2", target, &ops, 19, 0)
            .unwrap();
        let proof = db.capture_dialog_scope(USER).unwrap();
        assert!(reset
            .commit(&db, Transition::Reset(b"new"), || false)
            .is_err());
        assert_eq!(db.cached_message_ids(USER, target).unwrap().len(), 1);
        assert_eq!(read().checkpoint(), Some(b"initial".as_slice()));
        reset
            .commit(&db, Transition::Reset(b"new"), || true)
            .unwrap();
        assert!(db.cached_message_ids(USER, target).unwrap().is_empty());
        assert!(!db
            .chat_still_current(USER, proof.incarnation, Some(proof.revision))
            .unwrap());
        drop(db);
        let db = open();
        let pass = start(&db, 2);
        let pending = pass.position(&db, "a").unwrap();
        assert!(pending.pending() == Pending::Build && pending.checkpoint().is_none());
        pending.commit(&db, Transition::Scanned, || true).unwrap();
        assert_eq!(
            pass.position(&db, "a").unwrap().checkpoint(),
            Some(b"new".as_slice())
        );
        assert!(db.history_hydration(USER, target, &ops, &held).is_err());
        assert!(db
            .hydrate_messages_fenced(USER, ROOM, &CacheOps::default(), &unseen)
            .is_err());
        assert!(db
            .hydrate_dialog_snapshot_fenced(USER, &ops.dialogs, &[], &ops, &proof)
            .is_err());
        assert!(db.cached_message_ids(USER, target).unwrap().is_empty());
        assert!(db.local_dialog_heads(USER, 10).unwrap().is_empty());
        assert!(db.get_chat(USER, 7).unwrap().is_none());
        assert!(db.list_message_files(USER, target, 1).unwrap().is_empty());
        assert_eq!(db.load_journal(USER, target).unwrap(), Some(19));
        assert_eq!(
            db.outgoing(USER, &job.source, &job.job_id)
                .unwrap()
                .as_ref(),
            Some(&job)
        );
        assert_eq!(db.cached_message_ids("user:2", target).unwrap().len(), 1);
        let fresh = db.capture_message_scope(USER, target).unwrap();
        let mut stale = projection();
        stale.message_body_revisions[0].1 = 3;
        assert!(db
            .hydrate_messages_fenced(USER, target, &stale, &fresh)
            .unwrap()
            .is_empty());
        assert!(db.local_dialog_heads(USER, 10).unwrap().is_empty());
        assert_eq!(
            db.hydrate_messages_fenced(USER, target, &ops, &fresh)
                .unwrap(),
            [1]
        );
    }

    #[test]
    fn quarantine_preserves_journal_and_dominates_snapshots_and_resets() {
        let db = Storage::open_in_memory().unwrap();
        let pass = start(&db, 1);
        let read = || pass.position(&db, "a").unwrap();
        read()
            .commit(&db, Transition::Cut(b"cut"), || true)
            .unwrap();
        read().commit(&db, Transition::Scanned, || true).unwrap();
        let target = "target:room:7";
        let ops = projection();
        let held = db.capture_message_scope(USER, target).unwrap();
        db.apply_journal_page_with_scope(USER, target, &ops, 17, &held)
            .unwrap();
        let mut alias = ops.dialogs[0].clone();
        alias.peer_kind = "chat".into();
        alias.origin_stream.clear();
        db.upsert_dialog(USER, &alias).unwrap();
        let proof = db.capture_dialog_scope(USER).unwrap();
        let pos = read();
        let targets = [target.to_owned()];
        assert!(pos.quarantine(&db, &targets, || false).is_err());
        assert_eq!(db.cached_message_ids(USER, target).unwrap().len(), 1);
        read().quarantine(&db, &targets, || true).unwrap().unwrap();
        assert!(db.check_search_snapshot(&proof.snapshot).is_err());
        assert!(!db
            .chat_still_current(USER, proof.incarnation, Some(proof.revision))
            .unwrap());
        assert_eq!(read().checkpoint(), Some(b"cut".as_slice()));
        assert!(db.list_dialogs(USER, 10).unwrap().is_empty());
        assert!(db.local_dialog_heads(USER, 10).unwrap().is_empty());
        assert!(db.get_chat(USER, 7).unwrap().is_none());
        assert!(db.list_message_files(USER, target, 1).unwrap().is_empty());
        assert!(db
            .upsert_message_file_ref(USER, &ops.message_files[0])
            .is_err());
        assert!(db.upsert_chat(USER, &ops.chats[0]).is_err());
        assert!(db.upsert_dialog(USER, &alias).is_err());
        assert!(db.history_hydration(USER, target, &ops, &held).is_err());
        read()
            .commit(&db, Transition::Reset(b"reset"), || true)
            .unwrap();
        assert!(db.install_snapshot(USER, target, 0, 0, None).is_err());
        let fresh = db.capture_message_scope(USER, target).unwrap();
        assert!(db.history_hydration(USER, target, &ops, &fresh).is_err());
        assert_eq!(db.load_journal(USER, target).unwrap(), Some(17));
        db.clear_principal(USER).unwrap();
        db.save_journal(USER, target, 0).unwrap();
    }

    #[test]
    fn restored_head_requires_latest_withdrawal_and_commits_with_progress() {
        let db = Storage::open_in_memory().unwrap();
        let pass = start(&db, 1);
        let read = || pass.position(&db, "a").unwrap();
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            read().commit(&db, change, || true).unwrap();
        }
        let target = "target:room:7";
        let held = db.capture_message_scope(USER, target).unwrap();
        let mut head = projection();
        head.messages[0].accept_seq = Some(11);
        head.dialogs.clear();
        head.chats.clear();
        db.apply_journal_page_with_scope(USER, target, &head, 17, &held)
            .unwrap();
        let withdraw = || {
            read()
                .quarantine(&db, &[target.into()], || true)
                .unwrap()
                .unwrap()
        };
        let first = withdraw();
        let latest = withdraw();
        let withdrawn = db.capture_message_scope(USER, target).unwrap();
        let restore = |pos: &Position, revision, current| {
            let mut ops = projection();
            ops.messages[0].accept_seq = Some(11);
            ops.dialogs.clear();
            ops.chats.clear();
            ops.message_body_revisions[0].1 = revision;
            let applied = Applied {
                restored: vec![(target.into(), ops)],
                ..Default::default()
            };
            pos.commit(
                &db,
                Transition::Page {
                    next: b"fresh",
                    partial: false,
                    applied: &applied,
                },
                || current,
            )
        };
        assert!(restore(&first, 4, true).is_err());
        assert!(restore(&latest, 3, true).is_err());
        assert!(restore(&latest, 4, false).is_err());
        assert!(!db.stream_state(USER, target).unwrap().valid);
        assert!(db.cached_message_ids(USER, target).unwrap().is_empty());
        assert_eq!(read().checkpoint(), Some(&b"cut"[..]));
        restore(&latest, 4, true).unwrap();
        assert_eq!(read().checkpoint(), Some(&b"fresh"[..]));
        assert_eq!(read().targets(&db).unwrap(), [target]);
        assert_eq!(db.load_journal(USER, target).unwrap(), Some(17));
        assert_eq!(db.cached_message_ids(USER, target).unwrap(), [1]);
        assert!(
            db.capture_message_scope(USER, target).unwrap().generation() > withdrawn.generation()
        );
        assert!(db.history_hydration(USER, target, &head, &held).is_err());
    }

    #[test]
    fn unchanged_round_preserves_all_pending_demand_and_rolls_back_on_owner_loss() {
        let db = Storage::open_in_memory().unwrap();
        let pass = start(&db, 1);
        let read = || pass.position(&db, "a").unwrap();
        let work = Applied {
            targets: vec![ROOM.into()],
            demand: Demand {
                config: true,
                sessions: true,
                actions: true,
            },
            ..Default::default()
        };
        for change in [
            Transition::Cut(b"cut"),
            Transition::Scanned,
            Transition::Page {
                next: b"partial",
                partial: true,
                applied: &work,
            },
        ] {
            read().commit(&db, change, || true).unwrap();
        }
        let held = read();
        assert!(held.commit(&db, Transition::Unchanged, || false).is_err());
        assert_eq!(held.config_revision(), read().config_revision());
        assert!(read().partial());
        held.commit(&db, Transition::Unchanged, || true).unwrap();
        let pos = read();
        assert!(pos.pending() == Pending::Refresh && !pos.partial());
        assert_eq!(pos.checkpoint(), Some(b"partial".as_slice()));
        let demand = pos.demand();
        assert!(demand.config && demand.sessions && demand.actions);
        assert_eq!(pos.targets(&db).unwrap(), [ROOM]);
        assert!(pos.commit(&db, Transition::Scanned, || true).is_err());
    }

    #[test]
    fn partial_cycles_are_rejected_across_scans_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let pass = start(&db, 1);
        let read = || pass.position(&db, "a").unwrap();
        let applied = Applied {
            refresh: true,
            ..Default::default()
        };
        let page = |next, partial| Transition::Page {
            next,
            partial,
            applied: &applied,
        };
        for change in [
            Transition::Cut(b"a"),
            Transition::Scanned,
            page(b"b", true),
            Transition::Scanned,
        ] {
            read().commit(&db, change, || true).unwrap();
        }
        assert!(read().commit(&db, page(b"c", true), || false).is_err());
        read().commit(&db, page(b"c", true), || true).unwrap();
        drop(db);
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let pass = start(&db, 2);
        let read = || pass.position(&db, "a").unwrap();
        for change in [
            page(b"a", true),
            page(b"b", false),
            page(b"c", true),
            page(b"c", false),
            Transition::Reset(b"c"),
        ] {
            assert!(read().commit(&db, change, || true).is_err());
            assert_eq!(read().checkpoint(), Some(b"c".as_slice()));
        }
        read().commit(&db, page(b"d", false), || true).unwrap();
        read().commit(&db, page(b"a", true), || true).unwrap();
        read()
            .commit(&db, Transition::Reset(b"e"), || true)
            .unwrap();
        read().commit(&db, Transition::Scanned, || true).unwrap();
        read().commit(&db, page(b"d", true), || true).unwrap();
    }

    #[test]
    fn recipient_repairs_survive_repeated_withdrawals_beyond_one_batch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let pass = start(&db, 1);
        let read = || pass.position(&db, "a").unwrap();
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            read().commit(&db, change, || true).unwrap();
        }
        let keys: Vec<_> = (1000..1205).map(|id| format!("target:room:{id}")).collect();
        for batch in keys[..100].chunks(32) {
            let applied = Applied {
                targets: batch.to_vec(),
                ..Default::default()
            };
            read()
                .commit(
                    &db,
                    Transition::Page {
                        next: batch.last().unwrap().as_bytes(),
                        partial: true,
                        applied: &applied,
                    },
                    || true,
                )
                .unwrap();
        }
        pass.discover(&db, &keys[..1], 0).unwrap();
        let held = pass.next(&db, 0).unwrap().unwrap();
        for batch in keys[100..].chunks(32) {
            let pos = read().quarantine(&db, batch, || true).unwrap().unwrap();
            let applied = Applied {
                restored: batch
                    .iter()
                    .map(|target| {
                        let mut head = crate::tests::msg(1);
                        head.conversation_key.clone_from(target);
                        head.origin_stream.clone_from(target);
                        head.accept_seq = Some(11);
                        let ops = CacheOps {
                            messages: vec![head],
                            message_body_revisions: vec![(1, 4)],
                            ..Default::default()
                        };
                        (target.clone(), ops)
                    })
                    .collect(),
                ..Default::default()
            };
            let page = || Transition::Page {
                next: batch.last().unwrap().as_bytes(),
                partial: true,
                applied: &applied,
            };
            assert!(pos.commit(&db, page(), || false).is_err());
            assert_eq!(read().checkpoint(), pos.checkpoint());
            assert!(!db.stream_state(USER, &batch[0]).unwrap().valid);
            pos.commit(&db, page(), || true).unwrap();
        }
        assert_eq!(held.target, keys[0]);
        assert!(read().commit(&db, Transition::Scanned, || true).is_err());
        let interrupted = read();
        let after = interrupted.admit_targets(&db, "").unwrap().unwrap();
        assert_eq!(after, keys[99]);
        drop(db);
        let db = open();
        let pass = start(&db, 2);
        assert!(interrupted.admit_targets(&db, &after).is_err());
        let pos = pass.position(&db, "a").unwrap();
        assert_eq!(pos.checkpoint(), Some(keys[204].as_bytes()));
        assert!(pos.partial() && pos.pending() == Pending::Refresh);
        assert_eq!(db.cached_message_ids(USER, &keys[204]).unwrap(), [1]);
        assert_eq!(pos.targets(&db).unwrap(), keys[..100]);
        let mut after = String::new();
        for batch in keys.chunks(100) {
            assert!(pass.next(&db, 0).unwrap().is_none());
            assert!(pass
                .position(&db, "a")
                .unwrap()
                .commit(&db, Transition::Scanned, || true)
                .is_err());
            let next = pos.admit_targets(&db, &after).unwrap();
            assert_eq!(next.as_ref(), batch.get(99));
            after = next.unwrap_or_default();
            for target in batch {
                for history in [false, true] {
                    let work = pass.next(&db, 0).unwrap().unwrap();
                    assert_eq!((&work.target, work.history), (target, history));
                    let fence = db.capture_message_scope(USER, target).unwrap();
                    let ops = CacheOps::default();
                    pass.advance(
                        &db,
                        &work,
                        crate::cloud::Progress::Complete,
                        None,
                        0,
                        history.then_some((&ops, &fence)),
                    )
                    .unwrap();
                }
            }
        }
        assert!(pass.next(&db, 0).unwrap().is_none());
        pass.position(&db, "a")
            .unwrap()
            .commit(&db, Transition::Scanned, || true)
            .unwrap();
        let done = pass.position(&db, "a").unwrap();
        assert!(done.pending() == Pending::None && done.partial());
        assert!(done.targets(&db).unwrap().is_empty());
    }

    #[test]
    fn interrupted_cut_page_and_refresh_resume_without_touching_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let a = start(&db, 1);
        a.position(&db, "a")
            .unwrap()
            .commit(&db, Transition::Cut(b"cut"), || true)
            .unwrap();
        drop(db);
        let db = open();
        let b = start(&db, 2);
        let read = || b.position(&db, "a").unwrap();
        assert!(read().pending() == Pending::Build);
        assert!(read().checkpoint().is_none());
        read().commit(&db, Transition::Scanned, || true).unwrap();
        let pos = read();
        let page = Applied {
            messages: vec![(
                ROOM.into(),
                CacheOps {
                    remove_messages: vec![(ROOM.into(), 5)],
                    ..Default::default()
                },
            )],
            targets: vec![ROOM.into()],
            demand: Demand {
                config: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let change = || Transition::Page {
            next: b"more",
            partial: true,
            applied: &page,
        };
        // Lose authority at the final check, after writes to three tables.
        assert!(pos.commit(&db, change(), || false).is_err());
        assert_eq!(read().checkpoint(), Some(b"cut".as_slice()));
        assert!(read().targets(&db).unwrap().is_empty());
        assert_eq!(
            db.lock()
                .unwrap()
                .query_row("SELECT count(*) FROM message_tombstones", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        pos.commit(&db, change(), || true).unwrap();
        assert!(pos.commit(&db, change(), || true).is_err());
        drop(db);
        let db = open();
        let c = start(&db, 3);
        let work = c.position(&db, "a").unwrap();
        assert!(work.pending() == Pending::Refresh && work.demand().config && work.partial());
        assert_eq!(work.targets(&db).unwrap(), [ROOM]);
        assert!(work.commit(&db, Transition::Scanned, || true).is_err());
        work.commit(
            &db,
            Transition::Page {
                next: b"later",
                partial: false,
                applied: &Applied::default(),
            },
            || true,
        )
        .unwrap();
        let later = c.position(&db, "a").unwrap();
        assert_eq!(later.checkpoint(), Some(b"later".as_slice()));
        assert!(later.pending() == Pending::Refresh && later.demand().config);
        assert_eq!(later.targets(&db).unwrap(), [ROOM]);
        assert!(later.commit(&db, Transition::Scanned, || true).is_err());
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
        assert_eq!(
            db.lock()
                .unwrap()
                .query_row("SELECT count(*) FROM message_tombstones", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn scope_replacement_reset_and_wipe_fence_delayed_writers() {
        let db = Storage::open_in_memory().unwrap();
        let pass = start(&db, 1);
        let old = pass.position(&db, "a").unwrap();
        let pass = start(&db, 2);
        assert!(old.commit(&db, Transition::Cut(b"late"), || true).is_err());
        let read = || pass.position(&db, "a").unwrap();
        read().commit(&db, Transition::Cut(b"a"), || true).unwrap();
        read().commit(&db, Transition::Scanned, || true).unwrap();
        assert!(pass.position(&db, "b").unwrap().checkpoint().is_none());
        let before = read();
        db.mark_rebuild(USER, ROOM).unwrap();
        db.install_snapshot(USER, ROOM, 7, 0, None).unwrap();
        assert!(before
            .commit(
                &db,
                Transition::Page {
                    next: b"stale",
                    partial: false,
                    applied: &Applied::default()
                },
                || true
            )
            .is_err());
        let ready = read();
        ready
            .commit(&db, Transition::Reset(b"reset"), || true)
            .unwrap();
        assert!(ready
            .commit(&db, Transition::Reset(b"old"), || true)
            .is_err());
        let reset = read();
        assert!(reset.pending() == Pending::Build && reset.checkpoint().is_none());
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(7));
        db.clear_principal(USER).unwrap();
        let fresh = start(&db, 2);
        assert!(reset.commit(&db, Transition::Scanned, || true).is_err());
        let empty = fresh.position(&db, "a").unwrap();
        assert!(empty.checkpoint().is_none() && empty.pending() == Pending::None);
    }
}
