//! Installation-local recipient progress, separate from all per-target journals.
use super::*;
use crate::cloud::Pass;

mod channel;
pub use channel::{ChannelReads, ChannelRepair};
mod engagement;
pub use engagement::{EngagementRead, EngagementRefresh, ReactionIntent};
mod messages;
mod reactions;
pub use reactions::{ReactionScope, RecentReaction, RecentReactions};
mod settlement;
pub use settlement::Acceptances;
mod threads;
pub use threads::{ThreadAdvance, ThreadCipher, ThreadRefresh, ThreadWork};
mod account;
pub use account::AccountWithdrawal;

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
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
CREATE TABLE IF NOT EXISTS recipient_targets_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    PRIMARY KEY(principal,deployment,target));")?;
    engagement::install(tx)?;
    tx.execute_batch(messages::SCHEMA)?;
    tx.execute_batch(channel::SCHEMA)?;
    tx.execute_batch(threads::SCHEMA)?;
    tx.execute_batch(account::SCHEMA)?;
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
    thread_stage: Option<threads::Stage>,
    pass: Pass,
    deployment: String,
    proof: DialogCacheFence,
    revision: i64,
    checkpoint: Vec<u8>,
    pending: Pending,
    partial: bool,
    demand: Demand,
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
    /// Sender identities only; independent of any body projection on the page.
    pub accepted: Option<Acceptances>,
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
    Page {
        next: &'a [u8],
        partial: bool,
        applied: &'a Applied,
    },
}

impl Pass {
    /// Capture the current position and the global pre-request projection fence together.
    pub fn position(&self, db: &Storage, deployment: &str) -> Result<Position, StorageError> {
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
        let (revision, checkpoint, pending, partial, demand) = row.unwrap_or_default();
        let pending = match pending {
            0 => Pending::None,
            1 => Pending::Build,
            2 => Pending::Refresh,
            _ => return Err(StorageError::Corrupt("invalid recipient work".into())),
        };
        Ok(Position {
            thread_stage: None,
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
    /// A missing position or a pending build cannot be used for polling.
    pub fn checkpoint(&self) -> Option<&[u8]> {
        (self.revision != 0 && self.pending != Pending::Build).then_some(&self.checkpoint)
    }

    /// Outstanding work. Only a build prevents polling from this position.
    pub fn pending(&self) -> Pending {
        self.pending
    }
    /// Whether an interrupted refresh must continue the same bounded round.
    pub fn partial(&self) -> bool {
        self.partial
    }

    /// Reissue after interruption, before clearing pending work.
    pub fn demand(&self) -> Demand {
        self.demand
    }

    /// Even a target missing from the new dialog list can have history repair due.
    pub fn targets(&self, db: &Storage) -> Result<Vec<String>, StorageError> {
        let conn = db.lock()?;
        let mut stmt = conn.prepare(
            "SELECT target FROM recipient_targets_v1 WHERE principal=? AND deployment=? LIMIT 133",
        )?;
        let rows = stmt.query_map(params![self.pass.principal, self.deployment], |r| r.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn check_owner(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        self.pass.check(tx)?;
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
        for target in targets {
            check_target_key(target)?;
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
        let (next, pending, partial) = match change {
            Transition::Cut(next) | Transition::AccountCut { next, .. } if self.revision == 0 => {
                invalidate_projection(&tx, p)?;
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
            Transition::Scanned if self.pending != Pending::None => {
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
            Transition::Page {
                next,
                partial,
                applied,
            } if self.checkpoint().is_some() => {
                if partial && next == self.checkpoint {
                    return Err(StorageError::CacheScopeChanged);
                }
                if applied.messages.len() > 100
                    || applied.restored.len() > 100
                    || applied.targets.len() > 100
                    || applied.absent.len() > 100
                {
                    return Err(StorageError::InvalidInput("oversized update work".into()));
                }
                if let Some(account) = &applied.account {
                    account.apply(&tx, self)?;
                }
                for (target, ops) in &applied.restored {
                    Self::restore_head(&tx, p, target, ops)?;
                }
                for (target, ops) in &applied.messages {
                    if !ops.messages.is_empty()
                        && applied.restored.iter().any(|(key, _)| key == target)
                    {
                        return Err(StorageError::CacheScopeChanged);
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
                threads::commit(&tx, self, &applied.threads)?;
                channel::enqueue(&tx, p, &self.deployment, &applied.exact)?;
                unread::enqueue(&tx, &self.pass.principal, &self.deployment, &applied.unread)?;
                if let Some(reactions) = &applied.recent_reactions {
                    reactions.replace(&tx, self)?;
                }
                Storage::hide_dialogs(&tx, p, &applied.absent)?;
                for target in applied
                    .targets
                    .iter()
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
                // Leave one full recipient page in reserve. Otherwise an access
                // withdrawal can block the very discovery needed to drain the queue.
                let capacity = if applied.restored.is_empty() {
                    100
                } else {
                    132
                };
                if tx.query_row(
                    "SELECT count(*) FROM recipient_targets_v1 WHERE principal=? AND deployment=?",
                    params![p, self.deployment],
                    |r| r.get::<_, i64>(0),
                )? > capacity
                {
                    return Err(StorageError::InvalidInput("recipient work full".into()));
                }
                let pending = if self.pending == Pending::Refresh || applied.needs_refresh() {
                    Pending::Refresh
                } else {
                    Pending::None
                };
                (next, pending, partial)
            }
            _ => return Err(StorageError::CacheScopeChanged),
        };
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
        if !current() {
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
