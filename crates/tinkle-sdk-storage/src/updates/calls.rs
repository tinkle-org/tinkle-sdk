//! Installation-private read evidence, never a directory or a grant to use a call.
use super::*;
use std::sync::Arc;
use StorageError::CacheScopeChanged;

// Only reduced, non-disclosable evidence from complete selector reads. No
// continuation tokens or raw payloads survive a pass. The original selection
// stays intact until Scanned, including across process death.
const CHUNKS: &str = "
CREATE TABLE IF NOT EXISTS recipient_call_chunks_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, family INTEGER NOT NULL,
    parent INTEGER NOT NULL, kind INTEGER NOT NULL, revision BLOB NOT NULL,
    roster_floor BLOB NOT NULL, binding BLOB NOT NULL, digest BLOB NOT NULL,
    terminal INTEGER NOT NULL, value INTEGER NOT NULL, expires INTEGER,
    PRIMARY KEY(principal,deployment,family,parent,kind),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);";

// Lazy: opening a normal cache never installs the experimental tables.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS recipient_call_epochs_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0),
    PRIMARY KEY(principal,deployment),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_calls_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, family INTEGER NOT NULL,
    parent INTEGER NOT NULL, kind INTEGER NOT NULL, item INTEGER NOT NULL,
    revision BLOB NOT NULL CHECK(length(revision)=8), roster_floor BLOB NOT NULL CHECK(length(roster_floor)=8),
    binding BLOB NOT NULL CHECK(length(binding)=32),
    digest BLOB NOT NULL CHECK(length(digest)=32), terminal INTEGER NOT NULL, phase INTEGER NOT NULL, value INTEGER,
    PRIMARY KEY(principal,deployment,family,parent,kind,item),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE UNIQUE INDEX IF NOT EXISTS recipient_invitation_identity_v1
    ON recipient_calls_v1(principal,deployment,item) WHERE family=2 AND kind=3;
CREATE TABLE IF NOT EXISTS recipient_call_rebuild_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, family INTEGER NOT NULL,
    parent INTEGER NOT NULL, kind INTEGER NOT NULL, item INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment,family,parent,kind,item),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS capture_call_selectors_v1 BEFORE UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 AND OLD.pending<>1 BEGIN
    INSERT INTO recipient_call_rebuild_v1
    SELECT principal,deployment,family,parent,kind,item FROM recipient_calls_v1
    WHERE principal=OLD.principal AND deployment=OLD.deployment AND value IS NOT NULL;
END;
CREATE TRIGGER IF NOT EXISTS observe_call_insert_v1 AFTER INSERT ON recipient_calls_v1 BEGIN
    INSERT INTO chat_revisions VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS observe_call_visibility_v1 AFTER UPDATE OF value ON recipient_calls_v1
WHEN OLD.value IS NOT NEW.value BEGIN
    INSERT INTO chat_revisions VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS observe_call_content_v1 AFTER UPDATE OF revision,digest ON recipient_calls_v1
WHEN OLD.value IS NEW.value AND NEW.value IS NOT NULL
AND (OLD.revision<>NEW.revision OR OLD.digest<>NEW.digest) BEGIN
    INSERT INTO chat_revisions VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS reset_calls_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE recipient_calls_v1 SET value=NULL WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;";

/// Withdrawing a group also retires its roster, invitations, reminder and shares.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scope {
    Direct(i64),
    Group(i64),
    History,
    Inbox,
}

impl Scope {
    fn key(self) -> Result<(i64, i64), StorageError> {
        match self {
            Self::Direct(n @ 1..) => Ok((1, n)),
            Self::Group(n @ 1..) => Ok((2, n)),
            Self::History => Ok((3, 0)),
            Self::Inbox => Ok((4, 0)),
            _ => Err(CacheScopeChanged),
        }
    }
}

/// Independent clocks, even when IDs coincide.
pub enum Resource {
    Snapshot,
    Roster,
    Invitation(i64),
    Reminder,
    Presentations,
}

impl Resource {
    fn key(&self, family: i64) -> Result<(i64, i64), StorageError> {
        match *self {
            Self::Snapshot => Ok((1, 0)),
            Self::Roster if family == 2 => Ok((2, 0)),
            Self::Invitation(id @ 1..) if family == 2 => Ok((3, id)),
            Self::Reminder if family == 2 => Ok((4, 0)),
            Self::Presentations if family <= 2 => Ok((5, 0)),
            _ => Err(CacheScopeChanged),
        }
    }
}

impl Storage {
    /// Last committed revision and reduced state/count for an exact selector.
    /// Historical evidence only: never a live invitation, endpoint or grant.
    #[doc(hidden)]
    pub fn recipient_call_observation(
        &self,
        principal: &str,
        incarnation: u64,
        deployment: &str,
        scope: Scope,
        resource: Resource,
    ) -> Result<Option<(u64, u32)>, StorageError> {
        check_account_principal(principal)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        Self::call_observation_tx(&tx, principal, deployment, scope, resource)
    }

    fn call_observation_tx(
        tx: &Transaction<'_>,
        principal: &str,
        deployment: &str,
        scope: Scope,
        resource: Resource,
    ) -> Result<Option<(u64, u32)>, StorageError> {
        let (family, parent) = scope.key()?;
        let (kind, item) = resource.key(family)?;
        if !tx.table_exists(None, "recipient_calls_v1")? {
            return Ok(None);
        }
        Ok(tx
            .query_row(
                "SELECT c.revision,c.value FROM recipient_calls_v1 c
                 JOIN recipient_updates_v1 u USING(principal,deployment)
                 WHERE principal=? AND deployment=? AND u.pending<>1
                 AND family=? AND parent=? AND kind=? AND item=? AND c.value IS NOT NULL",
                params![principal, deployment, family, parent, kind, item],
                |row| Ok((u64::from_be_bytes(row.get(0)?), row.get(1)?)),
            )
            .optional()?)
    }
}

/// Reduced state or collection count. Fingerprints detect conflicting equal revisions.
pub struct Fact {
    pub scope: Scope,
    pub resource: Resource,
    pub revision: u64,
    pub roster_floor: u64,
    /// In-flight deadline only, not a durable right to act.
    pub expires_ms: Option<i64>,
    pub binding: [u8; 32],
    pub digest: [u8; 32],
    pub terminal: bool,
    pub value: u32,
}

pub(super) struct Batch {
    epoch: i64,
    live: Option<(Arc<LiveAccess>, u64)>,
    display_version: i64,
    scopes: Vec<Scope>,
    // Prior read dependencies, not proof the device may still see their bodies.
    collections: Vec<(Scope, Collections)>,
    // None for ordinary pages; true if this build needs another bounded turn.
    rebuild: Option<bool>,
    history_ends: Option<Vec<i64>>,
    facts: Option<Vec<Fact>>,
}

/// Connection-local negative evidence. A notification can arrive while the
/// SQLite writer is occupied; fence that writer before waiting for the lock.
#[doc(hidden)]
pub struct LiveAccess {
    pending: std::sync::Mutex<Withdrawals>,
    revision: std::sync::atomic::AtomicU64,
}

impl Default for LiveAccess {
    fn default() -> Self {
        // A prior socket may have observed access loss without ever acquiring
        // the SQLite writer. Start closed even for pre-upgrade caches. The
        // first successful flush retires group scratch and group/inbox values
        // once per socket, not once per bounded rebuild turn.
        Self {
            pending: std::sync::Mutex::new(Withdrawals {
                all: true,
                ..Default::default()
            }),
            revision: Default::default(),
        }
    }
}

#[derive(Clone, Default)]
struct Withdrawals {
    groups: std::collections::BTreeSet<i64>,
    all: bool,
}

impl LiveAccess {
    pub fn revoke(&self, group: i64) {
        if group > 0 {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            self.revision
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // Repeated write failures must not turn the live inbox into an
            // unbounded log. Overflow withdraws every private group, never
            // any direct-call history or previously recorded revision floor.
            if !pending.all && pending.groups.insert(group) && pending.groups.len() > 128 {
                pending.groups.clear();
                pending.all = true;
            }
        }
    }

    pub fn pending(&self) -> bool {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.all || !pending.groups.is_empty()
    }

    fn revision(&self) -> u64 {
        self.revision.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Never create selectors or advance recipient progress from a push.
    /// Keep the rebuild selection: only a new authorized read may replace it.
    pub fn flush(
        &self,
        db: &Storage,
        principal: &str,
        deployment: &str,
        incarnation: u64,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let (revision, batch) = {
            let pending = self.pending.lock().map_err(|_| CacheScopeChanged)?;
            (self.revision(), pending.clone())
        };
        if Storage::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        if batch.all {
            crate::call_lists::groups::withdraw(&tx, principal, deployment)?;
        } else {
            for &id in &batch.groups {
                crate::call_lists::groups::withdraw_call(&tx, principal, deployment, id)?;
            }
        }
        if (batch.all || !batch.groups.is_empty()) && tx.table_exists(None, "recipient_calls_v1")? {
            let chunks = tx.table_exists(None, "recipient_call_chunks_v1")?;
            if batch.all {
                tx.execute(
                    "UPDATE recipient_calls_v1 SET value=NULL WHERE principal=? AND deployment=?
                     AND family IN (2,4) AND value IS NOT NULL",
                    (principal, deployment),
                )?;
                if chunks {
                    tx.execute(
                        "DELETE FROM recipient_call_chunks_v1 WHERE principal=? AND deployment=? AND family=2",
                        (principal, deployment),
                    )?;
                }
            }
            for group in batch.groups {
                let key = (principal, deployment, group);
                tx.execute(
                    "UPDATE recipient_calls_v1 SET value=NULL WHERE principal=?1 AND deployment=?2
                     AND value IS NOT NULL AND ((family=2 AND parent=?3) OR (family=4 AND EXISTS(
                        SELECT 1 FROM recipient_calls_v1 WHERE principal=?1 AND deployment=?2
                        AND family=2 AND parent=?3 AND kind=3)))",
                    key,
                )?;
                if chunks {
                    tx.execute(
                        "DELETE FROM recipient_call_chunks_v1 WHERE principal=? AND deployment=?
                         AND family=2 AND parent=?",
                        key,
                    )?;
                }
            }
            tx.execute(
                "UPDATE recipient_call_epochs_v1 SET epoch=epoch+1 WHERE principal=? AND deployment=?",
                (principal, deployment),
            )?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        let mut pending = self.pending.lock().map_err(|_| CacheScopeChanged)?;
        if self.revision() == revision {
            *pending = Withdrawals::default();
        }
        Ok(())
    }
}

// A display commit must fence an overlapping call read even though list
// notifications no longer invalidate unrelated dialog or message proofs.
fn display_version(tx: &Transaction<'_>, p: &str, d: &str) -> Result<i64, StorageError> {
    Ok(tx.query_row(
        "SELECT coalesce((SELECT version FROM call_lists_v1 WHERE principal=? AND deployment=?),0)",
        (p, d),
        |r| r.get(0),
    )?)
}

/// Previously observed dependencies, including those awaiting a failed repair.
#[derive(Clone, Copy, Default)]
pub struct Collections {
    pub roster: bool,
    pub shares: bool,
    pub invitations: bool,
}

impl Position {
    #[doc(hidden)]
    pub fn bind_call_access(&mut self, access: Arc<LiveAccess>) -> Result<(), StorageError> {
        let batch = self.calls.as_mut().ok_or(CacheScopeChanged)?;
        let revision = access.revision();
        if batch.live.is_some() || access.pending() {
            return Err(CacheScopeChanged);
        }
        batch.live = Some((access, revision));
        Ok(())
    }

    /// Read one historical observation under the original installation, pass
    /// and projection. Never consult reset scratch or grant call participation.
    #[doc(hidden)]
    pub fn call_observation(
        &self,
        db: &Storage,
        scope: Scope,
        resource: Resource,
    ) -> Result<Option<(u64, u32)>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        check_account_principal(&self.pass.principal)?;
        if self.checkpoint().is_none() {
            return Ok(None);
        }
        if Storage::dialog_scope_tx(&tx, &self.pass.principal)? != self.proof {
            return Err(CacheScopeChanged);
        }
        Storage::call_observation_tx(&tx, &self.pass.principal, &self.deployment, scope, resource)
    }

    fn call_epoch(&self, tx: &Transaction<'_>) -> Result<i64, StorageError> {
        if !tx.table_exists(None, "recipient_call_epochs_v1")? {
            return Ok(0);
        }
        Ok(tx
            .query_row(
                "SELECT epoch FROM recipient_call_epochs_v1 WHERE principal=? AND deployment=?",
                params![self.pass.principal, self.deployment],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_default())
    }

    /// Capture before ListUpdates, including when no call has yet been seen.
    #[doc(hidden)]
    pub fn fence_calls(mut self, db: &Storage) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        check_account_principal(&self.pass.principal)?;
        if self.calls.is_some() || self.checkpoint().is_none() {
            return Err(CacheScopeChanged);
        }
        self.calls = Some(Box::new(Batch {
            live: None,
            epoch: self.call_epoch(&tx)?,
            display_version: display_version(&tx, &self.pass.principal, &self.deployment)?,
            scopes: Vec::new(),
            collections: Vec::new(),
            rebuild: None,
            history_ends: None,
            facts: None,
        }));
        Ok(self)
    }

    /// A malformed sibling or failed read cannot roll back a withdrawal.
    #[doc(hidden)]
    pub fn withdraw_calls(
        mut self,
        db: &Storage,
        mut scopes: Vec<Scope>,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let batch = self.calls.as_mut().ok_or(CacheScopeChanged)?;
        if !batch.scopes.is_empty() || !(1..=33).contains(&scopes.len()) {
            return Err(CacheScopeChanged);
        }
        tx.execute_batch(SCHEMA)?;
        let p = &self.pass.principal;
        let d = &self.deployment;
        let unchanged = Storage::dialog_scope_tx(&tx, p)? == self.proof;
        for scope in &scopes {
            match scope {
                Scope::Group(id) => crate::call_lists::groups::withdraw_call(&tx, p, d, *id)?,
                Scope::Inbox => crate::call_lists::groups::withdraw_call(&tx, p, d, 0)?,
                _ => {}
            }
        }
        let original = display_version(&tx, p, d)?;
        crate::call_lists::withdraw_tx(
            &tx,
            p,
            d,
            scopes.contains(&Scope::History),
            scopes.iter().any(|s| matches!(s, Scope::Direct(_))),
        )?;
        if batch.display_version == original {
            batch.display_version = display_version(&tx, p, d)?;
        }
        tx.execute(
            "INSERT INTO recipient_call_epochs_v1 VALUES(?,?,1) ON CONFLICT DO UPDATE SET epoch=epoch+1",
            params![p, d],
        )?;
        for scope in &scopes {
            let (family, parent) = scope.key()?;
            if family <= 2 {
                // Keep demand even after an earlier withdrawal failed to commit
                // its replacement. Never restore the old roster or share counts.
                let reads = tx.query_row(
                    "SELECT count(*) FILTER (WHERE kind=2)>0, count(*) FILTER (WHERE kind=5)>0,
                            count(*) FILTER (WHERE kind=3)>0
                     FROM recipient_calls_v1 WHERE principal=? AND deployment=? AND family=? AND parent=?",
                    params![p, d, family, parent],
                    |row| Ok(Collections {
                        roster: row.get(0)?,
                        shares: row.get(1)?,
                        invitations: row.get(2)?,
                    }),
                )?;
                batch.collections.push((*scope, reads));
            }
        }
        if batch.collections.iter().any(|(_, c)| c.invitations) && !scopes.contains(&Scope::Inbox) {
            scopes.push(Scope::Inbox);
        }
        for scope in &scopes {
            let (family, parent) = scope.key()?;
            tx.execute(
                "UPDATE recipient_calls_v1 SET value=NULL WHERE principal=? AND deployment=?
                 AND family=? AND parent=? AND value IS NOT NULL",
                params![p, d, family, parent],
            )?;
        }
        // Advance only over our own invalidations, never an intervening writer.
        if unchanged {
            self.proof = Storage::dialog_scope_tx(&tx, p)?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        // Advance only by our own write, never adopt an intervening reader's epoch.
        batch.epoch = batch.epoch.checked_add(1).ok_or(CacheScopeChanged)?;
        batch.scopes = scopes;
        Ok(self)
    }

    /// Previously observed collections must be reconciled, not silently forgotten.
    #[doc(hidden)]
    pub fn call_dependencies(&self, scope: Scope) -> Collections {
        self.calls
            .as_ref()
            .and_then(|batch| batch.collections.iter().find(|v| v.0 == scope))
            .map(|&(_, reads)| reads)
            .unwrap_or_default()
    }

    /// Capture only the selectors visible immediately before reset. Clock rows
    /// hidden by revocation or omission are not authority to repeat a read.
    #[doc(hidden)]
    pub fn call_rebuild_scopes(
        &mut self,
        db: &Storage,
        pass: &Pass,
        deployment: &str,
    ) -> Result<Vec<Scope>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.pending != Pending::Build
            || self.calls.is_some()
            || &self.pass != pass
            || self.deployment != deployment
            || Storage::dialog_scope_tx(&tx, &pass.principal)? != self.proof
        {
            return Err(CacheScopeChanged);
        }
        self.check_discovery(&tx)?;
        if !tx.table_exists(None, "recipient_call_rebuild_v1")? {
            return Ok(Vec::new());
        }
        tx.execute_batch(CHUNKS)?;
        // Expiry or a competing terminal/active-list floor requires a fresh
        // read, not permanent failure on every attempt to release this cut.
        let retired = tx.execute(
            "DELETE FROM recipient_call_chunks_v1 WHERE principal=?1 AND deployment=?2
             AND family=1 AND parent IN (
               SELECT c.parent FROM recipient_call_chunks_v1 c
               LEFT JOIN call_direct_floors_v1 f ON f.principal=c.principal
                 AND f.deployment=c.deployment AND f.id=c.parent
               WHERE c.principal=?1 AND c.deployment=?2 AND c.family=1 AND c.kind=1
                 AND (c.expires<=?3 OR f.revision>c.revision OR (f.ended AND NOT c.terminal)
                      OR (f.revision=c.revision AND f.digest<>c.digest)))",
            params![pass.principal, deployment, now_ms()?],
        )?;
        if retired != 0 {
            tx.execute(
                "UPDATE recipient_call_epochs_v1 SET epoch=epoch+1 WHERE principal=? AND deployment=?",
                params![pass.principal, deployment],
            )?;
        }
        let mut stmt = tx.prepare(
            "SELECT r.family,r.parent,max(r.kind=2),max(r.kind=5)
             FROM recipient_call_rebuild_v1 r WHERE principal=? AND deployment=? AND family<=2
             AND NOT EXISTS(SELECT 1 FROM recipient_call_chunks_v1 c
               WHERE c.principal=r.principal AND c.deployment=r.deployment
               AND c.family=r.family AND c.parent=r.parent AND c.kind=1)
             GROUP BY r.family,r.parent ORDER BY r.family,r.parent LIMIT 33",
        )?;
        let mut rows = stmt.query(params![pass.principal, deployment])?;
        let mut reads = Vec::new();
        let mut remaining = 32;
        let mut more = false;
        while let Some(row) = rows.next()? {
            let scope = match (row.get::<_, i64>(0)?, row.get::<_, i64>(1)?) {
                (1, n @ 1..) => Scope::Direct(n),
                (2, n @ 1..) => Scope::Group(n),
                _ => return Err(CacheScopeChanged),
            };
            let deps = Collections {
                roster: row.get(2)?,
                shares: row.get(3)?,
                invitations: false,
            };
            // Reserve the full traversal before starting a selector. A short
            // page is not proof of exhaustion.
            let roster = matches!(scope, Scope::Group(_)) && (deps.roster || deps.shares);
            let cost = 1 + i32::from(deps.shares) + 10 * i32::from(roster);
            if cost > remaining {
                more = true;
                break;
            }
            remaining -= cost;
            reads.push((scope, deps));
        }
        drop(rows);
        drop(stmt);
        if !more {
            let (history, inbox): (bool, bool) = tx.query_row(
                "SELECT count(*) FILTER (WHERE family=3)>0,
                        count(*) FILTER (WHERE family=4 OR kind=3)>0
                 FROM recipient_call_rebuild_v1 WHERE principal=? AND deployment=?",
                params![pass.principal, deployment],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            more = remaining < 10 * (i32::from(history) + i32::from(inbox));
            if !more && history {
                reads.push((Scope::History, Collections::default()));
            }
            if !more && inbox {
                reads.push((Scope::Inbox, Collections::default()));
            }
        }
        let scopes: Vec<_> = reads.iter().map(|v| v.0).collect();
        self.calls = Some(Box::new(Batch {
            live: None,
            epoch: self.call_epoch(&tx)?,
            display_version: display_version(&tx, &pass.principal, deployment)?,
            scopes: scopes.clone(),
            collections: reads,
            rebuild: Some(more),
            history_ends: None,
            facts: None,
        }));
        tx.commit()?;
        Ok(scopes)
    }

    /// Leave the last turn unbound for a fresh capture by the scan transaction.
    #[doc(hidden)]
    pub fn call_chunk_scopes(
        &mut self,
        db: &Storage,
        pass: &Pass,
        deployment: &str,
    ) -> Result<Vec<Scope>, StorageError> {
        let scopes = self.call_rebuild_scopes(db, pass, deployment)?;
        if self.call_rebuild_more() {
            Ok(scopes)
        } else {
            self.calls = None;
            Ok(Vec::new())
        }
    }

    /// Return to the supervisor without releasing or polling this build.
    #[doc(hidden)]
    pub fn call_rebuild_more(&self) -> bool {
        self.calls.as_ref().is_some_and(|b| b.rebuild == Some(true))
    }

    /// Save one bounded turn under the original owner, discovery and epoch.
    #[doc(hidden)]
    pub fn save_call_chunk(
        self,
        db: &Storage,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        self.check_discovery(&tx)?;
        let p = &self.pass.principal;
        let d = &self.deployment;
        let batch = self.calls.as_ref().ok_or(CacheScopeChanged)?;
        if !self.call_rebuild_more()
            || self.pending != Pending::Build
            || Storage::dialog_scope_tx(&tx, p)? != self.proof
            || self.call_epoch(&tx)? != batch.epoch
            || display_version(&tx, p, d)? != batch.display_version
        {
            return Err(CacheScopeChanged);
        }
        // Reject conflicts before making the work durable, otherwise one bad
        // remote revision could poison every retry of the final transaction.
        tx.execute_batch("SAVEPOINT validate_call_chunk")?;
        batch.commit(&tx, &self)?;
        tx.execute_batch("ROLLBACK TO validate_call_chunk; RELEASE validate_call_chunk")?;
        for f in batch.facts.as_ref().ok_or(CacheScopeChanged)? {
            let (family, parent) = f.scope.key()?;
            let (kind, item) = f.resource.key(family)?;
            if family > 2 || item != 0 {
                return Err(CacheScopeChanged);
            }
            tx.execute(
                "INSERT INTO recipient_call_chunks_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                params![
                    p,
                    d,
                    family,
                    parent,
                    kind,
                    f.revision.to_be_bytes(),
                    f.roster_floor.to_be_bytes(),
                    f.binding,
                    f.digest,
                    f.terminal,
                    f.value,
                    f.expires_ms
                ],
            )?;
        }
        if tx.execute(
            "UPDATE recipient_call_epochs_v1 SET epoch=epoch+1 WHERE principal=? AND deployment=?",
            (p, d),
        )? != 1
            || !current()
            || !batch.live_current()
        {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(self)
    }

    /// Scan completion and positive observations have one commit boundary.
    pub(super) fn finish_call_build(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        if !tx.table_exists(None, "recipient_call_rebuild_v1")? {
            return Ok(());
        }
        let key = (&self.pass.principal, &self.deployment);
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_call_rebuild_v1 WHERE principal=? AND deployment=?)",
            key, |r| r.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        let batch = self.calls.as_ref().ok_or(CacheScopeChanged)?;
        if display_version(tx, key.0, key.1)? != batch.display_version {
            return Err(CacheScopeChanged);
        }
        if batch.rebuild != Some(false)
            || batch.scopes.is_empty()
            || self.call_epoch(tx)? != batch.epoch
        {
            return Err(CacheScopeChanged);
        }
        // Stream fixed-size facts through the same terminal and expiry guards
        // as a normal page. No prefix becomes visible if any check fails.
        let mut stmt = tx.prepare(
            "SELECT family,parent,kind,revision,roster_floor,binding,digest,terminal,value,expires
             FROM recipient_call_chunks_v1 WHERE principal=? AND deployment=? ORDER BY family,parent,kind",
        )?;
        let mut rows = stmt.query(key)?;
        while let Some(row) = rows.next()? {
            let parent = row.get(1)?;
            let scope = match row.get::<_, i64>(0)? {
                1 => Scope::Direct(parent),
                2 => Scope::Group(parent),
                _ => return Err(CacheScopeChanged),
            };
            let resource = match row.get::<_, i64>(2)? {
                1 => Resource::Snapshot,
                2 => Resource::Roster,
                4 => Resource::Reminder,
                5 => Resource::Presentations,
                _ => return Err(CacheScopeChanged),
            };
            Batch::commit_fact(
                tx,
                self,
                &Fact {
                    scope,
                    resource,
                    revision: u64::from_be_bytes(row.get(3)?),
                    roster_floor: u64::from_be_bytes(row.get(4)?),
                    binding: row.get(5)?,
                    digest: row.get(6)?,
                    terminal: row.get(7)?,
                    value: row.get(8)?,
                    expires_ms: row.get(9)?,
                },
            )?;
        }
        drop(rows);
        batch.commit(tx, self)?;
        tx.execute(
            "DELETE FROM recipient_call_chunks_v1 WHERE principal=? AND deployment=?",
            key,
        )?;
        tx.execute(
            "DELETE FROM recipient_call_rebuild_v1 WHERE principal=? AND deployment=?",
            key,
        )?;
        Ok(())
    }

    /// Bind the complete set of validated facts to the original page proof.
    #[doc(hidden)]
    pub fn stage_calls(&mut self, facts: Vec<Fact>) -> Result<(), StorageError> {
        let batch = self.calls.as_mut().ok_or(CacheScopeChanged)?;
        let invitations = facts
            .iter()
            .filter(|f| matches!(f.resource, Resource::Invitation(_)))
            .count();
        if batch.facts.is_some()
            || invitations > 1000
            || facts.len() - invitations > 128
            || facts.iter().any(|f| {
                !batch.scopes.contains(&f.scope)
                    && !(batch.rebuild == Some(false)
                        && batch.scopes.contains(&Scope::Inbox)
                        && matches!(f.resource, Resource::Invitation(_)))
            })
        {
            return Err(CacheScopeChanged);
        }
        if batch.rebuild.is_some() {
            for &(scope, prior) in &batch.collections {
                let mut selected = facts.iter().filter(|f| f.scope == scope);
                let snapshot = selected
                    .clone()
                    .find(|f| matches!(f.resource, Resource::Snapshot))
                    .ok_or(CacheScopeChanged)?;
                let group = matches!(scope, Scope::Group(_));
                let live = match scope {
                    Scope::Direct(_) => snapshot.value == 3,
                    Scope::Group(_) => snapshot.value == 2,
                    _ => false,
                };
                if group
                    && !selected
                        .clone()
                        .any(|f| matches!(f.resource, Resource::Reminder))
                    || live
                        && prior.shares
                        && !selected
                            .clone()
                            .any(|f| matches!(f.resource, Resource::Presentations))
                    || group
                        && live
                        && (prior.shares || prior.roster)
                        && !selected.any(|f| {
                            matches!(f.resource, Resource::Roster)
                                && f.revision == snapshot.roster_floor
                        })
                {
                    return Err(CacheScopeChanged);
                }
            }
        }
        batch.facts = Some(facts);
        Ok(())
    }

    /// Attach only direct IDs from the validated terminal history traversal.
    /// The history digest alone cannot identify or retire an active call.
    #[doc(hidden)]
    pub fn stage_call_history_ends(&mut self, ids: Vec<i64>) -> Result<(), StorageError> {
        let batch = self.calls.as_mut().ok_or(CacheScopeChanged)?;
        let history = batch
            .facts
            .as_ref()
            .and_then(|facts| {
                facts
                    .iter()
                    .find(|f| f.scope == Scope::History && matches!(f.resource, Resource::Snapshot))
            })
            .ok_or(CacheScopeChanged)?;
        let mut seen = std::collections::HashSet::new();
        if batch.history_ends.is_some()
            || ids.len() > 3100
            || ids.len() > history.value as usize
            || ids.iter().any(|&id| id <= 0 || !seen.insert(id))
        {
            return Err(CacheScopeChanged);
        }
        batch.history_ends = Some(ids);
        Ok(())
    }
}

fn now_ms() -> Result<i64, StorageError> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| CacheScopeChanged)?;
    i64::try_from(now.as_millis()).map_err(|_| CacheScopeChanged)
}

impl Batch {
    pub(super) fn live_current(&self) -> bool {
        self.live
            .as_ref()
            .is_none_or(|(access, revision)| access.revision() == *revision)
    }

    pub(super) fn commit(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        if pos.call_epoch(tx)? != self.epoch {
            return Err(CacheScopeChanged);
        }
        if self.scopes.is_empty() {
            return Ok(());
        }
        // Build completion checked this before publishing any hidden chunk.
        if self.rebuild.is_none()
            && self
                .scopes
                .iter()
                .any(|s| matches!(s, Scope::Direct(_) | Scope::History))
            && display_version(tx, &pos.pass.principal, &pos.deployment)? != self.display_version
        {
            return Err(CacheScopeChanged);
        }
        for f in self.facts.as_ref().ok_or(CacheScopeChanged)? {
            if let (Some(false), Resource::Invitation(id)) = (self.rebuild, &f.resource) {
                // Omission is unknown. Do not add an unrelated group or a
                // replacement invitation merely because it appeared in the inbox.
                let prior = tx
                    .query_row(
                        "SELECT r.parent,g.terminal FROM recipient_call_rebuild_v1 r
                     JOIN recipient_calls_v1 g USING(principal,deployment,family,parent)
                     WHERE r.principal=? AND r.deployment=? AND r.family=2 AND r.kind=3 AND r.item=?
                     AND g.kind=1 AND g.value IS NOT NULL",
                        params![pos.pass.principal, pos.deployment, id],
                        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)),
                    )
                    .optional()?;
                let Some((parent, terminal)) = prior else {
                    continue;
                };
                if f.scope != Scope::Group(parent) || terminal && !f.terminal {
                    return Err(CacheScopeChanged);
                }
            }
            Self::commit_fact(tx, pos, f)?;
        }
        if let Some(ids) = &self.history_ends {
            crate::call_lists::floors::ended(
                tx,
                (&pos.pass.principal, &pos.deployment),
                ids.iter().copied(),
            )?;
        }
        Ok(())
    }

    fn commit_fact(tx: &Transaction<'_>, pos: &Position, f: &Fact) -> Result<(), StorageError> {
        if let Some(deadline) = f.expires_ms {
            if deadline <= now_ms()? {
                return Err(CacheScopeChanged);
            }
        }
        let (family, parent) = f.scope.key()?;
        let (kind, item) = f.resource.key(family)?;
        if family == 2 {
            crate::call_lists::groups::observe_recipient(
                tx,
                &pos.pass.principal,
                &pos.deployment,
                f,
            )?;
        }
        if family == 1 && kind == 1 {
            crate::call_lists::floors::observe_recipient(
                tx,
                (&pos.pass.principal, &pos.deployment),
                f,
            )?;
        }
        // History has no remote revision. Only a new complete, fenced traversal replaces it.
        if (f.revision == 0 && family != 3 && kind != 4)
                || tx.execute(
                    "INSERT INTO recipient_calls_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                     ON CONFLICT DO UPDATE SET revision=excluded.revision,digest=excluded.digest,
                     terminal=excluded.terminal,phase=excluded.phase,value=excluded.value,roster_floor=excluded.roster_floor
                     WHERE parent=excluded.parent AND value IS NULL AND binding=excluded.binding AND roster_floor<=excluded.roster_floor AND
                     phase<=excluded.phase AND NOT(family=2 AND phase=2 AND excluded.phase=4) AND
                     (family=3 OR (revision=excluded.revision AND digest=excluded.digest)
                      OR (terminal=0 AND revision<excluded.revision))",
                    params![
                        pos.pass.principal,
                        pos.deployment,
                        family,
                        parent,
                        kind,
                        item,
                        f.revision.to_be_bytes(),
                        f.roster_floor.to_be_bytes(),
                        f.binding,
                        f.digest,
                        f.terminal,
                        if kind == 1 && family <= 2 { f.value } else { 0 },
                        f.value
                    ],
                )? != 1
            {
                return Err(CacheScopeChanged);
            }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_and_expired_evidence_cannot_be_promoted_across_withdrawals() {
        let db = Storage::open_in_memory().unwrap();
        let pass = Pass {
            id: 1,
            principal: "user:42".into(),
            incarnation: db.principal_cache_incarnation("user:42").unwrap(),
        };
        pass.begin(&db).unwrap();
        for deployment in ["a", "b"] {
            for change in [Transition::Cut(b"cut"), Transition::Scanned] {
                pass.position(&db, deployment)
                    .unwrap()
                    .commit(&db, change, || true)
                    .unwrap();
            }
        }
        let write = |deployment, revision, terminal, expires_ms, next: &[u8]| {
            let scope = Scope::Direct(1);
            let mut pos = pass
                .position(&db, deployment)?
                .fence_calls(&db)?
                .withdraw_calls(&db, vec![scope], || true)?;
            pos.stage_calls(vec![Fact {
                scope,
                resource: Resource::Snapshot,
                revision,
                roster_floor: 0,
                expires_ms,
                binding: [1; 32],
                digest: [2; 32],
                terminal,
                value: if terminal { 4 } else { 1 },
            }])?;
            let change = Transition::Page {
                next,
                partial: false,
                applied: &Applied::default(),
            };
            pos.commit(&db, change, || true)
        };
        let observed = |deployment, incarnation| {
            db.recipient_call_observation(
                &pass.principal,
                incarnation,
                deployment,
                Scope::Direct(1),
                Resource::Snapshot,
            )
        };
        assert_eq!(observed("a", pass.incarnation).unwrap(), None);
        write("a", 3, true, None, b"ended").unwrap();
        assert_eq!(observed("a", pass.incarnation).unwrap(), Some((3, 4)));
        assert_eq!(observed("b", pass.incarnation).unwrap(), None);
        assert!(observed("a", pass.incarnation + 1).is_err());
        assert!(write("a", 4, false, None, b"late").is_err());
        assert_eq!(observed("a", pass.incarnation).unwrap(), None);
        let before = db
            .chat_revision(&pass.principal, pass.incarnation, None)
            .unwrap();
        assert!(write("b", 1, false, Some(1), b"expired").is_err());
        assert_eq!(
            db.chat_revision(&pass.principal, pass.incarnation, before)
                .unwrap(),
            None
        );
        write("b", 1, false, Some(i64::MAX), b"live").unwrap();
        assert!(db
            .chat_revision(&pass.principal, pass.incarnation, before)
            .unwrap()
            .is_some());
        let a = pass.position(&db, "a").unwrap();
        assert_eq!(a.checkpoint(), Some(b"ended".as_slice()));
    }
}
