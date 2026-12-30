//! Foreground page queue. Only unfinished history offsets survive into a *new* scan;
//! a saved queue row is neither dialog membership nor evidence of completeness.
use super::*;

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS cloud_work(
        principal TEXT NOT NULL, target TEXT NOT NULL, history INTEGER NOT NULL,
        pass INTEGER NOT NULL, due INTEGER NOT NULL, state INTEGER NOT NULL DEFAULT 0,
        offset INTEGER, revisit_head INTEGER NOT NULL DEFAULT 0,
        anchor INTEGER, steps INTEGER NOT NULL DEFAULT 0, span INTEGER NOT NULL DEFAULT 1,
        PRIMARY KEY(principal,target,history));
        CREATE INDEX IF NOT EXISTS cloud_due ON cloud_work(principal,pass,due);
        CREATE INDEX IF NOT EXISTS cloud_pending ON cloud_work(principal,pass,state) WHERE due>=0;
        CREATE TABLE IF NOT EXISTS cloud_scan(principal TEXT PRIMARY KEY, pass INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS dialog_coverage(
            principal TEXT PRIMARY KEY REFERENCES cloud_scan(principal) ON DELETE CASCADE,
            source TEXT NOT NULL, active INTEGER NOT NULL, complete INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS dialog_scan_members(
            principal TEXT NOT NULL REFERENCES dialog_coverage(principal) ON DELETE CASCADE,
            target TEXT NOT NULL, space_id INTEGER NOT NULL,
            PRIMARY KEY(principal,target)) WITHOUT ROWID;",
    )?;
    if !Storage::has_column(tx, "cloud_work", "resume_scope")? {
        // Old offsets have no installation proof. Keep the lanes and their repair claims.
        tx.execute_batch(
            "ALTER TABLE cloud_work ADD COLUMN resume_scope TEXT;
             ALTER TABLE cloud_work ADD COLUMN resume_generation INTEGER;
             ALTER TABLE cloud_work ADD COLUMN work_version INTEGER NOT NULL DEFAULT 0;
             UPDATE cloud_work SET offset=NULL,revisit_head=0,anchor=NULL,steps=0,span=1
             WHERE history=1;",
        )?;
    }
    // A new claim in the current pass needs both reads again. Do not reset
    // pending retries or tails, or rearm unchanged claims on a later sweep.
    tx.execute_batch(
        "CREATE TRIGGER IF NOT EXISTS cloud_reclaim AFTER UPDATE OF pass ON message_repairs_v1
         WHEN NEW.pass IS NOT NULL AND OLD.pass IS NOT NEW.pass BEGIN
             UPDATE cloud_work SET due=max(due,0), revisit_head=(offset IS NOT NULL),
                 work_version=work_version+1
             WHERE principal=NEW.principal AND target=NEW.target AND pass=NEW.pass;
         END;",
    )?;
    // Snapshot hydration can recreate a zero cursor. Losing the actual
    // journal position must retire its completion stamp before that happens.
    tx.execute_batch(
        "CREATE TRIGGER IF NOT EXISTS cloud_journal_lost AFTER DELETE ON checkpoints BEGIN
             UPDATE cloud_work SET due=max(due,0),work_version=work_version+1
             WHERE principal=OLD.principal AND target=OLD.stream AND history=0;
         END;
         CREATE TRIGGER IF NOT EXISTS cloud_journal_rewound AFTER UPDATE OF cursor ON checkpoints
         WHEN NEW.cursor<OLD.cursor BEGIN
             UPDATE cloud_work SET due=max(due,0),work_version=work_version+1
             WHERE principal=OLD.principal AND target=OLD.stream AND history=0;
         END;",
    )?;
    Ok(())
}

/// One generation's work, constrained to its pre-discovery cache incarnation.
#[derive(Clone, PartialEq, Eq)]
pub struct Pass {
    pub principal: String,
    pub incarnation: u64,
    pub id: i64,
}

/// A snapshot of the next due page. Journal offsets come exclusively from the journal store.
#[derive(Clone)]
pub struct Work {
    repair_scope: Option<String>,
    resume_scope: Option<String>,
    resume_generation: Option<u64>,
    version: i64,
    anchor: Option<i64>,
    reset: bool,
    pub target: String,
    pub history: bool,
    pub offset: Option<i64>,
    owner: Pass,
    pub(super) reported_count: Option<i32>,
    pub(super) explicit: bool,
}

impl Work {
    fn fresh_head(&mut self) {
        self.offset = None;
        self.anchor = None;
        self.reset = true;
    }

    /// Only the installation that requested a repair may discharge it.
    pub fn with_repair_scope(mut self, deployment: String) -> Self {
        if self.history && self.offset.is_some() && self.resume_scope.as_ref() != Some(&deployment)
        {
            self.fresh_head();
        }
        self.repair_scope = Some(deployment);
        self
    }

    /// Recheck the target authorization captured after work selection, before requesting a tail.
    pub fn history_scope_current(&self, proof: &MessageCacheFence, deployment: &str) -> bool {
        self.history
            && self.owner.principal == proof.principal
            && self.owner.incarnation == proof.incarnation
            && self.target == proof.target_key
            && self.repair_scope.as_deref() == Some(deployment)
            && (self.offset.is_none() || self.resume_generation == Some(proof.generation()))
    }

    pub fn accepts_offset(&self, id: i64) -> bool {
        id > 0 && self.offset != Some(id) && self.anchor != Some(id)
    }

    /// A usable fallback cursor advances the queue, but cannot certify a page boundary.
    pub fn with_history_report(mut self, count: i32, explicit: bool) -> Self {
        self.reported_count = (count != 0).then_some(count);
        self.explicit = explicit;
        self
    }
}

/// Only explicit server boundaries complete a lane. Unknown and failed pages remain retryable.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Progress {
    More,
    Complete,
    Unknown,
    Failed,
}

impl Pass {
    /// Claim this cache's account scan. A reader from a replaced pass must never
    /// interpret the absence of its former queue rows as authoritative exhaustion.
    pub fn begin(&self, db: &Storage) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Storage::cache_incarnation(&tx, &self.principal)? != self.incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute("INSERT INTO cloud_scan VALUES(?,?) ON CONFLICT(principal) DO UPDATE SET pass=excluded.pass",params![self.principal,self.id])?;
        tx.execute(
            "DELETE FROM dialog_coverage WHERE principal=?",
            [&self.principal],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Claim a fresh pass without retiring **local** coverage. Requires an opted-in
    /// supervisor build and a subsequent settled recipient page. This cannot prove
    /// that live pagination covered moving dialogs, replay covers the cut, or
    /// that a stored journal position is a current server horizon.
    ///
    /// The supervisor must separately authorize incremental discovery and recheck
    /// that grant, ownership and absence of broad demand in `authorized` (under the
    /// writer lock, without reentering storage). Losing them later requires a new
    /// ordinary [`Pass::begin`]. Refusal leaves the old pass and all work intact.
    pub fn begin_incremental(
        &self,
        db: &Storage,
        deployment: &str,
        source: &str,
        authorized: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.claim_incremental(db, deployment, source, None, authorized)
    }

    /// A matching discovery row alone does not identify the protected store or database.
    pub fn begin_protected_incremental(
        &self,
        db: &Storage,
        deployment: &str,
        source: &str,
        account: &str,
        database: &str,
        authorized: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.claim_incremental(
            db,
            deployment,
            source,
            Some(updates::Installation {
                account: account.into(),
                database: database.into(),
            }),
            authorized,
        )
    }

    fn claim_incremental(
        &self,
        db: &Storage,
        deployment: &str,
        source: &str,
        installation: Option<updates::Installation>,
        authorized: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let p = &self.principal;
        check_account_principal(p)?;
        if !valid_account_scope_key(deployment) || !valid_account_scope_key(source) {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Storage::cache_incarnation(&tx, p)? != self.incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        if let Some(view) = installation {
            view.check(&tx, self, deployment, true)?;
        }
        // The projection is principal-wide. Never combine a checkpoint from
        // one installation with another installation's scan or pending build.
        let baseline: i64 = tx
            .query_row(
                "SELECT d.exhausted_pass FROM recipient_discovery_v1 d
                 JOIN recipient_updates_v1 u USING(principal,deployment)
                 JOIN dialog_coverage c USING(principal,source)
                 JOIN cloud_scan s USING(principal)
                 WHERE d.principal=?1 AND d.deployment=?2 AND d.source=?3
                   AND d.armed_pass IS NULL AND d.exhausted_pass<>?4 AND s.pass<>?4
                   AND c.active=0 AND c.complete=1
                   AND typeof(u.checkpoint)='blob' AND length(u.checkpoint) BETWEEN 1 AND 16384
                   AND u.pending=0 AND u.partial=0 AND u.sessions=0 AND u.config=0 AND u.actions=0
                   AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=?1 AND deployment<>?2)
                   AND NOT EXISTS(SELECT 1 FROM recipient_account_scope_v1 WHERE principal=?1 AND profile_deployment<>?3)
                   AND NOT EXISTS(SELECT 1 FROM recipient_round_v1 WHERE principal=?1)
                   AND NOT EXISTS(SELECT 1 FROM recipient_targets_v1 WHERE principal=?1)
                   AND NOT EXISTS(SELECT 1 FROM recipient_history_scans_v1 WHERE principal=?1 AND pending<>0)
                   AND NOT EXISTS(SELECT 1 FROM recipient_account_work_v1 WHERE principal=?1)
                   AND NOT EXISTS(SELECT 1 FROM recipient_thread_work WHERE principal=?1)
                   AND NOT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1)
                   AND NOT EXISTS(SELECT 1 FROM cloud_work WHERE principal=?1 AND
                       (pass=?4 OR due<>-1 OR state<>0 OR offset IS NOT NULL OR revisit_head<>0))",
                params![p, deployment, source, self.id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(StorageError::CacheScopeChanged)?;
        cloud_config::check_repairs(&tx, p, deployment, source)?;
        // Queue exhaustion is not a history boundary. Require the verified head
        // prefix through the terminal page, including agreement on an empty head.
        let missing: bool = tx.query_row(
            "WITH repaired AS (SELECT target,scan FROM recipient_history_scans_v1
                 WHERE principal=?1 AND deployment=?3 AND baseline=?2 AND pending=0)
             SELECT EXISTS(SELECT 1 FROM stream_state s WHERE s.principal=?1 AND
                 (s.valid<>1 OR NOT EXISTS(SELECT 1 FROM checkpoints j
                     WHERE j.principal=?1 AND j.stream=s.stream AND j.cursor>=0)
                  OR NOT EXISTS(SELECT 1 FROM history_pages h WHERE h.principal=?1
                     AND h.conversation_key=s.stream AND h.anchor=0 AND h.complete=1
                     AND h.scan=coalesce((SELECT scan FROM repaired WHERE target=s.stream),?2))))
             OR EXISTS(SELECT 1 FROM visible_dialog_heads d WHERE d.principal=?1 AND
                 (d.read_state_pending<>0 OR (SELECT count(*) FROM cloud_work w
                     WHERE w.principal=?1 AND w.target=d.target AND w.history IN (0,1)
                     AND w.pass=coalesce((SELECT scan FROM repaired WHERE target=d.target),?2))<>2
                  OR NOT EXISTS(
                     SELECT 1 FROM history_pages h WHERE h.principal=?1 AND h.conversation_key=d.target
                     AND h.anchor=0 AND ((d.top_message=0 AND h.newest IS NULL) OR EXISTS(
                         SELECT 1 FROM messages m WHERE m.principal=?1 AND m.conversation_key=d.target
                         AND m.message_id=d.top_message AND m.accept_seq=h.newest)))))",
            params![p, baseline, deployment],
            |r| r.get(0),
        )?;
        if missing {
            return Err(StorageError::CacheScopeChanged);
        }
        if tx.execute(
            "UPDATE cloud_scan SET pass=? WHERE principal=?",
            params![self.id, p],
        )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        // recipient_new_pass disarms all builds. Carry only the original scan
        // identity, never an armed claim or an exhaustion for this new pass.
        if tx.execute(
            "UPDATE recipient_discovery_v1 SET exhausted_pass=?
             WHERE principal=? AND deployment=? AND source=? AND armed_pass IS NULL",
            params![baseline, p, deployment, source],
        )? != 1
            || !authorized()
        {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Retire only this pass's eligibility after the supervisor loses its grant.
    /// Keep applied progress, pending builds and the last authorized local data.
    #[doc(hidden)]
    pub fn retire_incremental(&self, db: &Storage, deployment: &str) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        tx.execute(
            "DELETE FROM recipient_discovery_v1 WHERE principal=? AND deployment=? AND armed_pass IS NULL",
            params![self.principal, deployment],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn check(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        let current = tx
            .query_row(
                "SELECT pass FROM cloud_scan WHERE principal=?",
                [&self.principal],
                |r| r.get(0),
            )
            .optional()?;
        // A wipe can be followed by a new scan with the same pass ID.
        if current != Some(self.id)
            || Storage::cache_incarnation(tx, &self.principal)? != self.incarnation
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }
    /// Idempotently admit a bounded discovery page. On resumption, finish the saved tail
    /// and then read from the current head; never compare message ids to infer overlap.
    pub fn discover(&self, db: &Storage, keys: &[String], now: i64) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.enqueue(&tx, keys.iter(), now)?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn enqueue<'a>(
        &self,
        tx: &Transaction<'_>,
        keys: impl ExactSizeIterator<Item = &'a String>,
        now: i64,
    ) -> Result<(), StorageError> {
        if keys.len() > 100 {
            return Err(StorageError::InvalidInput("oversize cloud page".into()));
        }
        self.check(tx)?;
        for key in keys {
            check_target_key(key)?;
            for history in [false, true] {
                tx.execute("INSERT INTO cloud_work(principal,target,history,pass,due) VALUES(?1,?2,?3,?4,?5)
                    ON CONFLICT(principal,target,history) DO UPDATE SET pass=?4,due=?5,state=0,revisit_head=(offset IS NOT NULL)
                    WHERE pass!=?4",params![self.principal,key,history,self.id,now])?;
            }
        }
        Ok(())
    }

    /// Only successful unfiltered foreground pages supply membership evidence.
    /// The work queue also accepts targeted repairs, so cannot prove scan coverage.
    pub fn discover_dialogs(
        &self,
        db: &Storage,
        source: &str,
        members: &[(String, i64)],
        first: bool,
        more: bool,
        now: i64,
    ) -> Result<(), StorageError> {
        if source.is_empty() || source.len() > 256 || members.iter().any(|(_, space)| *space < 0) {
            return Err(StorageError::InvalidInput("invalid dialog scan".into()));
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.enqueue(&tx, members.iter().map(|(key, _)| key), now)?;
        let owner = &self.principal;
        if first {
            tx.execute("DELETE FROM dialog_coverage WHERE principal=?", [owner])?;
            tx.execute(
                "INSERT INTO dialog_coverage(principal,source,active,complete) VALUES(?,?,1,0)",
                params![owner, source],
            )?;
        } else if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM dialog_coverage WHERE principal=? AND source=? AND active)",
            params![owner, source],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(StorageError::CacheScopeChanged);
        }
        for (target, space) in members {
            tx.prepare_cached(
                "INSERT INTO dialog_scan_members VALUES(?,?,?)
                 ON CONFLICT(principal,target) DO UPDATE SET space_id=excluded.space_id",
            )?
            .execute(params![owner, target, space])?;
        }
        if !more {
            // Any retained omission, intervening withdrawal or move prevents a
            // positive proof. This comparison never changes the retained heads.
            tx.execute("WITH visible AS (
                    SELECT target,space_id FROM visible_dialog_heads d WHERE principal=?1
                    AND NOT EXISTS (SELECT 1 FROM stream_state s WHERE s.principal=?1 AND s.stream=d.target AND s.valid=0)),
                seen AS (SELECT target,space_id FROM dialog_scan_members WHERE principal=?1)
                UPDATE dialog_coverage SET active=0, complete=(
                    NOT EXISTS(SELECT * FROM visible EXCEPT SELECT * FROM seen) AND
                    NOT EXISTS(SELECT * FROM seen EXCEPT SELECT * FROM visible)) WHERE principal=?1", [owner])?;
            tx.execute("DELETE FROM dialog_scan_members WHERE principal=?", [owner])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Oldest eligible page first, with journal before history on an initial tie.
    pub fn next(&self, db: &Storage, now: i64) -> Result<Option<Work>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check(&tx)?;
        let mut work = tx
            .query_row(
                "SELECT target,history,offset,resume_scope,resume_generation,work_version,anchor,
                        CASE WHEN offset IS NULL THEN
                            anchor IS NOT NULL OR steps<>0 OR span<>1 OR revisit_head<>0
                        ELSE offset<=0 OR anchor IS NULL OR anchor<=0
                            OR span<2 OR span>2147483648 OR (span & (span-1))<>0
                            OR steps<0 OR steps>=span OR resume_generation IS NULL OR resume_generation<0
                        END
                 FROM cloud_work
                 WHERE principal=? AND pass=? AND due BETWEEN 0 AND ? ORDER BY due,rowid LIMIT 1",
                params![self.principal, self.id, now],
                |r| {
                    Ok(Work {
                        repair_scope: None,
                        resume_scope: r.get(3)?,
                        resume_generation: r
                            .get::<_, Option<i64>>(4)?
                            .and_then(|v| v.try_into().ok()),
                        version: r.get(5)?,
                        anchor: r.get(6)?,
                        reset: r.get(7)?,
                        target: r.get(0)?,
                        history: r.get(1)?,
                        offset: r.get(2)?,
                        owner: self.clone(),
                        reported_count: None,
                        explicit: false,
                    })
                },
            )
            .optional()?;
        if let Some(w) = work.as_mut().filter(|w| w.history) {
            if w.reset {
                w.fresh_head();
            } else if w.offset.is_some() {
                let proof = Storage::message_scope_tx(&tx, &self.principal, &w.target)?;
                if !proof.valid || w.resume_generation != Some(proof.generation()) {
                    w.fresh_head();
                }
            }
        }
        Ok(work)
    }

    // A recipient rescan resets due times for the whole queue. Move attempted
    // lanes behind their peers on ties, including failed non-recipient repairs.
    fn rotate_recipient_lane(tx: &Transaction<'_>, work: &Work) -> Result<(), StorageError> {
        if let Some(scope) = &work.repair_scope {
            tx.execute(
                "UPDATE cloud_work SET rowid=(SELECT max(rowid)+1 FROM cloud_work)
                 WHERE principal=?1 AND target=?2 AND history=?3 AND pass=?4
                 AND EXISTS(SELECT 1 FROM recipient_targets_v1
                            WHERE principal=?1 AND deployment=?5)",
                params![
                    work.owner.principal,
                    work.target,
                    work.history,
                    work.owner.id,
                    scope
                ],
            )?;
        }
        Ok(())
    }

    /// Discard one rejected continuation without completing either repair lane. A new
    /// head can have the same offset as an old worker, so compare the queue version too.
    pub fn restart_history(&self, db: &Storage, w: &Work, due: i64) -> Result<(), StorageError> {
        if w.owner != *self || !w.history || due < 0 {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        let changed = tx.execute(
            "UPDATE cloud_work SET offset=NULL,anchor=NULL,steps=0,span=1,revisit_head=0,
             resume_scope=NULL,resume_generation=NULL,work_version=work_version+1,due=?,state=2
             WHERE principal=? AND target=? AND history=1 AND pass=? AND work_version=? AND due>=0",
            params![due, self.principal, w.target, self.id, w.version],
        )?;
        if changed != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        Self::rotate_recipient_lane(&tx, w)?;
        tx.commit()?;
        Ok(())
    }

    /// Summarize this scan only. Caller must independently verify discovery exhaustion.
    pub fn progress(&self, db: &Storage) -> Result<Progress, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check(&tx)?;
        let state = tx.query_row(
            "SELECT max(state) FROM cloud_work WHERE principal=? AND pass=? AND due>=0",
            params![self.principal, self.id],
            |r| r.get::<_, Option<i32>>(0),
        )?;
        Ok(match state {
            None => Progress::Complete,
            Some(2) => Progress::Failed,
            Some(1) => Progress::Unknown,
            _ => Progress::More,
        })
    }

    /// Body rows and the continuation commit together. Delayed workers cannot overwrite
    /// a replacement pass or rewind a newer offset. An offset cycle is not exhaustion.
    pub fn advance(
        &self,
        db: &Storage,
        work: &Work,
        progress: Progress,
        next: Option<i64>,
        due: i64,
        page: Option<(&CacheOps, &MessageCacheFence)>,
    ) -> Result<(), StorageError> {
        if work.owner != *self {
            return Err(StorageError::CacheScopeChanged);
        }
        if work.history {
            if work.offset.is_some()
                && (work.resume_scope != work.repair_scope
                    || page.is_some_and(|(_, f)| Some(f.generation()) != work.resume_generation))
            {
                return Err(StorageError::CacheScopeChanged);
            }
            let valid = match progress {
                Progress::Failed => page.is_none() && next == work.offset,
                Progress::Unknown => next == work.offset,
                Progress::Complete => page.is_some() && next.is_none(),
                Progress::More => page.is_some() && next.is_some_and(|id| work.accepts_offset(id)),
            };
            if !valid || due < 0 {
                return Err(StorageError::InvalidInput(
                    "invalid history progress".into(),
                ));
            }
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        if work.reset {
            tx.execute(
                "UPDATE cloud_work SET offset=NULL,anchor=NULL,steps=0,span=1,revisit_head=0,
                 resume_scope=NULL,resume_generation=NULL
                 WHERE principal=? AND target=? AND history=1 AND pass=? AND work_version=?",
                params![self.principal, work.target, self.id, work.version],
            )?;
        }
        if let Some((ops, fence)) = page {
            let visible = Storage::apply_page_tx(
                &tx,
                &self.principal,
                &work.target,
                ops,
                fence.generation,
                CacheWrite::Snapshot(fence),
            )?;
            if work.history {
                timeline::record_page(&tx, self, work, ops, visible.len(), progress, next)?;
            }
        }
        let done = progress == Progress::Complete;
        let state = match progress {
            Progress::More | Progress::Complete => 0,
            Progress::Unknown => 1,
            Progress::Failed => 2,
        };
        // A doubling-span cycle detector needs only one retained anchor even on very long histories.
        let generation = page
            .map(|(_, f)| f.generation())
            .or(work.resume_generation)
            .map(i64::try_from)
            .transpose()
            .map_err(|_| StorageError::CacheScopeChanged)?;
        let changed=tx.execute("UPDATE cloud_work SET state=?1,due=CASE WHEN ?2 AND NOT revisit_head THEN -1 ELSE ?3 END,
            resume_scope=CASE WHEN ?4 IS NOT NULL THEN ?10 END,
            resume_generation=CASE WHEN ?4 IS NOT NULL THEN ?11 END,work_version=work_version+1,
            offset=?4, revisit_head=CASE WHEN ?2 THEN 0 ELSE revisit_head END,
            anchor=CASE WHEN ?2 THEN NULL WHEN offset IS NOT ?4 AND steps+1>=span THEN ?4 ELSE anchor END,
            steps=CASE WHEN ?2 OR (offset IS NOT ?4 AND steps+1>=span) THEN 0 ELSE steps+(offset IS NOT ?4) END,
            span=CASE WHEN ?2 THEN 1 WHEN offset IS NOT ?4 AND steps+1>=span THEN min(2147483648,span*2) ELSE span END
            WHERE principal=?5 AND target=?6 AND history=?7 AND pass=?8 AND offset IS ?9 AND due>=0
            AND work_version=?12 AND (?4 IS NULL OR ?4 IS offset OR anchor IS NOT ?4)",
            params![state,done,due,next,self.principal,work.target,work.history,self.id,work.offset,
                work.repair_scope,generation,work.version])?;
        if changed != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        Self::rotate_recipient_lane(&tx, work)?;
        if let Some(scope) = &work.repair_scope {
            tx.execute(
                "DELETE FROM message_repairs_v1 WHERE principal=?1 AND target=?2 AND pass=?3 AND deployment=?4
                 AND (SELECT count(*) FROM cloud_work WHERE principal=?1 AND target=?2 AND pass=?3 AND due<0)=2",
                params![self.principal, work.target, self.id, scope],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod incremental;

    const OWNER: &str = "user:42";
    const TARGET: &str = "target:room:7";

    fn repair(db: &Storage, scope: &str, id: i64) -> Pass {
        db.capture_dialog_scope(OWNER)
            .unwrap()
            .commit_message_updates(db, scope, &[], &[TARGET.into()], || true)
            .unwrap();
        let q = Pass {
            principal: OWNER.into(),
            incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
            id,
        };
        q.begin(db).unwrap();
        q.claim_message_repairs(db, scope, "").unwrap();
        let journal = selected(db, &q, scope);
        assert!(!journal.history);
        q.advance(db, &journal, Progress::Complete, None, 1, None)
            .unwrap();
        q
    }

    fn selected(db: &Storage, q: &Pass, scope: &str) -> Work {
        q.next(db, 10)
            .unwrap()
            .unwrap()
            .with_repair_scope(scope.into())
    }

    fn page(db: &Storage, q: &Pass, w: &Work, next: Option<i64>) -> Result<(), StorageError> {
        let p = if next.is_some() {
            Progress::More
        } else {
            Progress::Complete
        };
        let proof = db.capture_message_scope(OWNER, TARGET)?;
        q.advance(db, w, p, next, 1, Some((&CacheOps::default(), &proof)))
    }

    #[test]
    fn installation_change_discards_tail_and_detector_but_keeps_both_repairs() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cache");
        let open = || Storage::open(file.to_str().unwrap()).unwrap();
        let db = open();
        let old = repair(&db, "one", 1);
        page(&db, &old, &selected(&db, &old, "one"), Some(50)).unwrap();
        page(&db, &old, &selected(&db, &old, "one"), Some(40)).unwrap();
        drop(db);
        let db = open();
        let same = repair(&db, "one", 2);
        let held = selected(&db, &same, "one");
        assert_eq!(held.offset, Some(40));
        assert!(!held.accepts_offset(50));

        let new = repair(&db, "two", 3);
        let head = selected(&db, &new, "two");
        assert_eq!(head.offset, None);
        assert!(head.accepts_offset(50));
        assert!(page(&db, &same, &held, None).is_err());
        page(&db, &new, &head, Some(50)).unwrap();
        assert!(db.message_repairs_pending(OWNER, "two").unwrap());
        page(&db, &new, &selected(&db, &new, "two"), None).unwrap();
        assert!(!db.message_repairs_pending(OWNER, "two").unwrap());
        assert!(db.message_repairs_pending(OWNER, "one").unwrap());
    }

    #[test]
    fn restart_fences_old_head_and_tail_and_retains_claim_through_reauthorization() {
        let db = Storage::open_in_memory().unwrap();
        let q = repair(&db, "one", 1);
        let head = selected(&db, &q, "one");
        page(&db, &q, &head, Some(50)).unwrap();
        let tail = selected(&db, &q, "one");
        q.restart_history(&db, &tail, 10).unwrap();
        assert!(q.next(&db, 9).unwrap().is_none());
        assert!(db.message_repairs_pending(OWNER, "one").unwrap());
        assert!(page(&db, &q, &head, None).is_err());
        let fresh = selected(&db, &q, "one");
        assert_eq!(fresh.offset, None);
        page(&db, &q, &fresh, Some(50)).unwrap();
        assert!(q.restart_history(&db, &tail, 1).is_err());
        assert!(page(&db, &q, &tail, None).is_err());
        let held = selected(&db, &q, "one");
        db.mark_rebuild(OWNER, TARGET).unwrap();
        db.save_journal(OWNER, TARGET, 17).unwrap();
        let proof = db.capture_message_scope(OWNER, TARGET).unwrap();
        assert!(!held.history_scope_current(&proof, "one"));
        assert!(page(&db, &q, &held, None).is_err());
        let journal = selected(&db, &q, "one");
        assert!(!journal.history);
        assert!(db.message_repairs_pending(OWNER, "one").unwrap());
        q.advance(&db, &journal, Progress::Complete, None, 1, None)
            .unwrap();
        assert!(db.message_repairs_pending(OWNER, "one").unwrap());
        let fresh = selected(&db, &q, "one");
        assert!(fresh.history);
        assert_eq!(fresh.offset, None);
        page(&db, &q, &fresh, None).unwrap();
        assert!(!db.message_repairs_pending(OWNER, "one").unwrap());
        assert_eq!(db.load_journal(OWNER, TARGET).unwrap(), Some(17));
    }

    #[test]
    fn legacy_queue_migrates_without_losing_claim_or_reusing_unbound_offset() {
        let db = Storage::open_in_memory().unwrap();
        let q = repair(&db, "one", 1);
        {
            let mut conn = db.lock().unwrap();
            let tx = conn.transaction().unwrap();
            tx.execute_batch(
                "DROP TRIGGER cloud_reclaim;
                 DROP TRIGGER cloud_journal_lost;
                 DROP TRIGGER cloud_journal_rewound;
                 ALTER TABLE cloud_work DROP COLUMN resume_scope;
                 ALTER TABLE cloud_work DROP COLUMN resume_generation;
                 ALTER TABLE cloud_work DROP COLUMN work_version;
                 UPDATE cloud_work SET offset=9,anchor=9,span=2,revisit_head=1 WHERE history=1;",
            )
            .unwrap();
            install(&tx).unwrap();
            tx.commit().unwrap();
        }
        let head = selected(&db, &q, "one");
        assert_eq!(head.offset, None);
        assert!(db.message_repairs_pending(OWNER, "one").unwrap());
        page(&db, &q, &head, Some(9)).unwrap();
        db.lock()
            .unwrap()
            .execute("UPDATE cloud_work SET offset=-1 WHERE history=1", [])
            .unwrap();
        let fresh = selected(&db, &q, "one");
        assert_eq!(fresh.offset, None);
        page(&db, &q, &fresh, None).unwrap();
        assert!(!db.message_repairs_pending(OWNER, "one").unwrap());
    }

    #[test]
    fn reused_pass_id_after_wipe_does_not_admit_old_workers() {
        let db = Storage::open_in_memory().unwrap();
        let old = Pass {
            principal: "user:1".into(),
            incarnation: 0,
            id: 1,
        };
        let rooms = [String::from("target:room:7")];
        old.begin(&db).unwrap();
        old.discover(&db, &rooms, 0).unwrap();
        let held = old.next(&db, 0).unwrap().unwrap();

        db.clear_principal(&old.principal).unwrap();
        let fresh = Pass {
            incarnation: db.principal_cache_incarnation(&old.principal).unwrap(),
            ..old.clone()
        };
        fresh.begin(&db).unwrap();
        fresh.discover(&db, &rooms, 0).unwrap();

        // Journal completion has no page fence and matches the replacement's NULL offset.
        assert!(matches!(
            old.advance(&db, &held, Progress::Complete, None, 1, None),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.next(&db, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.progress(&db),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.discover(&db, &["target:room:8".into()], 0),
            Err(StorageError::CacheScopeChanged)
        ));
        let pending = fresh.next(&db, 0).unwrap().unwrap();
        assert_eq!(pending.target, held.target);
        assert!(!pending.history);
        fresh
            .advance(&db, &pending, Progress::Complete, None, 1, None)
            .unwrap();
        assert!(fresh.next(&db, 0).unwrap().unwrap().history);
    }

    #[test]
    fn replacement_pass_and_principal_wipe_reject_old_cursors() {
        let db = Storage::open_in_memory().unwrap();
        let a = Pass {
            principal: "user:1".into(),
            incarnation: 0,
            id: 1,
        };
        let b = Pass { id: 2, ..a.clone() };
        let room = String::from("target:room:7");
        a.begin(&db).unwrap();
        a.discover(&db, std::slice::from_ref(&room), 0).unwrap();
        let w = a.next(&db, 0).unwrap().unwrap();
        b.begin(&db).unwrap();
        assert!(a.progress(&db).is_err());
        assert!(a
            .advance(&db, &w, Progress::Complete, None, 1, None)
            .is_err());
        b.discover(&db, &[room], 0).unwrap();
        db.clear_principal(&b.principal).unwrap();
        assert!(b.progress(&db).is_err());
        assert!(b.begin(&db).is_err());
    }
}
