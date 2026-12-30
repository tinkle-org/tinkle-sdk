//! An exact history hint cannot certify membership. Reuse an existing list
//! only while both original completion and the named lanes remain provable.
use super::*;
use std::collections::BTreeMap;
use StorageError::CacheScopeChanged;

/// One in-memory proof for an unfiltered, single-page dialog refresh. It
/// cannot outlive this pass or be reconstructed from a saved checkpoint.
pub struct DialogRefresh {
    pass: Pass,
    deployment: String,
    source: String,
    revision: i64,
    // Keep actual history scan identities. Dialog metadata cannot renew them.
    heads: BTreeMap<String, (i64, i64)>,
    spaces: BTreeMap<String, i64>,
}

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS recipient_history_scans_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    baseline INTEGER NOT NULL, scan INTEGER NOT NULL, pending INTEGER NOT NULL CHECK(pending IN (0,1)),
    PRIMARY KEY(principal,deployment,target),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_discovery_v1 ON DELETE CASCADE);";

impl Position {
    /// Reuse only a settled, small list with complete matching histories.
    /// Unknown targets, larger lists and interrupted work take the full path.
    #[doc(hidden)]
    pub fn capture_dialog_refresh(
        &self,
        db: &Storage,
        named: &[String],
    ) -> Result<Option<DialogRefresh>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        let Some(source) = &self.discovery_source else {
            return Ok(None);
        };
        let checks = Applied {
            targets: named.to_vec(),
            ..Default::default()
        };
        let Some(basis) = self.history_basis(&tx, &checks)? else {
            return Ok(None);
        };
        let mut stmt = tx.prepare(
            "SELECT d.target,d.top_message,coalesce(h.scan,?3)
             FROM visible_dialog_heads d LEFT JOIN recipient_history_scans_v1 h
             ON d.principal=h.principal AND h.deployment=?2 AND d.target=h.target
                AND h.baseline=?3 AND h.pending=0 WHERE d.principal=?1 LIMIT 101",
        )?;
        let mut rows = stmt.query(params![self.pass.principal, self.deployment, basis])?;
        let mut heads = BTreeMap::new();
        while let Some(row) = rows.next()? {
            let key: String = row.get(0)?;
            let scan = row.get(2)?;
            if heads.len() >= 100
                || !covered(&tx, &self.pass.principal, &key, scan)?
                || heads.insert(key, (row.get(1)?, scan)).is_some()
            {
                return Ok(None);
            }
        }
        if !named.iter().all(|t| heads.contains_key(t)) {
            return Ok(None);
        }
        Ok(Some(DialogRefresh {
            pass: self.pass.clone(),
            deployment: self.deployment.clone(),
            source: source.clone(),
            revision: self.revision.checked_add(1).ok_or(CacheScopeChanged)?,
            heads,
            spaces: BTreeMap::new(),
        }))
    }

    /// This is the complete unfiltered list, never a page prefix or a late
    /// snapshot. A missing or changed head requires ordinary discovery.
    #[doc(hidden)]
    pub fn rechecked_dialogs(
        mut self,
        mut proof: DialogRefresh,
        members: Vec<(String, i64, i64)>,
    ) -> Result<Self, StorageError> {
        if self.pass != proof.pass
            || self.deployment != proof.deployment
            || self.discovery_source.as_ref() != Some(&proof.source)
            || self.revision != proof.revision
            || !self.retain_discovery
            || self.pending != Pending::Refresh
            || self.partial
            || self.dialog_refresh.is_some()
            || members.len() != proof.heads.len()
        {
            return Err(CacheScopeChanged);
        }
        for (key, top, space) in members {
            if space < 0
                || !proof.heads.get(&key).is_some_and(|v| v.0 == top)
                || proof.spaces.insert(key, space).is_some()
            {
                return Err(CacheScopeChanged);
            }
        }
        self.dialog_refresh = Some(Box::new(proof));
        Ok(self)
    }

    pub(super) fn publish_dialog_refresh(
        &self,
        tx: &Transaction<'_>,
        proof: &DialogRefresh,
    ) -> Result<(), StorageError> {
        let p = &self.pass.principal;
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM visible_dialog_heads WHERE principal=?",
            [p],
            |r| r.get(0),
        )?;
        if usize::try_from(count).ok() != Some(proof.heads.len())
            || Storage::dialog_scope_tx(tx, p)? != self.proof
        {
            return Err(CacheScopeChanged);
        }
        self.bind_discovery(tx, &proof.source)?;
        for (key, (top, scan)) in &proof.heads {
            let space = proof.spaces.get(key).ok_or(CacheScopeChanged)?;
            if !covered(tx, p, key, *scan)?
                || !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM visible_dialog_heads
                 WHERE principal=? AND target=? AND top_message=? AND space_id=?)",
                    params![p, key, top, space],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Err(CacheScopeChanged);
            }
            if *scan != self.pass.id {
                tx.execute(
                    "INSERT INTO recipient_history_scans_v1 VALUES(?,?,?,?,?,0)",
                    params![p, self.deployment, key, self.pass.id, scan],
                )?;
            }
        }
        tx.execute("DELETE FROM dialog_coverage WHERE principal=?", [p])?;
        tx.execute(
            "INSERT INTO dialog_coverage(principal,source,active,complete) VALUES(?,?,1,0)",
            params![p, proof.source],
        )?;
        tx.execute(
            "UPDATE dialog_coverage SET active=0,complete=1 WHERE principal=?",
            [p],
        )?;
        self.check_discovery(tx)
    }

    /// Plan only a complete history-only page. The writer repeats these checks
    /// before accepting the position, after any competing journal or cache work.
    #[doc(hidden)]
    pub fn plan_history_repair(
        &mut self,
        db: &Storage,
        applied: &Applied,
    ) -> Result<bool, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        self.history_repair = self.history_basis(&tx, applied)?;
        Ok(self.history_repair.is_some())
    }

    fn history_basis(
        &self,
        tx: &Transaction<'_>,
        a: &Applied,
    ) -> Result<Option<i64>, StorageError> {
        if !self.retain_discovery
            || self.pending != Pending::None
            || self.partial
            || !(1..=32).contains(&a.targets.len())
            || a.refresh
            || !a.exact.is_empty()
            || !a.unread.is_empty()
            || !a.messages.is_empty()
            || !a.restored.is_empty()
            || !a.hidden.is_empty()
            || !a.absent.is_empty()
            || a.account.is_some()
            || a.demand.config
            || a.demand.actions
            || a.demand.sessions
        {
            return Ok(None);
        }
        let (p, d) = (&self.pass.principal, &self.deployment);
        let Some(basis) = tx.query_row(
            "SELECT exhausted_pass FROM recipient_discovery_v1 JOIN dialog_coverage USING(principal,source)
             WHERE principal=? AND deployment=? AND source=? AND active=0 AND complete=1
             AND armed_pass IS NULL AND exhausted_pass IS NOT NULL",
            params![p,d,self.discovery_source], |r| r.get::<_,i64>(0),
        ).optional()? else {return Ok(None)};
        for target in &a.targets {
            check_target_key(target)?;
            let scan = tx
                .query_row(
                    "SELECT scan FROM recipient_history_scans_v1 WHERE principal=? AND deployment=?
                 AND target=? AND baseline=? AND pending=0",
                    params![p, d, target, basis],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?
                .unwrap_or(basis);
            if !covered(tx, p, target, scan)? {
                return Ok(None);
            }
        }
        Ok(Some(basis))
    }

    pub(super) fn enqueue_history_repair(
        &self,
        tx: &Transaction<'_>,
        a: &Applied,
        basis: i64,
    ) -> Result<(), StorageError> {
        if self.history_basis(tx, a)? != Some(basis) {
            return Err(CacheScopeChanged);
        }
        for target in &a.targets {
            let (p, d) = (&self.pass.principal, &self.deployment);
            tx.execute(
                "INSERT INTO recipient_history_scans_v1 VALUES(?,?,?,?,?,1)
                 ON CONFLICT(principal,deployment,target) DO UPDATE SET
                   baseline=excluded.baseline,scan=excluded.scan,pending=1",
                params![p, d, target, basis, self.pass.id],
            )?;
            // Same-pass hints must rearm completed lanes too. A stale worker
            // cannot finish this demand using a pre-hint version.
            if tx.execute(
                "UPDATE cloud_work SET pass=?,due=0,work_version=work_version+1
                 WHERE principal=? AND target=? AND history IN (0,1)
                 AND due=-1 AND state=0 AND offset IS NULL AND revisit_head=0",
                params![self.pass.id, p, target],
            )? != 2
            {
                return Err(CacheScopeChanged);
            }
        }
        Ok(())
    }

    /// A changed head, lost boundary or invalidated list requires ordinary
    /// discovery. A completed queue alone cannot re-certify the prior view.
    #[doc(hidden)]
    pub fn requires_dialog_repair(&self, db: &Storage) -> Result<bool, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        Ok(self.scoped_ready(&tx)? == Some(false))
    }

    fn scoped_ready(&self, tx: &Transaction<'_>) -> Result<Option<bool>, StorageError> {
        let (p, d) = (&self.pass.principal, &self.deployment);
        let mut stmt = tx.prepare(
            "SELECT h.target,coalesce(h.baseline=r.exhausted_pass AND r.armed_pass IS NULL
               AND c.complete=1 AND c.active=0 AND c.source=?4,0)
             FROM recipient_history_scans_v1 h
             JOIN recipient_discovery_v1 r USING(principal,deployment)
             LEFT JOIN dialog_coverage c USING(principal,source)
             WHERE h.principal=?1 AND h.deployment=?2 AND h.scan=?3 AND h.pending=1 LIMIT 33",
        )?;
        let mut rows = stmt.query(params![p, d, self.pass.id, self.discovery_source])?;
        let mut total = 0;
        while let Some(row) = rows.next()? {
            total += 1;
            if total > 32
                || !self.retain_discovery
                || !row.get::<_, bool>(1)?
                || !covered(tx, p, &row.get::<_, String>(0)?, self.pass.id)?
            {
                return Ok(Some(false));
            }
        }
        Ok((total > 0).then_some(true))
    }

    pub(super) fn finish_history_repair(&self, tx: &Transaction<'_>) -> Result<bool, StorageError> {
        match self.scoped_ready(tx)? {
            None => Ok(false),
            Some(false) => Err(CacheScopeChanged),
            Some(true) => {
                tx.execute(
                    "UPDATE recipient_history_scans_v1 SET pending=0
                    WHERE principal=? AND deployment=? AND scan=? AND pending=1",
                    params![self.pass.principal, self.deployment, self.pass.id],
                )?;
                Ok(true)
            }
        }
    }
}

fn covered(tx: &Transaction<'_>, p: &str, target: &str, scan: i64) -> Result<bool, StorageError> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM visible_dialog_heads d
         JOIN history_pages h ON h.principal=d.principal AND h.conversation_key=d.target
         JOIN stream_state s ON s.principal=d.principal AND s.stream=d.target
         JOIN checkpoints j ON j.principal=s.principal AND j.stream=s.stream
         WHERE d.principal=?1 AND d.target=?2 AND d.read_state_pending=0 AND s.valid=1 AND j.cursor>=0
           AND h.anchor=0 AND h.complete=1 AND h.scan=?3 AND
             ((d.top_message=0 AND h.newest IS NULL) OR EXISTS(SELECT 1 FROM messages m
                WHERE m.principal=?1 AND m.conversation_key=?2 AND m.message_id=d.top_message
                   AND m.accept_seq=h.newest))
           AND (SELECT count(*) FROM cloud_work WHERE principal=?1 AND target=?2 AND pass=?3
             AND history IN (0,1) AND due=-1 AND state=0 AND offset IS NULL AND revisit_head=0)=2)",
        params![p,target,scan], |r|r.get(0),
    )?)
}
