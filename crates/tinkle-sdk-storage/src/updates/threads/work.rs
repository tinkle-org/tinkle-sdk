//! Private scratch space. A cursor and the exact bodies it describes move together.
use super::*;

/// The SDK owns the revocable secret. Storage supplies the exact row identity.
pub trait ThreadCipher: Send + Sync {
    fn seal(&self, binding: &[u8], bytes: Vec<u8>) -> Result<Vec<u8>, StorageError>;
    fn open(&self, binding: &[u8], bytes: Vec<u8>) -> Result<Vec<u8>, StorageError>;
}

pub(crate) struct Stage {
    pub(super) id: i64,
    pub(super) step: i64,
    scope: String,
    pub(super) cipher: Box<dyn ThreadCipher>,
}

impl Stage {
    pub(super) fn binding(&self, step: i64, target: &str, root: i64) -> Vec<u8> {
        format!("{}/{}/{step}/{target}/{root}", self.scope, self.id).into_bytes()
    }
}

pub struct ThreadWork {
    pub id: i64,
    pub sender: i64,
    pub sequence: i64,
    pub revision: i64,
    pub bytes: u32,
}

#[derive(Default)]
pub struct ThreadAdvance {
    pub cursor: Vec<u8>,
    pub bodies: Vec<u8>,
    pub withheld: Vec<(i64, i64)>,
    pub restart: bool,
}

impl Position {
    pub(in crate::updates) fn quarantine_threads(
        &self,
        tx: &Transaction<'_>,
        replay: Option<&[u8; 32]>,
        after: &DialogCacheFence,
    ) -> Result<(), StorageError> {
        let p = &self.pass.principal;
        if let Some(page) = replay {
            // Carry only this transaction's own changes. Never refresh a stale
            // proof or an encrypted cursor touching any quarantined target.
            let carried = tx.execute(
                "UPDATE recipient_thread_work SET projection=?1,search_revision=?2
                WHERE principal=?3 AND deployment=?4 AND revision=?5 AND page=?6
                AND projection=?7 AND search_revision=?8 AND database_id=?9 AND incarnation=?10
                AND NOT EXISTS(SELECT 1 FROM recipient_thread_scopes s JOIN conversation_quarantine q
                    ON q.principal=?3 AND q.target=s.target WHERE s.work=recipient_thread_work.id)",
                params![
                    after.revision, after.snapshot.revision, p, self.deployment, self.revision,
                    page, self.proof.revision, self.proof.snapshot.revision,
                    self.proof.snapshot.database_id,
                    i64::try_from(self.proof.incarnation).map_err(|_| StorageError::CacheScopeChanged)?
                ],
            )?;
            if carried == 1 {
                return Ok(());
            }
        }
        tx.execute("DELETE FROM recipient_thread_work WHERE principal=?", [p])?;
        Ok(())
    }

    fn check_scan(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        self.check_owner(tx)?;
        if self.checkpoint().is_none()
            || self.proof != Storage::dialog_scope_tx(tx, &self.pass.principal)?
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// A new pass may resume an identical recipient page, never an old projection.
    pub fn resume_threads(
        mut self,
        db: &Storage,
        page: &[u8; 32],
        cipher: Box<dyn ThreadCipher>,
        current: impl FnOnce() -> bool,
    ) -> Result<(Self, Vec<u8>), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_scan(&tx)?;
        let p = &self.pass.principal;
        let proof = &self.proof;
        let binding = params![
            p,
            self.deployment,
            self.revision,
            page,
            proof.snapshot.database_id,
            i64::try_from(proof.incarnation).map_err(|_| StorageError::CacheScopeChanged)?,
            proof.revision,
            proof.snapshot.revision
        ];
        tx.execute("DELETE FROM recipient_thread_work WHERE principal=?1 AND NOT
            (deployment=?2 AND revision=?3 AND page=?4 AND database_id=?5 AND incarnation=?6 AND projection=?7 AND search_revision=?8)",binding)?;
        tx.execute("INSERT INTO recipient_thread_work(principal,deployment,revision,page,database_id,incarnation,projection,search_revision)
            VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(principal) DO NOTHING",binding)?;
        let (id, step, cursor) = tx.query_row(
            "SELECT id,step,cursor FROM recipient_thread_work WHERE principal=?",
            [p],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let scope = format!(
            "thread/{}/{}/{}/{}/{}",
            proof.snapshot.database_id, p, proof.incarnation, self.deployment, self.revision
        );
        let stage = Stage {
            id,
            step,
            scope,
            cipher,
        };
        let cursor = if step == 0 {
            Vec::new()
        } else {
            stage.cipher.open(&stage.binding(step, "", 0), cursor)?
        };
        self.thread_stage = Some(stage);
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok((self, cursor))
    }

    pub fn advance_thread(
        mut self,
        db: &Storage,
        target: &str,
        root: i64,
        delta: ThreadAdvance,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        check_target_key(target)?;
        let mut stage = self
            .thread_stage
            .take()
            .ok_or(StorageError::CacheScopeChanged)?;
        let (id, step) = (stage.id, stage.step);
        let next = step.checked_add(1).ok_or(StorageError::CacheScopeChanged)?;
        let cursor = stage
            .cipher
            .seal(&stage.binding(next, "", 0), delta.cursor)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_scan(&tx)?;
        if root <= 0 || delta.withheld.len() > 8192 {
            return Err(StorageError::CacheScopeChanged);
        }
        if !delta.withheld.is_empty() {
            self.withhold_thread(&tx, target, root, &delta.withheld)?;
        }
        if tx.execute("UPDATE recipient_thread_work SET projection=?,search_revision=?,cursor=?,step=? WHERE id=? AND step=?",
            params![self.proof.revision,self.proof.snapshot.revision,cursor,next,id,step])? != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute(
            "INSERT OR IGNORE INTO recipient_thread_scopes VALUES(?,?)",
            params![id, target],
        )?;
        if delta.restart {
            tx.execute(
                "DELETE FROM recipient_thread_batches WHERE work=? AND target=? AND root=?",
                params![id, target, root],
            )?;
        }
        if !delta.bodies.is_empty() {
            let bodies = stage
                .cipher
                .seal(&stage.binding(next, target, root), delta.bodies)?;
            let size: i64 = tx.query_row(
                "SELECT COALESCE(sum(length(bodies)),0) FROM recipient_thread_batches WHERE work=?",
                [id],
                |r| r.get(0),
            )?;
            if size + bodies.len() as i64 > 32 * 1024 * 1024 {
                return Err(StorageError::CacheScopeChanged);
            }
            tx.execute(
                "INSERT INTO recipient_thread_batches VALUES(?,?,?,?,?)",
                params![id, target, root, next, bodies],
            )?;
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        stage.step = next;
        self.thread_stage = Some(stage);
        Ok(self)
    }
}

impl Storage {
    /// Read only indexed identity facts. Large cached payloads are not a page budget.
    pub fn thread_members(
        &self,
        principal: &str,
        target: &str,
        root: i64,
    ) -> Result<Vec<ThreadWork>, StorageError> {
        check_principal(principal)?;
        check_target_key(target)?;
        let conn = self.lock()?;
        let mut stmt = conn.prepare("WITH ids(id) AS (SELECT ?3 UNION ALL
            SELECT message_id FROM message_facts WHERE principal=?1 AND conversation_key=?2 AND thread_root_id=?3 LIMIT 8193)
            SELECT message_id,from_id,accept_seq,body_revision,length(proto) FROM ids CROSS JOIN messages
            WHERE principal=?1 AND conversation_key=?2 AND message_id=ids.id
            AND EXISTS(SELECT 1 FROM stream_state WHERE principal=?1 AND stream=?2 AND valid=1)
            AND NOT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?2)
            AND NOT EXISTS(SELECT 1 FROM message_tombstones WHERE principal=?1 AND conversation_key=?2 AND message_id=ids.id)
            ORDER BY accept_seq")?;
        let rows = stmt.query_map(params![principal, target, root], |r| {
            Ok(ThreadWork {
                id: r.get(0)?,
                sender: r.get(1)?,
                sequence: r.get(2)?,
                revision: r.get(3)?,
                bytes: r.get(4)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
}
