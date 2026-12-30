//! A socket owns its original disclosure boundary, not a fresh grant per frame.
use super::*;

impl Storage {
    /// Stamp only withheld identities with the local clock already captured at
    /// socket admission. A later floor cannot date a prior clockless omission.
    pub(crate) fn record_body_withdrawals(
        tx: &Transaction<'_>,
        p: &str,
        target: &str,
        ids: impl Iterator<Item = i64>,
        unversioned: bool,
    ) -> Result<(), StorageError> {
        let revision: i64 = tx.query_row(
            "SELECT revision FROM message_search_revisions WHERE principal=?",
            [p],
            |row| row.get(0),
        )?;
        let unversioned_at = if unversioned { revision } else { 0 };
        let mut record = tx.prepare_cached(
            "INSERT INTO message_body_access_v1(principal,target,message_id,withdrawn_at,unversioned_at)
             VALUES(?,?,?,?,?)
             ON CONFLICT(principal,target,message_id) DO UPDATE SET
             withdrawn_at=excluded.withdrawn_at,unversioned_at=max(unversioned_at,excluded.unversioned_at)",
        )?;
        for id in ids {
            record.execute(params![p, target, id, revision, unversioned_at])?;
        }
        Ok(())
    }

    /// A draining writer may be waiting on the replacement handshake. Never
    /// queue behind that writer before dialing. Poison is not contention.
    pub fn try_capture_live_message_scope(
        &self,
        p: &str,
    ) -> Result<Option<DialogCacheFence>, StorageError> {
        use std::sync::TryLockError;
        check_account_principal(p)?;
        let mut conn = match self.inner.try_lock() {
            Ok(conn) => conn,
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Poisoned(_)) => {
                return Err(StorageError::Corrupt("storage lock poisoned".into()))
            }
        };
        let tx = conn.transaction()?;
        let mut proof = Self::dialog_scope_tx(&tx, p)?;
        let boundary = tx.query_row(
            "SELECT COALESCE(max(boundary),0) FROM message_access_v1 WHERE principal=?",
            [p],
            |row| row.get(0),
        )?;
        proof.message_admission = MessageAdmission::Live {
            boundary,
            floor: Self::generation_floor(&tx, p)?,
            entity_epoch: Self::entity_read_epoch(&tx, p)?,
        };
        Ok(Some(proof))
    }
}

impl DialogCacheFence {
    /// Bind only this receipt to the original live epoch. Its withdrawal worker
    /// shares the counter, never a new snapshot of the principal or target.
    #[doc(hidden)]
    pub fn track_reply_room(&mut self, id: i64) {
        if let MessageAdmission::Live { entity_epoch, .. } = self.message_admission {
            self.reply_room = Some(ReplyRoomEpoch {
                id,
                expected: std::sync::Arc::new(std::sync::atomic::AtomicI64::new(entity_epoch)),
            });
        }
    }

    /// Creation does not name its room until the reply. Check that room against
    /// the pre-dispatch access boundary, even if no cache row existed at the time.
    #[doc(hidden)]
    pub fn check_reply_room(&self, db: &Storage, id: i64) -> Result<(), StorageError> {
        let MessageAdmission::Live {
            boundary,
            floor,
            entity_epoch,
        } = self.message_admission
        else {
            return Err(StorageError::CacheScopeChanged);
        };
        let entity_epoch = self
            .reply_room
            .as_ref()
            .filter(|r| r.id == id)
            .map_or(entity_epoch, |r| {
                r.expected.load(std::sync::atomic::Ordering::SeqCst)
            });
        let p = &self.snapshot.principal;
        let target = format!("target:room:{id}");
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        let now = Storage::message_scope_tx(&tx, p, &target)?;
        if id <= 0 || !now.valid || now.database_id != self.snapshot.database_id
            || now.incarnation != self.incarnation || now.entity_epoch != entity_epoch
            || Storage::generation_floor(&tx, p)? != floor
            || tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?2)
                    OR EXISTS(SELECT 1 FROM message_access_v1 WHERE principal=?1 AND target=?2 AND boundary>?3)",
                params![p, target, boundary], |row| row.get::<_, bool>(0),
            )?
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// A proof captured after a socket could have queued notifications can
    /// authorize withdrawals and repair demand, but never a queued body.
    pub fn for_message_repair(mut self) -> Self {
        self.message_admission = MessageAdmission::RepairOnly;
        self
    }

    /// Independent fallback if the projection or the primary work queue failed.
    /// Retain identities only. A failed deletion hides the whole conversation
    /// until its tombstones can be installed and history discloses a fresh head.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn retain_message_work(
        &self,
        db: &Storage,
        deployment: &str,
        targets: &[String],
        denied: &[String],
        removed: &[(String, i64)],
        unread: &[unread::Request],
        exact: &[(String, i64)],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let p = &self.snapshot.principal;
        check_account_principal(p)?;
        if !valid_account_scope_key(deployment)
            || targets.len() > 100
            || denied.len() > 100
            || removed.len() > 10_000
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let scope = Storage::dialog_scope_tx(&tx, p)?;
        if scope.incarnation != self.incarnation
            || scope.snapshot.database_id != self.snapshot.database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        self.enqueue_unread_delivery(&tx, deployment, unread)?;
        channel::enqueue(&tx, p, deployment, exact)?;
        let mut hidden = std::collections::HashSet::new();
        for target in targets.iter().chain(denied) {
            check_target_key(target)?;
            tx.execute(
                "INSERT OR IGNORE INTO message_retry_v1 VALUES(?,?,?,0)",
                params![p, deployment, target],
            )?;
        }
        for (target, id) in removed {
            check_target_key(target)?;
            if *id <= 0 {
                return Err(StorageError::InvalidInput("invalid removal".into()));
            }
            tx.execute(
                "INSERT OR IGNORE INTO message_retry_v1 VALUES(?,?,?,?)",
                params![p, deployment, target, id],
            )?;
            hidden.insert(target);
        }
        hidden.extend(denied);
        for target in hidden {
            withdraw(&tx, p, deployment, target)?;
        }
        recovery::disarm(&tx, p, deployment, denied, removed.iter())?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn permits_body(
        &self,
        tx: &Transaction<'_>,
        scope: &Self,
        target: &str,
        id: i64,
        revision: i64,
    ) -> Result<bool, StorageError> {
        let (boundary, floor) = match self.message_admission {
            MessageAdmission::Snapshot => return Ok(scope.snapshot == self.snapshot),
            MessageAdmission::RepairOnly => return Ok(false),
            MessageAdmission::Live {
                boundary, floor, ..
            } => (boundary, floor),
        };
        let p = &self.snapshot.principal;
        // Stream authority is absolute. For a body-only withdrawal an older
        // socket can still disclose a provably newer version, never an equal one.
        Ok(Storage::generation_floor(tx, p)? == floor
            && tx.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM message_access_v1
                    WHERE principal=?1 AND target=?2 AND boundary>?3)
                 AND NOT EXISTS(SELECT 1 FROM message_body_access_v1 a
                    LEFT JOIN message_body_floors f ON f.principal=a.principal
                    AND f.conversation_key=a.target AND f.message_id=a.message_id
                    WHERE a.principal=?1 AND a.target=?2 AND a.message_id=?4
                    AND a.withdrawn_at>?5 AND (a.unversioned_at>?5
                        OR f.minimum_revision IS NULL OR f.minimum_revision>=?6))",
                params![p, target, boundary, id, self.snapshot.revision, revision],
                |r| r.get::<_, bool>(0),
            )?)
    }
}

pub(super) fn retry(
    tx: &Transaction<'_>,
    p: &str,
    deployment: &str,
    after: &str,
) -> Result<(), StorageError> {
    let mut stmt = tx.prepare(
        "SELECT target FROM message_retry_v1 WHERE principal=?1 AND deployment=?2 AND target>?3
         UNION SELECT target FROM message_negative_v1
         WHERE principal=?1 AND deployment=?2 AND target>?3 AND hidden=1 ORDER BY target LIMIT 100",
    )?;
    let targets = stmt
        .query_map(params![p, deployment, after], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for target in targets {
        let key = params![p, deployment, target];
        tx.execute(
            "INSERT INTO message_tombstones(principal,conversation_key,message_id)
             SELECT principal,target,message_id FROM message_retry_v1
             WHERE principal=?1 AND deployment=?2 AND target=?3 AND message_id>0
             UNION ALL SELECT principal,target,message_id FROM message_negative_v1
             WHERE principal=?1 AND deployment=?2 AND target=?3 AND hidden=1 AND message_id>0
             ON CONFLICT(principal,conversation_key,message_id) DO NOTHING",
            key,
        )?;
        tx.execute(
            "INSERT INTO message_repairs_v1 VALUES(?,?,?,NULL)
             ON CONFLICT(principal,deployment,target) DO UPDATE SET pass=NULL",
            key,
        )?;
        tx.execute(
            "DELETE FROM message_retry_v1 WHERE principal=? AND deployment=? AND target=?",
            key,
        )?;
        tx.execute(
            "DELETE FROM message_negative_v1 WHERE principal=? AND deployment=? AND target=? AND hidden=1",
            key,
        )?;
    }
    Ok(())
}

pub(super) fn withdraw(
    tx: &Transaction<'_>,
    p: &str,
    deployment: &str,
    target: &str,
) -> Result<(), StorageError> {
    check_target_key(target)?;
    let ours: bool = tx.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?2)
         OR EXISTS(SELECT 1 FROM message_access_v1 WHERE principal=?1 AND target=?2 AND deployment=?3)",
        params![p, target, deployment], |r| r.get(0),
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO conversation_quarantine VALUES(?,?)",
        params![p, target],
    )?;
    let floor = Storage::generation_floor(tx, p)?;
    tx.execute(
        "INSERT INTO stream_state(principal,stream,valid,generation) VALUES(?1,?2,0,?3+1)
         ON CONFLICT(principal,stream) DO UPDATE SET valid=0,generation=max(COALESCE(generation,0),?3)+1",
        params![p, target, floor as i64],
    )?;
    // Never take over another installation's or a recipient page's quarantine.
    if ours {
        tx.execute(
            "UPDATE message_access_v1 SET deployment=? WHERE principal=? AND target=?",
            params![deployment, p, target],
        )?;
    }
    tx.execute(
        "INSERT INTO message_body_floors(principal,conversation_key,message_id,minimum_revision)
         SELECT principal,conversation_key,message_id,body_revision FROM messages
         WHERE principal=? AND conversation_key=? AND body_revision>0
         ON CONFLICT(principal,conversation_key,message_id) DO UPDATE SET
         minimum_revision=max(minimum_revision,excluded.minimum_revision)",
        params![p, target],
    )?;
    Storage::purge_target_content(tx, p, target)?;
    Storage::bump_search_revision(tx, p)?;
    tx.execute(
        "DELETE FROM entity_provenance WHERE principal=?1 AND (stream=?2 OR
         'target:'||CASE kind WHEN 'chat' THEN 'room' ELSE kind END||':'||entity_id=?2)",
        params![p, target],
    )?;
    for (table, kind, id) in [("users", "user", "user_id"), ("chats", "chat", "chat_id")] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE principal=?1 AND NOT EXISTS(
                SELECT 1 FROM entity_provenance WHERE principal=?1 AND kind=?2 AND entity_id={table}.{id})"),
            params![p, kind],
        )?;
    }
    tx.execute(
        "DELETE FROM entity_files WHERE principal=?1 AND kind IN ('user','chat') AND NOT EXISTS(
         SELECT 1 FROM entity_provenance e WHERE e.principal=?1 AND e.kind=entity_files.kind AND e.entity_id=entity_files.entity_id)",
        [p],
    )?;
    Ok(())
}

pub(super) fn tombstone(
    tx: &Transaction<'_>,
    p: &str,
    target: &str,
    id: i64,
) -> Result<(), StorageError> {
    // Invalid streams have no visible rows. Do not run ordinary hydration or
    // change validity merely to retain a terminal fact.
    tx.execute(
        "INSERT INTO message_tombstones(principal,conversation_key,message_id) VALUES(?,?,?)
         ON CONFLICT(principal,conversation_key,message_id) DO NOTHING",
        params![p, target, id],
    )?;
    Ok(())
}

impl Pass {
    fn owns_access_read(
        &self,
        tx: &Transaction<'_>,
        deployment: &str,
        target: &str,
    ) -> Result<bool, StorageError> {
        self.check(tx)?;
        Ok(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM message_access_v1 a JOIN message_repairs_v1 r
                USING(principal,target,deployment) JOIN conversation_quarantine USING(principal,target)
                WHERE a.principal=?1 AND a.target=?2 AND a.deployment=?3 AND r.pass=?4)
             AND NOT EXISTS(SELECT 1 FROM message_retry_v1 WHERE principal=?1 AND target=?2)
             AND NOT EXISTS(SELECT 1 FROM message_negative_v1 WHERE principal=?1 AND target=?2)",
            params![self.principal, target, deployment, self.id], |row| row.get(0),
        )?)
    }

    pub fn message_access_read(
        &self,
        db: &Storage,
        deployment: &str,
        target: &str,
    ) -> Result<Option<MessageCacheFence>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        if !self.owns_access_read(&tx, deployment, target)? {
            return Ok(None);
        }
        Storage::message_scope_tx(&tx, &self.principal, target).map(Some)
    }

    pub fn restore_message_access(
        &self,
        db: &Storage,
        deployment: &str,
        proof: &MessageCacheFence,
        head: &CacheOps,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let target = &proof.target_key;
        let scope = Storage::message_scope_tx(&tx, &self.principal, target)?;
        if proof.valid
            || scope.valid
            || proof.principal != self.principal
            || proof.database_id != scope.database_id
            || proof.incarnation != self.incarnation
            || proof.generation != scope.generation
            || proof.read_epoch != scope.read_epoch
            || !self.owns_access_read(&tx, deployment, target)?
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Position::restore_head(&tx, &self.principal, target, head)?;
        self.enqueue(&tx, std::iter::once(target), 0)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}
