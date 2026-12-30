//! Message disclosures and their outstanding authoritative reads. No cursor writes.
use super::*;

mod access;
mod recovery;

#[cfg(test)]
mod tests;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS message_repairs_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    pass INTEGER, PRIMARY KEY(principal,deployment,target));
CREATE TABLE IF NOT EXISTS message_retry_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    message_id INTEGER NOT NULL, PRIMARY KEY(principal,deployment,target,message_id));
CREATE TABLE IF NOT EXISTS message_negative_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    message_id INTEGER NOT NULL CHECK(message_id>=0), hidden INTEGER NOT NULL DEFAULT 0 CHECK(hidden IN (0,1)),
    PRIMARY KEY(principal,deployment,target,message_id),
    FOREIGN KEY(principal,target) REFERENCES body_read_epochs ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS negative_unhidden ON message_negative_v1(principal,deployment,target) WHERE hidden=0;
CREATE TRIGGER IF NOT EXISTS negative_hold BEFORE DELETE ON conversation_quarantine
 WHEN EXISTS(SELECT 1 FROM message_negative_v1 WHERE principal=OLD.principal AND target=OLD.target)
 BEGIN SELECT RAISE(ABORT,'pending withdrawal'); END;
CREATE TABLE IF NOT EXISTS message_access_v1(
    boundary INTEGER PRIMARY KEY AUTOINCREMENT, principal TEXT NOT NULL, target TEXT NOT NULL,
    deployment TEXT, UNIQUE(principal,target));
CREATE INDEX IF NOT EXISTS message_access_owner ON message_access_v1(principal,boundary);
CREATE TABLE IF NOT EXISTS message_body_access_v1(
    principal TEXT NOT NULL, target TEXT NOT NULL, message_id INTEGER NOT NULL,
    withdrawn_at INTEGER NOT NULL, unversioned_at INTEGER NOT NULL,
    PRIMARY KEY(principal,target,message_id),
    FOREIGN KEY(principal,target) REFERENCES body_read_epochs ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS message_pending_removal BEFORE DELETE ON conversation_quarantine
WHEN EXISTS(SELECT 1 FROM message_retry_v1 WHERE principal=OLD.principal AND target=OLD.target AND message_id>0)
BEGIN SELECT RAISE(ABORT,'pending message removal'); END;
CREATE TRIGGER IF NOT EXISTS message_hidden AFTER INSERT ON stream_state WHEN NEW.valid=0 BEGIN
    INSERT INTO message_access_v1(principal,target) VALUES(NEW.principal,NEW.stream)
    ON CONFLICT(principal,target) DO UPDATE SET boundary=excluded.boundary,deployment=NULL;
END;
CREATE TRIGGER IF NOT EXISTS message_authority AFTER UPDATE ON stream_state
WHEN NEW.valid<>OLD.valid OR NEW.generation IS NOT OLD.generation BEGIN
    INSERT INTO message_access_v1(principal,target) VALUES(NEW.principal,NEW.stream)
    ON CONFLICT(principal,target) DO UPDATE SET boundary=excluded.boundary,deployment=NULL;
END;";

impl DialogCacheFence {
    /// A command can disclose several targets not known before dispatch. A changed
    /// projection permits repair and terminal negatives, never stale hydration.
    pub fn commit_message_updates(
        &self,
        db: &Storage,
        deployment: &str,
        messages: &[(String, CacheOps)],
        targets: &[String],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.commit_delivery(db, deployment, messages, targets, &[], &[], &[], current)
    }

    /// Try the complete batch first. Failed local hydration must not undo
    /// withdrawals or turn a successful mutation into a command retry.
    pub fn persist_delivery(
        &self,
        db: &Storage,
        deployment: &str,
        messages: &[(String, CacheOps)],
        targets: &[String],
        access: &[String],
        current: impl Fn() -> bool,
    ) -> Result<(), StorageError> {
        self.persist_delivery_with_unread(db, deployment, messages, targets, access, &[], current)
    }

    /// Keep the co-delivered read obligations through both negative fallback paths.
    #[allow(clippy::too_many_arguments)]
    pub fn persist_delivery_with_unread(
        &self,
        db: &Storage,
        deployment: &str,
        messages: &[(String, CacheOps)],
        targets: &[String],
        access: &[String],
        unread: &[unread::Request],
        current: impl Fn() -> bool,
    ) -> Result<(), StorageError> {
        self.persist_message_delivery(
            db,
            deployment,
            messages,
            targets,
            access,
            unread,
            &[],
            current,
        )
    }

    /// Exact selectors follow the same transaction and negative fallback as target repair.
    #[allow(clippy::too_many_arguments)]
    pub fn persist_message_delivery(
        &self,
        db: &Storage,
        deployment: &str,
        messages: &[(String, CacheOps)],
        targets: &[String],
        access: &[String],
        unread: &[unread::Request],
        exact: &[(String, i64)],
        current: impl Fn() -> bool,
    ) -> Result<(), StorageError> {
        self.persist_batch(
            db, deployment, messages, targets, access, unread, exact, false, current,
        )
    }

    /// A hidden withdrawal guard is sufficient only when every obligation in the
    /// batch is represented by that guard. No body or other read can use this path.
    pub fn persist_message_withdrawals(
        &self,
        db: &Storage,
        deployment: &str,
        removals: &[(String, CacheOps)],
        access: &[String],
        current: impl Fn() -> bool,
    ) -> Result<(), StorageError> {
        for (target, ops) in removals {
            check_removals(target, ops)?;
        }
        self.persist_batch(
            db,
            deployment,
            removals,
            &[],
            access,
            &[],
            &[],
            true,
            current,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn persist_batch(
        &self,
        db: &Storage,
        deployment: &str,
        messages: &[(String, CacheOps)],
        targets: &[String],
        access: &[String],
        unread: &[unread::Request],
        exact: &[(String, i64)],
        withdrawals_only: bool,
        current: impl Fn() -> bool,
    ) -> Result<(), StorageError> {
        if messages.len() > 100
            || targets.len() > 100
            || access.len() > 100
            || messages.iter().any(|(target, ops)| {
                ops.remove_messages.len() > 100
                    || ops
                        .remove_messages
                        .iter()
                        .any(|(t, id)| t != target || *id <= 0)
            })
        {
            return Err(StorageError::InvalidInput("invalid delivery".into()));
        }
        // Commit the negative identities before either queue or any projection
        // write. A crash during rollback must not resurrect the previous body.
        let needs_guard =
            !access.is_empty() || messages.iter().any(|(_, o)| !o.remove_messages.is_empty());
        let armed = if needs_guard {
            match self.arm_negatives(db, deployment, messages, access, &current) {
                Ok(()) => true,
                // A full guard log must not prevent a negative-only batch from
                // committing directly. Never claim a fallback guard we didn't write.
                Err(StorageError::CacheScopeChanged) => {
                    return Err(StorageError::CacheScopeChanged)
                }
                Err(_) if withdrawals_only => false,
                Err(error) => return Err(error),
            }
        } else {
            false
        };
        match self.commit_delivery(
            db, deployment, messages, targets, access, unread, exact, &current,
        ) {
            Ok(()) => return Ok(()),
            Err(StorageError::CacheScopeChanged) => return Err(StorageError::CacheScopeChanged),
            Err(_) => {}
        }
        let mut demand = targets.to_vec();
        let mut negatives = Vec::new();
        for (target, ops) in messages {
            if ops.remove_messages.is_empty() {
                demand.push(target.clone());
            } else {
                let mut negative = CacheOps::default();
                negative.remove_messages.clone_from(&ops.remove_messages);
                negatives.push((target.clone(), negative));
            }
        }
        match self.commit_delivery(
            db, deployment, &negatives, &demand, access, unread, exact, &current,
        ) {
            Ok(()) => return Ok(()),
            Err(StorageError::CacheScopeChanged) => return Err(StorageError::CacheScopeChanged),
            Err(_) => {}
        }
        let removed = negatives
            .into_iter()
            .flat_map(|(_, ops)| ops.remove_messages)
            .collect::<Vec<_>>();
        let result = self.retain_message_work(
            db, deployment, &demand, access, &removed, unread, exact, &current,
        );
        if armed && result.is_err() {
            // Keep backpressure for the other obligations even if hiding succeeds.
            self.hide_negatives(db, deployment, current)?;
            if withdrawals_only {
                return Ok(());
            }
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_delivery(
        &self,
        db: &Storage,
        deployment: &str,
        messages: &[(String, CacheOps)],
        targets: &[String],
        access: &[String],
        unread: &[unread::Request],
        exact: &[(String, i64)],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let p = &self.snapshot.principal;
        check_account_principal(p)?;
        if !valid_account_scope_key(deployment)
            || messages.len() > 100
            || targets.len() > 100
            || access.len() > 100
        {
            return Err(StorageError::InvalidInput(
                "invalid message update batch".into(),
            ));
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
        for target in access {
            access::withdraw(&tx, p, deployment, target)?;
        }
        for target in targets
            .iter()
            .chain(access)
            .chain(messages.iter().map(|(key, _)| key))
        {
            check_target_key(target)?;
            // A new hint can be reclaimed by the same pass before a held head
            // returns. Invalidate that read even if the stream is still hidden.
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=? AND target=?)",
                params![p, target],
                |row| row.get::<_, bool>(0),
            )? {
                Storage::advance_body_epoch(&tx, p, target)?;
            }
            // Invalidate any in-flight claim, including one on the last page.
            tx.execute(
                "INSERT INTO message_repairs_v1 VALUES(?,?,?,NULL)
                 ON CONFLICT(principal,deployment,target) DO UPDATE SET pass=NULL WHERE pass IS NOT NULL",
                params![p, deployment, target],
            )?;
        }
        for (target, ops) in messages {
            let fence = Storage::message_scope_tx(&tx, p, target)?;
            if !ops.dialogs.is_empty()
                || !ops.body_invalidations.is_empty()
                || !ops.read_state_scopes.is_empty()
                || !ops.chats.is_empty()
                || !ops.users.is_empty()
                || !ops.entity_files.is_empty()
                || !ops.replace_entity_files.is_empty()
                || ops.messages.is_empty() == ops.remove_messages.is_empty()
                || ops.messages.len() > 1
                || ops.remove_messages.len() > 100
                || (ops.messages.is_empty()
                    && (!ops.files.is_empty() || !ops.message_files.is_empty()))
                || ops.messages.len() != ops.message_body_revisions.len()
                || ops.messages.iter().any(|m| {
                    !matches!(m.accept_seq, Some(1..))
                        || m.from_id <= 0
                        || m.origin_stream != *target
                })
            {
                return Err(StorageError::InvalidInput(
                    "invalid message disclosure".into(),
                ));
            }
            if !ops.remove_messages.is_empty() && !fence.valid {
                hidden_removals(&tx, p, target, ops)?;
                continue;
            }
            if let &[(id, revision)] = ops.message_body_revisions.as_slice() {
                if !fence.valid || !self.permits_body(&tx, &scope, target, id, revision)? {
                    continue;
                }
            }
            Storage::apply_page_tx(
                &tx,
                p,
                target,
                ops,
                fence.generation,
                CacheWrite::Update(&fence),
            )?;
        }
        recovery::disarm(
            &tx,
            p,
            deployment,
            access,
            messages.iter().flat_map(|(_, ops)| &ops.remove_messages),
        )?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

impl Position {
    /// Exact omissions withdraw only the requested bodies. The recipient proof
    /// predates the read; never date a miss with the revision from a hint.
    #[doc(hidden)]
    pub fn withhold_exact_messages(
        mut self,
        db: &Storage,
        target: &str,
        ids: &[i64],
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        check_target_key(target)?;
        if self.checkpoint().is_none() || !(1..=100).contains(&ids.len()) {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let p = &self.pass.principal;
        if Storage::dialog_scope_tx(&tx, p)? != self.proof {
            return Err(StorageError::CacheScopeChanged);
        }
        let scope = Storage::message_scope_tx(&tx, p, target)?;
        let mut ops = CacheOps::default();
        for &id in ids {
            if id <= 0 {
                return Err(StorageError::CacheScopeChanged);
            }
            let revision: Option<i64> = tx.query_row(
                "SELECT (SELECT body_revision FROM messages
                 WHERE principal=? AND conversation_key=? AND message_id=?)",
                params![p, target, id],
                |r| r.get(0),
            )?;
            if let Some(rev) = revision {
                ops.body_invalidations.push((target.to_owned(), id, rev));
            } else {
                if tx.execute(
                    "DELETE FROM messages WHERE principal=? AND conversation_key=? AND message_id=?",
                    params![p, target, id],
                )? == 1 {
                    tx.execute(
                        "UPDATE dialogs SET read_state_pending=1 WHERE principal=?1 AND top_message=?3
                         AND 'target:'||CASE peer_kind WHEN 'chat' THEN 'room' ELSE peer_kind END||':'||peer_id=?2",
                        params![p, target, id],
                    )?;
                }
                tx.execute(
                    "DELETE FROM message_files WHERE principal=? AND conversation_key=? AND message_id=?",
                    params![p, target, id],
                )?;
            }
        }
        Storage::apply_page_tx(
            &tx,
            p,
            target,
            &ops,
            scope.generation,
            CacheWrite::Update(&scope),
        )?;
        if ops.body_invalidations.is_empty() {
            Storage::advance_body_epoch(&tx, p, target)?;
        }
        // A miss has no clock, even when an older cached revision supplied a floor.
        Storage::record_body_withdrawals(&tx, p, target, ids.iter().copied(), true)?;
        self.proof = Storage::dialog_scope_tx(&tx, p)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(self)
    }

    /// Apply only terminal identities from a rejected recipient page. A racing
    /// hydration cannot veto removal, but the pass and position must still own it.
    #[doc(hidden)]
    pub fn withdraw_messages(
        &self,
        db: &Storage,
        removals: &[(String, CacheOps)],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let p = &self.pass.principal;
        check_account_principal(p)?;
        if self.checkpoint().is_none() || !(1..=32).contains(&removals.len()) {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        for (target, ops) in removals {
            check_removals(target, ops)?;
            let scope = Storage::message_scope_tx(&tx, p, target)?;
            // A terminal fact must survive a later reauthorization, without releasing quarantine.
            if !scope.valid {
                hidden_removals(&tx, p, target, ops)?;
                continue;
            }
            Storage::apply_page_tx(
                &tx,
                p,
                target,
                ops,
                scope.generation,
                CacheWrite::Update(&scope),
            )?;
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

fn check_removals(target: &str, ops: &CacheOps) -> Result<(), StorageError> {
    check_target_key(target)?;
    if !(1..=100).contains(&ops.remove_messages.len())
        || ops.entity_representation_advance.is_some()
        || ops.message_merger.is_some()
        || !ops.messages.is_empty()
        || !ops.message_body_revisions.is_empty()
        || !ops.files.is_empty()
        || !ops.message_files.is_empty()
        || !ops.entity_files.is_empty()
        || !ops.replace_entity_files.is_empty()
        || !ops.body_invalidations.is_empty()
        || !ops.users.is_empty()
        || !ops.chats.is_empty()
        || !ops.dialogs.is_empty()
        || !ops.read_state_scopes.is_empty()
    {
        return Err(StorageError::CacheScopeChanged);
    }
    for (key, id) in &ops.remove_messages {
        if key != target || *id <= 0 {
            return Err(StorageError::InvalidInput("invalid removal".into()));
        }
    }
    Ok(())
}

/// Terminal identities survive even when the ordinary page writer is fenced out.
pub(super) fn hidden_removals(
    tx: &Transaction<'_>,
    p: &str,
    target: &str,
    ops: &CacheOps,
) -> Result<(), StorageError> {
    check_removals(target, ops)?;
    for (_, id) in &ops.remove_messages {
        access::tombstone(tx, p, target, *id)?;
    }
    Ok(())
}

impl Pass {
    /// Retire obsolete reads without certifying journal or history coverage.
    pub(super) fn finish_hidden_target(
        &self,
        tx: &Transaction<'_>,
        deployment: &str,
        target: &str,
    ) -> Result<(), StorageError> {
        let key = params![self.principal, deployment, target];
        // Only a committed outcome releases the recipient page's exclusive
        // hold. Future hints still require another fenced history read.
        if tx.execute(
            "UPDATE message_access_v1 SET deployment=?2 WHERE principal=?1 AND target=?3
             AND (deployment IS NULL OR deployment=?2)
             AND EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?3)
             AND EXISTS(SELECT 1 FROM stream_state WHERE principal=?1 AND stream=?3 AND valid=0)
             AND NOT EXISTS(SELECT 1 FROM message_retry_v1 WHERE principal=?1 AND target=?3)
             AND NOT EXISTS(SELECT 1 FROM message_negative_v1 WHERE principal=?1 AND target=?3)",
            key,
        )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute(
            "DELETE FROM recipient_targets_v1 WHERE principal=? AND deployment=? AND target=?",
            key,
        )?;
        tx.execute(
            "DELETE FROM message_repairs_v1 WHERE principal=? AND deployment=? AND target=?",
            key,
        )?;
        tx.execute(
            "DELETE FROM unread_work WHERE principal=? AND deployment=? AND target=?",
            key,
        )?;
        tx.execute(
            "DELETE FROM cloud_work WHERE principal=? AND pass=? AND target=?",
            params![self.principal, self.id, target],
        )?;
        Ok(())
    }

    /// Complete only this deployment's claimed hidden read, never a later withdrawal.
    pub fn finish_hidden_access(
        &self,
        db: &Storage,
        deployment: &str,
        proof: &MessageCacheFence,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        let target = &proof.target_key;
        let scope = Storage::message_scope_tx(&tx, &self.principal, target)?;
        if proof.valid
            || scope.valid
            || proof.principal != self.principal
            || proof.database_id != scope.database_id
            || proof.incarnation != self.incarnation
            || proof.generation != scope.generation
            || proof.read_epoch != scope.read_epoch
            || !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM message_access_v1 a JOIN message_repairs_v1 r
                    USING(principal,target,deployment)
                    WHERE a.principal=?1 AND a.target=?2 AND a.deployment=?3 AND r.pass=?4)",
                params![self.principal, target, deployment, self.id],
                |row| row.get::<_, bool>(0),
            )?
        {
            return Err(StorageError::CacheScopeChanged);
        }
        self.finish_hidden_target(&tx, deployment, target)?;
        // A new claim in the same pass must not revive a held positive proof.
        Storage::advance_body_epoch(&tx, &self.principal, target)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Claim in key order before starting discovery. A claim is not completion:
    /// replacement passes also pick up interrupted reads, even for unlisted peers.
    pub fn claim_message_repairs(
        &self,
        db: &Storage,
        deployment: &str,
        after: &str,
    ) -> Result<Option<String>, StorageError> {
        check_account_principal(&self.principal)?;
        if !valid_account_scope_key(deployment) {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        let p = &self.principal;
        access::retry(&tx, p, deployment, after)?;
        let targets = tx.prepare(
            "SELECT target FROM message_repairs_v1 WHERE principal=? AND deployment=? AND target>?
             ORDER BY target LIMIT 100",
        )?.query_map(params![p, deployment, after], |r| r.get::<_, String>(0))?
          .collect::<Result<Vec<_>, _>>()?;
        for target in &targets {
            tx.execute(
                "UPDATE message_repairs_v1 SET pass=? WHERE principal=? AND deployment=? AND target=?",
                params![self.id, p, deployment, target],
            )?;
        }
        self.enqueue(&tx, targets.iter(), 0)?;
        tx.commit()?;
        Ok(if targets.len() == 100 {
            targets.last().cloned()
        } else {
            None
        })
    }
}

impl Storage {
    pub fn message_repairs_pending(
        &self,
        principal: &str,
        deployment: &str,
    ) -> Result<bool, StorageError> {
        check_account_principal(principal)?;
        if !valid_account_scope_key(deployment) {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(self.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM message_repairs_v1 WHERE principal=?1 AND deployment=?2)
                OR EXISTS(SELECT 1 FROM message_retry_v1 WHERE principal=?1 AND deployment=?2)
                OR EXISTS(SELECT 1 FROM message_negative_v1 WHERE principal=?1 AND deployment=?2 AND hidden=1)",
            params![principal, deployment],
            |row| row.get(0),
        )?)
    }
}
