//! Message disclosures and their outstanding authoritative reads. No cursor writes.
use super::*;

mod access;

#[cfg(test)]
mod tests;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS message_repairs_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    pass INTEGER, PRIMARY KEY(principal,deployment,target));
CREATE TABLE IF NOT EXISTS message_retry_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    message_id INTEGER NOT NULL, PRIMARY KEY(principal,deployment,target,message_id));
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
        self.retain_message_work(
            db, deployment, &demand, access, &removed, unread, exact, current,
        )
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
                for (key, id) in &ops.remove_messages {
                    if key != target || *id <= 0 {
                        return Err(StorageError::InvalidInput("invalid removal".into()));
                    }
                    access::tombstone(&tx, p, target, *id)?;
                }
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
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

impl Pass {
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
                OR EXISTS(SELECT 1 FROM message_retry_v1 WHERE principal=?1 AND deployment=?2)",
            params![principal, deployment],
            |row| row.get(0),
        )?)
    }
}
