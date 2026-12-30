//! Pending withdrawals contain only selectors. Zero means loss of target access.
use super::*;

impl DialogCacheFence {
    pub(super) fn arm_negatives(
        &self,
        db: &Storage,
        deployment: &str,
        messages: &[(String, CacheOps)],
        access: &[String],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let p = &self.snapshot.principal;
        check_account_principal(p)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !valid_account_scope_key(deployment)
            || Storage::cache_incarnation(&tx, p)? != self.incarnation
            || Storage::search_snapshot(&tx, p)?.database_id != self.snapshot.database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        // Like message_body_access_v1, these guards live through a projection
        // reset but are owned by the target's wipe-scoped read epoch.
        for target in access.iter().chain(
            messages
                .iter()
                .filter(|(_, ops)| !ops.remove_messages.is_empty())
                .map(|(target, _)| target),
        ) {
            check_target_key(target)?;
            tx.execute(
                "INSERT INTO body_read_epochs VALUES(?,?,1) ON CONFLICT DO NOTHING",
                (p, target),
            )?;
        }
        let mut insert = tx.prepare_cached(
            "INSERT INTO message_negative_v1(principal,deployment,target,message_id)
             VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
        )?;
        for (target, id) in access.iter().map(|t| (t, 0)).chain(
            messages
                .iter()
                .flat_map(|(_, ops)| &ops.remove_messages)
                .map(|(t, id)| (t, *id)),
        ) {
            check_target_key(target)?;
            let key = params![p, deployment, target, id];
            if insert.execute(key)? == 0
                && !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM message_negative_v1
                     WHERE principal=? AND deployment=? AND target=? AND message_id=?)",
                    key,
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Err(StorageError::CacheScopeChanged);
            }
        }
        drop(insert);
        // Bound the entire independent log to one full delivery, including
        // quarantined selectors awaiting promotion. Never evict older evidence.
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM message_negative_v1 LIMIT 1 OFFSET 10100)
             OR EXISTS(SELECT 1 FROM (SELECT DISTINCT principal,deployment,target
                FROM message_negative_v1 LIMIT 1 OFFSET 200))",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(StorageError::Unavailable("withdrawal log full".into()));
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    pub(super) fn hide_negatives(
        &self,
        db: &Storage,
        deployment: &str,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let p = &self.snapshot.principal;
        if Storage::cache_incarnation(&tx, p)? != self.incarnation
            || Storage::search_snapshot(&tx, p)?.database_id != self.snapshot.database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        hide(&tx, p, deployment)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

/// Ordinary projection or the retry queue now owns these exact facts.
pub(super) fn disarm<'a>(
    tx: &Transaction<'_>,
    p: &str,
    deployment: &str,
    access: &[String],
    removed: impl Iterator<Item = &'a (String, i64)>,
) -> Result<(), StorageError> {
    let mut delete = tx.prepare_cached(
        "DELETE FROM message_negative_v1 WHERE principal=? AND deployment=? AND target=? AND message_id=?",
    )?;
    for (target, id) in access
        .iter()
        .map(|t| (t, 0))
        .chain(removed.map(|(t, id)| (t, *id)))
    {
        delete.execute(params![p, deployment, target, id])?;
    }
    Ok(())
}

fn hide(tx: &Transaction<'_>, p: &str, deployment: &str) -> Result<(), StorageError> {
    let mut stmt = tx.prepare(
        "SELECT DISTINCT target FROM message_negative_v1
         WHERE principal=? AND deployment=? AND hidden=0 LIMIT 200",
    )?;
    let targets = stmt
        .query_map((p, deployment), |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for target in targets {
        access::withdraw(tx, p, deployment, &target)?;
        if tx.execute(
            "UPDATE message_negative_v1 SET hidden=1 WHERE principal=? AND deployment=? AND target=? AND hidden=0",
            (p, deployment, target),
        )? == 0 {
            return Err(StorageError::CacheScopeChanged);
        }
    }
    Ok(())
}

impl Storage {
    /// A process can die before even the quarantine transaction succeeds.
    /// Do not depend on either repair queue being writable to reopen safely.
    pub(crate) fn recover_message_negatives(tx: &Transaction<'_>) -> Result<(), StorageError> {
        let mut stmt = tx.prepare(
            "SELECT DISTINCT principal,deployment FROM message_negative_v1 WHERE hidden=0 LIMIT 200",
        )?;
        let scopes = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        for (p, deployment) in scopes {
            check_account_principal(&p)?;
            if !valid_account_scope_key(&deployment) {
                return Err(StorageError::CacheScopeChanged);
            }
            hide(tx, &p, &deployment)?;
        }
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM message_negative_v1 WHERE hidden<>1)
             OR EXISTS(SELECT 1 FROM message_negative_v1 n WHERE NOT EXISTS(
               SELECT 1 FROM conversation_quarantine q JOIN stream_state s
                 ON s.principal=q.principal AND s.stream=q.target AND s.valid=0
               WHERE q.principal=n.principal AND q.target=n.target))",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }
}
