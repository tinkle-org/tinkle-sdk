//! Coalesced read selectors only. Never persist a deletion scope or command payload.
use super::*;

#[cfg(test)]
mod tests;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS channel_reads_v1(
    serial INTEGER PRIMARY KEY AUTOINCREMENT, principal TEXT NOT NULL, deployment TEXT NOT NULL,
    target TEXT NOT NULL, message_id INTEGER NOT NULL CHECK(message_id>0),
    UNIQUE(principal,deployment,target,message_id));
CREATE INDEX IF NOT EXISTS channel_reads_next ON channel_reads_v1(principal,deployment,serial);
CREATE INDEX IF NOT EXISTS channel_reads_batch ON channel_reads_v1(principal,deployment,target,serial);
CREATE TABLE IF NOT EXISTS channel_scans_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    through_seq INTEGER NOT NULL CHECK(through_seq>0),
    after_seq INTEGER NOT NULL DEFAULT 0, after_id INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(principal,deployment,target));
CREATE TRIGGER IF NOT EXISTS channel_scans_withdraw AFTER INSERT ON conversation_quarantine BEGIN
    DELETE FROM channel_scans_v1 WHERE principal=NEW.principal AND target=NEW.target;
END;
CREATE TRIGGER IF NOT EXISTS channel_reads_removed AFTER INSERT ON message_tombstones BEGIN
    DELETE FROM channel_reads_v1 WHERE principal=NEW.principal AND target=NEW.conversation_key
    AND message_id=NEW.message_id;
END;
CREATE TRIGGER IF NOT EXISTS channel_reads_withdraw AFTER INSERT ON conversation_quarantine BEGIN
    DELETE FROM channel_reads_v1 WHERE principal=NEW.principal AND target=NEW.target;
END;";

pub(super) fn enqueue(
    tx: &Transaction<'_>,
    p: &str,
    deployment: &str,
    exact: &[(String, i64)],
) -> Result<(), StorageError> {
    if exact.is_empty() {
        return Ok(());
    }
    if exact.len() > 100 || !valid_account_scope_key(deployment) {
        return Err(StorageError::CacheScopeChanged);
    }
    let mut add = tx.prepare_cached(
        "INSERT OR REPLACE INTO channel_reads_v1(principal,deployment,target,message_id)
         SELECT ?1,?2,?3,?4 WHERE NOT EXISTS(SELECT 1 FROM conversation_quarantine
         WHERE principal=?1 AND target=?3) AND NOT EXISTS(SELECT 1 FROM message_tombstones
         WHERE principal=?1 AND conversation_key=?3 AND message_id=?4)",
    )?;
    for (key, id) in exact {
        check_target_key(key)?;
        if key.starts_with("target:room:") && *id > 0 {
            add.execute(params![p, deployment, key, id])?;
        }
    }
    Ok(())
}

/// A clear also rechecks the cached acceptance prefix, independently of the anchor's survival.
#[derive(Clone)]
pub struct ChannelReads {
    /// Exact identities for a selected deletion or acknowledgment; the anchor for a scan.
    pub ids: Vec<i64>,
    /// Inclusive acceptance position captured before dispatch, never a message ID.
    pub through_seq: Option<i64>,
}

impl DialogCacheFence {
    /// Bind dispatch to the selected snapshot. On exit, reassert only reads,
    /// even when independent disclosures have advanced that snapshot.
    pub fn reserve_channel_reads(
        &self,
        db: &Storage,
        deployment: &str,
        target: &str,
        ids: &[i64],
        before_dispatch: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if ids.len() > 100 {
            return Err(StorageError::InvalidInput("too many channel IDs".into()));
        }
        self.reserve_channel_work(
            db,
            deployment,
            target,
            &ChannelReads {
                ids: ids.to_vec(),
                through_seq: None,
            },
            before_dispatch,
            current,
        )
    }

    /// Atomically reserve exact reads, any history scan and marker repair.
    pub fn reserve_channel_work(
        &self,
        db: &Storage,
        deployment: &str,
        target: &str,
        reads: &ChannelReads,
        before_dispatch: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let ids = &reads.ids;
        let p = &self.snapshot.principal;
        check_account_principal(p)?;
        check_target_key(target)?;
        let mut seen = std::collections::HashSet::new();
        if !target.starts_with("target:room:")
            || !(1..=100).contains(&ids.len())
            || ids.iter().any(|&id| id <= 0 || !seen.insert(id))
        {
            return Err(StorageError::InvalidInput(
                "invalid channel selection".into(),
            ));
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = Storage::dialog_scope_tx(&tx, p)?;
        if self.incarnation != now.incarnation
            || self.snapshot.database_id != now.snapshot.database_id
            || before_dispatch
                && (self != &now || !Storage::message_scope_tx(&tx, p, target)?.valid)
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if let Some(through) = reads.through_seq {
            let scheduled = tx.execute(
                "INSERT INTO channel_scans_v1(principal,deployment,target,through_seq)
                 SELECT ?1,?2,?3,?4 WHERE NOT EXISTS(SELECT 1 FROM conversation_quarantine
                 WHERE principal=?1 AND target=?3)
                 ON CONFLICT(principal,deployment,target) DO UPDATE SET
                 through_seq=max(through_seq,excluded.through_seq),after_seq=0,after_id=0",
                params![p, deployment, target, through],
            )?;
            if scheduled != 0 {
                expand_scan(&tx, p, deployment, target)?;
            }
        } else {
            let exact: Vec<_> = ids.iter().map(|&id| (target.to_owned(), id)).collect();
            enqueue(&tx, p, deployment, &exact)?;
        }
        unread::enqueue(
            &tx,
            p,
            deployment,
            &[unread::Request {
                target: target.into(),
                root: None,
                kind: unread::Kind::Markers,
            }],
        )?;
        tx.execute(
            "INSERT INTO message_repairs_v1 VALUES(?,?,?,NULL)
             ON CONFLICT(principal,deployment,target) DO UPDATE SET pass=NULL",
            params![p, deployment, target],
        )?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

// Advance only with a durable batch of exact selectors. The ID breaks position ties
// for pagination; it never defines which bodies are in the acceptance prefix.
fn expand_scan(
    tx: &Transaction<'_>,
    p: &str,
    deployment: &str,
    target: &str,
) -> Result<(), StorageError> {
    let scope = params![p, deployment, target];
    let (through, seq, id): (i64, i64, i64) = tx.query_row(
        "SELECT through_seq,after_seq,after_id FROM channel_scans_v1
         WHERE principal=? AND deployment=? AND target=?",
        scope,
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let batch = tx
        .prepare(
            "SELECT accept_seq,message_id FROM messages WHERE principal=? AND conversation_key=?
             AND accept_seq>0 AND message_id>0 AND accept_seq<=? AND (accept_seq,message_id)>(?,?)
             ORDER BY accept_seq,message_id LIMIT 100",
        )?
        .query_map(params![p, target, through, seq, id], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let exact: Vec<_> = batch.iter().map(|&(_, id)| (target.into(), id)).collect();
    enqueue(tx, p, deployment, &exact)?;
    if let Some(&(seq, id)) = batch.last().filter(|_| batch.len() == 100) {
        tx.execute(
            "UPDATE channel_scans_v1 SET after_seq=?,after_id=?
             WHERE principal=? AND deployment=? AND target=?",
            params![seq, id, p, deployment, target],
        )?;
    } else {
        tx.execute(
            "DELETE FROM channel_scans_v1 WHERE principal=? AND deployment=? AND target=?",
            scope,
        )?;
    }
    Ok(())
}

/// One pre-request proof and the precise versions of the selected obligations.
pub struct ChannelRepair {
    fence: MessageCacheFence,
    deployment: String,
    room: ChatRow,
    rows: Vec<Selector>,
}

struct Selector {
    serial: i64,
    id: i64,
    revision: Option<i64>,
    sender: Option<i64>,
    sequence: Option<i64>,
}

impl Storage {
    /// A missing room cannot classify a selector. Wait for independent discovery.
    pub fn next_channel_repair(
        &self,
        principal: &str,
        deployment: &str,
        after: i64,
    ) -> Result<Option<ChannelRepair>, StorageError> {
        check_account_principal(principal)?;
        if !valid_account_scope_key(deployment) {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let scan: Option<String> = tx
            .query_row(
                "SELECT s.target FROM channel_scans_v1 s WHERE s.principal=? AND s.deployment=?
                 AND NOT EXISTS(SELECT 1 FROM channel_reads_v1 q WHERE q.principal=s.principal
                 AND q.deployment=s.deployment AND q.target=s.target) LIMIT 1",
                params![principal, deployment],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(target) = scan {
            expand_scan(&tx, principal, deployment, &target)?;
        }
        let next = tx.query_row(
            "SELECT q.target,c.chat_id,c.proto FROM channel_reads_v1 q JOIN chats c
             ON c.principal=q.principal AND c.chat_id=CAST(substr(q.target,length('target:room:')+1) AS INTEGER)
             WHERE q.principal=? AND q.deployment=? AND q.serial>?
             AND NOT EXISTS(SELECT 1 FROM stream_state WHERE principal=q.principal AND stream=q.target AND valid=0)
             ORDER BY q.serial LIMIT 1",
            params![principal, deployment, after],
            |r| Ok((r.get::<_, String>(0)?, ChatRow { chat_id: r.get(1)?, proto: r.get(2)? })),
        ).optional()?;
        let Some((target, room)) = next else {
            tx.commit()?;
            return Ok(None);
        };
        if room.chat_id <= 0 || target != format!("target:room:{}", room.chat_id) {
            return Err(StorageError::CacheScopeChanged);
        }
        let fence = Self::message_scope_tx(&tx, principal, &target)?;
        let rows = tx.prepare(
            "SELECT q.serial,q.message_id,m.body_revision,m.from_id,m.accept_seq FROM channel_reads_v1 q LEFT JOIN messages m
             ON m.principal=q.principal AND m.conversation_key=q.target AND m.message_id=q.message_id
             WHERE q.principal=? AND q.deployment=? AND q.target=? AND q.serial>?
             ORDER BY q.serial LIMIT 100",
        )?.query_map(params![principal, deployment, target, after], |r| {
            Ok(Selector {
                serial: r.get(0)?,
                id: r.get(1)?,
                revision: r.get(2)?,
                sender: r.get(3)?,
                sequence: r.get(4)?,
            })
        })?.collect::<Result<Vec<_>, _>>()?;
        tx.commit()?;
        Ok(Some(ChannelRepair {
            fence,
            deployment: deployment.into(),
            room,
            rows,
        }))
    }
}

impl ChannelRepair {
    /// Skip the entire failed batch until the next pass. Successful rows are consumed.
    pub fn serial(&self) -> i64 {
        self.rows.last().map_or(0, |row| row.serial)
    }

    /// Metadata captured with this batch for local kind validation.
    pub fn room(&self) -> &ChatRow {
        &self.room
    }

    /// Distinct selectors in queue order, never a message ordering.
    pub fn ids(&self) -> Vec<i64> {
        self.rows.iter().map(|row| row.id).collect()
    }

    /// None discards non-channel work. A valid exact response may withhold a
    /// previously visible revision, but only an explicit removal can tombstone it.
    pub fn finish(
        self,
        db: &Storage,
        mut page: Option<CacheOps>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let f = &self.fence;
        let (p, key) = (&f.principal, &f.target_key);
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM chats WHERE principal=? AND chat_id=? AND proto=?)",
            params![p, self.room.chat_id, self.room.proto],
            |r| r.get::<_, bool>(0),
        )? || Storage::cache_incarnation(&tx, p)? != f.incarnation
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if page.is_none() {
            tx.execute(
                "DELETE FROM channel_scans_v1 WHERE principal=? AND deployment=? AND target=?",
                params![p, self.deployment, key],
            )?;
        }
        let mut unversioned = Vec::new();
        for row in &self.rows {
            let id = row.id;
            if tx.execute(
                "DELETE FROM channel_reads_v1 WHERE principal=? AND deployment=? AND target=? AND message_id=? AND serial=?",
                params![p, self.deployment, key, id, row.serial],
            )? != 1 {
                return Err(StorageError::CacheScopeChanged);
            }
            if let Some(ops) = &mut page {
                if let Some(m) = ops.messages.iter().find(|m| m.message_id == id) {
                    if row.sender.is_some_and(|s| s != m.from_id)
                        || row.sequence.is_some() && row.sequence != m.accept_seq
                    {
                        return Err(StorageError::CacheScopeChanged);
                    }
                } else if !ops.body_invalidations.iter().any(|(_, i, _)| *i == id) {
                    // An uncached identity may have been hydrated since selection. No
                    // prior clock means that copy cannot prove it is newer. Otherwise
                    // keep the original clock so a genuinely newer revision survives.
                    let revision = match row.revision {
                        Some(rev) => Some(rev),
                        None if row.sender.is_none() => tx.query_row(
                            "SELECT (SELECT body_revision FROM messages WHERE principal=?
                             AND conversation_key=? AND message_id=?)",
                            params![p, key, id],
                            |r| r.get(0),
                        )?,
                        None => None,
                    };
                    if let Some(rev) = revision {
                        ops.body_invalidations.push((key.clone(), id, rev));
                    } else {
                        // Retire competing reads even when no row exists at commit.
                        unversioned.push(id);
                        if tx.execute(
                            "DELETE FROM messages WHERE principal=? AND conversation_key=?
                             AND message_id=? AND body_revision IS NULL",
                            params![p, key, id],
                        )? == 1
                        {
                            tx.execute(
                                "DELETE FROM message_files WHERE principal=? AND conversation_key=? AND message_id=?",
                                params![p, key, id],
                            )?;
                        }
                    }
                }
            }
        }
        if let Some(ops) = page {
            if !ops.remove_messages.is_empty()
                || !ops.dialogs.is_empty()
                || ops
                    .messages
                    .iter()
                    .any(|m| !self.rows.iter().any(|r| r.id == m.message_id))
                || ops
                    .body_invalidations
                    .iter()
                    .any(|(_, id, _)| !self.rows.iter().any(|r| r.id == *id))
            {
                return Err(StorageError::CacheScopeChanged);
            }
            Storage::apply_page_tx(&tx, p, key, &ops, f.generation, CacheWrite::Snapshot(f))?;
            if !unversioned.is_empty() {
                if ops.body_invalidations.is_empty() {
                    Storage::advance_body_epoch(&tx, p, key)?;
                }
                Storage::record_body_withdrawals(&tx, p, key, unversioned.into_iter(), true)?;
            }
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}
