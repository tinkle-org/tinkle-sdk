//! Thread recovery uses the recipient transaction, never a separate history cursor.
use super::*;

/// Full authorized bodies, plus the independently reported thread summary.
pub struct ThreadRefresh {
    pub target: String,
    pub root: i64,
    pub count: i32,
    pub inbox: Option<i64>,
    pub outbox: Option<i64>,
    pub bodies: CacheOps,
}

impl Storage {
    /// No thread index exists on ordinary cached history. Refuse an incomplete
    /// scan instead of assuming the first reply page covers every cached body.
    pub fn thread_candidates(
        &self,
        principal: &str,
        target: &str,
    ) -> Result<Vec<(i64, Vec<u8>)>, StorageError> {
        check_principal(principal)?;
        check_target_key(target)?;
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT message_id,length(proto),proto FROM messages
             WHERE principal=?1 AND conversation_key=?2
             AND EXISTS(SELECT 1 FROM stream_state WHERE principal=?1 AND stream=?2 AND valid=1)
             AND NOT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?2)
             AND NOT EXISTS(SELECT 1 FROM message_tombstones t WHERE t.principal=?1
                 AND t.conversation_key=?2 AND t.message_id=messages.message_id) LIMIT 513",
        )?;
        let mut rows = stmt.query(params![principal, target])?;
        let mut result = Vec::new();
        let mut budget = 2 * 1024 * 1024u32;
        while let Some(row) = rows.next()? {
            budget = budget
                .checked_sub(row.get(1)?)
                .ok_or(StorageError::CacheScopeChanged)?;
            if result.len() == 512 {
                return Err(StorageError::CacheScopeChanged);
            }
            result.push((row.get(0)?, row.get(2)?));
        }
        Ok(result)
    }
}

// Only the experimental reducer creates this table. The root is the lifetime
// anchor: wipe, reset, rebuild, quarantine and root eviction all delete it.
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS recipient_threads_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    root INTEGER NOT NULL CHECK(root>0), replies INTEGER NOT NULL CHECK(replies>=0),
    inbox INTEGER CHECK(inbox>=0), outbox INTEGER CHECK(outbox>=0),
    PRIMARY KEY(principal,deployment,target,root));
    CREATE TRIGGER IF NOT EXISTS recipient_thread_eviction AFTER DELETE ON messages BEGIN
        DELETE FROM recipient_threads_v1 WHERE principal=OLD.principal AND target=OLD.conversation_key
            AND (root=OLD.message_id OR inbox=OLD.message_id OR outbox=OLD.message_id);
    END;";

impl Position {
    /// An omission is negative evidence even if a later sibling blocks the page.
    /// Carry forward only our own changes to the original projection proof.
    pub fn withhold_thread(
        mut self,
        db: &Storage,
        target: &str,
        root: i64,
        ids: &[(i64, i64)],
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let p = &self.pass.principal;
        if self.checkpoint().is_none()
            || ids.len() > 100
            || root <= 0
            || Storage::dialog_scope_tx(&tx, p)? != self.proof
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if !ids.is_empty() {
            let scope = Storage::message_scope_tx(&tx, p, target)?;
            let ops = CacheOps {
                body_invalidations: ids
                    .iter()
                    .map(|&(id, rev)| (target.to_owned(), id, rev))
                    .collect(),
                ..Default::default()
            };
            Storage::apply_page_tx(
                &tx,
                p,
                target,
                &ops,
                scope.generation,
                CacheWrite::Update(&scope),
            )?;
        }
        tx.execute_batch(SCHEMA)?;
        tx.execute(
            "DELETE FROM recipient_threads_v1 WHERE principal=? AND deployment=? AND target=? AND root=?",
            params![p, self.deployment, target, root],
        )?;
        self.proof = Storage::dialog_scope_tx(&tx, p)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(self)
    }
}

pub(super) fn commit(
    tx: &Transaction<'_>,
    position: &Position,
    threads: &[ThreadRefresh],
) -> Result<(), StorageError> {
    if threads.is_empty() {
        return Ok(());
    }
    if threads.len() > 32 {
        return Err(StorageError::CacheScopeChanged);
    }
    tx.execute_batch(SCHEMA)?;
    let p = &position.pass.principal;
    for thread in threads {
        let target = &thread.target;
        let ops = &thread.bodies;
        if !(1..=100).contains(&ops.messages.len())
            || ops.message_body_revisions.len() != ops.messages.len()
            || !ops.messages.iter().any(|m| m.message_id == thread.root)
            || ops.messages.len() - 1
                > usize::try_from(thread.count).map_err(|_| StorageError::CacheScopeChanged)?
            || [thread.inbox, thread.outbox]
                .into_iter()
                .flatten()
                .any(|id| {
                    id < 0
                        || id == thread.root
                        || id > 0 && !ops.messages.iter().any(|m| m.message_id == id)
                })
            || !ops.dialogs.is_empty()
            || !ops.chats.is_empty()
            || !ops.users.is_empty()
            || !ops.entity_files.is_empty()
            || !ops.replace_entity_files.is_empty()
            || !ops.read_state_scopes.is_empty()
            || !ops.remove_messages.is_empty()
            || !ops.body_invalidations.is_empty()
            || thread.outbox.is_some() && !target.starts_with("target:user:")
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let scope = Storage::message_scope_tx(tx, p, target)?;
        // A sibling removal, a revision floor, or an older fetch must not be
        // silently skipped while still publishing the summary and checkpoint.
        let visible = Storage::apply_page_tx(
            tx,
            p,
            target,
            ops,
            scope.generation,
            CacheWrite::Update(&scope),
        )?;
        if visible.len() != ops.messages.len() {
            return Err(StorageError::CacheScopeChanged);
        }
        for m in &ops.messages {
            let (_, revision) = ops
                .message_body_revisions
                .iter()
                .find(|(id, _)| *id == m.message_id)
                .ok_or(StorageError::CacheScopeChanged)?;
            if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE principal=?1 AND conversation_key=?2
                 AND message_id=?3 AND from_id=?4 AND accept_seq=?5 AND body_revision=?6)
                 AND NOT EXISTS(SELECT 1 FROM messages WHERE principal=?1 AND conversation_key=?2
                 AND message_id<>?3 AND accept_seq=?5)",
                params![p, target, m.message_id, m.from_id, m.accept_seq, revision],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(StorageError::CacheScopeChanged);
            }
        }
        tx.execute(
            "INSERT INTO recipient_threads_v1 VALUES(?,?,?,?,?,?,?)
             ON CONFLICT(principal,deployment,target,root) DO UPDATE SET
             replies=excluded.replies,inbox=excluded.inbox,outbox=excluded.outbox",
            params![
                p,
                position.deployment,
                target,
                thread.root,
                thread.count,
                thread.inbox,
                thread.outbox
            ],
        )?;
    }
    Ok(())
}
