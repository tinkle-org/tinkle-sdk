//! Negative evidence only. Thread reads never hydrate ordinary history or move a cursor.
use super::*;

/// Opaque proof for one root on the original database and conversation.
pub struct ThreadScope {
    target: MessageCacheFence,
    root: i64,
}

impl Storage {
    /// Capture a target proof before requesting replies. An unknown stream is allowed;
    /// a quarantined conversation or terminally removed root is not.
    pub fn capture_thread_scope(
        &self,
        principal: &str,
        target: &str,
        root: i64,
    ) -> Result<ThreadScope, StorageError> {
        check_principal(principal)?;
        check_target_key(target)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        Ok(ThreadScope {
            target: thread_scope(&tx, principal, target, root)?,
            root,
        })
    }

    /// Recheck the original target and every (message ID, acceptance, body revision)
    /// in one snapshot, including removals that didn't retire the whole target.
    pub fn check_thread_page(
        &self,
        scope: &ThreadScope,
        replies: &[(i64, i64, Option<i64>)],
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let proof = &scope.target;
        let p = &proof.principal;
        let target = &proof.target_key;
        let now = thread_scope(&tx, p, target, scope.root)?;
        if !proof.valid
            || now.database_id != proof.database_id
            || now.incarnation != proof.incarnation
            || now.generation != proof.generation
            || now.read_epoch != proof.read_epoch
            || replies.len() > 100
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut blocked = tx.prepare(
            "SELECT EXISTS(SELECT 1 FROM message_tombstones
                WHERE principal=?1 AND conversation_key=?2 AND message_id=?3)
             OR EXISTS(SELECT 1 FROM message_body_floors
                WHERE principal=?1 AND conversation_key=?2 AND message_id=?3 AND minimum_revision>?5)
             OR EXISTS(SELECT 1 FROM messages WHERE principal=?1 AND conversation_key=?2
                AND message_id=?3 AND (accept_seq<>?4 OR body_revision>?5))",
        )?;
        for &(id, seq, revision) in replies {
            if blocked.query_row(params![p, target, id, seq, revision.unwrap_or(0)], |r| {
                r.get::<_, bool>(0)
            })? {
                return Err(StorageError::CacheScopeChanged);
            }
        }
        Ok(())
    }
}

fn thread_scope(
    tx: &Transaction<'_>,
    principal: &str,
    target: &str,
    root: i64,
) -> Result<MessageCacheFence, StorageError> {
    let proof = Storage::message_scope_tx(tx, principal, target)?;
    if root <= 0 || !proof.valid || tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?2)
         OR EXISTS(SELECT 1 FROM message_tombstones WHERE principal=?1 AND conversation_key=?2 AND message_id=?3)",
        params![principal, target, root], |r| r.get::<_, bool>(0),
    )? {
        return Err(StorageError::CacheScopeChanged);
    }
    Ok(proof)
}
