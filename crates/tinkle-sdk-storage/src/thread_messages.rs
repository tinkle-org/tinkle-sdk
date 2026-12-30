//! Thread reads never hydrate ordinary history or advance synchronization.
use super::*;

/// Private to a local continuation, in descending conversation acceptance order.
#[derive(Clone, Copy)]
pub struct ThreadPosition(i64, i64);

pub struct ThreadBody {
    pub id: i64,
    pub sender: i64,
    pub sequence: i64,
    pub revision: Option<i64>,
    pub proto: Vec<u8>,
}

pub struct ThreadSummary {
    pub count: i32,
    pub inbox: Option<i64>,
    pub outbox: Option<i64>,
    pub markers: Vec<ThreadBody>,
}

/// Candidates only. The caller must check the winning bodies against their indexed roles.
pub struct ThreadRows {
    pub root: ThreadBody,
    pub summary: Option<ThreadSummary>,
    pub replies: Vec<ThreadBody>,
    pub older: Option<ThreadPosition>,
}

// Sort only the selected thread's keys. Never sort bodies or walk unrelated history.
const MEMBERS: &str = "SELECT m.accept_seq,m.message_id
    FROM message_facts f INDEXED BY thread_members CROSS JOIN messages m
    USING(principal,conversation_key,message_id)
    WHERE f.principal=?1 AND f.conversation_key=?2 AND f.thread_root_id=?3
    AND m.accept_seq>0 AND m.message_id>0 AND m.message_id<>?3
    AND (?4 IS NULL OR (m.accept_seq,m.message_id)<(?4,?5))
    ORDER BY m.accept_seq DESC,m.message_id DESC LIMIT ?6";

impl Storage {
    /// A zero limit selects only the root and the dependencies of its stored summary.
    pub fn local_thread(
        &self,
        principal: &str,
        deployment: &str,
        target: &str,
        root: i64,
        before: Option<ThreadPosition>,
        limit: u32,
    ) -> Result<Option<ThreadRows>, StorageError> {
        check_account_principal(principal)?;
        check_target_key(target)?;
        if !valid_account_scope_key(deployment) || root <= 0 || limit > 100 {
            return Err(StorageError::InvalidInput("invalid local thread".into()));
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let mut remaining = local_reads::PAGE_BYTES;
        let mut select = tx.prepare(
            "SELECT m.from_id,m.accept_seq,m.body_revision,length(m.proto),m.proto
             FROM messages m JOIN message_facts f USING(principal,conversation_key,message_id)
             JOIN stream_state s ON s.principal=m.principal AND s.stream=m.conversation_key
             WHERE m.principal=?1 AND m.conversation_key=?2 AND m.message_id=?3
             AND s.valid=1 AND m.accept_seq>0 AND f.thread_root_id IS ?4
             AND NOT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?2)
             AND NOT EXISTS(SELECT 1 FROM message_tombstones WHERE principal=?1
                 AND conversation_key=?2 AND message_id=?3)
             AND NOT EXISTS(SELECT 1 FROM message_body_floors WHERE principal=?1
                 AND conversation_key=?2 AND message_id=?3 AND minimum_revision>coalesce(m.body_revision,0))
             AND NOT EXISTS(SELECT 1 FROM messages other WHERE other.principal=?1
                 AND other.conversation_key=?2 AND other.message_id>0 AND other.message_id<>?3
                 AND other.accept_seq>0 AND other.accept_seq=m.accept_seq)",
        )?;
        let mut body = |id| -> Result<Option<ThreadBody>, StorageError> {
            let parent = (id != root).then_some(root);
            let mut rows = select.query(params![principal, target, id, parent])?;
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            local_reads::charge_proto(&mut remaining, row.get::<_, u32>(3)? as usize)?;
            Ok(Some(ThreadBody {
                id,
                sender: row.get(0)?,
                sequence: row.get(1)?,
                revision: row.get(2)?,
                proto: row.get(4)?,
            }))
        };
        let Some(root_body) = body(root)? else {
            return Ok(None);
        };
        let dm = target.starts_with("target:user:");
        // Indexed membership bounds the total even on a summary-only or continued read.
        let summary = tx
            .query_row(
                "SELECT replies,inbox,outbox FROM recipient_threads_v1
                 WHERE principal=?1 AND deployment=?2 AND target=?3 AND root=?4
                 AND replies BETWEEN 0 AND 2147483647 AND (outbox IS NULL OR ?5)
                 AND ifnull(inbox,0)>=0 AND ifnull(outbox,0)>=0
                 AND ifnull(inbox,0)<>?4 AND ifnull(outbox,0)<>?4
                 AND replies >= (SELECT count(*) FROM message_facts INDEXED BY thread_members
                     WHERE principal=?1 AND conversation_key=?3 AND thread_root_id=?4)",
                params![principal, deployment, target, root, dm],
                |r| {
                    Ok(ThreadSummary {
                        count: r.get(0)?,
                        inbox: r.get(1)?,
                        outbox: r.get(2)?,
                        markers: Vec::new(),
                    })
                },
            )
            .optional()?;
        let mut result = ThreadRows {
            root: root_body,
            summary,
            replies: Vec::new(),
            older: None,
        };
        if limit > 0 {
            let mut stmt = tx.prepare(MEMBERS)?;
            let mut rows = stmt.query(params![
                principal,
                target,
                root,
                before.map(|p| p.0),
                before.map(|p| p.1),
                limit + 1,
            ])?;
            for _ in 0..limit {
                let Some(row) = rows.next()? else { break };
                let id = row.get(1)?;
                result.older = Some(ThreadPosition(row.get(0)?, id));
                if let Some(reply) = body(id)? {
                    result.replies.push(reply);
                }
            }
            if rows.next()?.is_none() {
                result.older = None;
            }
        }
        // Marker dependencies can be outside this page. Charge each body only once.
        if let Some(s) = &mut result.summary {
            for id in [s.inbox, s.outbox].into_iter().flatten().filter(|&i| i > 0) {
                if result.replies.iter().chain(&s.markers).any(|m| m.id == id) {
                    continue;
                }
                let Some(marker) = body(id)? else {
                    result.summary = None;
                    break;
                };
                s.markers.push(marker);
            }
        }
        Ok(Some(result))
    }
}

#[test]
fn thread_pages_seek_membership_before_loading_messages() {
    let db = Storage::open_in_memory().unwrap();
    let conn = db.lock().unwrap();
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {MEMBERS}"))
        .unwrap();
    let plan = stmt
        .query_map(params!["user:42", "target:room:7", 1, 5, 3, 2], |row| {
            row.get::<_, String>(3)
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n");
    assert!(plan.contains("thread_members"), "{plan}");
    assert!(plan.contains("SEARCH m "), "{plan}");
}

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
        self.check_message_page(&scope.target, scope.root, replies, None)
    }

    /// Send IDs are unknown before dispatch. Check each disclosed row against the
    /// original withdrawal boundary, not a fresh grant at receipt time.
    pub fn check_send_page(
        &self,
        proof: &MessageCacheFence,
        origin: &DialogCacheFence,
        rows: &[(i64, i64, Option<i64>)],
    ) -> Result<(), StorageError> {
        let Some(&(first, _, _)) = rows.first() else {
            return Err(StorageError::CacheScopeChanged);
        };
        if origin.snapshot.principal != proof.principal
            || origin.snapshot.database_id != proof.database_id
            || origin.incarnation != proof.incarnation
            || !matches!(origin.message_admission, MessageAdmission::Live { .. })
        {
            return Err(StorageError::CacheScopeChanged);
        }
        self.check_message_page(proof, first, rows, Some(origin.snapshot.revision))
    }

    fn check_message_page(
        &self,
        proof: &MessageCacheFence,
        anchor: i64,
        rows: &[(i64, i64, Option<i64>)],
        send_boundary: Option<i64>,
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let p = &proof.principal;
        let target = &proof.target_key;
        let now = thread_scope(&tx, p, target, anchor)?;
        if !proof.valid
            || now.database_id != proof.database_id
            || now.incarnation != proof.incarnation
            || now.generation != proof.generation
            // Arming an unrelated removal can create the target's first epoch.
            // Sends have exact per-body withdrawal stamps; thread reads do not.
            || (send_boundary.is_none() && now.read_epoch != proof.read_epoch)
            || rows.len() > 100
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut blocked = tx.prepare(
            "SELECT EXISTS(SELECT 1 FROM message_tombstones
                WHERE principal=?1 AND conversation_key=?2 AND message_id=?3)
             OR EXISTS(SELECT 1 FROM message_body_floors
                WHERE principal=?1 AND conversation_key=?2 AND message_id=?3 AND minimum_revision>?5)
             OR EXISTS(SELECT 1 FROM message_body_access_v1
                WHERE principal=?1 AND target=?2 AND message_id=?3 AND withdrawn_at>?6)
             OR EXISTS(SELECT 1 FROM messages WHERE principal=?1 AND conversation_key=?2
                AND message_id=?3 AND (accept_seq<>?4 OR body_revision>?5))",
        )?;
        for &(id, seq, revision) in rows {
            if blocked.query_row(
                params![p, target, id, seq, revision.unwrap_or(0), send_boundary],
                |r| r.get::<_, bool>(0),
            )? {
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
