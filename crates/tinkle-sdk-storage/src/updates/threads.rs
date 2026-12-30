//! Thread recovery uses the recipient transaction, never a separate history cursor.
use super::*;

mod work;
pub(super) use work::Stage;
pub use work::{ThreadAdvance, ThreadCipher, ThreadWork};

/// Full authorized bodies, plus the independently reported thread summary.
pub struct ThreadRefresh {
    pub target: String,
    pub root: i64,
    pub count: i32,
    pub inbox: Option<i64>,
    pub outbox: Option<i64>,
    /// Complete lists in descending acceptance order. None leaves that list alone.
    pub mentions: Option<Vec<i64>>,
    pub reactions: Option<Vec<i64>>,
    pub expected: usize,
    pub project: fn(&str, i64, &[u8]) -> Result<CacheOps, StorageError>,
}

// A summary cannot outlive the root or any reply that anchors a read marker.
pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS recipient_threads_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    root INTEGER NOT NULL CHECK(root>0), replies INTEGER NOT NULL CHECK(replies>=0),
    inbox INTEGER CHECK(inbox>=0), outbox INTEGER CHECK(outbox>=0),
    PRIMARY KEY(principal,deployment,target,root));
    CREATE TABLE IF NOT EXISTS recipient_thread_unread_v1(
        principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL, root INTEGER NOT NULL,
        kind TEXT NOT NULL CHECK(kind IN ('mentions','reactions')),
        total INTEGER NOT NULL CHECK(total BETWEEN 0 AND 8192),
        PRIMARY KEY(principal,deployment,target,root,kind),
        FOREIGN KEY(principal,deployment,target,root) REFERENCES recipient_threads_v1 ON DELETE CASCADE);
    CREATE TABLE IF NOT EXISTS recipient_thread_unread_items_v1(
        principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL, root INTEGER NOT NULL,
        kind TEXT NOT NULL, message_id INTEGER NOT NULL CHECK(message_id>0 AND message_id<>root),
        PRIMARY KEY(principal,deployment,target,root,kind,message_id),
        FOREIGN KEY(principal,deployment,target,root,kind) REFERENCES recipient_thread_unread_v1 ON DELETE CASCADE);
    CREATE INDEX IF NOT EXISTS thread_unread_member ON recipient_thread_unread_items_v1(principal,target,message_id);
    CREATE TRIGGER IF NOT EXISTS thread_unread_eviction AFTER DELETE ON messages BEGIN
        DELETE FROM recipient_thread_unread_v1 WHERE (principal,deployment,target,root,kind) IN (
            SELECT principal,deployment,target,root,kind FROM recipient_thread_unread_items_v1
            WHERE principal=OLD.principal AND target=OLD.conversation_key AND message_id=OLD.message_id);
    END;
    CREATE TRIGGER IF NOT EXISTS recipient_thread_eviction AFTER DELETE ON messages BEGIN
        DELETE FROM recipient_threads_v1 WHERE principal=OLD.principal AND target=OLD.conversation_key
            AND (root=OLD.message_id OR inbox=OLD.message_id OR outbox=OLD.message_id);
    END;
    CREATE TABLE IF NOT EXISTS recipient_thread_work(
        id INTEGER PRIMARY KEY AUTOINCREMENT, principal TEXT NOT NULL UNIQUE,
        deployment TEXT NOT NULL, revision INTEGER NOT NULL, page BLOB NOT NULL,
        database_id TEXT NOT NULL, incarnation INTEGER NOT NULL,
        projection INTEGER NOT NULL, search_revision INTEGER NOT NULL,
        step INTEGER NOT NULL DEFAULT 0, cursor BLOB NOT NULL DEFAULT X'' CHECK(length(cursor)<=1048576),
        FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
    CREATE TABLE IF NOT EXISTS recipient_thread_batches(
        work INTEGER NOT NULL REFERENCES recipient_thread_work ON DELETE CASCADE,
        target TEXT NOT NULL, root INTEGER NOT NULL, step INTEGER NOT NULL,
        bodies BLOB NOT NULL CHECK(length(bodies) BETWEEN 1 AND 2097152),
        PRIMARY KEY(work,target,root,step));
    CREATE TABLE IF NOT EXISTS recipient_thread_scopes(
        work INTEGER NOT NULL REFERENCES recipient_thread_work ON DELETE CASCADE,
        target TEXT NOT NULL, PRIMARY KEY(work,target));
    -- Retire old unsealed scratch, including cursors with no exact bodies yet.
    DELETE FROM recipient_thread_work WHERE step>0 AND NOT EXISTS(
        SELECT 1 FROM recipient_thread_scopes WHERE work=recipient_thread_work.id);
    CREATE TRIGGER IF NOT EXISTS retire_withdrawn_thread_work AFTER INSERT ON conversation_quarantine BEGIN
        DELETE FROM recipient_thread_work WHERE principal=NEW.principal AND EXISTS(
            SELECT 1 FROM recipient_thread_scopes WHERE work=recipient_thread_work.id AND target=NEW.target);
    END;
    CREATE TRIGGER IF NOT EXISTS retire_thread_work AFTER UPDATE OF revision ON recipient_updates_v1 BEGIN
        DELETE FROM recipient_thread_work WHERE principal=OLD.principal AND deployment=OLD.deployment;
    END;";

impl Position {
    /// A denied recipient read invalidates this thread's private snapshot, not
    /// its messages or the page position. Never resume its partial discovery.
    #[doc(hidden)]
    pub fn deny_thread_read(
        self,
        db: &Storage,
        target: &str,
        root: i64,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let stage = self
            .thread_stage
            .as_ref()
            .ok_or(StorageError::CacheScopeChanged)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let p = &self.pass.principal;
        if Storage::dialog_scope_tx(&tx, p)? != self.proof
            || tx.execute(
                "DELETE FROM recipient_thread_work WHERE id=? AND step=? AND principal=?
                 AND deployment=? AND revision=? AND EXISTS(
                    SELECT 1 FROM recipient_thread_scopes WHERE work=recipient_thread_work.id AND target=?)",
                params![stage.id, stage.step, p, self.deployment, self.revision, target],
            )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute(
            "DELETE FROM recipient_threads_v1 WHERE principal=? AND deployment=? AND target=? AND root=?",
            params![p, self.deployment, target, root],
        )?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    fn withhold_thread(
        &mut self,
        tx: &Transaction<'_>,
        target: &str,
        root: i64,
        ids: &[(i64, i64)],
    ) -> Result<(), StorageError> {
        let p = &self.pass.principal;
        // A listed selector might actually be cached under another root. It must
        // not authorize invalidating an unrelated message, even on a root miss.
        let mut conflict = tx.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM messages LEFT JOIN message_facts USING(principal,conversation_key,message_id)
             WHERE principal=? AND conversation_key=? AND message_id=? AND thread_root_id IS NOT ?)",
        )?;
        for &(id, _) in ids {
            if conflict.query_row(params![p, target, id, (id != root).then_some(root)], |r| {
                r.get::<_, bool>(0)
            })? {
                return Err(StorageError::CacheScopeChanged);
            }
        }
        for chunk in ids.chunks(100) {
            let scope = Storage::message_scope_tx(tx, p, target)?;
            let ops = CacheOps {
                body_invalidations: chunk
                    .iter()
                    .map(|&(id, rev)| (target.to_owned(), id, rev))
                    .collect(),
                ..Default::default()
            };
            Storage::apply_page_tx(
                tx,
                p,
                target,
                &ops,
                scope.generation,
                CacheWrite::Update(&scope),
            )?;
        }
        tx.execute(
            "DELETE FROM recipient_threads_v1 WHERE principal=? AND deployment=? AND target=? AND root=?",
            params![p, self.deployment, target, root],
        )?;
        self.proof = Storage::dialog_scope_tx(tx, p)?;
        Ok(())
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
    let p = &position.pass.principal;
    let stage = position
        .thread_stage
        .as_ref()
        .ok_or(StorageError::CacheScopeChanged)?;
    let (work, step) = (stage.id, stage.step);
    if !tx.query_row("SELECT EXISTS(SELECT 1 FROM recipient_thread_work WHERE id=? AND step=? AND principal=? AND deployment=? AND revision=?)",
        params![work,step,p,position.deployment,position.revision], |r| r.get::<_,bool>(0))? {
        return Err(StorageError::CacheScopeChanged);
    }
    let mut batches = tx.prepare("SELECT bodies,step FROM recipient_thread_batches WHERE work=? AND target=? AND root=? ORDER BY step")?;
    let mut selected = std::collections::HashSet::new();
    for thread in threads {
        let target = &thread.target;
        let mut ids = std::collections::HashMap::new();
        let mut rows = batches.query(params![work, target, thread.root])?;
        while let Some(row) = rows.next()? {
            let aad = stage.binding(row.get(1)?, target, thread.root);
            let bodies = stage.cipher.open(&aad, row.get(0)?)?;
            let ops = (thread.project)(target, thread.root, &bodies)?;
            for m in &ops.messages {
                let seq = m.accept_seq.ok_or(StorageError::CacheScopeChanged)?;
                if seq <= 0 || !selected.insert((target, m.message_id)) || selected.len() > 8192 {
                    return Err(StorageError::CacheScopeChanged);
                }
                ids.insert(m.message_id, seq);
            }
            commit_bodies(tx, p, target, thread.root, &ops)?;
        }
        if ids.len() != thread.expected
            || !ids.contains_key(&thread.root)
            || ids.len() - 1
                > usize::try_from(thread.count).map_err(|_| StorageError::CacheScopeChanged)?
            || [thread.inbox, thread.outbox]
                .into_iter()
                .flatten()
                .any(|id| id < 0 || id == thread.root || id > 0 && !ids.contains_key(&id))
            || thread.outbox.is_some() && !target.starts_with("target:user:")
        {
            return Err(StorageError::CacheScopeChanged);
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
        for (kind, list) in [
            ("mentions", &thread.mentions),
            ("reactions", &thread.reactions),
        ] {
            if let Some(list) = list {
                let mut last = None;
                for id in list {
                    let seq = ids.get(id).ok_or(StorageError::CacheScopeChanged)?;
                    if *id == thread.root || last.is_some_and(|prev| seq >= prev) {
                        return Err(StorageError::CacheScopeChanged);
                    }
                    last = Some(seq);
                }
                replace_unread(tx, position, thread, kind, list)?;
            }
        }
    }
    Ok(())
}

// Membership is a set; order comes from the exact messages' stable acceptance positions.
fn replace_unread(
    tx: &Transaction<'_>,
    position: &Position,
    thread: &ThreadRefresh,
    kind: &str,
    list: &[i64],
) -> Result<(), StorageError> {
    let p = &position.pass.principal;
    let deployment = &position.deployment;
    let target = &thread.target;
    let root = thread.root;
    let scope = params![p, deployment, target, root, kind];
    let mut existing = tx.prepare_cached(
        "SELECT message_id FROM recipient_thread_unread_items_v1
         WHERE principal=? AND deployment=? AND target=? AND root=? AND kind=? LIMIT 8193",
    )?;
    let mut old = existing
        .query_map(scope, |row| row.get::<_, i64>(0))?
        .collect::<Result<std::collections::HashSet<_>, _>>()?;
    if old.len() > 8192 {
        return Err(StorageError::CacheScopeChanged);
    }
    tx.execute(
        "INSERT INTO recipient_thread_unread_v1 VALUES(?,?,?,?,?,?)
         ON CONFLICT(principal,deployment,target,root,kind) DO UPDATE SET total=excluded.total",
        params![p, deployment, target, root, kind, list.len() as i64],
    )?;
    let mut insert =
        tx.prepare_cached("INSERT INTO recipient_thread_unread_items_v1 VALUES(?,?,?,?,?,?)")?;
    for id in list {
        if !old.remove(id) {
            insert.execute(params![p, deployment, target, root, kind, id])?;
        }
    }
    let mut delete = tx.prepare_cached(
        "DELETE FROM recipient_thread_unread_items_v1
         WHERE principal=? AND deployment=? AND target=? AND root=? AND kind=? AND message_id=?",
    )?;
    for id in old {
        delete.execute(params![p, deployment, target, root, kind, id])?;
    }
    Ok(())
}

fn commit_bodies(
    tx: &Transaction<'_>,
    p: &str,
    target: &str,
    root: i64,
    ops: &CacheOps,
) -> Result<(), StorageError> {
    if !(1..=100).contains(&ops.messages.len())
        || ops.message_body_revisions.len() != ops.messages.len()
        || !ops.dialogs.is_empty()
        || !ops.chats.is_empty()
        || !ops.users.is_empty()
        || !ops.entity_files.is_empty()
        || !ops.replace_entity_files.is_empty()
        || !ops.read_state_scopes.is_empty()
        || !ops.remove_messages.is_empty()
        || !ops.body_invalidations.is_empty()
    {
        return Err(StorageError::CacheScopeChanged);
    }
    let scope = Storage::message_scope_tx(tx, p, target)?;
    // An ID discovered on a later page may already belong to a different root.
    // Check before applying even a strictly newer revision.
    let mut conflict = tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM messages m LEFT JOIN message_facts USING(principal,conversation_key,message_id)
         WHERE principal=? AND conversation_key=? AND message_id=? AND
         (from_id IS NOT ? OR accept_seq IS NOT ? OR thread_root_id IS NOT ?))")?;
    for m in &ops.messages {
        if conflict.query_row(
            params![
                p,
                target,
                m.message_id,
                m.from_id,
                m.accept_seq,
                (m.message_id != root).then_some(root)
            ],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(StorageError::CacheScopeChanged);
        }
    }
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
    // Equal revisions cannot replace a different winner. In particular, shared pinned
    // and nullable personal_pin must be the exact caller-relative disclosure.
    let mut check = tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM messages JOIN message_facts USING(principal,conversation_key,message_id)
          WHERE principal=?1 AND conversation_key=?2 AND message_id=?3 AND from_id=?4
          AND accept_seq=?5 AND body_revision=?6 AND thread_root_id IS ?7 AND proto=?8)
          AND NOT EXISTS(SELECT 1 FROM messages WHERE principal=?1 AND conversation_key=?2
          AND message_id>0 AND message_id<>?3 AND accept_seq>0 AND accept_seq=?5)",
    )?;
    for m in &ops.messages {
        let (_, revision) = ops
            .message_body_revisions
            .iter()
            .find(|(id, _)| *id == m.message_id)
            .ok_or(StorageError::CacheScopeChanged)?;
        let parent = (m.message_id != root).then_some(root);
        if !check.query_row(
            params![
                p,
                target,
                m.message_id,
                m.from_id,
                m.accept_seq,
                revision,
                parent,
                m.proto
            ],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(StorageError::CacheScopeChanged);
        }
    }
    Ok(())
}
