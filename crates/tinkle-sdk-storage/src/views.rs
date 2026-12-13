//! Principal-local, transactional revision and bounded replacement windows.
use super::*;
use std::ops::{Deref, DerefMut};
use std::sync::MutexGuard;
use tokio::sync::watch;

/// A hint is sent after transactions drop, never from a pre-commit hook. A rollback can
/// produce a harmless extra hint. Separate connections discover changes by durable revision.
pub(super) struct ConnectionGuard<'a> {
    conn: MutexGuard<'a, Connection>,
    start: u64,
    wake: &'a watch::Sender<()>,
}
impl<'a> ConnectionGuard<'a> {
    pub(super) fn new(conn: MutexGuard<'a, Connection>, wake: &'a watch::Sender<()>) -> Self {
        Self {
            start: conn.total_changes(),
            conn,
            wake,
        }
    }
}
impl Deref for ConnectionGuard<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.conn
    }
}
impl DerefMut for ConnectionGuard<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }
}
impl Drop for ConnectionGuard<'_> {
    fn drop(&mut self) {
        if self.conn.total_changes() != self.start {
            self.wake.send_replace(());
        }
    }
}

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch("CREATE TABLE IF NOT EXISTS dialog_absences(principal TEXT NOT NULL, peer_kind TEXT NOT NULL, peer_id INTEGER NOT NULL,PRIMARY KEY(principal,peer_kind,peer_id));
        CREATE TRIGGER IF NOT EXISTS no_removed_dialog_touch BEFORE INSERT ON dialogs WHEN NEW.origin_stream<>'' AND EXISTS(SELECT 1 FROM dialog_absences WHERE principal=NEW.principal AND peer_kind=NEW.peer_kind AND peer_id=NEW.peer_id) BEGIN SELECT RAISE(IGNORE); END;")?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS app_view_revisions(principal TEXT PRIMARY KEY, revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0));")?;
    // The physical read dependencies, including rows which hide otherwise retained content.
    let dependencies = [
        ("dialog_absences", "peer_kind peer_id"),
        ("messages", "conversation_key message_id peer_kind peer_id from_id body proto"),
        // Also install on databases that already have the original message-body triggers.
        ("dialogs", "peer_kind peer_id top_message unread_count read_inbox_max_id read_outbox_max_id pinned read_state_pending proto"),
        ("users", "user_id proto"),
        ("chats", "chat_id proto"),
        ("stream_state", "stream valid generation"),
        ("message_tombstones", "conversation_key message_id"),
        ("outgoing_jobs", "source job_id target_key state method revision"),
        ("cache_incarnations", "incarnation"),
        ("projection_generations", "generation"),
        ("body_read_epochs", "target epoch"),
        ("conversation_quarantine", "target"),
    ];
    tx.execute_batch("CREATE TRIGGER IF NOT EXISTS view_message_order AFTER UPDATE OF accept_seq ON messages WHEN OLD.accept_seq IS NOT NEW.accept_seq BEGIN INSERT INTO app_view_revisions VALUES(NEW.principal,1) ON CONFLICT(principal) DO UPDATE SET revision=revision+1; END;")?;
    for (table, columns) in dependencies {
        let changed = columns
            .split_whitespace()
            .chain(["principal"])
            .map(|c| format!("OLD.{c} IS NOT NEW.{c}"))
            .collect::<Vec<_>>()
            .join(" OR ");
        for (op, owner, when) in [
            ("insert", "NEW", String::new()),
            ("update", "NEW", format!("WHEN {changed}")),
            ("delete", "OLD", String::new()),
        ] {
            tx.execute_batch(&format!("CREATE TRIGGER IF NOT EXISTS view_{table}_{op} AFTER {op} ON {table} {when} BEGIN
                INSERT INTO app_view_revisions VALUES({owner}.principal,1) ON CONFLICT(principal) DO UPDATE SET revision=revision+1; END;"))?;
        }
        tx.execute_batch(&format!("CREATE TRIGGER IF NOT EXISTS view_{table}_moved AFTER UPDATE OF principal ON {table} WHEN OLD.principal IS NOT NEW.principal BEGIN
                INSERT INTO app_view_revisions VALUES(OLD.principal,1) ON CONFLICT(principal) DO UPDATE SET revision=revision+1; END;"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_hint_after_snapshot_is_retained_and_outbox_is_filtered_before_limit() {
        let db = Storage::open_in_memory().unwrap();
        let owner = "user:1";
        let source = "a".repeat(64);
        let target = "target:room:7";
        let spec = WindowSpec {
            before_seq: None,
            target: Some(target.into()),
            limit: 1,
            before: None,
        };
        let mut rx = db.view_wakes();
        let read = |seen| db.view_window(owner, &source, 0, &spec, seen).unwrap();
        let first = read(None).unwrap();
        rx.borrow_and_update();
        let job = OutgoingJob {
            job_id: "z".into(),
            source: source.clone(),
            target_key: target.into(),
            method: "/tinkle.v1.MessagesService/SendMessage".into(),
            payload: vec![1],
            state: OutgoingState::Prepared,
            response: vec![],
            last_outcome: None,
            revision: 0,
            cache_generation: 0,
            cache_incarnation: 0,
        };
        for (p, s, t) in [
            ("user:2", source.clone(), target),
            (owner, "b".repeat(64), target),
            (owner, source.clone(), "target:room:8"),
        ] {
            db.insert_outgoing(
                p,
                &OutgoingJob {
                    job_id: "a".into(),
                    source: s,
                    target_key: t.into(),
                    ..job.clone()
                },
            )
            .unwrap();
        }
        db.insert_outgoing(owner, &job).unwrap();
        // Nothing was waiting while these writes landed. There is only one retained hint.
        assert!(rx.has_changed().unwrap());
        rx.borrow_and_update();
        assert!(!rx.has_changed().unwrap());
        let next = read(Some(first.revision)).unwrap();
        assert_eq!(next.outbox.len(), 1);
        assert_eq!(next.outbox[0].job_id, "z");
        {
            let mut conn = db.lock().unwrap();
            let tx = conn.transaction().unwrap();
            tx.execute("DELETE FROM outgoing_jobs", []).unwrap();
            tx.rollback().unwrap();
        }
        assert!(
            read(Some(next.revision)).is_none(),
            "rollback must not publish a revision"
        );
    }
}

pub(super) fn revision(conn: &Connection, principal: &str) -> Result<i64, StorageError> {
    Ok(conn.query_row(
        "SELECT COALESCE((SELECT revision FROM app_view_revisions WHERE principal=?1),0)",
        [principal],
        |r| r.get(0),
    )?)
}

/// A single SQLite read snapshot. For dialogs `bodies` contains only visible head bodies.
pub struct Window {
    pub users: Vec<Vec<u8>>,
    pub chats: Vec<Vec<u8>>,
    pub revision: i64,
    pub dialogs: Vec<DialogRow>,
    pub bodies: Vec<(String, Vec<u8>)>,
    pub outbox: Vec<OutgoingJobSummary>,
}

/// One bounded page, anchored locally by an exclusive message id for older history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowSpec {
    pub target: Option<String>,
    pub before: Option<i64>,
    pub before_seq: Option<i64>,
    pub limit: u32,
}

/// Protobufs selected from the same transaction that arbitrated the fetched rows.
#[derive(Default)]
pub struct Hydrated {
    /// Revision of the stored winners, absent only for an empty, skipped ingest.
    pub revision: Option<i64>,
    pub messages: Vec<Vec<u8>>,
    pub users: Vec<Vec<u8>>,
    pub chats: Vec<Vec<u8>>,
}

pub(super) fn winners(
    tx: &Transaction<'_>,
    principal: &str,
    bodies: &[(String, i64)],
    ops: &CacheOps,
) -> Result<Hydrated, StorageError> {
    let mut result = Hydrated::default();
    let mut seen = std::collections::HashSet::new();
    let mut msg=tx.prepare("SELECT m.proto FROM messages m JOIN stream_state s ON s.principal=m.principal AND s.stream=m.conversation_key AND s.valid=1 WHERE m.principal=?1 AND m.conversation_key=?2 AND m.message_id=?3 AND NOT EXISTS(SELECT 1 FROM message_tombstones WHERE principal=?1 AND conversation_key=?2 AND message_id=?3)")?;
    for (t, id) in bodies {
        if seen.insert((t, id)) {
            if let Some(p) = msg
                .query_row(params![principal, t, id], |r| r.get(0))
                .optional()?
            {
                result.messages.push(p);
            }
        }
    }
    for u in &ops.users {
        result.users.push(tx.query_row(
            "SELECT proto FROM users WHERE principal=? AND user_id=?",
            params![principal, u.user_id],
            |r| r.get(0),
        )?);
    }
    for c in &ops.chats {
        result.chats.push(tx.query_row(
            "SELECT proto FROM chats WHERE principal=? AND chat_id=?",
            params![principal, c.chat_id],
            |r| r.get(0),
        )?);
    }
    result.revision = Some(revision(tx, principal)?);
    Ok(result)
}

impl Storage {
    /// Only explicitly removal-hinted peers absent from the subsequent *complete* scan.
    /// Fence concurrent cache writes (including a recreation); history and journals survive.
    pub fn confirm_dialog_absences(
        &self,
        principal: &str,
        peers: &[(String, i64)],
        proof: &DialogCacheFence,
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if proof.snapshot != Self::search_snapshot(&tx, principal)?
            || proof.revision != revision(&tx, principal)?
            || proof.incarnation != Self::cache_incarnation(&tx, principal)?
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Self::hide_dialogs(&tx, principal, peers)?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn hide_dialogs(
        tx: &Transaction<'_>,
        principal: &str,
        peers: &[(String, i64)],
    ) -> Result<(), StorageError> {
        for (kind, id) in peers {
            check_target_key(&format!("target:{kind}:{id}"))?;
            tx.execute(
                "INSERT OR IGNORE INTO dialog_absences VALUES(?,?,?)",
                params![principal, kind, id],
            )?;
            tx.execute(
                "DELETE FROM dialogs WHERE principal=? AND peer_kind=? AND peer_id=?",
                params![principal, kind, id],
            )?;
        }
        Ok(())
    }
    /// Recheck the original read at publication, including revocation from a second connection.
    pub fn view_still_current(
        &self,
        principal: &str,
        incarnation: u64,
        expected: Option<i64>,
    ) -> Result<bool, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(expected.is_none() || expected == Some(revision(&tx, principal)?))
    }
    /// Hydrate history without returning a rejected incoming body merely because its ID survived.
    pub fn history_hydration(
        &self,
        principal: &str,
        target: &str,
        ops: &CacheOps,
        fence: &MessageCacheFence,
    ) -> Result<Hydrated, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        Self::apply_page_tx(
            &tx,
            principal,
            target,
            ops,
            fence.generation,
            CacheWrite::Snapshot(fence),
        )?;
        let keys = ops
            .messages
            .iter()
            .map(|m| (target.to_owned(), m.message_id))
            .collect::<Vec<_>>();
        let result = winners(&tx, principal, &keys, ops)?;
        tx.commit()?;
        Ok(result)
    }
    /// Subscribe before reading. Hints are coalesced and contain no account data.
    pub fn view_wakes(&self) -> watch::Receiver<()> {
        self.wake.subscribe()
    }

    /// Revision and incarnation are checked even on empty or unchanged windows.
    pub fn view_window(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        spec: &WindowSpec,
        seen: Option<i64>,
    ) -> Result<Option<Window>, StorageError> {
        self.view_page(principal, source, incarnation, spec, seen, None)
    }

    pub fn view_page(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        spec: &WindowSpec,
        seen: Option<i64>,
        peers: Option<&[(String, i64)]>,
    ) -> Result<Option<Window>, StorageError> {
        check_principal(principal)?;
        if !(1..=if spec.target.is_some() { 200 } else { 100 }).contains(&spec.limit) {
            return Err(StorageError::InvalidInput("view limit out of range".into()));
        }
        if let Some(t) = &spec.target {
            check_target_key(t)?;
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        let revision = revision(&tx, principal)?;
        if seen == Some(revision) {
            return Ok(None);
        }
        let mut dialogs = Vec::new();
        let mut bodies = Vec::new();
        let mut users = std::collections::BTreeSet::new();
        let mut chats = std::collections::BTreeSet::new();
        if let Some(target) = &spec.target {
            let mut stmt=tx.prepare("SELECT m.from_id,m.proto FROM messages m JOIN stream_state s ON s.principal=m.principal AND s.stream=m.conversation_key AND s.valid=1
                WHERE m.principal=?1 AND m.conversation_key=?2 AND NOT EXISTS(SELECT 1 FROM message_tombstones t WHERE t.principal=?1 AND t.conversation_key=?2 AND t.message_id=m.message_id)
                AND (?3 IS NULL OR (coalesce(m.accept_seq,0),m.message_id)<(?4,?3)) ORDER BY coalesce(m.accept_seq,0) DESC,m.message_id DESC LIMIT ?5")?;
            let rows = stmt.query_map(
                params![
                    principal,
                    target,
                    spec.before,
                    spec.before_seq.unwrap_or(0),
                    spec.limit
                ],
                |r| Ok((r.get::<_, i64>(0)?, r.get(1)?)),
            )?;
            for row in rows {
                let (sender, proto) = row?;
                users.insert(sender);
                bodies.push((target.clone(), proto));
            }
            bodies.reverse();
        } else {
            dialogs = if let Some(peers) = peers {
                if peers.len() > spec.limit as usize {
                    return Err(StorageError::InvalidInput("oversize dialog page".into()));
                }
                let mut result = Vec::new();
                for (kind, id) in peers {
                    result.extend(Self::selected_dialog_rows(
                        &tx,
                        principal,
                        1,
                        Some(kind),
                        Some(*id),
                    )?);
                }
                result
            } else {
                Self::dialog_rows(&tx, principal, spec.limit)?
            };
            for d in &dialogs {
                let target = Self::dialog_target(d)?;
                if d.peer_kind == "user" {
                    users.insert(d.peer_id);
                } else {
                    chats.insert(d.peer_id);
                }
                let proto=tx.query_row("SELECT m.from_id,m.proto FROM messages m JOIN stream_state s ON s.principal=m.principal AND s.stream=m.conversation_key AND s.valid=1 WHERE m.principal=? AND m.conversation_key=? AND m.message_id=?",params![principal,target,d.top_message],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((sender, p)) = proto {
                    users.insert(sender);
                    bodies.push((target, p));
                }
            }
        }
        let outbox = Self::outbox_rows(&tx, principal, source, spec.target.as_deref(), spec.limit)?;
        Ok(Some(Window {
            users: entities(
                &tx,
                "SELECT proto FROM users WHERE principal=? AND user_id=?",
                principal,
                users,
            )?,
            chats: entities(
                &tx,
                "SELECT proto FROM chats WHERE principal=? AND chat_id=?",
                principal,
                chats,
            )?,
            revision,
            dialogs,
            bodies,
            outbox,
        }))
    }
}

fn entities(
    tx: &Transaction<'_>,
    sql: &str,
    principal: &str,
    ids: std::collections::BTreeSet<i64>,
) -> Result<Vec<Vec<u8>>, StorageError> {
    let mut stmt = tx.prepare(sql)?;
    let mut rows = Vec::new();
    for id in ids {
        if let Some(proto) = stmt
            .query_row(params![principal, id], |r| r.get(0))
            .optional()?
        {
            rows.push(proto);
        }
    }
    Ok(rows)
}
