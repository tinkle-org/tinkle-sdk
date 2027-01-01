//! Principal-local chat revisions, dialog removals and hydration results.
use super::*;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, LazyLock, MutexGuard, Weak};
use tokio::sync::watch;

/// Connections to the same cache share invalidations, never bodies or authorization.
/// A commit during a suspended read is still visible to an independent observer.
#[derive(Default)]
pub(super) struct Signals {
    pub(super) display: watch::Sender<()>,
    pub(super) help: watch::Sender<()>,
}

impl Signals {
    pub(super) fn shared(database: String) -> Arc<Self> {
        use std::collections::HashMap;
        static OPEN: LazyLock<Mutex<HashMap<String, Weak<Signals>>>> =
            LazyLock::new(Mutex::default);
        let mut open = OPEN.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(signals) = open.get(&database).and_then(Weak::upgrade) {
            return signals;
        }
        open.retain(|_, value| value.strong_count() != 0);
        let signals = Arc::new(Self::default());
        open.insert(database, Arc::downgrade(&signals));
        signals
    }
}

/// A hint is sent after transactions drop, never from a pre-commit hook.
/// A rollback can produce a harmless extra hint; SQLite owns the revision.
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

pub(super) const LEGACY_REVISIONS: &str = "app_view_revisions";

// Both v11 and early v12 caches used the old names. Only retire our own triggers.
fn migrate_revisions(
    tx: &Transaction<'_>,
    dependencies: &[(&str, &str)],
) -> Result<(), StorageError> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS display_revisions_v1(
            principal TEXT PRIMARY KEY NOT NULL, revision INTEGER NOT NULL
            CHECK(typeof(revision)='integer' AND revision>=0));
         CREATE TABLE IF NOT EXISTS chat_revisions(
            principal TEXT PRIMARY KEY, revision INTEGER NOT NULL
            CHECK(typeof(revision)='integer' AND revision>=0));",
    )?;
    let legacy = tx.table_exists(None, LEGACY_REVISIONS)?;
    if !legacy
        && !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND name GLOB 'view_*')",
            [],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Ok(());
    }
    tx.execute_batch("DROP TRIGGER IF EXISTS view_message_order;")?;
    // A partial rename can leave even the new trigger names targeting the old table.
    let prefixes: &[&str] = if legacy { &["view", "chat"] } else { &["view"] };
    for prefix in prefixes {
        for (table, _) in dependencies {
            tx.execute_batch(&format!(
                "DROP TRIGGER IF EXISTS {prefix}_{table}_insert;
                 DROP TRIGGER IF EXISTS {prefix}_{table}_update;
                 DROP TRIGGER IF EXISTS {prefix}_{table}_delete;
                 DROP TRIGGER IF EXISTS {prefix}_{table}_moved;"
            ))?;
        }
    }
    if legacy {
        // SQLite also retargets the two custom revision writers on a clock
        // rename. Community installation recreates them later in this transaction.
        tx.execute_batch(
            "DROP TRIGGER IF EXISTS history_deletion_insert;
             DROP TRIGGER IF EXISTS history_deletion_progress;",
        )?;
        // A cache opened by both versions may have two clocks for the same principal.
        tx.execute_batch(
            "INSERT INTO chat_revisions(principal,revision)
             SELECT principal,revision FROM app_view_revisions WHERE true
             ON CONFLICT(principal) DO UPDATE SET revision=max(revision,excluded.revision);
             DROP TABLE app_view_revisions;",
        )?;
    }
    Ok(())
}

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch("CREATE TABLE IF NOT EXISTS dialog_absences(principal TEXT NOT NULL, peer_kind TEXT NOT NULL, peer_id INTEGER NOT NULL,PRIMARY KEY(principal,peer_kind,peer_id));
        CREATE TRIGGER IF NOT EXISTS no_removed_dialog_touch BEFORE INSERT ON dialogs WHEN NEW.origin_stream<>'' AND EXISTS(SELECT 1 FROM dialog_absences WHERE principal=NEW.principal AND peer_kind=NEW.peer_kind AND peer_id=NEW.peer_id) BEGIN SELECT RAISE(IGNORE); END;")?;
    // Rebuild predicates when the set of observable fields changes.
    tx.execute_batch(
        "DROP TRIGGER IF EXISTS chat_dialogs_update;
         DROP TRIGGER IF EXISTS chat_messages_update;
         DROP TRIGGER IF EXISTS chat_history_pages_update;",
    )?;
    // Compare complete projections: drafts, nullable counts, private pins, reactions and
    // poll results can change without changing the head, searchable text or edit date.
    let dependencies = [
        ("dialog_absences", "peer_kind peer_id"),
        ("dialog_coverage", "source complete"),
        ("messages", "conversation_key message_id peer_kind peer_id from_id accept_seq body_revision body proto"),
        ("message_facts", "conversation_key message_id thread_root_id sent_secs sent_nanos"),
        ("dialogs", "peer_kind peer_id top_message unread_count read_inbox_max_id read_outbox_max_id pinned read_state_pending proto origin_stream"),
        ("users", "user_id proto"),
        ("chats", "chat_id proto"),
        ("stream_state", "stream valid generation"),
        ("message_tombstones", "conversation_key message_id"),
        ("outgoing_jobs", "source job_id target_key state method revision"),
        ("cache_incarnations", "incarnation"),
        ("projection_generations", "generation"),
        ("body_read_epochs", "target epoch"),
        ("conversation_quarantine", "target"),
        ("recipient_recent_reactions_v1", "deployment revision"),
        ("recipient_reaction_items_v1", "deployment ordinal emoticon custom_emoji_id asset_version"),
        ("recipient_threads_v1", "deployment target root replies inbox outbox"),
        ("recipient_thread_unread_v1", "deployment target root kind total"),
        ("recipient_thread_unread_items_v1", "deployment target root kind message_id"),
        ("chat_unread", "deployment target kind total"),
        ("chat_unread_items", "deployment target kind message_id"),
        ("participant_pages", "deployment target message_id body_revision projection"),
        ("history_pages", "conversation_key anchor oldest newest terminal covered_oldest next_anchor complete reported_count"),
    ];
    migrate_revisions(tx, &dependencies)?;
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
            tx.execute_batch(&format!("CREATE TRIGGER IF NOT EXISTS chat_{table}_{op} AFTER {op} ON {table} {when} BEGIN
                INSERT INTO chat_revisions VALUES({owner}.principal,1) ON CONFLICT(principal) DO UPDATE SET revision=revision+1; END;"))?;
        }
        tx.execute_batch(&format!("CREATE TRIGGER IF NOT EXISTS chat_{table}_moved AFTER UPDATE OF principal ON {table} WHEN OLD.principal IS NOT NEW.principal BEGIN
                INSERT INTO chat_revisions VALUES(OLD.principal,1) ON CONFLICT(principal) DO UPDATE SET revision=revision+1; END;"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{dlg, msg};

    #[test]
    fn migration_preserves_chat_clocks_and_replaces_only_named_triggers_once() {
        for version in [11, 12] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("cache.sqlite");
            let open = || Storage::open(path.to_str().unwrap()).unwrap();
            {
                let db = open();
                let conn = db.lock().unwrap();
                conn.execute(
                    "UPDATE meta SET value=? WHERE key='schema_version'",
                    [version],
                )
                .unwrap();
                conn.execute_batch(
                    "DROP TRIGGER chat_users_insert; DROP TRIGGER chat_users_update;
                     DROP TRIGGER chat_users_delete; DROP TRIGGER chat_users_moved;
                     ALTER TABLE chat_revisions RENAME TO app_view_revisions;
                     INSERT INTO app_view_revisions VALUES('user:1',41),('user:2',17);
                     CREATE TRIGGER view_message_order AFTER UPDATE OF accept_seq ON messages
                     BEGIN UPDATE app_view_revisions SET revision=revision+1; END;
                     CREATE TRIGGER view_unrelated AFTER INSERT ON users BEGIN SELECT 1; END;",
                )
                .unwrap();
                for (op, event) in [
                    ("insert", "INSERT"),
                    ("update", "UPDATE"),
                    ("delete", "DELETE"),
                    ("moved", "UPDATE OF principal"),
                ] {
                    conn.execute_batch(&format!(
                        "CREATE TRIGGER view_users_{op} AFTER {event} ON users
                         BEGIN UPDATE app_view_revisions SET revision=revision+1; END;"
                    ))
                    .unwrap();
                }
                if version == 12 {
                    conn.execute_batch(
                        "CREATE TABLE chat_revisions(principal TEXT PRIMARY KEY, revision INTEGER NOT NULL);
                         INSERT INTO chat_revisions VALUES('user:1',40),('user:2',19);",
                    )
                    .unwrap();
                }
            }
            let other = if version == 12 { 19 } else { 17 };
            for (base, second) in [(41, other), (44, other + 2)] {
                let db = open();
                assert_eq!(db.chat_revision("user:1", 0, None).unwrap(), Some(base));
                assert_eq!(db.chat_revision("user:2", 0, None).unwrap(), Some(second));
                let conn = db.lock().unwrap();
                assert!(!conn.table_exists(None, "app_view_revisions").unwrap());
                let retained: String = conn
                    .query_row(
                        "SELECT group_concat(name) FROM sqlite_master WHERE type='trigger' AND name GLOB 'view_*'",
                        [],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(retained, "view_unrelated");
                conn.execute_batch(
                    "INSERT INTO users VALUES('user:1',1,x'01');
                     UPDATE users SET proto=x'02';
                     UPDATE users SET principal='user:2';
                     DELETE FROM users;",
                )
                .unwrap();
                drop(conn);
                assert_eq!(db.chat_revision("user:1", 0, None).unwrap(), Some(base + 3));
                assert_eq!(
                    db.chat_revision("user:2", 0, None).unwrap(),
                    Some(second + 2)
                );
            }
        }
    }

    #[test]
    fn chat_revision_checks_scope_without_reading_records() {
        let db = Storage::open_in_memory().unwrap();
        let owner = "user:1";
        assert_eq!(db.chat_revision(owner, 0, None).unwrap(), Some(0));
        db.clear_principal(owner).unwrap();
        let incarnation = db.principal_cache_incarnation(owner).unwrap();
        let seen = db.chat_revision(owner, incarnation, None).unwrap();
        assert!(seen.is_some_and(|revision| revision > 0));
        db.lock()
            .unwrap()
            .execute_batch("DROP TABLE dialogs; DROP TABLE outgoing_jobs;")
            .unwrap();
        assert_eq!(db.chat_revision(owner, incarnation, None).unwrap(), seen);
        assert_eq!(db.chat_revision(owner, incarnation, seen).unwrap(), None);
        assert!(matches!(
            db.chat_revision(owner, 0, seen),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            db.chat_revision("bad", 0, None),
            Err(StorageError::InvalidInput(_))
        ));
    }

    #[test]
    fn reopen_repairs_dialog_revision_for_origin_only_updates() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let owner = "user:1";
        let mut head = dlg(7, 10);
        {
            let db = Storage::open(path.to_str().unwrap()).unwrap();
            db.upsert_dialog(owner, &head).unwrap();
            db.lock()
                .unwrap()
                .execute_batch(
                    "DROP TRIGGER chat_dialogs_update;
                     CREATE TRIGGER chat_dialogs_update AFTER UPDATE ON dialogs
                     WHEN OLD.top_message IS NOT NEW.top_message BEGIN
                       UPDATE chat_revisions SET revision=revision+1 WHERE principal=NEW.principal;
                     END;",
                )
                .unwrap();
        }
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let read = |seen| db.chat_revision(owner, 0, seen).unwrap();
        let first = read(None).unwrap();
        let origin = || db.list_dialogs(owner, 1).unwrap().remove(0).origin_stream;
        assert_eq!(origin(), head.origin_stream);
        head.origin_stream.clear();
        db.upsert_dialog(owner, &head).unwrap();
        let next = read(Some(first)).unwrap();
        assert!(next > first);
        assert!(origin().is_empty());
        db.upsert_dialog(owner, &head).unwrap();
        assert!(read(Some(next)).is_none());
    }

    #[test]
    fn message_clocks_and_derived_keys_invalidate_only_on_change() {
        let db = Storage::open_in_memory().unwrap();
        let owner = "user:1";
        let ops = CacheOps {
            messages: vec![msg(1)],
            ..Default::default()
        };
        db.apply_journal_page_fenced(owner, "target:room:7", &ops, 1, 0)
            .unwrap();
        let read = |seen| db.chat_revision(owner, 0, seen).unwrap();
        let mut revision = read(None).unwrap();
        for sql in [
            "UPDATE messages SET body_revision=7",
            "UPDATE messages SET accept_seq=42",
            "UPDATE message_facts SET sent_secs=10,sent_nanos=0",
            "UPDATE message_facts SET thread_root_id=2",
        ] {
            db.lock().unwrap().execute(sql, []).unwrap();
            let next = read(Some(revision)).unwrap();
            assert!(next > revision);
            revision = next;
            db.lock().unwrap().execute(sql, []).unwrap();
            assert!(read(Some(revision)).is_none());
        }
    }

    #[test]
    fn dialog_queries_prefer_rooms_and_mask_retained_aliases_before_limit() {
        let db = Storage::open_in_memory().unwrap();
        let owner = "user:1";
        let mut ops = CacheOps::default();
        ops.messages.push(msg(99));
        db.apply_journal_page_fenced(owner, "target:room:7", &ops, 1, 0)
            .unwrap();
        let mut alias = dlg(7, 99);
        alias.peer_kind = "chat".into();
        db.upsert_dialog(owner, &alias).unwrap();
        let mut user = dlg(7, 1);
        user.peer_kind = "user".into();
        user.origin_stream.clear();
        db.upsert_dialog(owner, &user).unwrap();

        let room = || {
            db.local_dialog_page(owner, "", DialogFilter::Peer("room", 7), None, None, 2)
                .unwrap()
                .heads
        };
        let preview = |head: &LocalDialogHead| {
            db.local_message_candidate(
                owner,
                &head.target_key,
                head.top_message,
                local_reads::PAGE_BYTES,
            )
            .unwrap()
        };
        let selected = room();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].target_key, "target:room:7");
        assert_eq!(preview(&selected[0]).unwrap().message_id, 99);

        db.upsert_dialog(owner, &dlg(7, 20)).unwrap();
        let heads = db.local_dialog_heads(owner, 2).unwrap();
        assert!(heads.iter().map(|d| d.top_message).eq([20, 1]));
        assert!(room().iter().map(|d| d.top_message).eq([20]));
        assert!(preview(&heads[0]).is_none());

        let proof = db.capture_dialog_scope(owner).unwrap();
        db.confirm_dialog_absences(owner, &[("room".into(), 7)], &proof)
            .unwrap();
        user.peer_id = 8;
        user.top_message = 2;
        db.upsert_dialog(owner, &user).unwrap();
        let heads = db.local_dialog_heads(owner, 2).unwrap();
        // Neither head has a timestamp: break the tie by peer, not message ID.
        assert!(heads
            .iter()
            .map(|d| d.target_key.as_str())
            .eq(["target:user:7", "target:user:8"]));
        assert!(heads.iter().map(|d| d.top_message).eq([1, 2]));
        assert!(heads.iter().all(|d| preview(d).is_none()));
        assert!(room().is_empty());
        assert_eq!(preview(&selected[0]).unwrap().message_id, 99);
    }

    #[test]
    fn concurrent_handles_share_only_their_database_invalidation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("views");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let observer = open();
        let mut changes = observer.chat_wakes();
        let mut help = observer.help_wakes();
        let writer = open();
        let separate = Storage::open_in_memory().unwrap();
        separate.clear_principal("user:1").unwrap();
        assert!(!changes.has_changed().unwrap() && !help.has_changed().unwrap());
        writer.upsert_dialog("user:1", &dlg(1, 1)).unwrap();
        assert!(changes.has_changed().unwrap());
        assert!(!help.has_changed().unwrap());
        changes.borrow_and_update();
        writer.clear_principal("user:1").unwrap();
        assert!(changes.has_changed().unwrap() && help.has_changed().unwrap());
        help.borrow_and_update();
        drop(writer);
        open().forget_config("user:1", "other").unwrap();
        assert!(help.has_changed().unwrap());
    }

    #[test]
    fn last_hint_is_retained_and_outbox_is_scoped_by_principal_and_source() {
        let db = Storage::open_in_memory().unwrap();
        let owner = "user:1";
        let source = "a".repeat(64);
        let target = "target:room:7";
        let mut rx = db.chat_wakes();
        let read = |seen| db.chat_revision(owner, 0, seen).unwrap();
        let first = read(None).unwrap();
        assert!(db.list_outgoing(owner, &source).unwrap().is_empty());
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
        let next = read(Some(first)).unwrap();
        assert!(next > first);
        let jobs = db.list_outgoing(owner, &source).unwrap();
        assert!(jobs
            .iter()
            .map(|j| (j.job_id.as_str(), j.target_key.as_str()))
            .eq([("a", "target:room:8"), ("z", target)]));
        {
            let mut conn = db.lock().unwrap();
            let tx = conn.transaction().unwrap();
            tx.execute("DELETE FROM outgoing_jobs", []).unwrap();
            tx.rollback().unwrap();
        }
        assert!(
            read(Some(next)).is_none(),
            "rollback must not publish a revision"
        );
        assert_eq!(db.list_outgoing(owner, &source).unwrap(), jobs);
    }
}

pub(super) fn revision(conn: &Connection, principal: &str) -> Result<i64, StorageError> {
    Ok(conn.query_row(
        "SELECT COALESCE((SELECT revision FROM chat_revisions WHERE principal=?1),0)",
        [principal],
        |r| r.get(0),
    )?)
}

/// Include display-only revisions in delivered snapshots, not history cursors.
pub(crate) fn observation_revision(
    conn: &Connection,
    principal: &str,
) -> Result<i64, StorageError> {
    let (boosts, display): (i64, i64) = conn.query_row(
        "SELECT coalesce((SELECT revision FROM boost_policy_clock_v1 WHERE principal=?1),0),
                coalesce((SELECT revision FROM display_revisions_v1 WHERE principal=?1),0)",
        [principal],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    revision(conn, principal)?
        .checked_add(boosts)
        .and_then(|v| v.checked_add(display))
        .ok_or(StorageError::CacheScopeChanged)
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
        if updates::rooms::hidden(tx, principal, c.chat_id)? {
            continue;
        }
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
    pub fn chat_still_current(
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
    pub fn chat_wakes(&self) -> watch::Receiver<()> {
        self.signals.display.subscribe()
    }

    /// Revoke private observations only for the departing socket. Preserve
    /// bot read selectors and independently visible basic chat metadata.
    pub fn retire_community_session(
        &self,
        principal: &str,
        session: u128,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let args = params![principal, session.to_be_bytes()];
        tx.execute(
            "UPDATE bot_settings_v1 SET value=NULL,session=NULL WHERE principal=? AND session=?",
            args,
        )?;
        if tx.execute(
            "UPDATE room_state_v1 SET session=zeroblob(16),ticket=randomblob(16)
             WHERE principal=? AND session=? AND value IS NOT NULL AND session<>zeroblob(16)",
            args,
        )? > 0
        {
            tx.execute(
                "INSERT INTO display_revisions_v1 VALUES(?,1)
                 ON CONFLICT(principal) DO UPDATE SET revision=revision+1",
                [principal],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Read the public observation clock. Display changes must not invalidate
    /// a pending dialog read, a message hydration proof or a local page token.
    /// Those use `revision` directly, without the display-only component.
    pub fn chat_revision(
        &self,
        principal: &str,
        incarnation: u64,
        seen: Option<i64>,
    ) -> Result<Option<i64>, StorageError> {
        self.chat_observation(principal, incarnation, seen)
            .map(|(revision, _)| revision)
    }

    /// When the clock is unchanged, return the first pending local expiry
    /// (Unix milliseconds) in the same transaction as the clock read.
    pub fn chat_observation(
        &self,
        principal: &str,
        incarnation: u64,
        seen: Option<i64>,
    ) -> Result<(Option<i64>, Option<i64>), StorageError> {
        check_principal(principal)?;
        self.observe_boosts(principal, None, |tx| {
            if Self::cache_incarnation(tx, principal)? != incarnation {
                return Err(StorageError::CacheScopeChanged);
            }
            call_lists::expire(tx, principal)?;
            daily_tray::expire(tx, principal)?;
            billing_summary::expire(tx, principal)?;
            expire_rooms(tx, principal)?;
            let current = observation_revision(tx, principal)?;
            if seen != Some(current) {
                return Ok((Some(current), None));
            }
            let (millis, seconds): (Option<i64>, Option<i64>) = tx.query_row(
                "SELECT
                     (SELECT min(expires) FROM (
                      SELECT min(expires) AS expires FROM call_active_v1 WHERE principal=?1
                      UNION ALL SELECT min(expires) FROM group_directory_v1 WHERE principal=?1 AND body IS NOT NULL
                      UNION ALL SELECT min(expires) FROM room_state_v1 WHERE principal=?1 AND value IS NOT NULL
                      UNION ALL SELECT min(expires) FROM daily_badges_v1 WHERE principal=?1)),
                     (SELECT min(expires) FROM (
                      SELECT min(expires) AS expires FROM billing_summary_v1 WHERE principal=?1
                      UNION ALL SELECT min(expires) FROM boost_inventory_v1 WHERE principal=?1 AND visible=1
                      UNION ALL SELECT min(expires) FROM boost_status_v1 WHERE principal=?1 AND lease IS NOT NULL
                      UNION ALL SELECT min(expires) FROM boost_contributors_v1 WHERE principal=?1 AND lease IS NOT NULL))",
                [principal],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            Ok((None, millis.into_iter().chain(seconds.map(|s| s.saturating_mul(1000))).min()))
        })
    }
}

// Room list and role expiry is independent of subscriptions and the network.
fn expire_rooms(tx: &Transaction<'_>, principal: &str) -> Result<(), StorageError> {
    let now = room_state::now()?;
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_state_v1 WHERE principal=? AND value IS NOT NULL AND expires<=?)",
        (principal, now), |r| r.get::<_, bool>(0),
    )? {
        // Clearing a populated value advances the display clock in room_state_change.
        tx.execute(
            "UPDATE room_state_v1 SET value=NULL,due=0,ticket=randomblob(16)
             WHERE principal=? AND value IS NOT NULL AND expires<=?",
            (principal, now),
        )?;
    }
    Ok(())
}
