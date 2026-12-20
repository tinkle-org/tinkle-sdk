//! Disclosures belong to a winning message, not to the message journal.
use super::*;

/// A local work scan key, not conversation order or a wire offset.
#[derive(Default, Clone)]
pub struct Position(String, i64);

/// A single pre-I/O body and its deployment-specific replacement fence.
pub struct Repair {
    scope: MessageCacheFence,
    deployment: String,
    previous: Option<i64>,
    checked: i64,
    id: i64,
    revision: i64,
    sender: i64,
    seq: i64,
    proto: Vec<u8>,
}

impl Storage {
    /// Read only in conjunction with the visible body in the same chat snapshot.
    pub fn participant_page(
        &self,
        principal: &str,
        deployment: &str,
        target: &str,
        id: i64,
        revision: i64,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        check_principal(principal)?;
        check_target_key(target)?;
        let sql = format!(
            "SELECT projection FROM participant_pages WHERE principal=?1 AND target=?2
             AND message_id=?3 AND body_revision=?4 AND deployment=?5 AND projection IS NOT NULL
             AND EXISTS({} AND m.conversation_key=?2 AND m.message_id=?3 AND m.body_revision=?4)",
            search::CANDIDATES
        );
        Ok(self
            .lock()?
            .query_row(
                &sql,
                params![principal, target, id, revision, deployment],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Scan a bounded window, grouping adjacent work for one conversation.
    /// Interrupted reads need no requeue: only a commit checks off this generation.
    pub fn participant_repairs(
        &self,
        principal: &str,
        deployment: &str,
        checked: i64,
        after: &Position,
    ) -> Result<(Vec<Repair>, Option<Position>), StorageError> {
        check_principal(principal)?;
        if deployment.is_empty() || !principal.starts_with("user:") {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let mut stmt = tx.prepare_cached(
            "SELECT m.conversation_key,m.message_id,m.body_revision,p.checked FROM messages m
             LEFT JOIN participant_pages p ON p.principal=m.principal AND p.target=m.conversation_key
                 AND p.message_id=m.message_id AND p.deployment=?2
             WHERE m.principal=?1 AND (m.conversation_key,m.message_id)>(?3,?4)
             ORDER BY m.conversation_key,m.message_id LIMIT 128",
        )?;
        let mut rows = stmt.query(params![principal, deployment, after.0, after.1])?;
        let mut select = tx.prepare_cached(&format!(
            "{} AND m.conversation_key=?2 AND m.message_id=?3 AND length(m.proto)<=2000000",
            search::CANDIDATES
        ))?;
        let mut work: Vec<Repair> = Vec::new();
        let mut next = None;
        let mut remaining = 2 * 1024 * 1024;
        while let Some(row) = rows.next()? {
            let target: String = row.get(0)?;
            let id: i64 = row.get(1)?;
            if work.first().is_some_and(|job| job.target() != target) {
                break;
            }
            let previous = row.get(3)?;
            let revision = row.get::<_, Option<i64>>(2)?.unwrap_or(0);
            if previous != Some(checked) && revision > 0 {
                let mut candidates = select.query(params![principal, target, id])?;
                if let Some(m) = candidates.next()? {
                    let size = m.get::<_, u32>(5)? as usize;
                    if size > remaining {
                        break;
                    }
                    remaining -= size;
                    work.push(Repair {
                        scope: Self::message_scope_tx(&tx, principal, &target)?,
                        deployment: deployment.into(),
                        previous,
                        checked,
                        id,
                        revision,
                        sender: m.get(2)?,
                        seq: m.get(3)?,
                        proto: m.get(4)?,
                    });
                }
            }
            next = Some(Position(target, id));
            if work.len() == 8 {
                break;
            }
        }
        Ok((work, next))
    }
}

impl Repair {
    /// Canonical conversation key captured alongside the candidate.
    pub fn target(&self) -> &str {
        &self.scope.target_key
    }
    /// Cached body to decode and authorize before dispatch.
    pub fn body(&self) -> &[u8] {
        &self.proto
    }
    /// Message, sender, acceptance position and winning body revision.
    pub fn identity(&self) -> (i64, i64, i64, i64) {
        (self.id, self.sender, self.seq, self.revision)
    }

    /// Do not follow offsets or send a queued selector after withdrawal.
    pub fn check(&self, db: &Storage) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_scope(&tx)?;
        let sql = format!(
            "SELECT EXISTS({} AND m.conversation_key=?2 AND m.message_id=?3
             AND m.body_revision=?4 AND m.proto=?5)",
            search::CANDIDATES
        );
        let visible: bool = tx.query_row(
            &sql,
            params![
                self.scope.principal,
                self.target(),
                self.id,
                self.revision,
                self.proto
            ],
            |r| r.get(0),
        )?;
        visible.then_some(()).ok_or(StorageError::CacheScopeChanged)
    }

    fn check_scope(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        let scope = Storage::message_scope_tx(tx, &self.scope.principal, self.target())?;
        if !scope.valid
            || scope.database_id != self.scope.database_id
            || scope.incarnation != self.scope.incarnation
            || scope.generation != self.scope.generation
            || scope.read_epoch != self.scope.read_epoch
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// Recheck authorization, body and prior projection, including changes on another connection.
    pub fn commit(
        &self,
        db: &Storage,
        projection: Option<Vec<u8>>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let principal = &self.scope.principal;
        self.check_scope(&tx)?;
        let sql = format!(
            "INSERT INTO participant_pages(principal,target,message_id,body_revision,deployment,checked,projection)
             SELECT ?1,?2,?3,?4,?5,?6,?7 WHERE EXISTS({} AND m.conversation_key=?2
               AND m.message_id=?3 AND m.body_revision=?4 AND m.proto=?8)
             AND (SELECT checked FROM participant_pages WHERE principal=?1 AND target=?2
               AND message_id=?3 AND deployment=?5) IS ?9
             ON CONFLICT(principal,target,message_id,deployment) DO UPDATE SET
             checked=excluded.checked,projection=excluded.projection,body_revision=excluded.body_revision",
            search::CANDIDATES
        );
        if tx.execute(
            &sql,
            params![
                principal,
                self.target(),
                self.id,
                self.revision,
                self.deployment,
                self.checked,
                projection,
                self.proto,
                self.previous
            ],
        )? != 1
            || !current()
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(tx.commit()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const USER: &str = "user:42";
    const KEY: &str = "target:room:7";

    fn seed(db: &Storage) {
        db.lock()
            .unwrap()
            .execute_batch(
                "INSERT INTO stream_state(principal,stream) VALUES('user:42','target:room:7');
             INSERT INTO messages(principal,conversation_key,message_id,peer_kind,peer_id,from_id,
                 body,proto,origin_stream,accept_seq,body_revision) VALUES
                 ('user:42','target:room:7',1,'room',7,42,'',X'01','target:room:7',11,1);",
            )
            .unwrap();
    }

    fn job(db: &Storage, generation: i64) -> Repair {
        db.participant_repairs(USER, "a", generation, &Position::default())
            .unwrap()
            .0
            .pop()
            .unwrap()
    }

    fn read(db: &Storage) -> Option<Vec<u8>> {
        db.participant_page(USER, "a", KEY, 1, 1).unwrap()
    }

    #[test]
    fn participants_schema12_reopens_and_fences_late_writes_and_withdrawals() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cache");
        let open = || Storage::open(file.to_str().unwrap()).unwrap();
        let db = open();
        seed(&db);
        let stale = job(&db, 1);
        job(&db, 2).commit(&db, Some(vec![7]), || true).unwrap();
        drop(db);
        let db = open();
        assert_eq!(read(&db), Some(vec![7]));
        assert!(db.participant_page(USER, "b", KEY, 1, 1).unwrap().is_none());
        assert!(db
            .participant_page("user:43", "a", KEY, 1, 1)
            .unwrap()
            .is_none());
        assert!(stale.commit(&db, None, || true).is_err());
        let proof = db.capture_dialog_scope(USER).unwrap();
        assert!(job(&db, 3).commit(&db, None, || false).is_err());
        assert_eq!(db.capture_dialog_scope(USER).unwrap(), proof);
        assert_eq!(read(&db), Some(vec![7]));
        let late = job(&db, 4);
        open()
            .lock()
            .unwrap()
            .execute("UPDATE messages SET proto=X'02'", [])
            .unwrap();
        assert_eq!(read(&db), None);
        assert!(late.commit(&db, Some(vec![8]), || true).is_err());
        job(&db, 5).commit(&db, Some(vec![9]), || true).unwrap();
        db.lock()
            .unwrap()
            .execute("UPDATE stream_state SET generation=generation+1", [])
            .unwrap();
        assert_eq!(read(&db), None);
        let late = job(&db, 6);
        db.clear_principal(USER).unwrap();
        assert!(late.commit(&db, Some(vec![10]), || true).is_err());
    }

    #[test]
    fn participants_interrupted_publication_retries_without_advancing_revision() {
        let db = Storage::open_in_memory().unwrap();
        seed(&db);
        let proof = db.capture_dialog_scope(USER).unwrap();
        db.lock()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_page AFTER INSERT ON participant_pages
             BEGIN SELECT RAISE(ABORT,'injected'); END;",
            )
            .unwrap();
        assert!(job(&db, 1).commit(&db, Some(vec![8]), || true).is_err());
        assert_eq!(db.capture_dialog_scope(USER).unwrap(), proof);
        db.lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_page")
            .unwrap();
        job(&db, 1).commit(&db, Some(vec![8]), || true).unwrap();
        assert_ne!(db.capture_dialog_scope(USER).unwrap(), proof);
        assert!(db
            .participant_repairs(USER, "a", 1, &Position::default())
            .unwrap()
            .0
            .is_empty());
        let conn = db.lock().unwrap();
        conn.execute("DELETE FROM messages", []).unwrap();
        let sql = "SELECT count(*) FROM participant_pages";
        assert_eq!(conn.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    }
}
