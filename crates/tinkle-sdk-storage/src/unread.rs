//! Installation-local read repair. A job authorizes a reread, never a mutation.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Markers,
    Mentions,
    Reactions,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Markers => "markers",
            Self::Mentions => "mentions",
            Self::Reactions => "reactions",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Request {
    pub target: String,
    pub root: Option<i64>,
    pub kind: Kind,
}

impl Request {
    fn validate(&self) -> Result<(), StorageError> {
        check_target_key(&self.target)?;
        if self.root.is_some_and(|r| r <= 0) {
            return Err(StorageError::InvalidInput("invalid unread root".into()));
        }
        Ok(())
    }

    // Both scopes use the same key shape. Thread membership also depends on the
    // existing root and summary foreign key, including for empty lists.
    fn tables(&self) -> (&'static str, &'static str, &'static str) {
        if self.root.is_some() {
            (
                "recipient_thread_unread_v1",
                "recipient_thread_unread_items_v1",
                "root",
            )
        } else {
            ("chat_unread", "chat_unread_items", "0")
        }
    }
}

pub(crate) fn enqueue(
    tx: &Transaction<'_>,
    p: &str,
    deployment: &str,
    requests: &[Request],
) -> Result<(), StorageError> {
    enqueue_requests(tx, p, deployment, requests, false)
}

fn enqueue_requests(
    tx: &Transaction<'_>,
    p: &str,
    deployment: &str,
    requests: &[Request],
    live: bool,
) -> Result<(), StorageError> {
    if requests.is_empty() {
        return Ok(());
    }
    check_account_principal(p)?;
    if !valid_account_scope_key(deployment) || requests.len() > 256 {
        return Err(StorageError::InvalidInput("invalid unread demand".into()));
    }
    for request in requests {
        request.validate()?;
        // An unscoped live invalidation refreshes counts via GetDialogs. Only
        // revalidate membership if we maintain that list or have a scan in flight.
        // Scoped notifications, command results and recipient pages name actual work.
        let maintain = live && request.root.is_none() && request.kind != Kind::Markers;
        tx.execute(
            "INSERT OR REPLACE INTO unread_work(principal,deployment,target,root,kind)
             SELECT ?1,?2,?3,?4,?5 WHERE NOT ?6 OR EXISTS(
                SELECT 1 FROM chat_unread WHERE principal=?1 AND deployment=?2 AND target=?3 AND kind=?5
                UNION ALL SELECT 1 FROM unread_work WHERE principal=?1 AND deployment=?2
                    AND target=?3 AND root=0 AND kind=?5)",
            params![p,deployment,request.target,request.root.unwrap_or(0),request.kind.name(),maintain],
        )?;
        // The unrestricted list includes replies. Refresh overlapping known scopes
        // of this kind, without inventing a second acknowledgment or a count delta.
        if request.kind != Kind::Markers {
            let related = if request.root.is_some() {
                "SELECT principal,deployment,target,0,kind FROM chat_unread"
            } else {
                "SELECT principal,deployment,target,root,kind FROM recipient_thread_unread_v1"
            };
            tx.execute(
                &format!(
                    "INSERT OR REPLACE INTO unread_work(principal,deployment,target,root,kind)
                {related} WHERE principal=? AND deployment=? AND target=? AND kind=?"
                ),
                params![p, deployment, request.target, request.kind.name()],
            )?;
        }
    }
    Ok(())
}

/// Opaque claim. New hints, a wipe or a changed cache fence reject delayed results.
pub struct Repair {
    id: i64,
    proof: DialogCacheFence,
    deployment: String,
    request: Request,
}

pub struct Summary {
    pub count: i32,
    pub inbox: Option<i64>,
    pub outbox: Option<i64>,
}

impl DialogCacheFence {
    pub(crate) fn enqueue_unread_delivery(
        &self,
        tx: &Transaction<'_>,
        deployment: &str,
        requests: &[Request],
    ) -> Result<(), StorageError> {
        let live = !matches!(self.message_admission, MessageAdmission::Snapshot);
        enqueue_requests(tx, &self.snapshot.principal, deployment, requests, live)
    }

    /// Live and response hints have no authority to move recipient progress.
    pub fn queue_unread(
        &self,
        db: &Storage,
        deployment: &str,
        requests: &[Request],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let p = &self.snapshot.principal;
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        let now = Storage::dialog_scope_tx(&tx, p)?;
        if self.incarnation != now.incarnation
            || self.snapshot.database_id != now.snapshot.database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        enqueue(&tx, p, deployment, requests)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

impl Storage {
    /// One low-priority foreground turn. Only inspect authoritative heads from
    /// this pass. Never replace an in-flight claim or restart a completed list.
    pub fn discover_unread(
        &self,
        pass: &cloud::Pass,
        deployment: &str,
        after: i64,
        counts: impl Fn(&str, &[u8]) -> Option<[Option<i64>; 2]>,
    ) -> Result<Option<i64>, StorageError> {
        check_account_principal(&pass.principal)?;
        if !valid_account_scope_key(deployment) {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        pass.check(&tx)?;
        let mut edge = None;
        {
            let mut stmt = tx.prepare(
                "SELECT d.rowid,h.target,d.proto FROM dialogs d
                 JOIN visible_dialog_heads h ON h.rid=d.rowid
                 JOIN cloud_work w ON w.principal=d.principal AND w.target=h.target AND w.history=1
                 WHERE d.principal=?1 AND w.pass=?2 AND d.rowid>?3 AND d.origin_stream=''
                 AND length(d.proto)<=2097152 AND NOT EXISTS(SELECT 1 FROM stream_state
                     WHERE principal=?1 AND stream=h.target AND valid=0)
                 ORDER BY d.rowid LIMIT 64",
            )?;
            let mut rows = stmt.query(params![pass.principal, pass.id, after])?;
            let mut bytes = 0;
            while let Some(row) = rows.next()? {
                let target: String = row.get(1)?;
                let proto: Vec<u8> = row.get(2)?;
                if bytes + proto.len() > 2 * 1024 * 1024 {
                    break;
                }
                bytes += proto.len();
                edge = Some(row.get(0)?);
                let Some(totals) = counts(&target, &proto) else {
                    continue;
                };
                for (kind, total) in [Kind::Mentions, Kind::Reactions].into_iter().zip(totals) {
                    if matches!(total, Some(1..)) {
                        tx.execute("INSERT OR IGNORE INTO unread_work(principal,deployment,target,root,kind)
                            SELECT ?1,?2,?3,0,?4 WHERE NOT EXISTS(SELECT 1 FROM chat_unread
                            WHERE principal=?1 AND deployment=?2 AND target=?3 AND kind=?4)",
                            params![pass.principal, deployment, target, kind.name()])?;
                    }
                }
            }
        }
        tx.commit()?;
        Ok(edge)
    }

    /// Called only for a validated dialog page in the supervisor transaction.
    pub(crate) fn unread_dialog(
        tx: &Transaction<'_>,
        p: &str,
        deployment: &str,
        target: &str,
        counts: [Option<i64>; 2],
    ) -> Result<(), StorageError> {
        tx.execute("DELETE FROM unread_work WHERE principal=? AND deployment=? AND target=? AND root=0 AND kind='markers'",params![p,deployment,target])?;
        for (kind, count) in [Kind::Mentions, Kind::Reactions].into_iter().zip(counts) {
            if let Some(count) = count {
                tx.execute(
                    "INSERT OR IGNORE INTO unread_work(principal,deployment,target,root,kind)
                    SELECT principal,deployment,target,0,kind FROM chat_unread WHERE
                    principal=?1 AND deployment=?2 AND target=?3 AND kind=?4 AND total<>?5",
                    params![p, deployment, target, kind.name(), count],
                )?;
            }
        }
        Ok(())
    }

    /// Rotate past failed scopes so a bad page cannot block a different list.
    pub fn next_unread_repair(
        &self,
        principal: &str,
        deployment: &str,
        after: i64,
    ) -> Result<Option<Repair>, StorageError> {
        check_account_principal(principal)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let row = tx.query_row(
            "SELECT id,target,nullif(root,0),kind FROM unread_work w
             WHERE principal=? AND deployment=? AND id>? AND NOT EXISTS(
             SELECT 1 FROM conversation_quarantine q WHERE q.principal=w.principal AND q.target=w.target)
             ORDER BY id LIMIT 1",
            params![principal,deployment,after],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get::<_, String>(3)?)),
        ).optional()?;
        let Some((id, target, root, kind)) = row else {
            return Ok(None);
        };
        let kind = match kind.as_str() {
            "markers" => Kind::Markers,
            "mentions" => Kind::Mentions,
            "reactions" => Kind::Reactions,
            _ => return Err(StorageError::Corrupt("invalid unread kind".into())),
        };
        let request = Request { target, root, kind };
        request.validate()?;
        Ok(Some(Repair {
            id,
            proof: Self::dialog_scope_tx(&tx, principal)?,
            deployment: deployment.into(),
            request,
        }))
    }

    /// None means no complete list; a known zero is a stored fact, not a miss.
    pub fn unread_page(
        &self,
        principal: &str,
        deployment: &str,
        request: &Request,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Option<UnreadRows>, StorageError> {
        request.validate()?;
        check_account_principal(principal)?;
        if request.kind == Kind::Markers
            || !valid_account_scope_key(deployment)
            || !(1..=100).contains(&limit)
        {
            return Err(StorageError::InvalidInput("invalid unread page".into()));
        }
        let (lists, items, root) = request.tables();
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let target = &request.target;
        let scope = params![
            principal,
            deployment,
            target,
            request.root.unwrap_or(0),
            request.kind.name()
        ];
        let key = format!("principal=?1 AND deployment=?2 AND target=?3 AND {root}=?4 AND kind=?5");
        let total = tx
            .query_row(
                &format!(
                    "SELECT total FROM {lists} WHERE {key}
             AND NOT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?3)
             AND NOT EXISTS(SELECT 1 FROM stream_state WHERE principal=?1 AND stream=?3 AND valid=0)
             AND total=(SELECT count(*) FROM {items} WHERE {key})"
                ),
                scope,
                |r| r.get::<_, i64>(0),
            )
            .optional()?;
        let Some(total) = total else { return Ok(None) };
        let mut stmt = tx.prepare(&format!(
            "SELECT message_id,accept_seq FROM (SELECT message_id FROM {items} WHERE {key})
             JOIN messages USING(message_id) WHERE principal=?1 AND conversation_key=?3
             AND accept_seq>0 AND (?6 IS NULL OR accept_seq<?6) ORDER BY accept_seq DESC LIMIT ?7"
        ))?;
        let mut rows = stmt
            .query_map(
                params![
                    principal,
                    deployment,
                    target,
                    request.root.unwrap_or(0),
                    request.kind.name(),
                    before,
                    limit + 1
                ],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let older = if rows.len() > limit as usize {
            rows.pop();
            rows.last().map(|v| v.1)
        } else {
            None
        };
        Ok(Some(UnreadRows {
            total,
            ids: rows.into_iter().map(|v| v.0).collect(),
            older,
        }))
    }
}

pub struct UnreadRows {
    pub total: i64,
    pub ids: Vec<i64>,
    pub older: Option<i64>,
}

impl Repair {
    pub fn id(&self) -> i64 {
        self.id
    }
    pub fn request(&self) -> &Request {
        &self.request
    }

    /// A denied reread withdraws the affected disclosure, not shared history.
    pub fn denied(self, db: &Storage, current: impl FnOnce() -> bool) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let p = &self.proof.snapshot.principal;
        let req = &self.request;
        // Unrelated chat writes cannot invalidate a denial. Only consume the
        // original installation's exact claim, never a replacement or a new cache.
        if self.proof.incarnation != Storage::cache_incarnation(&tx, p)?
            || self.proof.snapshot.database_id != Storage::search_snapshot(&tx, p)?.database_id
            || tx.execute(
                "DELETE FROM unread_work WHERE id=? AND principal=? AND deployment=?
                 AND target=? AND root=? AND kind=?",
                params![
                    self.id,
                    p,
                    self.deployment,
                    req.target,
                    req.root.unwrap_or(0),
                    req.kind.name()
                ],
            )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if let Some(root) = req.root {
            tx.execute("DELETE FROM recipient_threads_v1 WHERE principal=? AND deployment=? AND target=? AND root=?",
                params![p,self.deployment,req.target,root])?;
        } else {
            tx.execute("DELETE FROM chat_unread WHERE principal=? AND deployment=? AND target=? AND kind=?",
                params![p,self.deployment,req.target,req.kind.name()])?;
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Publish only when every selected body won under the pre-request proof.
    pub fn commit(
        self,
        db: &Storage,
        pages: &[CacheOps],
        summary: Option<Summary>,
        ids: &[i64],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let p = &self.proof.snapshot.principal;
        let Request { target, root, kind } = &self.request;
        let deployment = &self.deployment;
        if self.proof != Storage::dialog_scope_tx(&tx, p)?
            || ids.len() > 8192
            || root.is_some() != summary.is_some()
            || (*kind == Kind::Markers && !ids.is_empty())
            || tx.execute(
                "DELETE FROM unread_work WHERE id=? AND principal=? AND deployment=?",
                params![self.id, p, deployment],
            )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut winners = std::collections::HashMap::new();
        for ops in pages {
            let fence = Storage::message_scope_tx(&tx, p, target)?;
            if !fence.valid
                || ops.messages.len() > 100
                || ops.messages.len() != ops.message_body_revisions.len()
                || !ops.dialogs.is_empty()
                || !ops.remove_messages.is_empty()
                || !ops.body_invalidations.is_empty()
                || !ops.read_state_scopes.is_empty()
                || !ops.chats.is_empty()
                || !ops.users.is_empty()
                || !ops.entity_files.is_empty()
                || !ops.replace_entity_files.is_empty()
            {
                return Err(StorageError::CacheScopeChanged);
            }
            for m in &ops.messages {
                let seq = m
                    .accept_seq
                    .filter(|s| *s > 0)
                    .ok_or(StorageError::CacheScopeChanged)?;
                if winners.insert(m.message_id, seq).is_some() || winners.len()>8192+35 || tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM messages LEFT JOIN message_facts USING(principal,conversation_key,message_id)
                     WHERE principal=?1 AND conversation_key=?2 AND message_id=?3 AND (from_id<>?4 OR accept_seq IS NOT ?5
                     OR (?6 IS NOT NULL AND thread_root_id IS NOT nullif(?6,?3))))",
                    params![p,target,m.message_id,m.from_id,seq,root],|r|r.get::<_,bool>(0))? {
                    return Err(StorageError::CacheScopeChanged);
                }
            }
            let visible = Storage::apply_page_tx(
                &tx,
                p,
                target,
                ops,
                fence.generation,
                CacheWrite::Update(&fence),
            )?;
            if visible.len() != ops.messages.len() {
                return Err(StorageError::CacheScopeChanged);
            }
            for m in &ops.messages {
                if !tx.query_row("SELECT EXISTS(SELECT 1 FROM messages JOIN message_facts USING(principal,conversation_key,message_id)
                    WHERE principal=?1 AND conversation_key=?2 AND message_id=?3 AND proto=?4 AND body_revision>0
                    AND (?5 IS NULL OR thread_root_id IS nullif(?5,?3)))
                    AND (SELECT count(*) FROM messages WHERE principal=?1 AND conversation_key=?2 AND accept_seq=?6)=1",
                    params![p,target,m.message_id,m.proto,root,m.accept_seq],|r|r.get::<_,bool>(0))? {
                    return Err(StorageError::CacheScopeChanged);
                }
            }
        }
        if let (Some(root), Some(s)) = (root, summary) {
            if !winners.contains_key(root)
                || s.count < 0
                || winners.len() - 1 > s.count as usize
                || s.outbox.is_some() && !target.starts_with("target:user:")
                || [s.inbox, s.outbox]
                    .into_iter()
                    .flatten()
                    .any(|id| id == *root || id != 0 && !winners.contains_key(&id))
            {
                return Err(StorageError::CacheScopeChanged);
            }
            tx.execute("INSERT INTO recipient_threads_v1 VALUES(?,?,?,?,?,?,?) ON CONFLICT(principal,deployment,target,root)
                DO UPDATE SET replies=excluded.replies,inbox=excluded.inbox,outbox=excluded.outbox",
                params![p,deployment,target,root,s.count,s.inbox,s.outbox])?;
        }
        if *kind != Kind::Markers {
            let mut last = None;
            for id in ids {
                let seq = winners.get(id).ok_or(StorageError::CacheScopeChanged)?;
                if Some(*id) == *root || last.is_some_and(|prev| seq >= prev) {
                    return Err(StorageError::CacheScopeChanged);
                }
                last = Some(seq);
            }
            self.replace(&tx, ids)?;
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    fn replace(&self, tx: &Transaction<'_>, ids: &[i64]) -> Result<(), StorageError> {
        let (lists, items, root) = self.request.tables();
        let req = &self.request;
        let scope = params![
            self.proof.snapshot.principal,
            self.deployment,
            req.target,
            req.root.unwrap_or(0),
            req.kind.name()
        ];
        let key = format!("principal=?1 AND deployment=?2 AND target=?3 AND {root}=?4 AND kind=?5");
        let mut old = tx
            .prepare(&format!("SELECT message_id FROM {items} WHERE {key}"))?
            .query_map(scope, |r| r.get::<_, i64>(0))?
            .collect::<Result<std::collections::HashSet<_>, _>>()?;
        let values = if req.root.is_some() {
            "?1,?2,?3,?4,?5,?6"
        } else {
            "?1,?2,?3,?5,?6"
        };
        let write = |stmt: &mut rusqlite::Statement<'_>, n: i64| {
            stmt.execute(params![
                self.proof.snapshot.principal,
                self.deployment,
                req.target,
                req.root.unwrap_or(0),
                req.kind.name(),
                n
            ])
        };
        write(&mut tx.prepare(&format!("INSERT INTO {lists} VALUES({values}) ON CONFLICT DO UPDATE SET total=excluded.total"))?, ids.len() as i64)?;
        let mut insert = tx.prepare(&format!("INSERT INTO {items} VALUES({values})"))?;
        for id in ids {
            if !old.remove(id) {
                write(&mut insert, *id)?;
            }
        }
        let mut delete = tx.prepare(&format!(
            "DELETE FROM {items} WHERE {key} AND message_id=?6"
        ))?;
        for id in old {
            write(&mut delete, id)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const USER: &str = "user:42";
    const TARGET: &str = "target:user:7";
    fn request() -> Request {
        Request {
            kind: Kind::Mentions,
            root: None,
            target: TARGET.into(),
        }
    }

    #[test]
    fn unread_denial_ignores_other_chat_revisions_but_not_replacement_or_wipe() {
        let db = Storage::open_in_memory().unwrap();
        let queue = || {
            db.capture_dialog_scope(USER)
                .unwrap()
                .queue_unread(&db, "a", &[request()], || true)
                .unwrap();
        };
        let claim = || db.next_unread_repair(USER, "a", 0).unwrap().unwrap();
        let known = || {
            db.unread_page(USER, "a", &request(), None, 1)
                .unwrap()
                .is_some()
        };
        queue();
        claim().commit(&db, &[], None, &[], || true).unwrap();
        queue();
        let replaced = claim();
        queue();
        let positive = claim();
        let negative = claim();
        db.upsert_dialog(USER, &crate::tests::dlg(7, 1)).unwrap(); // room, not DM
        assert_ne!(
            negative.proof.revision,
            db.capture_dialog_scope(USER).unwrap().revision
        );
        assert!(positive.commit(&db, &[], None, &[], || true).is_err());
        assert!(replaced.denied(&db, || true).is_err());
        assert!(claim().denied(&db, || false).is_err());
        assert!(known());
        negative.denied(&db, || true).unwrap();
        assert!(!known());
        assert!(db.next_unread_repair(USER, "a", 0).unwrap().is_none());

        queue();
        let stale = claim();
        db.clear_principal(USER).unwrap();
        queue();
        claim().commit(&db, &[], None, &[], || true).unwrap();
        queue();
        // Force an ID collision so the incarnation check must independently hold.
        db.lock()
            .unwrap()
            .execute("UPDATE unread_work SET id=?", [stale.id()])
            .unwrap();
        assert!(stale.denied(&db, || true).is_err());
        assert!(known());
        assert!(db.next_unread_repair(USER, "a", 0).unwrap().is_some());
    }

    #[test]
    fn unread_claim_replacement_rollback_restart_and_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("unread.sqlite");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let proof = db.capture_dialog_scope(USER).unwrap();
        let queue = || proof.queue_unread(&db, "a", &[request()], || true).unwrap();
        queue();
        let stale = db.next_unread_repair(USER, "a", 0).unwrap().unwrap();
        queue();
        assert!(stale.commit(&db, &[], None, &[], || true).is_err());
        assert!(db.next_unread_repair("user:43", "a", 0).unwrap().is_none());
        assert!(db.next_unread_repair(USER, "b", 0).unwrap().is_none());
        db.lock().unwrap().execute_batch("CREATE TRIGGER abort_unread BEFORE INSERT ON chat_unread BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        assert!(db
            .next_unread_repair(USER, "a", 0)
            .unwrap()
            .unwrap()
            .commit(&db, &[], None, &[], || true)
            .is_err());
        drop(db);
        let db = open();
        db.lock()
            .unwrap()
            .execute_batch("DROP TRIGGER abort_unread")
            .unwrap();
        let claim = || db.next_unread_repair(USER, "a", 0).unwrap().unwrap();
        let total = || {
            db.unread_page(USER, "a", &request(), None, 1)
                .unwrap()
                .map(|r| r.total)
        };
        assert!(claim().commit(&db, &[], None, &[], || false).is_err());
        assert_eq!(total(), None);
        claim().commit(&db, &[], None, &[], || true).unwrap();
        assert_eq!(total(), Some(0));
        let before = db.capture_dialog_scope(USER).unwrap();
        before
            .queue_unread(&db, "a", &[request()], || true)
            .unwrap();
        claim().commit(&db, &[], None, &[], || true).unwrap();
        assert_eq!(before, db.capture_dialog_scope(USER).unwrap());
        before
            .queue_unread(&db, "a", &[request()], || true)
            .unwrap();
        let replaced = claim();
        before
            .queue_unread(&db, "a", &[request()], || true)
            .unwrap();
        assert!(replaced.denied(&db, || true).is_err());
        assert!(claim().denied(&db, || false).is_err());
        assert_eq!(total(), Some(0));
        assert_eq!(before, db.capture_dialog_scope(USER).unwrap());
        claim().denied(&db, || true).unwrap();
        assert_eq!(total(), None);
        db.clear_principal(USER).unwrap();
        assert_eq!(total(), None);
        assert!(proof.queue_unread(&db, "a", &[request()], || true).is_err());
    }

    #[test]
    fn unread_live_counts_do_not_create_lists_but_replace_pending_or_known_claims() {
        let db = Storage::open_in_memory().unwrap();
        let live = db.try_capture_live_message_scope(USER).unwrap().unwrap();
        let notify = || {
            live.persist_delivery_with_unread(&db, "a", &[], &[], &[], &[request()], || true)
                .unwrap();
        };
        let next = || db.next_unread_repair(USER, "a", 0).unwrap();
        notify();
        assert!(next().is_none());
        live.queue_unread(&db, "a", &[request()], || true).unwrap();
        let stale = next().unwrap();
        notify();
        assert!(stale.commit(&db, &[], None, &[], || true).is_err());
        next()
            .unwrap()
            .commit(&db, &[], None, &[], || true)
            .unwrap();
        notify();
        assert_eq!(next().unwrap().request(), &request());
        assert!(db.next_unread_repair(USER, "b", 0).unwrap().is_none());
    }

    #[test]
    fn unread_counts_only_repair_mismatched_membership_and_rollback_with_dialogs() {
        let db = Storage::open_in_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        Storage::unread_dialog(&tx, USER, "a", TARGET, [Some(3), Some(0)]).unwrap();
        assert_eq!(
            tx.query_row("SELECT count(*) FROM unread_work", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
        tx.execute(
            "INSERT INTO chat_unread VALUES(?,?,?,'reactions',0)",
            params![USER, "a", TARGET],
        )
        .unwrap();
        for counts in [[None, None], [Some(1), Some(0)]] {
            Storage::unread_dialog(&tx, USER, "a", TARGET, counts).unwrap();
        }
        assert_eq!(
            tx.query_row("SELECT count(*) FROM unread_work", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
        Storage::unread_dialog(&tx, USER, "a", TARGET, [None, Some(1)]).unwrap();
        assert_eq!(
            tx.query_row("SELECT kind FROM unread_work", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "reactions"
        );
        tx.rollback().unwrap();
        drop(conn);
        assert!(db.next_unread_repair(USER, "a", 0).unwrap().is_none());
    }
}
