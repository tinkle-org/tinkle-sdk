//! Private choices and command settlement. Neither path moves a sync position.
use super::*;

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    // The original collection required a recipient cut. Preserve both tables
    // while removing only that dependency, inside the schema transaction.
    let legacy: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_list('recipient_recent_reactions_v1'))",
        [],
        |r| r.get(0),
    )?;
    if legacy {
        tx.execute_batch(
            "ALTER TABLE recipient_reaction_items_v1 RENAME TO old_reaction_items;
            ALTER TABLE recipient_recent_reactions_v1 RENAME TO old_recent_reactions;",
        )?;
    }
    tx.execute_batch(reactions::SCHEMA)?;
    if legacy {
        tx.execute_batch(
            "INSERT INTO recipient_recent_reactions_v1 SELECT * FROM old_recent_reactions;
            INSERT INTO recipient_reaction_items_v1 SELECT * FROM old_reaction_items;
            DROP TABLE old_reaction_items; DROP TABLE old_recent_reactions;",
        )?;
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS engagement_refresh_v1(
        serial INTEGER PRIMARY KEY AUTOINCREMENT, principal TEXT NOT NULL, deployment TEXT NOT NULL,
        target TEXT NOT NULL, message_id INTEGER NOT NULL, minimum INTEGER NOT NULL,
        UNIQUE(principal,deployment,target,message_id));",
    )?;
    if !Storage::has_column(tx, "engagement_refresh_v1", "forced")? {
        tx.execute_batch(
            "ALTER TABLE engagement_refresh_v1 ADD COLUMN forced INTEGER NOT NULL DEFAULT 0;",
        )?;
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS engagement_dispatch_v1(
         serial INTEGER PRIMARY KEY, principal TEXT NOT NULL, deployment TEXT NOT NULL,
         target TEXT NOT NULL, message_id INTEGER NOT NULL CHECK(message_id>0),
         forced INTEGER NOT NULL CHECK(forced BETWEEN 1 AND 3),
         minimum INTEGER NOT NULL CHECK(minimum>=0), recents INTEGER NOT NULL CHECK(recents IN (0,1)),
         process BLOB NOT NULL CHECK(length(process)=16),
         FOREIGN KEY(principal,target) REFERENCES stream_state(principal,stream) ON DELETE CASCADE);",
    )?;
    Ok(())
}

// A second handle in this process is not a restart. This is a non-secret
// process tag, not authority to dispatch or to change a cached disclosure.
fn process_tag(tx: &Transaction<'_>) -> Result<&'static [u8; 16], StorageError> {
    static TAG: std::sync::OnceLock<[u8; 16]> = std::sync::OnceLock::new();
    if let Some(tag) = TAG.get() {
        return Ok(tag);
    }
    let tag = tx.query_row("SELECT randomblob(16)", [], |r| r.get(0))?;
    Ok(TAG.get_or_init(|| tag))
}

impl Storage {
    /// Reassert reads under fresh serials, never replay commands. Consume the
    /// dispatch witnesses only in the transaction which installs all reads.
    pub(crate) fn recover_engagement_dispatches(tx: &Transaction<'_>) -> Result<(), StorageError> {
        let tag = process_tag(tx)?;
        tx.execute(
            "INSERT INTO engagement_refresh_v1(principal,deployment,target,message_id,minimum,forced)
             SELECT principal,deployment,target,message_id,minimum,forced FROM engagement_dispatch_v1
             WHERE process<>? ON CONFLICT(principal,deployment,target,message_id) DO UPDATE SET
             serial=excluded.serial, minimum=max(minimum,excluded.minimum), forced=forced|excluded.forced",
            [tag],
        )?;
        tx.execute(
            "INSERT INTO engagement_refresh_v1(principal,deployment,target,message_id,minimum)
             SELECT DISTINCT principal,deployment,'',0,0 FROM engagement_dispatch_v1
             WHERE process<>? AND recents=1 ON CONFLICT(principal,deployment,target,message_id)
             DO UPDATE SET serial=excluded.serial",
            [tag],
        )?;
        tx.execute(
            "INSERT INTO message_repairs_v1 SELECT DISTINCT principal,deployment,target,NULL
             FROM engagement_dispatch_v1 WHERE process<>?
             ON CONFLICT(principal,deployment,target) DO UPDATE SET pass=NULL",
            [tag],
        )?;
        tx.execute("DELETE FROM engagement_dispatch_v1 WHERE process<>?", [tag])?;
        Ok(())
    }
}

/// A read selector only. Never retain a vote, option, or mutation payload here.
#[derive(Clone, Copy)]
pub enum EngagementRead {
    Poll,
    Reactions { recents: bool },
}

const POLL: i64 = 1;
const REACTIONS: i64 = 2;

fn enqueue(
    tx: &Transaction<'_>,
    principal: &str,
    deployment: &str,
    target: &str,
    id: i64,
    minimum: i64,
) -> Result<(), StorageError> {
    if !target.is_empty() {
        check_target_key(target)?;
    }
    tx.execute(
        "INSERT INTO engagement_refresh_v1(principal,deployment,target,message_id,minimum)
        VALUES(?,?,?,?,?) ON CONFLICT(principal,deployment,target,message_id)
        DO UPDATE SET serial=excluded.serial, minimum=max(minimum,excluded.minimum)
        WHERE excluded.message_id=0 OR excluded.minimum>minimum",
        params![principal, deployment, target, id, minimum],
    )?;
    Ok(())
}

impl DialogCacheFence {
    /// Replace the serial even for repeated commands: a read started before
    /// dispatch must not clear an obligation reasserted after an unknown outcome.
    pub fn reserve_engagement_read(
        &self,
        db: &Storage,
        deployment: &str,
        target: &str,
        id: i64,
        read: EngagementRead,
        current: impl FnOnce() -> bool,
    ) -> Result<i64, StorageError> {
        self.reserve_read(db, deployment, target, id, read, false, current)
    }

    /// Before dispatch, retain the exact selectors independently of consumable reads.
    pub fn reserve_engagement_dispatch(
        &self,
        db: &Storage,
        deployment: &str,
        target: &str,
        id: i64,
        read: EngagementRead,
        current: impl FnOnce() -> bool,
    ) -> Result<i64, StorageError> {
        self.reserve_read(db, deployment, target, id, read, true, current)
    }

    #[allow(clippy::too_many_arguments)]
    fn reserve_read(
        &self,
        db: &Storage,
        deployment: &str,
        target: &str,
        id: i64,
        read: EngagementRead,
        dispatch: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<i64, StorageError> {
        let p = &self.snapshot.principal;
        check_account_principal(p)?;
        check_target_key(target)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if id <= 0
            || !valid_account_scope_key(deployment)
            || Storage::cache_incarnation(&tx, p)? != self.incarnation
            || Storage::search_snapshot(&tx, p)?.database_id != self.snapshot.database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let forced = match read {
            EngagementRead::Poll => POLL,
            EngagementRead::Reactions { recents } => {
                if recents {
                    enqueue(&tx, p, deployment, "", 0, 0)?;
                }
                REACTIONS
            }
        };
        let serial = tx.query_row(
            "INSERT INTO engagement_refresh_v1(principal,deployment,target,message_id,minimum,forced)
             VALUES(?,?,?,?,0,?) ON CONFLICT(principal,deployment,target,message_id)
             DO UPDATE SET serial=excluded.serial, forced=forced|excluded.forced RETURNING serial",
            params![p,deployment,target,id,forced], |r| r.get(0),
        )?;
        if dispatch {
            let recents = matches!(read, EngagementRead::Reactions { recents: true });
            // Fail closed at the SDK finalizer bound; never evict an older flight.
            if tx.execute(
                "INSERT INTO engagement_dispatch_v1
                 SELECT serial,principal,deployment,target,message_id,forced,minimum,?1,?2
                 FROM engagement_refresh_v1 WHERE serial=?3
                 AND (SELECT count(*) FROM engagement_dispatch_v1)<8",
                params![recents, process_tag(&tx)?, serial],
            )? != 1
            {
                return Err(StorageError::CacheScopeChanged);
            }
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(serial)
    }

    /// A validated full body settles only this reservation. Do not discard a
    /// newer hint, a revision floor, or the other kind of read on the same poll.
    pub fn settle_engagement_read(
        &self,
        db: &Storage,
        deployment: &str,
        serial: i64,
        read: EngagementRead,
    ) -> Result<(), StorageError> {
        let forced = match read {
            EngagementRead::Poll => POLL,
            EngagementRead::Reactions { .. } => REACTIONS,
        };
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.release_dispatch(&tx, deployment, serial)?;
        tx.execute(
            "DELETE FROM engagement_refresh_v1 WHERE principal=? AND deployment=?
            AND serial=? AND forced=? AND minimum=0 AND message_id>0",
            params![self.snapshot.principal, deployment, serial, forced],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// A failed or abandoned command can release only its own witness, after rearm.
    pub fn release_rearmed_dispatch(
        &self,
        db: &Storage,
        deployment: &str,
        serial: i64,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.release_dispatch(&tx, deployment, serial)?;
        tx.commit()?;
        Ok(())
    }

    fn release_dispatch(
        &self,
        tx: &Transaction<'_>,
        deployment: &str,
        serial: i64,
    ) -> Result<(), StorageError> {
        let p = &self.snapshot.principal;
        if Storage::cache_incarnation(tx, p)? != self.incarnation
            || Storage::search_snapshot(tx, p)?.database_id != self.snapshot.database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute(
            "DELETE FROM engagement_dispatch_v1 WHERE principal=? AND deployment=? AND serial=? AND process=?",
            params![p, deployment, serial, process_tag(tx)?],
        )?;
        Ok(())
    }

    pub fn queue_engagement(
        &self,
        db: &Storage,
        deployment: &str,
        recent: bool,
        polls: &[(String, i64, i64)],
    ) -> Result<(), StorageError> {
        let p = &self.snapshot.principal;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if deployment.is_empty()
            || !p.starts_with("user:")
            || Storage::cache_incarnation(&tx, p)? != self.incarnation
            || Storage::search_snapshot(&tx, p)?.database_id != self.snapshot.database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if recent {
            enqueue(&tx, p, deployment, "", 0, 0)?;
        }
        for (target, id, minimum) in polls {
            if *id > 0 && *minimum > 0 && !target.is_empty() {
                enqueue(&tx, p, deployment, target, *id, *minimum)?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}

pub struct EngagementRefresh {
    pub serial: i64,
    pub target: String,
    pub message_id: i64,
    pub minimum: i64,
    pub force_poll: bool,
    pub force_reactions: bool,
}

impl Storage {
    pub fn next_engagement_refresh(
        &self,
        p: &str,
        deployment: &str,
        after: i64,
    ) -> Result<Option<EngagementRefresh>, StorageError> {
        Ok(self
            .lock()?
            .query_row(
                "SELECT serial,target,message_id,minimum,forced FROM engagement_refresh_v1
            WHERE principal=? AND deployment=? AND serial>? ORDER BY serial LIMIT 1",
                (p, deployment, after),
                |r| {
                    Ok(EngagementRefresh {
                        serial: r.get(0)?,
                        target: r.get(1)?,
                        message_id: r.get(2)?,
                        minimum: r.get(3)?,
                        force_poll: r.get::<_, i64>(4)? & POLL != 0,
                        force_reactions: r.get::<_, i64>(4)? & REACTIONS != 0,
                    })
                },
            )
            .optional()?)
    }

    pub fn finish_poll_refresh(
        &self,
        p: &str,
        deployment: &str,
        serial: i64,
    ) -> Result<(), StorageError> {
        self.lock()?.execute("DELETE FROM engagement_refresh_v1 WHERE principal=? AND deployment=? AND serial=? AND message_id>0", (p,deployment,serial))?;
        Ok(())
    }

    pub fn commit_recent_reactions(
        &self,
        p: &str,
        deployment: &str,
        serial: i64,
        scope: &ReactionScope,
        choices: &RecentReactions,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if &Self::reaction_scope_tx(&tx,p,deployment)? != scope || tx.execute(
            "DELETE FROM engagement_refresh_v1 WHERE principal=? AND deployment=? AND serial=? AND message_id=0",
            (p,deployment,serial))? != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        choices.write(&tx, p, deployment)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

impl Storage {
    /// Missing collection is unknown; a present collection may have zero items.
    pub fn local_recent_reactions(
        &self,
        principal: &str,
        deployment: &str,
    ) -> Result<Option<RecentReactions>, StorageError> {
        check_principal(principal)?;
        if !principal.starts_with("user:") || deployment.is_empty() {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let present: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_recent_reactions_v1
             WHERE principal=? AND deployment=?)",
            (principal, deployment),
            |r| r.get(0),
        )?;
        if !present {
            return Ok(None);
        }
        let mut stmt = tx.prepare(
            "SELECT ordinal,emoticon,custom_emoji_id,asset_version FROM recipient_reaction_items_v1
             WHERE principal=? AND deployment=? ORDER BY ordinal LIMIT 33",
        )?;
        let mut rows = stmt.query((principal, deployment))?;
        let mut items = Vec::new();
        let invalid = || StorageError::Corrupt("invalid private reaction collection".into());
        while let Some(row) = rows.next()? {
            if row.get::<_, i64>(0)? != items.len() as i64 {
                return Err(invalid());
            }
            let emoticon = row.get(1)?;
            items.push(match (row.get(2)?, row.get::<_, Option<[u8; 8]>>(3)?) {
                (None, None) => RecentReaction::Plain { emoticon },
                (Some(custom_emoji_id), Some(version)) => RecentReaction::Custom {
                    custom_emoji_id,
                    asset_version: u64::from_be_bytes(version),
                    emoticon,
                },
                _ => return Err(invalid()),
            });
        }
        RecentReactions::new(items).map(Some).map_err(|_| invalid())
    }
}

pub struct ReactionIntent<'a> {
    pub source: &'a str,
    pub uuid: &'a str,
    pub body: &'a [u8],
    pub refresh_recents: Option<&'a str>,
}

impl MessageCacheFence {
    /// Only for a previously absent aggregate. The caller has proved the two
    /// bodies differ solely by filling Poll.results; require the exact original.
    pub fn fill_poll_results(
        &self,
        db: &Storage,
        id: i64,
        revision: i64,
        before: &[u8],
        after: &[u8],
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.fill_poll_tx(&tx, id, revision, before, after)?;
        tx.commit()?;
        Ok(())
    }

    fn fill_poll_tx(
        &self,
        tx: &Transaction<'_>,
        id: i64,
        revision: i64,
        before: &[u8],
        after: &[u8],
    ) -> Result<(), StorageError> {
        let now = Storage::message_scope_tx(tx, &self.principal, &self.target_key)?;
        if !self.valid
            || !now.valid
            || now.database_id != self.database_id
            || now.generation != self.generation
            || now.incarnation != self.incarnation
            || now.read_epoch != self.read_epoch
            || after.len() > 2_000_000
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let sql = format!(
            "UPDATE messages SET proto=?6 WHERE principal=?1 AND conversation_key=?2
            AND message_id=?3 AND body_revision=?4 AND proto=?5
            AND EXISTS({} AND m.conversation_key=?2 AND m.message_id=?3)",
            search::CANDIDATES
        );
        if tx.execute(
            &sql,
            params![self.principal, self.target_key, id, revision, before, after],
        )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    /// Retire the exact intent only in the transaction applying its authorized body.
    pub fn commit_engagement(
        &self,
        db: &Storage,
        ops: &CacheOps,
        reaction: Option<ReactionIntent<'_>>,
    ) -> Result<(), StorageError> {
        self.commit_engagement_fenced(db, ops, reaction, || true)
    }

    pub fn commit_engagement_fenced(
        &self,
        db: &Storage,
        ops: &CacheOps,
        reaction: Option<ReactionIntent<'_>>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.apply_engagement(&tx, ops, reaction)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    fn apply_engagement(
        &self,
        tx: &Transaction<'_>,
        ops: &CacheOps,
        reaction: Option<ReactionIntent<'_>>,
    ) -> Result<(), StorageError> {
        let [message] = ops.messages.as_slice() else {
            return Err(StorageError::InvalidInput("expected one message".into()));
        };
        let &[(id, revision)] = ops.message_body_revisions.as_slice() else {
            return Err(StorageError::IntentConflict);
        };
        let winner = |exact: bool| -> Result<bool, StorageError> {
            let sql = format!(
                "SELECT EXISTS({} AND m.conversation_key=?2 AND m.message_id=?3
                 AND ((?6=0 AND COALESCE(m.body_revision,0)<?4) OR (m.body_revision=?4 AND m.proto=?5)))",
                search::CANDIDATES
            );
            Ok(tx.query_row(
                &sql,
                params![
                    self.principal,
                    self.target_key,
                    id,
                    revision,
                    message.proto,
                    exact
                ],
                |r| r.get(0),
            )?)
        };
        if id != message.message_id || !winner(false)? {
            return Err(StorageError::IntentConflict);
        }
        Storage::apply_page_tx(
            tx,
            &self.principal,
            &self.target_key,
            ops,
            self.generation,
            CacheWrite::Update(self),
        )?;
        // The general merger may retain a newer body, skip a floor or withhold
        // a removed message. None of those outcomes acknowledges this command.
        if !winner(true)? {
            return Err(StorageError::IntentConflict);
        }
        if let Some(intent) = reaction {
            let slot = format!("reaction/{}/{}", self.target_key, message.message_id);
            if tx.execute(
                "DELETE FROM community_intent_v1 WHERE principal=? AND source=? AND slot=? AND uuid=? AND body=?",
                params![self.principal, intent.source, slot, intent.uuid, intent.body],
            )? != 1 {
                return Err(StorageError::IntentConflict);
            }
            if let Some(deployment) = intent.refresh_recents {
                enqueue(tx, &self.principal, deployment, "", 0, 0)?;
            }
        }
        Ok(())
    }
}

impl EngagementRefresh {
    /// A superseding read must fence publication as well as queue retirement.
    /// An exact miss withdraws only the selected revision, never a newer body.
    #[doc(hidden)]
    pub fn commit_body(
        self,
        db: &Storage,
        deployment: &str,
        fence: &MessageCacheFence,
        before: (i64, &[u8]),
        response: Option<&CacheOps>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let p = &fence.principal;
        let id = self.message_id;
        if id <= 0 || before.0 <= 0 || fence.target_key != self.target
            || tx.execute(
                "DELETE FROM engagement_refresh_v1 WHERE principal=? AND deployment=? AND target=? AND message_id=? AND serial=?",
                params![p, deployment, self.target, id, self.serial],
            )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if let Some(ops) = response {
            let [row] = ops.messages.as_slice() else {
                return Err(StorageError::IntentConflict);
            };
            if row.message_id != id || row.conversation_key != self.target {
                return Err(StorageError::IntentConflict);
            }
            if ops.message_body_revisions == [(id, before.0)] && row.proto != before.1 {
                fence.fill_poll_tx(&tx, id, before.0, before.1, &row.proto)?;
            } else {
                fence.apply_engagement(&tx, ops, None)?;
            }
        } else {
            let ops = CacheOps {
                body_invalidations: vec![(self.target.clone(), id, before.0)],
                ..Default::default()
            };
            Storage::apply_page_tx(
                &tx,
                p,
                &self.target,
                &ops,
                fence.generation,
                CacheWrite::Update(fence),
            )?;
            Storage::record_body_withdrawals(&tx, p, &self.target, [id].into_iter(), true)?;
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

#[test]
fn dispatch_guards_survive_other_handles_and_close_only_the_matching_serial() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let p = "user:42";
    let d = "scope";
    let target = "target:room:7";
    db.save_journal(p, target, 17).unwrap();
    let fence = db.capture_dialog_scope(p).unwrap();
    let reserve = |id, read| fence.reserve_engagement_dispatch(&db, d, target, id, read, || true);
    let first = reserve(5, EngagementRead::Poll).unwrap();
    let second = reserve(5, EngagementRead::Reactions { recents: true }).unwrap();
    let other = open();
    assert!(!other.message_repairs_pending(p, d).unwrap());
    fence
        .settle_engagement_read(&db, d, first, EngagementRead::Poll)
        .unwrap();
    let job = other.next_engagement_refresh(p, d, first).unwrap().unwrap();
    assert_eq!(job.message_id, 0);
    let job = other
        .next_engagement_refresh(p, d, job.serial)
        .unwrap()
        .unwrap();
    assert_eq!(job.serial, second);
    assert!(job.force_reactions && job.force_poll);
    for id in 6..=12 {
        reserve(id, EngagementRead::Poll).unwrap();
    }
    assert!(reserve(13, EngagementRead::Poll).is_err());
    let count = |table| {
        other
            .lock()
            .unwrap()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    assert_eq!(count("engagement_dispatch_v1"), 8);
    assert_eq!(count("engagement_refresh_v1"), 9);
    other.clear_principal(p).unwrap();
    assert_eq!(count("engagement_dispatch_v1"), 0);
    assert!(reserve(5, EngagementRead::Poll).is_err());
    assert!(fence.release_rearmed_dispatch(&db, d, second).is_err());
    assert_eq!(count("engagement_refresh_v1"), 0);
}

#[test]
fn engagement_old_recents_upgrade_is_atomic_and_does_not_consume_a_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let owner = "user:42";
    {
        let mut conn = db.lock().unwrap();
        conn.execute_batch("DROP TABLE recipient_reaction_items_v1;
            DROP TABLE recipient_recent_reactions_v1;
            CREATE TABLE recipient_recent_reactions_v1(
                principal TEXT NOT NULL, deployment TEXT NOT NULL, revision INTEGER NOT NULL,
                PRIMARY KEY(principal,deployment),
                FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
            INSERT INTO recipient_updates_v1 VALUES('user:42','a',7,X'55',0,0,0,0,0);
            INSERT INTO recipient_recent_reactions_v1 VALUES('user:42','a',6);").unwrap();
        conn.execute_batch(reactions::SCHEMA).unwrap();
        conn.execute(
            "INSERT INTO recipient_reaction_items_v1 VALUES('user:42','a',0,'x',NULL,NULL)",
            [],
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        install(&tx).unwrap();
        tx.rollback().unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM pragma_foreign_key_list('recipient_recent_reactions_v1')",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            2
        );
    }
    drop(db);
    let db = open();
    assert!(
        matches!(db.local_recent_reactions(owner,"a").unwrap().unwrap().into_items().as_slice(),[RecentReaction::Plain{emoticon}] if emoticon=="x")
    );
    let queue = || {
        db.capture_dialog_scope(owner)
            .unwrap()
            .queue_engagement(&db, "a", true, &[])
            .unwrap()
    };
    let serial = || {
        db.next_engagement_refresh(owner, "a", 0)
            .unwrap()
            .unwrap()
            .serial
    };
    let scope = db.reaction_scope(owner, "a").unwrap();
    queue();
    let old = serial();
    queue();
    let choices = RecentReactions::new(vec![]).unwrap();
    assert!(db
        .commit_recent_reactions(owner, "a", old, &scope, &choices, || true)
        .is_err());
    assert!(db
        .commit_recent_reactions(owner, "a", serial(), &scope, &choices, || false)
        .is_err());
    assert!(db.reaction_scope(owner, "a").unwrap() == scope);
    db.commit_recent_reactions(owner, "a", serial(), &scope, &choices, || true)
        .unwrap();
    assert_eq!(
        db.lock()
            .unwrap()
            .query_row(
                "SELECT revision, checkpoint FROM recipient_updates_v1",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?))
            )
            .unwrap(),
        (7, vec![0x55])
    );
}

#[test]
fn engagement_local_recents_distinguish_missing_empty_and_corrupt_order_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let user = "user:42";
    let pass = Pass {
        principal: user.into(),
        incarnation: db.principal_cache_incarnation(user).unwrap(),
        id: 1,
    };
    pass.begin(&db).unwrap();
    let custom = RecentReaction::Custom {
        custom_emoji_id: 17,
        asset_version: u64::MAX,
        emoticon: "⭐".into(),
    };
    for (deployment, choices) in [("a", vec![custom]), ("b", vec![])] {
        let applied = Applied {
            recent_reactions: Some(RecentReactions::new(choices).unwrap()),
            ..Default::default()
        };
        for step in [
            Transition::Cut(b"cut"),
            Transition::Scanned,
            Transition::Page {
                next: b"next",
                partial: false,
                applied: &applied,
            },
        ] {
            pass.position(&db, deployment)
                .unwrap()
                .commit(&db, step, || true)
                .unwrap();
        }
    }
    drop(db);
    let db = open();
    assert!(db.local_recent_reactions("user:43", "a").unwrap().is_none());
    assert!(db.local_recent_reactions(user, "c").unwrap().is_none());
    assert!(db
        .local_recent_reactions(user, "b")
        .unwrap()
        .unwrap()
        .into_items()
        .is_empty());
    assert!(matches!(
        db.local_recent_reactions(user, "a")
            .unwrap()
            .unwrap()
            .into_items()
            .as_slice(),
        [RecentReaction::Custom {
            asset_version: u64::MAX,
            ..
        }]
    ));
    db.lock()
        .unwrap()
        .execute("UPDATE recipient_reaction_items_v1 SET ordinal=1", [])
        .unwrap();
    assert!(db.local_recent_reactions(user, "a").is_err());
    db.clear_principal(user).unwrap();
    assert!(db.local_recent_reactions(user, "a").unwrap().is_none());
}
