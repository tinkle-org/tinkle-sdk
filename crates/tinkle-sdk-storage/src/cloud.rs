//! Foreground page queue. Only unfinished history offsets survive into a *new* scan;
//! a saved queue row is neither dialog membership nor evidence of completeness.
use super::*;

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS cloud_work(
        principal TEXT NOT NULL, target TEXT NOT NULL, history INTEGER NOT NULL,
        pass INTEGER NOT NULL, due INTEGER NOT NULL, state INTEGER NOT NULL DEFAULT 0,
        offset INTEGER, revisit_head INTEGER NOT NULL DEFAULT 0,
        anchor INTEGER, steps INTEGER NOT NULL DEFAULT 0, span INTEGER NOT NULL DEFAULT 1,
        PRIMARY KEY(principal,target,history));
        CREATE INDEX IF NOT EXISTS cloud_due ON cloud_work(principal,pass,due);
        CREATE INDEX IF NOT EXISTS cloud_pending ON cloud_work(principal,pass,state) WHERE due>=0;
        CREATE TABLE IF NOT EXISTS cloud_scan(principal TEXT PRIMARY KEY, pass INTEGER NOT NULL);",
    )?;
    Ok(())
}

/// One generation's work, constrained to its pre-discovery cache incarnation.
#[derive(Clone)]
pub struct Pass {
    pub principal: String,
    pub incarnation: u64,
    pub id: i64,
}

/// A snapshot of the next due page. Journal offsets come exclusively from the journal store.
#[derive(Clone)]
pub struct Work {
    pub target: String,
    pub history: bool,
    pub offset: Option<i64>,
}

/// Only explicit server boundaries complete a lane. Unknown and failed pages remain retryable.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Progress {
    More,
    Complete,
    Unknown,
    Failed,
}

impl Pass {
    /// Claim this cache's account scan. A reader from a replaced pass must never
    /// interpret the absence of its former queue rows as authoritative exhaustion.
    pub fn begin(&self, db: &Storage) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Storage::cache_incarnation(&tx, &self.principal)? != self.incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute("INSERT INTO cloud_scan VALUES(?,?) ON CONFLICT(principal) DO UPDATE SET pass=excluded.pass",params![self.principal,self.id])?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn check(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        let current = tx
            .query_row(
                "SELECT pass FROM cloud_scan WHERE principal=?",
                [&self.principal],
                |r| r.get(0),
            )
            .optional()?;
        // A wipe can be followed by a new scan with the same pass ID.
        if current != Some(self.id)
            || Storage::cache_incarnation(tx, &self.principal)? != self.incarnation
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }
    /// Idempotently admit a bounded discovery page. On resumption, finish the saved tail
    /// and then read from the current head; never compare message ids to infer overlap.
    pub fn discover(&self, db: &Storage, keys: &[String], now: i64) -> Result<(), StorageError> {
        if keys.len() > 100 {
            return Err(StorageError::InvalidInput("oversize cloud page".into()));
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        for key in keys {
            check_target_key(key)?;
            for history in [false, true] {
                tx.execute("INSERT INTO cloud_work(principal,target,history,pass,due) VALUES(?1,?2,?3,?4,?5)
                    ON CONFLICT(principal,target,history) DO UPDATE SET pass=?4,due=?5,state=0,revisit_head=(offset IS NOT NULL)
                    WHERE pass!=?4",params![self.principal,key,history,self.id,now])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Oldest eligible page first, with journal before history on an initial tie.
    pub fn next(&self, db: &Storage, now: i64) -> Result<Option<Work>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check(&tx)?;
        Ok(tx
            .query_row(
                "SELECT target,history,offset FROM cloud_work
                 WHERE principal=? AND pass=? AND due BETWEEN 0 AND ? ORDER BY due,rowid LIMIT 1",
                params![self.principal, self.id, now],
                |r| {
                    Ok(Work {
                        target: r.get(0)?,
                        history: r.get(1)?,
                        offset: r.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    /// Summarize this scan only. Caller must independently verify discovery exhaustion.
    pub fn progress(&self, db: &Storage) -> Result<Progress, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check(&tx)?;
        let state = tx.query_row(
            "SELECT max(state) FROM cloud_work WHERE principal=? AND pass=? AND due>=0",
            params![self.principal, self.id],
            |r| r.get::<_, Option<i32>>(0),
        )?;
        Ok(match state {
            None => Progress::Complete,
            Some(2) => Progress::Failed,
            Some(1) => Progress::Unknown,
            _ => Progress::More,
        })
    }

    /// Body rows and the continuation commit together. Delayed workers cannot overwrite
    /// a replacement pass or rewind a newer offset. An offset cycle is not exhaustion.
    pub fn advance(
        &self,
        db: &Storage,
        work: &Work,
        progress: Progress,
        next: Option<i64>,
        due: i64,
        page: Option<(&CacheOps, &MessageCacheFence)>,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        if let Some((ops, fence)) = page {
            Storage::apply_page_tx(
                &tx,
                &self.principal,
                &work.target,
                ops,
                fence.generation,
                CacheWrite::Snapshot(fence),
            )?;
        }
        let done = progress == Progress::Complete;
        let state = match progress {
            Progress::More | Progress::Complete => 0,
            Progress::Unknown => 1,
            Progress::Failed => 2,
        };
        // A doubling-span cycle detector needs only one retained anchor even on very long histories.
        let changed=tx.execute("UPDATE cloud_work SET state=?1,due=CASE WHEN ?2 AND NOT revisit_head THEN -1 ELSE ?3 END,
            offset=?4, revisit_head=CASE WHEN ?2 THEN 0 ELSE revisit_head END,
            anchor=CASE WHEN ?2 THEN NULL WHEN offset IS NOT ?4 AND steps+1>=span THEN ?4 ELSE anchor END,
            steps=CASE WHEN ?2 OR (offset IS NOT ?4 AND steps+1>=span) THEN 0 ELSE steps+(offset IS NOT ?4) END,
            span=CASE WHEN ?2 THEN 1 WHEN offset IS NOT ?4 AND steps+1>=span THEN min(2147483648,span*2) ELSE span END
            WHERE principal=?5 AND target=?6 AND history=?7 AND pass=?8 AND offset IS ?9
            AND (?4 IS NULL OR ?4 IS offset OR anchor IS NOT ?4)",params![state,done,due,next,self.principal,work.target,work.history,self.id,work.offset])?;
        if changed != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reused_pass_id_after_wipe_does_not_admit_old_workers() {
        let db = Storage::open_in_memory().unwrap();
        let old = Pass {
            principal: "user:1".into(),
            incarnation: 0,
            id: 1,
        };
        let rooms = [String::from("target:room:7")];
        old.begin(&db).unwrap();
        old.discover(&db, &rooms, 0).unwrap();
        let held = old.next(&db, 0).unwrap().unwrap();

        db.clear_principal(&old.principal).unwrap();
        let fresh = Pass {
            incarnation: db.principal_cache_incarnation(&old.principal).unwrap(),
            ..old.clone()
        };
        fresh.begin(&db).unwrap();
        fresh.discover(&db, &rooms, 0).unwrap();

        // Journal completion has no page fence and matches the replacement's NULL offset.
        assert!(matches!(
            old.advance(&db, &held, Progress::Complete, None, 1, None),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.next(&db, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.progress(&db),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.discover(&db, &["target:room:8".into()], 0),
            Err(StorageError::CacheScopeChanged)
        ));
        let pending = fresh.next(&db, 0).unwrap().unwrap();
        assert_eq!(pending.target, held.target);
        assert!(!pending.history);
        fresh
            .advance(&db, &pending, Progress::Complete, None, 1, None)
            .unwrap();
        assert!(fresh.next(&db, 0).unwrap().unwrap().history);
    }

    #[test]
    fn replacement_pass_and_principal_wipe_reject_old_cursors() {
        let db = Storage::open_in_memory().unwrap();
        let a = Pass {
            principal: "user:1".into(),
            incarnation: 0,
            id: 1,
        };
        let b = Pass { id: 2, ..a.clone() };
        let room = String::from("target:room:7");
        a.begin(&db).unwrap();
        a.discover(&db, std::slice::from_ref(&room), 0).unwrap();
        let w = a.next(&db, 0).unwrap().unwrap();
        b.begin(&db).unwrap();
        assert!(a.progress(&db).is_err());
        assert!(a
            .advance(&db, &w, Progress::Complete, None, 1, None)
            .is_err());
        b.discover(&db, &[room], 0).unwrap();
        db.clear_principal(&b.principal).unwrap();
        assert!(b.progress(&db).is_err());
        assert!(b.begin(&db).is_err());
    }
}
