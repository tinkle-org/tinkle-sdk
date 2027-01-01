//! Complete viewer-relative Daily rings. Neither a badge nor its expiry
//! authorizes a Daily body, media, a file, or a recipient checkpoint.
use super::*;
use rusqlite::TransactionBehavior::Immediate;
use std::collections::HashSet;
use StorageError::CacheScopeChanged;

pub mod social;
#[cfg(test)]
mod tests;

/// One authorized author, in the order supplied by the complete feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalDailyBadge {
    pub user_id: i64,
    pub unseen: bool,
    pub expires_at_millis: i64,
}

/// `None` is unknown. Only an authorized empty traversal yields `Some([])`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalDailyTray {
    pub revision: i64,
    pub authors: Option<Vec<LocalDailyBadge>>,
}

/// Capture before the first page. Every accepted traversal or withdrawal
/// consumes the captured epoch, even if the display did not change.
#[derive(Clone, PartialEq, Eq)]
pub struct DailyTrayScope {
    principal: String,
    deployment: String,
    account: String,
    database: String,
    cache: i64,
    runtime: [u8; 16],
    epoch: i64,
}

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    let social = tx.table_exists(None, "social_lists_v1")?;
    if social != tx.table_exists(None, "social_rows_v1")?
        || social != tx.table_exists(None, "social_seen_v1")?
        || social && !tx.table_exists(None, "daily_tray_v1")?
    {
        return Err(StorageError::Corrupt("incomplete publication lists".into()));
    }
    if tx.table_exists(None, "daily_tray_v1")? != tx.table_exists(None, "daily_badges_v1")? {
        return Err(StorageError::Corrupt("incomplete Daily tray".into()));
    }
    tx.execute_batch(include_str!("daily_tray/schema.sql"))?;
    Ok(())
}

fn now() -> Result<i64, StorageError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| CacheScopeChanged)?
        .as_millis()
        .try_into()
        .map_err(|_| CacheScopeChanged)
}

fn sql_count(value: usize) -> Result<i64, StorageError> {
    i64::try_from(value).map_err(|_| CacheScopeChanged)
}

/// Run before sampling the committed chat clock. Once the earliest ring
/// expires neither membership nor ordering of the complete list is known.
pub(crate) fn expire(tx: &Transaction<'_>, principal: &str) -> Result<(), StorageError> {
    expire_at(tx, principal, now()?)
}

fn expire_at(tx: &Transaction<'_>, principal: &str, at: i64) -> Result<(), StorageError> {
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM daily_badges_v1 WHERE principal=? AND expires<=?)",
        (principal, at),
        |r| r.get::<_, bool>(0),
    )? {
        tx.execute(
            "UPDATE daily_tray_v1 AS t SET observed_ms=max(observed_ms,?2),epoch=epoch+1,
             version=version+(NOT EXISTS(SELECT 1 FROM recipient_updates_v1 u
                 WHERE u.principal=?1 AND u.deployment=t.deployment AND u.pending=1)),
             size=NULL,session=NULL,runtime=NULL WHERE principal=?1 AND EXISTS(
                 SELECT 1 FROM daily_badges_v1 b WHERE b.principal=?1
                 AND b.deployment=t.deployment AND b.expires<=?2)",
            (principal, at),
        )?;
    }
    Ok(())
}

/// Join the publication negative transaction, including on a blocked page.
pub(crate) fn withdraw_tx(tx: &Transaction<'_>, p: &str, d: &str) -> Result<(), StorageError> {
    tx.execute(
        "UPDATE daily_tray_v1 SET epoch=epoch+1,
         version=version+(size IS NOT NULL AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1
             WHERE principal=?1 AND deployment=?2 AND pending=1)),
         size=NULL,session=NULL,runtime=NULL WHERE principal=?1 AND deployment=?2",
        (p, d),
    )?;
    Ok(())
}

impl Storage {
    /// Fence the entire traversal, not just its last request.
    pub fn daily_tray_scope(
        &self,
        p: &str,
        deployment: &str,
        account: &str,
        cache: u64,
    ) -> Result<DailyTrayScope, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        expire(&tx, p)?;
        let scope = DailyTrayScope::identify(&tx, p, deployment, account)?;
        if i64::try_from(cache).ok() != Some(scope.cache) {
            return Err(CacheScopeChanged);
        }
        tx.execute(
            "INSERT INTO daily_tray_v1(principal,deployment,account,database_id,cache)
             VALUES(?,?,?,?,?) ON CONFLICT(principal,deployment) DO NOTHING",
            params![p, deployment, account, scope.database, scope.cache],
        )?;
        tx.commit()?;
        Ok(scope)
    }

    /// The caller captures and rechecks the active viewer session around the read.
    pub fn local_daily_tray(
        &self,
        p: &str,
        deployment: &str,
        account: &str,
        session: Option<u128>,
        revision: i64,
    ) -> Result<LocalDailyTray, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let scope = DailyTrayScope::identify(&tx, p, deployment, account)?;
        expire(&tx, p)?;
        if chat_queries::observation_revision(&tx, p)? != revision {
            tx.commit()?;
            return Err(CacheScopeChanged);
        }
        let authors = match session {
            Some(session) if !scope.pending(&tx)? => scope.rows(&tx, session)?,
            _ => None,
        };
        tx.commit()?;
        Ok(LocalDailyTray { revision, authors })
    }

    /// Late teardown must not invalidate a replacement session's observation.
    pub fn retire_daily_session(&self, p: &str, session: u128) -> Result<(), StorageError> {
        check_account_principal(p)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        tx.execute(
            "UPDATE daily_tray_v1 AS t SET epoch=epoch+1,
             version=version+(size IS NOT NULL AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1 u
                 WHERE u.principal=?1 AND u.deployment=t.deployment AND u.pending=1)),
             size=NULL,session=NULL,runtime=NULL WHERE principal=?1 AND (session=?2 OR session IS NULL)",
            params![p, session.to_be_bytes()],
        )?;
        tx.commit()?;
        Ok(())
    }
}

impl DailyTrayScope {
    fn identify(
        tx: &Transaction<'_>,
        p: &str,
        d: &str,
        account: &str,
    ) -> Result<Self, StorageError> {
        check_account_principal(p)?;
        if !valid_account_scope_key(d) || !valid_account_scope_key(account) {
            return Err(CacheScopeChanged);
        }
        let database = Storage::authored_database_id(tx)?;
        let cache =
            i64::try_from(Storage::cache_incarnation(tx, p)?).map_err(|_| CacheScopeChanged)?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_installations_v1 WHERE principal=?1
             AND (deployment<>?2 OR account<>?3 OR database_id<>?4 OR cache<>?5))
             OR EXISTS(SELECT 1 FROM recipient_account_scope_v1
             WHERE principal=?1 AND deployment=?2 AND scope<>?3)
             OR EXISTS(SELECT 1 FROM daily_tray_v1 WHERE principal=?1 AND deployment=?2
             AND (account<>?3 OR database_id<>?4 OR cache<>?5))",
            params![p, d, account, database, cache],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(CacheScopeChanged);
        }
        let (runtime, epoch) = tx.query_row(
            "SELECT id,coalesce((SELECT epoch FROM daily_tray_v1
             WHERE principal=? AND deployment=?),0) FROM temp.daily_runtime_v1",
            (p, d),
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(Self {
            principal: p.to_owned(),
            deployment: d.to_owned(),
            account: account.to_owned(),
            database,
            cache,
            runtime,
            epoch,
        })
    }

    fn keys(&self) -> (&str, &str) {
        (&self.principal, &self.deployment)
    }

    fn pending(&self, tx: &Transaction<'_>) -> Result<bool, StorageError> {
        Ok(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_updates_v1
            WHERE principal=? AND deployment=? AND pending=1)",
            self.keys(),
            |r| r.get(0),
        )?)
    }

    fn rows(
        &self,
        tx: &Transaction<'_>,
        session: u128,
    ) -> Result<Option<Vec<LocalDailyBadge>>, StorageError> {
        let size: Option<i64> = tx.query_row(
            "SELECT size FROM daily_tray_v1 WHERE principal=? AND deployment=? AND runtime=? AND session=?",
            params![self.principal,self.deployment,self.runtime,session.to_be_bytes()],|r|r.get(0),
        ).optional()?;
        let Some(size) = size else { return Ok(None) };
        let mut stmt = tx.prepare(
            "SELECT ordinal,author,unseen,expires FROM daily_badges_v1
            WHERE principal=? AND deployment=? ORDER BY ordinal LIMIT 1001",
        )?;
        let mut rows = stmt.query(self.keys())?;
        let mut authors = Vec::new();
        while let Some(row) = rows.next()? {
            if row.get::<_, i64>(0)? != sql_count(authors.len())? {
                return Err(CacheScopeChanged);
            }
            authors.push(LocalDailyBadge {
                user_id: row.get(1)?,
                unseen: row.get(2)?,
                expires_at_millis: row.get(3)?,
            });
        }
        if sql_count(authors.len())? != size || authors.len() > 1000 {
            return Err(CacheScopeChanged);
        }
        Ok(Some(authors))
    }

    #[cfg(test)]
    fn commit(
        &self,
        db: &Storage,
        session: u128,
        authors: &[LocalDailyBadge],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.commit_and_publish(db, session, authors, current, || {})
    }

    /// Replace only with a complete traversal from the same live viewer.
    /// Set the local lease after commit, before this connection wakes observers.
    /// `publish` must not block, call storage or enter a foreign callback.
    pub fn commit_and_publish(
        &self,
        db: &Storage,
        session: u128,
        authors: &[LocalDailyBadge],
        current: impl FnOnce() -> bool,
        publish: impl FnOnce(),
    ) -> Result<(), StorageError> {
        self.commit_publications(db, session, authors, None, current, publish)
    }

    /// Commit membership, body equality evidence and the display revision
    /// under the same epoch captured before the first author page.
    pub fn commit_publications(
        &self,
        db: &Storage,
        session: u128,
        authors: &[LocalDailyBadge],
        lists: Option<Vec<(social::Collection, Vec<social::Body>)>>,
        current: impl FnOnce() -> bool,
        publish: impl FnOnce(),
    ) -> Result<(), StorageError> {
        let mut seen = HashSet::new();
        if authors.len() > 1000
            || authors
                .iter()
                .any(|a| a.user_id <= 0 || !seen.insert(a.user_id))
        {
            return Err(StorageError::InvalidInput("invalid Daily tray".into()));
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let (p, d) = self.keys();
        let at = now()?;
        expire_at(&tx, p, at)?;
        if Self::identify(&tx, p, d, &self.account)? != *self {
            tx.commit()?;
            return Err(CacheScopeChanged);
        }
        let observed: i64 = tx.query_row(
            "SELECT observed_ms FROM daily_tray_v1 WHERE principal=? AND deployment=?",
            self.keys(),
            |r| r.get(0),
        )?;
        let deadline = authors.iter().map(|a| a.expires_at_millis).min();
        if deadline.is_some_and(|end| end <= at.max(observed)) {
            return Err(CacheScopeChanged);
        }
        let changed = self.rows(&tx, session)?.as_deref() != Some(authors);
        if changed {
            tx.execute(
                "DELETE FROM daily_badges_v1 WHERE principal=? AND deployment=?",
                self.keys(),
            )?;
            let mut insert = tx.prepare("INSERT INTO daily_badges_v1 VALUES(?,?,?,?,?,?)")?;
            for (ordinal, a) in authors.iter().enumerate() {
                insert.execute(params![
                    p,
                    d,
                    sql_count(ordinal)?,
                    a.user_id,
                    a.unseen,
                    a.expires_at_millis
                ])?;
            }
        }
        let notify = (changed || lists.is_some()) && !self.pending(&tx)?;
        let written = tx.execute(
            "UPDATE daily_tray_v1 SET epoch=epoch+1,version=version+?,observed_ms=max(observed_ms,?),
             size=?,runtime=?,session=? WHERE principal=? AND deployment=? AND epoch=?",
            params![notify,at,sql_count(authors.len())?,self.runtime,session.to_be_bytes(),p,d,self.epoch],
        )?;
        if let Some(lists) = lists {
            self.replace_social(&tx, session, lists)?;
        }
        if written != 1 || !current() {
            return Err(CacheScopeChanged);
        }
        let finished = now()?;
        if deadline.is_some_and(|end| end <= finished) {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        publish();
        Ok(())
    }

    /// An authoritative withdrawal wins over competing positive reads, but
    /// never crosses a replaced owner, storage handle or live-session guard.
    pub fn withdraw(
        &self,
        db: &Storage,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let (p, d) = self.keys();
        let mut actual = Self::identify(&tx, p, d, &self.account)?;
        actual.epoch = self.epoch;
        if actual != *self {
            return Err(CacheScopeChanged);
        }
        withdraw_tx(&tx, p, d)?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}
