//! Owner-only display snapshots. These are neither call controls nor evidence of
//! participation. Only a complete authorized traversal may replace a list.
use super::*;
use crate::updates::calls::Fact;
use rusqlite::TransactionBehavior::Immediate;
use std::collections::HashSet;
use StorageError::CacheScopeChanged;

pub(crate) mod floors;
pub mod groups;
mod rows;
#[cfg(test)]
mod tests;

/// A terminal history row. Group and direct IDs occupy different namespaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalCallHistoryEntry {
    pub id: i64,
    pub group: bool,
    pub peer_id: i64,
    pub event: String,
    pub ended_at_millis: i64,
    pub duration_seconds: Option<u32>,
}

/// Shared direct-call display state, never a session, endpoint or media grant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalActiveCall {
    pub id: i64,
    pub peer_id: i64,
    pub incoming: bool,
    pub state: String,
    pub expires_at_millis: Option<i64>,
    pub video: bool,
    pub relay_supported: bool,
}

/// `None` means unknown, not a confirmed empty response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalCallLists {
    pub revision: i64,
    pub history: Option<Vec<LocalCallHistoryEntry>>,
    pub active: Option<Vec<LocalActiveCall>>,
}

/// A pre-dispatch fence. History and active reads advance independently, even
/// for an unchanged result or a withdrawal of an already hidden collection.
#[derive(Clone)]
pub struct CallListScope {
    principal: String,
    deployment: String,
    account: String,
    database: String,
    incarnation: u64,
    history_epoch: i64,
    active_epoch: i64,
}

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    // Never replace a lost deletion guard with an empty table on reopen.
    let tables: i64 = tx.query_row(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN
         ('call_lists_v1','call_history_v1','call_active_v1','call_removed_v1')",
        [],
        |r| r.get(0),
    )?;
    let upgrade = !tx.table_exists(None, "call_direct_floors_v1")?;
    if tables != 4 && !(upgrade && tables == 0) {
        return Err(StorageError::Corrupt("incomplete call storage".into()));
    }
    if upgrade
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM meta WHERE key='call_direct_floors_v1')",
            [],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Err(StorageError::Corrupt("missing direct call floors".into()));
    }
    tx.execute_batch(include_str!("call_lists/schema.sql"))?;
    // Keep the original bounded count and its withdrawal triggers intact.
    // Older clients fail closed on an extended list (row count mismatch).
    if !Storage::has_column(tx, "call_lists_v1", "history_extra")? {
        tx.execute_batch("ALTER TABLE call_lists_v1 ADD COLUMN history_extra INTEGER NOT NULL DEFAULT 0 CHECK(history_extra BETWEEN 0 AND 2100);")?;
    }
    groups::install(tx)?;
    if upgrade {
        floors::upgrade(tx)?;
        tx.execute("INSERT INTO meta VALUES('call_direct_floors_v1','1')", [])?;
    }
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

/// Called by the committed observation clock. Retire timed rows once, without
/// turning a stale last row into proof of an empty active list.
pub(crate) fn expire(tx: &Transaction<'_>, principal: &str) -> Result<(), StorageError> {
    groups::expire(tx, principal, now()?)?;
    expire_at(tx, principal, now()?)
}

fn expire_at(tx: &Transaction<'_>, principal: &str, at: i64) -> Result<(), StorageError> {
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM call_active_v1 WHERE principal=? AND expires<=?)",
        (principal, at),
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    tx.execute(
        "UPDATE call_lists_v1 AS l SET observed_ms=max(observed_ms,?2),
         active_epoch=active_epoch+1,version=version+1,
         active_count=nullif((SELECT count(*) FROM call_active_v1 a
            WHERE a.principal=?1 AND a.deployment=l.deployment AND (expires IS NULL OR expires>?2)),0),
         session=CASE WHEN EXISTS(SELECT 1 FROM call_active_v1 a
            WHERE a.principal=?1 AND a.deployment=l.deployment AND (expires IS NULL OR expires>?2))
            THEN session END
         WHERE principal=?1 AND EXISTS(SELECT 1 FROM call_active_v1 a
            WHERE a.principal=?1 AND a.deployment=l.deployment AND expires<=?2)",
        (principal, at),
    )?;
    tx.execute(
        "DELETE FROM call_active_v1 WHERE principal=? AND expires<=?",
        (principal, at),
    )?;
    Ok(())
}

struct State {
    history_count: Option<usize>,
    active_count: Option<usize>,
    session: Option<[u8; 16]>,
    observed_ms: i64,
}

fn sql_count(n: usize) -> Result<i64, StorageError> {
    i64::try_from(n).map_err(|_| CacheScopeChanged)
}

fn count(value: Option<i64>) -> Result<Option<usize>, StorageError> {
    value
        .map(|n| usize::try_from(n).map_err(|_| CacheScopeChanged))
        .transpose()
}

impl Storage {
    /// Retire only the active observation owned by this exact session. A late
    /// teardown cannot clear another session's rows or touch terminal history.
    #[doc(hidden)]
    pub fn retire_call_session(&self, principal: &str, session: u128) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        tx.execute(
            "UPDATE call_lists_v1 SET active_count=NULL,session=NULL,
             active_epoch=active_epoch+1,version=version+1 WHERE principal=? AND session=?",
            params![principal, session.to_be_bytes()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Capture before issuing either read or an explicit deletion command.
    pub fn call_list_scope(
        &self,
        principal: &str,
        deployment: &str,
        account: &str,
        incarnation: u64,
    ) -> Result<CallListScope, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let mut scope = CallListScope::identify(&tx, principal, deployment, account)?;
        if scope.incarnation != incarnation {
            return Err(CacheScopeChanged);
        }
        tx.execute(
            "INSERT INTO call_lists_v1(principal,deployment,account,database_id,cache)
             VALUES(?,?,?,?,?) ON CONFLICT(principal,deployment) DO NOTHING",
            params![
                principal,
                deployment,
                account,
                scope.database,
                i64::try_from(incarnation).map_err(|_| CacheScopeChanged)?
            ],
        )?;
        scope.load(&tx)?.ok_or(CacheScopeChanged)?;
        tx.commit()?;
        Ok(scope)
    }

    /// Read a committed revision. A matching live session is required only
    /// for the active list; history survives a process restart.
    pub fn local_call_lists(
        &self,
        principal: &str,
        deployment: &str,
        account: &str,
        session: Option<u128>,
        revision: i64,
    ) -> Result<LocalCallLists, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let mut scope = CallListScope::identify(&tx, principal, deployment, account)?;
        expire(&tx, principal)?;
        if chat_queries::observation_revision(&tx, principal)? != revision {
            tx.commit()?;
            return Err(CacheScopeChanged);
        }
        let mut result = LocalCallLists {
            revision,
            history: None,
            active: None,
        };
        let Some(state) = scope.load(&tx)? else {
            return Ok(result);
        };
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_updates_v1
             WHERE principal=? AND deployment=? AND pending=1)",
            (principal, deployment),
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(result);
        }
        result.history = scope.history(&tx, state.history_count)?;
        if session.is_some() && session.map(u128::to_be_bytes) == state.session {
            result.active = scope.active(&tx, state.active_count)?;
        }
        tx.commit()?;
        Ok(result)
    }
}

impl CallListScope {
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
        let incarnation = Storage::cache_incarnation(tx, p)?;
        let cache = i64::try_from(incarnation).map_err(|_| CacheScopeChanged)?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_installations_v1 WHERE principal=?
             AND (deployment<>? OR account<>? OR database_id<>? OR cache<>?))
             OR EXISTS(SELECT 1 FROM recipient_account_scope_v1
             WHERE principal=? AND deployment=? AND scope<>?)",
            params![p, d, account, database, cache, p, d, account],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(CacheScopeChanged);
        }
        Ok(Self {
            principal: p.to_owned(),
            deployment: d.to_owned(),
            account: account.to_owned(),
            database,
            incarnation,
            history_epoch: 0,
            active_epoch: 0,
        })
    }

    fn keys(&self) -> (&str, &str) {
        (&self.principal, &self.deployment)
    }

    fn load(&mut self, tx: &Transaction<'_>) -> Result<Option<State>, StorageError> {
        let row = tx
            .query_row(
                "SELECT account,database_id,cache,history_epoch,active_epoch,
             history_count+history_extra,active_count,session,observed_ms FROM call_lists_v1
             WHERE principal=? AND deployment=?",
                self.keys(),
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                    ))
                },
            )
            .optional()?;
        let Some((account, database, cache, history, active, h, a, session, observed_ms)) = row
        else {
            return Ok(None);
        };
        if account != self.account
            || database != self.database
            || u64::try_from(cache).ok() != Some(self.incarnation)
        {
            return Err(CacheScopeChanged);
        }
        self.history_epoch = history;
        self.active_epoch = active;
        Ok(Some(State {
            history_count: count(h)?,
            active_count: count(a)?,
            session,
            observed_ms,
        }))
    }

    fn write(
        &self,
        db: &Storage,
        current: impl FnOnce() -> bool,
        apply: impl FnOnce(&Transaction<'_>, &Self, State) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let mut actual = Self::identify(&tx, &self.principal, &self.deployment, &self.account)?;
        if actual.incarnation != self.incarnation || actual.database != self.database {
            return Err(CacheScopeChanged);
        }
        let state = actual.load(&tx)?.ok_or(CacheScopeChanged)?;
        apply(&tx, &actual, state)?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Publish whole lists together. Pair every display row with its original
    /// validated direct snapshot fact, in response order, even for expired rows.
    #[doc(hidden)]
    pub fn commit_observed(
        &self,
        db: &Storage,
        history: Option<&[LocalCallHistoryEntry]>,
        active: Option<(u128, &[LocalActiveCall], &[Fact])>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.write(db, current, |tx, actual, state| {
            if history.is_some() && actual.history_epoch != self.history_epoch
                || active.is_some() && actual.active_epoch != self.active_epoch
            {
                return Err(CacheScopeChanged);
            }
            if let Some(rows) = history {
                self.replace_history(tx, &state, rows)?;
            }
            if let Some((session, rows, facts)) = active {
                floors::observe_list(tx, self.keys(), rows, facts)?;
                self.replace_active(tx, &state, session, rows)?;
            }
            if let Some(rows) = history {
                floors::ended(
                    tx,
                    self.keys(),
                    rows.iter().filter(|r| !r.group).map(|r| r.id),
                )?;
            }
            Ok(())
        })
    }

    /// Negative evidence applies even if a competing positive read won first.
    pub fn withdraw(
        &self,
        db: &Storage,
        history: bool,
        active: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.write(db, current, |tx, _, _| {
            withdraw_tx(tx, &self.principal, &self.deployment, history, active)
        })
    }

    /// Only pass the confirmed `deleted` partition, never `unavailable`.
    /// Deletion wins over overlapping reads and survives reset and restart.
    pub fn remove(
        &self,
        db: &Storage,
        deleted: &[(bool, i64)],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.partition(db, deleted, &[], current)
    }

    /// Withhold unavailable references until a new authorized read. Only
    /// confirmed deletions create permanent floors, in the same transaction.
    pub fn partition(
        &self,
        db: &Storage,
        deleted: &[(bool, i64)],
        unavailable: &[(bool, i64)],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut seen = HashSet::new();
        if deleted.len() + unavailable.len() > 100
            || deleted
                .iter()
                .chain(unavailable)
                .any(|&k| k.1 <= 0 || !seen.insert(k))
        {
            return Err(StorageError::InvalidInput("invalid call removal".into()));
        }
        self.write(db, current, |tx, _, _| {
            let (p, d) = self.keys();
            let mut removed = 0;
            for &(group, id) in deleted {
                tx.execute(
                    "INSERT INTO call_removed_v1 VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
                    params![p, d, group, id],
                )?;
            }
            for &(group, id) in deleted.iter().chain(unavailable) {
                removed += tx.execute(
                    "DELETE FROM call_history_v1 WHERE principal=? AND deployment=? AND grouped=? AND id=?",
                    params![p, d, group, id],
                )?;
            }
            if !seen.is_empty() {
                floors::ended(tx, self.keys(), deleted.iter().filter(|r| !r.0).map(|r| r.1))?;
                tx.execute(
                    "UPDATE call_lists_v1 SET history_epoch=history_epoch+1,
                     history_count=min(1000,history_count+history_extra-?1),
                     history_extra=max(0,history_extra-?1),version=version+(?1>0)
                     WHERE principal=?2 AND deployment=?3",
                    params![sql_count(removed)?, p, d],
                )?;
            }
            Ok(())
        })
    }
}

/// Join the recipient page's negative transaction before any private reread.
pub(crate) fn withdraw_tx(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    history: bool,
    active: bool,
) -> Result<(), StorageError> {
    if history || active {
        tx.execute(
            "UPDATE call_lists_v1 SET history_epoch=history_epoch+?1,active_epoch=active_epoch+?2,
             version=version+((?1 AND history_count IS NOT NULL) OR (?2 AND active_count IS NOT NULL)),
             history_count=CASE WHEN NOT ?1 THEN history_count END,
             active_count=CASE WHEN NOT ?2 THEN active_count END,
             session=CASE WHEN NOT ?2 THEN session END WHERE principal=?3 AND deployment=?4",
            params![history, active, p, d],
        )?;
    }
    Ok(())
}
