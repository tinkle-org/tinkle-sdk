//! Recipient-owned negative projection and repair barriers. No account values are replayed.
use super::*;
use std::collections::BTreeSet;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS recipient_account_scope_v1(
 principal TEXT NOT NULL, deployment TEXT NOT NULL, scope TEXT NOT NULL,
 profile_deployment TEXT NOT NULL, enrollment TEXT NOT NULL,
 PRIMARY KEY(principal,deployment),
 FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_account_work_v1(
 principal TEXT NOT NULL, deployment TEXT NOT NULL, kind INTEGER NOT NULL CHECK(kind BETWEEN 1 AND 5),
 selector INTEGER NOT NULL CHECK(selector>=0), revision INTEGER NOT NULL CHECK(revision>=0),
 PRIMARY KEY(principal,deployment,kind,selector),
 FOREIGN KEY(principal,deployment) REFERENCES recipient_account_scope_v1 ON DELETE CASCADE);";

/// The supervisor supplies the protected account binding, not selectors from a page.
/// These are invalidations only; NULL projections remain unknown until their read owner commits.
#[derive(Default, Clone)]
pub struct AccountWithdrawal {
    pub scope: String,
    pub profile_deployment: String,
    pub enrollment: String,
    pub contacts: bool,
    pub blocked: bool,
    pub all_users: bool,
    pub users: BTreeSet<i64>,
    pub profile: bool,
    pub slots: BTreeSet<u8>,
}

impl AccountWithdrawal {
    pub fn is_empty(&self) -> bool {
        !self.contacts
            && !self.blocked
            && !self.all_users
            && self.users.is_empty()
            && !self.profile
            && self.slots.is_empty()
    }

    pub(super) fn apply(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        let p = &pos.pass.principal;
        if !p
            .strip_prefix("user:")
            .and_then(|v| v.parse::<i64>().ok())
            .is_some_and(|id| id > 0 && *p == format!("user:{id}"))
            || self.scope.is_empty()
            || self.scope.len() > 256
            || !crate::valid_account_scope_key(&self.profile_deployment)
            || !crate::valid_account_scope_key(&self.enrollment)
            || self.users.len() > 32
            || self
                .users
                .iter()
                .any(|id| *id <= 0 || *p == format!("user:{id}"))
            || self.slots.iter().any(|s| !(1..=12).contains(s))
        {
            return Err(StorageError::InvalidInput(
                "invalid recipient account scope".into(),
            ));
        }
        // The parent position already exists for page/negative-only writes.
        tx.execute(
            "INSERT OR IGNORE INTO recipient_account_scope_v1 VALUES(?,?,?,?,?)",
            params![
                p,
                pos.deployment,
                self.scope,
                self.profile_deployment,
                self.enrollment
            ],
        )?;
        let matches: bool = tx.query_row(
            "SELECT scope=?3 AND profile_deployment=?4 AND enrollment=?5
            FROM recipient_account_scope_v1 WHERE principal=?1 AND deployment=?2",
            params![
                p,
                pos.deployment,
                self.scope,
                self.profile_deployment,
                self.enrollment
            ],
            |r| r.get(0),
        )?;
        if !matches {
            return Err(StorageError::CacheScopeChanged);
        }
        let record = |kind: i64, selector: i64, revision: i64| -> Result<(), StorageError> {
            tx.execute("INSERT INTO recipient_account_work_v1 VALUES(?,?,?,?,?)
                ON CONFLICT(principal,deployment,kind,selector) DO UPDATE SET revision=excluded.revision",
                params![p,pos.deployment,kind,selector,revision])?;
            Ok(())
        };
        let s = &self.scope;
        if self.contacts || self.blocked || self.all_users || !self.users.is_empty() {
            tx.execute(
                "INSERT INTO directory_v1(principal,scope,user_id,revision) VALUES(?1,?2,0,1)
                ON CONFLICT(principal,scope,user_id) DO UPDATE SET revision=revision+1",
                (p, s),
            )?;
            let revision: i64 = tx.query_row(
                "SELECT revision FROM directory_v1 WHERE principal=? AND scope=? AND user_id=0",
                (p, s),
                |r| r.get(0),
            )?;
            if self.contacts {
                tx.execute("UPDATE directory_v1 SET contacts=NULL,saved=NULL WHERE principal=? AND scope=? AND user_id=0",(p,s))?;
                record(1, 1, revision)?;
                record(1, 2, revision)?;
            }
            if self.blocked {
                tx.execute("UPDATE directory_v1 SET blocked=NULL WHERE principal=? AND scope=? AND user_id=0",(p,s))?;
                record(1, 3, revision)?;
            }
            if self.all_users {
                tx.execute("UPDATE directory_v1 SET basic=NULL,extended=NULL WHERE principal=? AND scope=? AND user_id>0",(p,s))?;
                record(3, 0, revision)?;
            }
            for id in &self.users {
                tx.execute("INSERT INTO directory_v1(principal,scope,user_id,revision) VALUES(?,?,?,?)
                    ON CONFLICT(principal,scope,user_id) DO UPDATE SET basic=NULL,extended=NULL,revision=excluded.revision",
                    params![p,s,id,revision])?;
                record(2, *id, revision)?;
            }
        }
        let revision: i64 = tx.query_row("SELECT coalesce(max(revision),0)+1 FROM account_preferences_v1 WHERE principal=? AND scope=?",(p,s),|r|r.get(0))?;
        for slot in &self.slots {
            tx.execute("INSERT INTO account_preferences_v1(principal,scope,slot,revision) VALUES(?,?,?,?)
                ON CONFLICT(principal,scope,slot) DO UPDATE SET revision=excluded.revision,generation=NULL,payload=NULL",
                params![p,s,slot,revision])?;
            record(4, i64::from(*slot), revision)?;
        }
        if self.profile {
            tx.execute("INSERT INTO self_profile_v1(principal,deployment,enrollment,revision) VALUES(?,?,?,1)
                ON CONFLICT(principal,deployment,enrollment) DO UPDATE SET revision=revision+1,phone=NULL,display_name=NULL",
                params![p,self.profile_deployment,self.enrollment])?;
            let revision = tx.query_row("SELECT revision FROM self_profile_v1 WHERE principal=? AND deployment=? AND enrollment=?",
                params![p,self.profile_deployment,self.enrollment],|r|r.get(0))?;
            record(5, 0, revision)?;
        }
        // Bound per-peer bookkeeping without ever refusing a new negative hint.
        let peers: i64 = tx.query_row("SELECT count(*) FROM recipient_account_work_v1 WHERE principal=? AND deployment=? AND kind=2",params![p,pos.deployment],|r|r.get(0))?;
        if peers > 128 {
            tx.execute("UPDATE directory_v1 SET basic=NULL,extended=NULL WHERE principal=? AND scope=? AND user_id>0",(p,s))?;
            tx.execute("DELETE FROM recipient_account_work_v1 WHERE principal=? AND deployment=? AND kind=2",params![p,pos.deployment])?;
            record(3, 0, 0)?;
        }
        Ok(())
    }
}

impl Position {
    /// Read-owner wakes to reissue after a restart: directory, settings, profile, sessions.
    pub fn account_repair(&self, db: &Storage) -> Result<(bool, bool, bool, bool), StorageError> {
        let conn = db.lock()?;
        Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM recipient_account_work_v1 WHERE principal=?1 AND deployment=?2 AND kind IN (1,2,3)),
            EXISTS(SELECT 1 FROM recipient_account_work_v1 WHERE principal=?1 AND deployment=?2 AND kind=4 AND selector<>12),
            EXISTS(SELECT 1 FROM recipient_account_work_v1 WHERE principal=?1 AND deployment=?2 AND kind=5),
            EXISTS(SELECT 1 FROM recipient_account_work_v1 WHERE principal=?1 AND deployment=?2 AND kind=4 AND selector=12)",
            params![self.pass.principal,self.deployment],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?)
    }

    /// On a blocked mixed page, commit only negative evidence and repair work at the OLD token.
    /// The revision fences every already-captured page, even if no display row existed.
    pub fn withdraw_account(
        mut self,
        db: &Storage,
        work: &AccountWithdrawal,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        if self.checkpoint().is_none() {
            return Err(StorageError::CacheScopeChanged);
        }
        work.apply(&tx, &self)?;
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(StorageError::CacheScopeChanged)?;
        self.pending = Pending::Refresh;
        // Repair does not consume the rejected page; the old token must be polled again.
        self.partial = true;
        self.demand.sessions |= work.slots.contains(&12);
        tx.execute("UPDATE recipient_updates_v1 SET revision=?,pending=2,partial=1,sessions=? WHERE principal=? AND deployment=?",
            params![self.revision,self.demand.sessions,self.pass.principal,self.deployment])?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(self)
    }
}

pub(super) fn reset(tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
    let scope = tx.query_row("SELECT scope,profile_deployment,enrollment FROM recipient_account_scope_v1 WHERE principal=? AND deployment=?",
        params![pos.pass.principal,pos.deployment],|r| Ok(AccountWithdrawal {
            scope:r.get(0)?,profile_deployment:r.get(1)?,enrollment:r.get(2)?,
            contacts:true,blocked:true,all_users:true,profile:true,slots:(1..=12).collect(),
            ..Default::default()
        })).optional()?;
    if let Some(scope) = scope {
        scope.apply(tx, pos)?;
    }
    Ok(())
}

pub(super) fn finish(tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
    let p = &pos.pass.principal;
    let mut stmt = tx.prepare(
        "SELECT kind,selector,w.revision,scope,profile_deployment,enrollment
        FROM recipient_account_work_v1 w JOIN recipient_account_scope_v1 USING(principal,deployment)
        WHERE principal=? AND deployment=?",
    )?;
    let mut rows = stmt.query(params![p, pos.deployment])?;
    while let Some(row) = rows.next()? {
        let (kind, id, revision, s, d, e): (i64, i64, i64, String, String, String) = (
            row.get(0)?,
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            row.get(4)?,
            row.get(5)?,
        );
        let ready: bool = match kind {
            1 => {
                let column = match id {1=>"contacts",2=>"saved",3=>"blocked",_=>return Err(StorageError::CacheScopeChanged)};
                tx.query_row(&format!("SELECT EXISTS(SELECT 1 FROM directory_v1 WHERE principal=? AND scope=? AND user_id=0 AND revision>? AND {column} IS NOT NULL)"),params![p,s,revision],|r|r.get(0))?
            }
            2 => tx.query_row("SELECT EXISTS(SELECT 1 FROM directory_v1 WHERE principal=? AND scope=? AND user_id=? AND revision>? AND basic IS NOT NULL AND extended IS NOT NULL)",params![p,s,id,revision],|r|r.get(0))?,
            3 => !tx.query_row::<bool,_,_>("SELECT EXISTS(SELECT 1 FROM directory_v1 WHERE principal=? AND scope=? AND user_id>0 AND (basic IS NULL OR extended IS NULL))",params![p,s],|r|r.get(0))?,
            4 => tx.query_row("SELECT EXISTS(SELECT 1 FROM account_preferences_v1 WHERE principal=? AND scope=? AND slot=? AND revision>? AND payload IS NOT NULL)",params![p,s,id,revision],|r|r.get(0))?,
            // NULL is also used for invalidation; it cannot independently prove a completed reread.
            5 => tx.query_row("SELECT EXISTS(SELECT 1 FROM self_profile_v1 WHERE principal=? AND deployment=? AND enrollment=? AND revision>? AND phone IS NOT NULL AND display_name IS NOT NULL)",params![p,d,e,revision],|r|r.get(0))?,
            _ => return Err(StorageError::CacheScopeChanged),
        };
        if !ready {
            return Err(StorageError::CacheScopeChanged);
        }
    }
    drop(rows);
    drop(stmt);
    tx.execute(
        "DELETE FROM recipient_account_work_v1 WHERE principal=? AND deployment=?",
        params![p, pos.deployment],
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "account_tests.rs"]
mod tests;
