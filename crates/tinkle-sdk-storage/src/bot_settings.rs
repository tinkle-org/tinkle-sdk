//! Installation-bound sealed bot settings. Recovery contains read selectors only.
use super::*;
use crate::updates::bots::Selector;
use StorageError::CacheScopeChanged;

pub const MAX_WATCHES: usize = 1024;

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS bot_settings_v1(
            principal TEXT NOT NULL, account TEXT NOT NULL, bot INTEGER NOT NULL,
            recipient INTEGER NOT NULL, selector BLOB NOT NULL CHECK(length(selector)=32),
            recovery BLOB CHECK(length(recovery)=156), value BLOB CHECK(length(value) BETWEEN 68 AND 131140),
            session BLOB CHECK(length(session)=16),
            PRIMARY KEY(principal,account,selector));
         CREATE TRIGGER IF NOT EXISTS bot_clear_insert AFTER INSERT ON cache_incarnations BEGIN
            DELETE FROM bot_settings_v1 WHERE principal=NEW.principal;
         END;
         CREATE TRIGGER IF NOT EXISTS bot_clear_update AFTER UPDATE OF incarnation ON cache_incarnations BEGIN
            DELETE FROM bot_settings_v1 WHERE principal=NEW.principal;
         END;
         CREATE TRIGGER IF NOT EXISTS bot_display_insert AFTER INSERT ON bot_settings_v1 BEGIN
            INSERT INTO display_revisions_v1 VALUES(NEW.principal,1)
            ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
         END;
         CREATE TRIGGER IF NOT EXISTS bot_display_update AFTER UPDATE OF value ON bot_settings_v1 BEGIN
            INSERT INTO display_revisions_v1 VALUES(NEW.principal,1)
            ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
         END;"
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bot_settings_commit_watch_and_wipe_are_scoped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bots.sqlite");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let scope = Scope {
            principal: "user:42".into(),
            account: "a".into(),
            incarnation: 0,
            session: 93,
        };
        let pass = cloud::Pass {
            principal: scope.principal.clone(),
            id: 17,
            incarnation: 0,
        };
        pass.begin(&db).unwrap();
        let key = Selector {
            bot: 72,
            recipient: true,
            fingerprint: [1; 32],
        };
        scope
            .remember(&db, vec![(key, vec![4; 156])], || true)
            .unwrap();
        let before = scope.local(&db, key).unwrap();
        assert!(before.1.is_none());
        assert!(scope
            .publish(&db, &pass, vec![(key, vec![5; 69])], None, || false)
            .is_err());
        assert_eq!(scope.local(&db, key).unwrap(), before);
        scope
            .publish(&db, &pass, vec![(key, vec![5; 69])], None, || true)
            .unwrap();
        assert!(scope.local(&db, key).unwrap().0 > before.0);
        assert!(Scope {
            account: "b".into(),
            ..scope.clone()
        }
        .local(&db, key)
        .unwrap()
        .1
        .is_none());
        drop(db);
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        assert!(scope.local(&db, key).unwrap().1.is_some());
        let replacement = Scope {
            session: 94,
            ..scope.clone()
        };
        assert!(replacement.local(&db, key).unwrap().1.is_none());
        replacement
            .publish(&db, &pass, vec![(key, vec![6; 69])], None, || true)
            .unwrap();
        db.retire_community_session(&scope.principal, scope.session)
            .unwrap();
        let (visible, value) = replacement.local(&db, key).unwrap();
        assert_eq!(value, Some(vec![6; 69]));
        db.retire_community_session(&scope.principal, replacement.session)
            .unwrap();
        let (hidden, value) = replacement.local(&db, key).unwrap();
        assert!(hidden > visible && value.is_none());
        assert_eq!(
            scope.withdraw(&db, &pass, vec![], || true).unwrap().len(),
            1
        );
        assert!(scope.local(&db, key).unwrap().1.is_none());
        db.clear_principal("user:42").unwrap();
        assert!(scope.local(&db, key).is_err());
        assert!(scope
            .publish(&db, &pass, vec![(key, vec![5; 69])], None, || true)
            .is_err());
    }
}

#[derive(Clone)]
pub struct Scope {
    pub principal: String,
    pub account: String,
    pub incarnation: u64,
    pub session: u128,
}

pub type Watch = (Selector, Vec<u8>);

impl Scope {
    fn check(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        check_account_principal(&self.principal)?;
        if self.account.is_empty()
            || Storage::cache_incarnation(tx, &self.principal)? != self.incarnation
        {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    pub fn local(
        &self,
        db: &Storage,
        key: Selector,
    ) -> Result<(i64, Option<Vec<u8>>), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check(&tx)?;
        let value = tx
            .query_row(
                "SELECT value FROM bot_settings_v1 WHERE principal=? AND account=?
             AND selector=? AND bot=? AND recipient=? AND session=? AND value IS NOT NULL",
                params![
                    self.principal,
                    self.account,
                    key.fingerprint,
                    key.bot,
                    key.recipient,
                    self.session.to_be_bytes(),
                ],
                |r| r.get(0),
            )
            .optional()?;
        Ok((
            chat_queries::observation_revision(&tx, &self.principal)?,
            value,
        ))
    }

    /// A pending exact read survives interruption. Never store a mutation payload.
    pub fn remember(
        &self,
        db: &Storage,
        watches: Vec<Watch>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        self.save_watches(&tx, watches)?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    fn save_watches(&self, tx: &Transaction<'_>, watches: Vec<Watch>) -> Result<(), StorageError> {
        for (s, recovery) in watches {
            tx.execute(
                "INSERT INTO bot_settings_v1 VALUES(?,?,?,?,?,?,NULL,NULL)
                ON CONFLICT DO UPDATE SET recovery=excluded.recovery,value=NULL,session=NULL",
                params![
                    self.principal,
                    self.account,
                    s.bot,
                    s.recipient,
                    s.fingerprint,
                    recovery
                ],
            )?;
        }
        let count:i64=tx.query_row(
            "SELECT count(*) FROM bot_settings_v1 WHERE principal=? AND account=? AND recovery IS NOT NULL",
            params![self.principal,self.account],|r|r.get(0)
        )?;
        if count > MAX_WATCHES as i64 {
            // Never discard an unresolved recipient read to admit another watch.
            let removed = tx.execute(
                "DELETE FROM bot_settings_v1 WHERE rowid IN (
                 SELECT rowid FROM bot_settings_v1 WHERE principal=? AND account=?
                 AND recovery IS NOT NULL AND value IS NOT NULL ORDER BY rowid LIMIT ?)",
                params![self.principal, self.account, count - MAX_WATCHES as i64],
            )?;
            if removed as i64 != count - MAX_WATCHES as i64 {
                return Err(CacheScopeChanged);
            }
        }
        Ok(())
    }

    pub fn withdraw(
        &self,
        db: &Storage,
        pass: &cloud::Pass,
        hints: Vec<Watch>,
        current: impl FnOnce() -> bool,
    ) -> Result<Vec<Watch>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        pass.check(&tx)?;
        if pass.principal != self.principal {
            return Err(CacheScopeChanged);
        }
        self.save_watches(&tx, hints)?;
        let args = params![self.principal, self.account];
        tx.execute(
            "UPDATE bot_settings_v1 SET value=NULL,session=NULL WHERE principal=? AND account=? AND value IS NOT NULL",
            args,
        )?;
        tx.execute(
            "DELETE FROM bot_settings_v1 WHERE principal=? AND account=? AND recovery IS NULL",
            args,
        )?;
        let watches = tx
            .prepare(
                "SELECT bot,recipient,selector,recovery FROM bot_settings_v1
            WHERE principal=? AND account=? ORDER BY recipient DESC,rowid DESC LIMIT ?",
            )?
            .query_map(
                params![self.principal, self.account, MAX_WATCHES as i64],
                |r| {
                    Ok((
                        Selector {
                            bot: r.get(0)?,
                            recipient: r.get(1)?,
                            fingerprint: r.get(2)?,
                        },
                        r.get(3)?,
                    ))
                },
            )?
            .collect::<Result<_, _>>()?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(watches)
    }

    pub fn publish(
        &self,
        db: &Storage,
        pass: &cloud::Pass,
        rows: Vec<(Selector, Vec<u8>)>,
        owned: Option<Vec<i64>>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check(&tx)?;
        pass.check(&tx)?;
        if pass.principal != self.principal {
            return Err(CacheScopeChanged);
        }
        if let Some(ids) = owned {
            let args = params![self.principal, self.account];
            let previous=tx.prepare("SELECT DISTINCT bot FROM bot_settings_v1 WHERE principal=? AND account=? AND recipient=0 AND bot>0")?
                .query_map(args,|r|r.get::<_,i64>(0))?.collect::<Result<Vec<_>,_>>()?;
            for id in previous.into_iter().filter(|id| !ids.contains(id)) {
                tx.execute("DELETE FROM bot_settings_v1 WHERE principal=? AND account=? AND bot=? AND recipient=0",params![self.principal,self.account,id])?;
            }
        }
        for (s, value) in rows {
            tx.execute(
                "INSERT INTO bot_settings_v1 VALUES(?,?,?,?,?,NULL,?,?)
                ON CONFLICT DO UPDATE SET value=excluded.value,session=excluded.session",
                params![
                    self.principal,
                    self.account,
                    s.bot,
                    s.recipient,
                    s.fingerprint,
                    value,
                    self.session.to_be_bytes(),
                ],
            )?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}
