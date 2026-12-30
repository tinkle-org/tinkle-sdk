//! Installation-bound sealed bot settings. Recovery contains read selectors only.
use super::*;
use crate::updates::bots::Selector;
use StorageError::CacheScopeChanged;

pub const MAX_WATCHES: usize = 1024;

const COLUMNS: &str = "principal TEXT NOT NULL, account TEXT NOT NULL, bot INTEGER NOT NULL,
    recipient INTEGER NOT NULL, selector BLOB NOT NULL CHECK(length(selector)=32),
    recovery BLOB CHECK(length(recovery)=156), value BLOB CHECK(length(value) BETWEEN 68 AND 131140),
    session BLOB CHECK(length(session)=16)";
const COLUMN_NAMES: &str = "principal,account,bot,recipient,selector,recovery,value,session";
const SCOPED_KEY: &str = "principal,account,bot,recipient,selector";
const DRAFT_KEY: &str = "principal,account,selector";
const TRIGGERS: &str = "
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
    END;
    CREATE TRIGGER IF NOT EXISTS bot_display_delete AFTER DELETE ON bot_settings_v1
    WHEN OLD.value IS NOT NULL BEGIN
        INSERT INTO display_revisions_v1 VALUES(OLD.principal,1)
        ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
    END;";

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    let (columns, key, count): (Option<String>, Option<String>, i64) = tx.query_row(
        "SELECT group_concat(name ORDER BY cid),
                group_concat(CASE WHEN pk>0 THEN name END ORDER BY pk), count(*)
         FROM pragma_table_info('bot_settings_v1')",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    match (columns.as_deref(), key.as_deref(), count) {
        (Some(COLUMN_NAMES), Some(SCOPED_KEY), 8) => {}
        (Some(COLUMN_NAMES), Some(DRAFT_KEY), 8) => {
            // Preserve watch ordering, and remove the triggers on the other table
            // so SQLite can validate the schema during the rename.
            tx.execute_batch(&format!(
                "CREATE TABLE bot_settings_v1_upgrade({COLUMNS}, PRIMARY KEY({SCOPED_KEY}));
                 INSERT INTO bot_settings_v1_upgrade(rowid,{COLUMN_NAMES})
                 SELECT rowid,{COLUMN_NAMES} FROM bot_settings_v1;
                 DROP TRIGGER IF EXISTS bot_clear_insert;
                 DROP TRIGGER IF EXISTS bot_clear_update;
                 DROP TABLE bot_settings_v1;
                 ALTER TABLE bot_settings_v1_upgrade RENAME TO bot_settings_v1;"
            ))?;
        }
        (None, None, 0) if !tx.table_exists(None, "bot_settings_v1")? => {
            tx.execute_batch(&format!(
                "CREATE TABLE bot_settings_v1({COLUMNS}, PRIMARY KEY({SCOPED_KEY}));"
            ))?;
        }
        _ => return Err(StorageError::Corrupt("invalid bot settings schema".into())),
    }
    tx.execute_batch(TRIGGERS)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn begin(db: &Storage) -> (Scope, cloud::Pass) {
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
        pass.begin(db).unwrap();
        (scope, pass)
    }

    #[test]
    fn bot_settings_commit_watch_and_wipe_are_scoped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bots.sqlite");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let (scope, pass) = begin(&db);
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

    #[test]
    fn bot_settings_keep_equal_fingerprints_in_distinct_bots_and_lanes() {
        let db = Storage::open_in_memory().unwrap();
        let (scope, pass) = begin(&db);
        let keys = [(72, false), (73, false), (72, true)].map(|(bot, recipient)| Selector {
            bot,
            recipient,
            fingerprint: [1; 32],
        });
        let watches = keys
            .into_iter()
            .zip(1..)
            .map(|(key, marker)| (key, vec![marker; 156]))
            .collect::<Vec<_>>();
        scope.remember(&db, watches.clone(), || true).unwrap();
        let rows = keys
            .into_iter()
            .zip(4..)
            .map(|(key, marker)| (key, vec![marker; 69]))
            .collect::<Vec<_>>();
        scope
            .publish(&db, &pass, rows.clone(), None, || true)
            .unwrap();
        for (key, value) in rows {
            assert_eq!(scope.local(&db, key).unwrap().1, Some(value));
        }
        let recovered = scope.withdraw(&db, &pass, vec![], || true).unwrap();
        assert_eq!(recovered.len(), watches.len());
        assert!(watches.iter().all(|row| recovered.contains(row)));
    }

    #[test]
    fn bot_settings_ownership_prune_advances_revision_only_for_visible_rows() {
        let db = Storage::open_in_memory().unwrap();
        let (scope, pass) = begin(&db);
        let key = Selector {
            bot: 72,
            recipient: false,
            fingerprint: [1; 32],
        };
        let hidden = Selector { bot: 73, ..key };
        scope
            .remember(&db, vec![(hidden, vec![4; 156])], || true)
            .unwrap();
        scope
            .publish(&db, &pass, vec![(key, vec![5; 69])], None, || true)
            .unwrap();
        let visible = scope.local(&db, key).unwrap();
        assert_eq!(visible.1, Some(vec![5; 69]));
        scope
            .publish(&db, &pass, vec![], Some(vec![72]), || true)
            .unwrap();
        assert_eq!(scope.local(&db, key).unwrap(), visible);
        scope
            .publish(&db, &pass, vec![], Some(vec![]), || true)
            .unwrap();
        let (revision, value) = scope.local(&db, key).unwrap();
        assert!(revision > visible.0);
        assert!(value.is_none());
    }

    #[test]
    fn bot_settings_migrate_draft_v14_without_losing_rows_or_triggers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old-bots.sqlite");
        let path = path.to_str().unwrap();
        let db = Storage::open(path).unwrap();
        let (scope, pass) = begin(&db);
        let identity = db.authored_cache_identity().unwrap();
        let key = Selector {
            bot: 72,
            recipient: false,
            fingerprint: [1; 32],
        };
        let target = "target:user:7";
        db.save_checkpoint(&scope.principal, target, 19).unwrap();
        {
            let conn = db.lock().unwrap();
            conn.execute_batch(&format!(
                "DROP TABLE bot_settings_v1;
                 CREATE TABLE bot_settings_v1({COLUMNS}, PRIMARY KEY({DRAFT_KEY}));
                 {TRIGGERS}
                 DROP TRIGGER bot_display_delete;
                 INSERT INTO cache_incarnations VALUES('user:43',1);
                 CREATE TRIGGER stop_bot_upgrade BEFORE UPDATE ON meta
                 WHEN NEW.key='schema_version'
                 BEGIN SELECT RAISE(ABORT,'interrupted bot upgrade'); END;"
            ))
            .unwrap();
            conn.execute(
                "INSERT INTO bot_settings_v1(rowid,principal,account,bot,recipient,selector,recovery,value,session)
                 VALUES(17,?,?,?,?,?,?,?,?)",
                params![
                    scope.principal,
                    scope.account,
                    key.bot,
                    key.recipient,
                    key.fingerprint,
                    vec![4u8; 156],
                    vec![5u8; 69],
                    scope.session.to_be_bytes(),
                ],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO bot_settings_v1
                 SELECT 'user:43',account,bot,recipient,selector,recovery,value,session
                 FROM bot_settings_v1 WHERE rowid=17",
                [],
            )
            .unwrap();
        }
        let before = scope.local(&db, key).unwrap();
        drop(db);
        let reopen = || Storage::open_existing(path, &identity);
        assert!(matches!(
            reopen(),
            Err(StorageError::Unavailable(message)) if message == "interrupted bot upgrade"
        ));
        {
            let conn = Connection::open(path).unwrap();
            let pk: i64 = conn
                .query_row(
                    "SELECT pk FROM pragma_table_info('bot_settings_v1') WHERE name='selector'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(pk, 3);
            assert!(!conn.table_exists(None, "bot_settings_v1_upgrade").unwrap());
            conn.execute_batch("DROP TRIGGER stop_bot_upgrade").unwrap();
        }

        let db = reopen().unwrap();
        assert_eq!(scope.local(&db, key).unwrap(), before);
        assert_eq!(before.1, Some(vec![5; 69]));
        assert_eq!(
            db.load_checkpoint(&scope.principal, target).unwrap(),
            Some(19)
        );
        let recovered = scope.withdraw(&db, &pass, vec![], || true).unwrap();
        assert_eq!(recovered.len(), 1);
        assert!(recovered.contains(&(key, vec![4; 156])));
        let conn = db.lock().unwrap();
        let rowid: i64 = conn
            .query_row(
                "SELECT rowid FROM bot_settings_v1 WHERE principal='user:42'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(rowid, 17);
        conn.execute_batch(
            "INSERT INTO cache_incarnations VALUES('user:42',1);
             UPDATE cache_incarnations SET incarnation=2 WHERE principal='user:43';",
        )
        .unwrap();
        let count: i64 = conn
            .query_row("SELECT count(*) FROM bot_settings_v1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn bot_settings_install_refuses_unknown_layouts() {
        for tail in [
            "PRIMARY KEY(principal,selector)",
            "extra BLOB, PRIMARY KEY(principal,account,selector)",
        ] {
            let mut conn = Connection::open_in_memory().unwrap();
            let tx = conn.transaction().unwrap();
            tx.execute_batch(&format!("CREATE TABLE bot_settings_v1({COLUMNS}, {tail});"))
                .unwrap();
            assert!(matches!(install(&tx), Err(StorageError::Corrupt(_))));
        }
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
             AND bot=? AND recipient=? AND selector=? AND session=? AND value IS NOT NULL",
                params![
                    self.principal,
                    self.account,
                    key.bot,
                    key.recipient,
                    key.fingerprint,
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
                ON CONFLICT(principal,account,bot,recipient,selector)
                DO UPDATE SET recovery=excluded.recovery,value=NULL,session=NULL",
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
                ON CONFLICT(principal,account,bot,recipient,selector)
                DO UPDATE SET value=excluded.value,session=excluded.session",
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
