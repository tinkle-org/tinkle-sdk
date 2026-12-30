//! Prearmed crash-recovery markers. Callers own authorization and must supply protected scopes.
use crate::{check_account_principal, valid_account_scope_key, Storage, StorageError};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS account_runtime_v1(
 principal TEXT NOT NULL CHECK(principal='user:'||CAST(substr(principal,6) AS INTEGER)
   AND CAST(substr(principal,6) AS INTEGER)>0),
 deployment TEXT NOT NULL CHECK(length(CAST(deployment AS BLOB)) BETWEEN 1 AND 256 AND instr(deployment,char(0))=0),
 enrollment TEXT NOT NULL CHECK(length(CAST(enrollment AS BLOB)) BETWEEN 1 AND 256 AND instr(enrollment,char(0))=0),
 scope TEXT NOT NULL CHECK(length(CAST(scope AS BLOB)) BETWEEN 1 AND 256 AND instr(scope,char(0))=0),
 token TEXT NOT NULL CHECK(length(CAST(token AS BLOB)) BETWEEN 1 AND 256 AND instr(token,char(0))=0),
 PRIMARY KEY(principal,deployment,enrollment));
CREATE TRIGGER IF NOT EXISTS account_runtime_clear_insert AFTER INSERT ON cache_incarnations
 BEGIN DELETE FROM account_runtime_v1 WHERE principal=NEW.principal; END;
CREATE TRIGGER IF NOT EXISTS account_runtime_clear_update AFTER UPDATE OF incarnation ON cache_incarnations
 WHEN OLD.incarnation != NEW.incarnation
 BEGIN DELETE FROM account_runtime_v1 WHERE principal=NEW.principal; END;";

pub(super) fn install(tx: &Transaction<'_>, migrate: bool) -> Result<(), StorageError> {
    tx.execute_batch(SCHEMA)?;
    // Offline chat reads need not bind an account runtime. Recover under the
    // open transaction, before even an offline handle can escape.
    Storage::recover_message_negatives(tx)?;
    Storage::recover_engagement_dispatches(tx)?;
    if migrate {
        // Fence legacy revision-zero misses, which have no row to invalidate.
        // Keep wipe incarnations intact for retained work. The outbox installer has
        // preserved the original database identity for authored-send provenance.
        // Legacy caches have no proof of a clean stop. Retain repair IDs and gallery floors.
        tx.execute_batch(
            "UPDATE meta SET value=lower(hex(randomblob(16))) WHERE key='search_database_id';
             UPDATE self_profile_v1 SET revision=revision+1,phone=NULL,display_name=NULL;
             DELETE FROM self_details_v1;
             INSERT INTO directory_v1(principal,scope,user_id,revision)
               SELECT DISTINCT principal,scope,0,0 FROM directory_v1 WHERE true
               ON CONFLICT(principal,scope,user_id) DO NOTHING;
             UPDATE directory_v1 SET revision=revision+1,contacts=NULL,saved=NULL,blocked=NULL
               WHERE user_id=0;
             UPDATE directory_v1 SET basic=NULL,extended=NULL,revision=(
               SELECT z.revision FROM directory_v1 z WHERE z.principal=directory_v1.principal
                 AND z.scope=directory_v1.scope AND z.user_id=0) WHERE user_id>0;
             WITH slots(slot) AS (VALUES(1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12))
             INSERT INTO account_preferences_v1(principal,scope,slot,revision)
               SELECT owners.principal,owners.scope,slots.slot,1 FROM
                 (SELECT DISTINCT principal,scope FROM account_preferences_v1) owners
                 CROSS JOIN slots WHERE true
               ON CONFLICT(principal,scope,slot) DO UPDATE SET
                 revision=revision+1,generation=NULL,payload=NULL;",
        )?;
    }
    Ok(())
}

fn check_key(principal: &str, deployment: &str, enrollment: &str) -> Result<(), StorageError> {
    check_account_principal(principal)?;
    check_part(deployment)?;
    check_part(enrollment)
}

fn check_part(value: &str) -> Result<(), StorageError> {
    if !valid_account_scope_key(value) {
        return Err(StorageError::InvalidInput(
            "invalid account runtime scope or token".into(),
        ));
    }
    Ok(())
}

fn check_cache(
    conn: &Connection,
    principal: &str,
    expected_cache: u64,
) -> Result<(), StorageError> {
    if Storage::cache_incarnation(conn, principal)? != expected_cache {
        return Err(StorageError::CacheScopeChanged);
    }
    Ok(())
}

fn marker(
    conn: &Connection,
    p: &str,
    d: &str,
    e: &str,
) -> Result<Option<(String, String)>, StorageError> {
    Ok(conn.query_row(
        "SELECT scope,token FROM account_runtime_v1 WHERE principal=? AND deployment=? AND enrollment=?",
        (p,d,e), |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?)
}

fn withdraw_scope(tx: &Transaction<'_>, p: &str, scope: &str) -> Result<(), StorageError> {
    tx.execute(
        "INSERT INTO directory_v1(principal,scope,user_id,revision) VALUES(?,?,0,1)
         ON CONFLICT(principal,scope,user_id) DO UPDATE SET
           revision=revision+1,contacts=NULL,saved=NULL,blocked=NULL",
        (p, scope),
    )?;
    tx.execute(
        "UPDATE directory_v1 SET basic=NULL,extended=NULL,revision=(
           SELECT revision FROM directory_v1 WHERE principal=?1 AND scope=?2 AND user_id=0)
         WHERE principal=?1 AND scope=?2 AND user_id>0",
        (p, scope),
    )?;
    for slot in 1..=12 {
        tx.execute(
            "INSERT INTO account_preferences_v1(principal,scope,slot,revision) VALUES(?,?,?,1)
             ON CONFLICT(principal,scope,slot) DO UPDATE SET
               revision=revision+1,generation=NULL,payload=NULL",
            (p, scope, slot),
        )?;
    }
    Ok(())
}

fn withdraw(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    e: &str,
    stored: &str,
    requested: &str,
) -> Result<(), StorageError> {
    tx.execute(
        "INSERT INTO self_profile_v1(principal,deployment,enrollment,revision) VALUES(?,?,?,1)
         ON CONFLICT(principal,deployment,enrollment) DO UPDATE SET
           revision=revision+1,phone=NULL,display_name=NULL",
        (p, d, e),
    )?;
    withdraw_scope(tx, p, stored)?;
    if stored != requested {
        withdraw_scope(tx, p, requested)?;
    }
    Ok(())
}

impl Storage {
    /// Arm before admitting account work. Tokens must be non-secret runtime IDs (e.g. UUIDs).
    /// A different owner withdraws the old and requested scopes before replacing the marker.
    /// The same token is idempotent; callers must not reuse it for a different scope.
    #[allow(clippy::too_many_arguments)]
    pub fn begin_account_runtime(
        &self,
        principal: &str,
        deployment: &str,
        enrollment: &str,
        scope: &str,
        token: &str,
        expected_cache: u64,
    ) -> Result<(), StorageError> {
        check_key(principal, deployment, enrollment)?;
        check_part(scope)?;
        check_part(token)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_cache(&tx, principal, expected_cache)?;
        if let Some((stored, previous)) = marker(&tx, principal, deployment, enrollment)? {
            if previous == token {
                return Ok(());
            }
            withdraw(&tx, principal, deployment, enrollment, &stored, scope)?;
        }
        tx.execute(
            "INSERT INTO account_runtime_v1(principal,deployment,enrollment,scope,token) VALUES(?,?,?,?,?)
             ON CONFLICT(principal,deployment,enrollment) DO UPDATE SET scope=excluded.scope,token=excluded.token",
            (principal,deployment,enrollment,scope,token),
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Recover before exposing account projections. An absent marker makes no changes.
    pub fn recover_account_runtime(
        &self,
        principal: &str,
        deployment: &str,
        enrollment: &str,
        scope: &str,
        expected_cache: u64,
    ) -> Result<(), StorageError> {
        check_key(principal, deployment, enrollment)?;
        check_part(scope)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_cache(&tx, principal, expected_cache)?;
        if let Some((stored, _)) = marker(&tx, principal, deployment, enrollment)? {
            withdraw(&tx, principal, deployment, enrollment, &stored, scope)?;
            tx.execute("DELETE FROM account_runtime_v1 WHERE principal=? AND deployment=? AND enrollment=?", (principal,deployment,enrollment))?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Verify ownership and the wipe fence together. This is not an authorization check.
    pub fn check_account_runtime(
        &self,
        principal: &str,
        deployment: &str,
        enrollment: &str,
        token: &str,
        expected_cache: u64,
    ) -> Result<(), StorageError> {
        check_key(principal, deployment, enrollment)?;
        check_part(token)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        check_cache(&tx, principal, expected_cache)?;
        if !marker(&tx, principal, deployment, enrollment)?.is_some_and(|(_, t)| t == token) {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Disarm only after the caller proves all account work stopped. Never called from Drop.
    pub fn finish_account_runtime(
        &self,
        principal: &str,
        deployment: &str,
        enrollment: &str,
        token: &str,
        expected_cache: u64,
    ) -> Result<(), StorageError> {
        check_key(principal, deployment, enrollment)?;
        check_part(token)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_cache(&tx, principal, expected_cache)?;
        if tx.execute("DELETE FROM account_runtime_v1 WHERE principal=? AND deployment=? AND enrollment=? AND token=?", (principal,deployment,enrollment,token))? != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        directory::{DirectoryChange, DirectoryPeer},
        preferences::Value,
        self_profile::ProfileRow,
        OutgoingJob, OutgoingState,
    };

    const P: &str = "user:42";
    const D: &str = "deployment";
    const E: &str = "enrollment";
    const S: &str = "protected-scope";
    const T: &str = "00000000-0000-4000-8000-000000000001";

    fn profile() -> ProfileRow {
        ProfileRow {
            phone: "+123".into(),
            display_name: "Owner".into(),
            username: Some("owner".into()),
            about: Some("bio".into()),
        }
    }

    fn seed(db: &Storage, p: &str, d: &str, e: &str, s: &str) {
        db.commit_profile(db.profile_slot(p, d, e).unwrap(), Some(profile()))
            .unwrap();
        let mut key = db.directory_fence(p, s).unwrap();
        for change in [
            DirectoryChange::Contacts(Some(vec![1]), vec![7, 8]),
            DirectoryChange::Saved(Some(vec![2])),
            DirectoryChange::Blocked(Some(vec![3]), vec![8]),
            DirectoryChange::Users(vec![DirectoryPeer {
                id: 7,
                basic: Some(vec![4]),
                extended: Some(vec![5]),
            }]),
        ] {
            key = db.commit_directory(key, change).unwrap();
        }
        db.commit_preferences(
            &db.preference_snapshot(p, s).unwrap(),
            "generation",
            &(1..=12)
                .map(|slot| Value {
                    slot,
                    payload: vec![slot],
                    gallery_revision: (slot == 11).then_some(91),
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
    }

    fn projections(db: &Storage) -> Vec<String> {
        let conn = db.lock().unwrap();
        let mut result = Vec::new();
        for sql in [
            "SELECT principal||deployment||enrollment||revision||quote(phone)||quote(display_name) FROM self_profile_v1 ORDER BY principal,deployment,enrollment",
            "SELECT principal||deployment||enrollment||revision||quote(username)||quote(about) FROM self_details_v1 ORDER BY principal,deployment,enrollment",
            "SELECT principal||scope||user_id||revision||quote(contacts)||quote(saved)||quote(blocked)||quote(basic)||quote(extended) FROM directory_v1 ORDER BY principal,scope,user_id",
            "SELECT principal||scope||slot||revision||quote(generation)||quote(payload)||quote(gallery_floor) FROM account_preferences_v1 ORDER BY principal,scope,slot",
        ] {
            let mut stmt=conn.prepare(sql).unwrap();
            result.extend(stmt.query_map([],|r| r.get::<_,String>(0)).unwrap().collect::<Result<Vec<_>,_>>().unwrap());
        }
        result
    }

    fn assert_withdrawn(db: &Storage, p: &str, d: &str, e: &str, s: &str) {
        assert!(db.profile_slot(p, d, e).unwrap().row.is_none());
        let key = db.directory_fence(p, s).unwrap();
        let lists = db.directory_lists(&key).unwrap();
        assert!(lists.contacts.is_none() && lists.saved.is_none() && lists.blocked.is_none());
        assert_eq!(db.directory_ids(&key, 0).unwrap(), vec![7, 8]);
        assert!(db
            .directory_peers(&key, &[7, 8])
            .unwrap()
            .iter()
            .all(|peer| peer.basic.is_none() && peer.extended.is_none()));
        let snap = db.preference_snapshot(p, s).unwrap();
        assert!((1..=12).all(|slot| snap.entry(slot).unwrap().payload().is_none()));
        let conn = db.lock().unwrap();
        let floor: [u8;8]=conn.query_row("SELECT gallery_floor FROM account_preferences_v1 WHERE principal=? AND scope=? AND slot=11",(p,s),|r|r.get(0)).unwrap();
        assert_eq!(u64::from_be_bytes(floor), 91);
        let stale_peers:i64=conn.query_row("SELECT count(*) FROM directory_v1 WHERE principal=?1 AND scope=?2 AND revision<>(SELECT revision FROM directory_v1 WHERE principal=?1 AND scope=?2 AND user_id=0)",(p,s),|r|r.get(0)).unwrap();
        assert_eq!(stale_peers, 0);
    }

    fn retain_work(db: &Storage) {
        db.save_journal(P, "target:room:7", 17).unwrap();
        db.reserve_account_deletion(P, &[7; 32]).unwrap();
        db.lock().unwrap().execute_batch(
            "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload) VALUES('user:42','outbox','job','target:room:7','Send',x'010203');
             INSERT INTO background_sync_jobs(principal,job_id,payload) VALUES('user:42','sync',x'0405');
             INSERT INTO cloud_config_v1(principal,deployment,revision,service,app_response) VALUES('user:42','deployment',1,x'0607',x'0809');"
        ).unwrap();
    }

    fn assert_retained(db: &Storage) {
        assert_eq!(db.load_journal(P, "target:room:7").unwrap(), Some(17));
        assert!(db.account_deletion_pending(P, &[7; 32]).unwrap());
        let conn = db.lock().unwrap();
        for (sql,expected) in [
            ("SELECT payload FROM outgoing_jobs WHERE principal='user:42' AND job_id='job'",vec![1u8,2,3]),
            ("SELECT payload FROM background_sync_jobs WHERE principal='user:42' AND job_id='sync'",vec![4,5]),
            ("SELECT service FROM cloud_config_v1 WHERE principal='user:42' AND deployment='deployment'",vec![6,7]),
            ("SELECT app_response FROM cloud_config_v1 WHERE principal='user:42' AND deployment='deployment'",vec![8,9]),
        ] {
            assert_eq!(conn.query_row(sql,[],|r|r.get::<_,Vec<u8>>(0)).unwrap(),expected);
        }
    }

    #[test]
    fn absent_begin_same_token_and_clean_finish_do_not_withdraw() {
        let db = Storage::open_in_memory().unwrap();
        seed(&db, P, D, E, S);
        let before = projections(&db);
        db.recover_account_runtime(P, D, E, S, 0).unwrap();
        db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
        db.begin_account_runtime(P, D, E, "ignored-for-same-token", T, 0)
            .unwrap();
        assert_eq!(
            marker(&db.lock().unwrap(), P, D, E).unwrap(),
            Some((S.into(), T.into()))
        );
        db.check_account_runtime(P, D, E, T, 0).unwrap();
        db.finish_account_runtime(P, D, E, T, 0).unwrap();
        assert!(matches!(
            db.finish_account_runtime(P, D, E, T, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        db.recover_account_runtime(P, D, E, S, 0).unwrap();
        assert_eq!(before, projections(&db));
    }

    #[test]
    fn two_handles_replacement_recovers_exact_scopes_and_fences_old_reads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        seed(&db, P, D, E, S);
        seed(&db, P, "other-deployment", E, "untouched");
        seed(&db, P, D, "other-enrollment", "other-scope");
        seed(&db, "user:43", D, E, S);
        seed(&db, P, D, E, "requested");
        retain_work(&db);
        let other = Storage::open(path.to_str().unwrap()).unwrap();
        let stale_profile = other.profile_slot(P, D, E).unwrap();
        let stale_directory = other.directory_fence(P, S).unwrap();
        let stale_prefs = other.preference_snapshot(P, S).unwrap();
        db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
        let before = projections(&db);
        assert!(matches!(
            other.finish_account_runtime(P, D, E, "wrong", 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            other.check_account_runtime(P, D, E, "wrong", 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert_eq!(before, projections(&db));
        other
            .begin_account_runtime(P, D, E, "requested", "replacement", 0)
            .unwrap();
        assert_withdrawn(&db, P, D, E, S);
        assert_withdrawn(&db, P, D, E, "requested");
        assert!(matches!(
            db.check_account_runtime(P, D, E, T, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            db.finish_account_runtime(P, D, E, T, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        other
            .check_account_runtime(P, D, E, "replacement", 0)
            .unwrap();
        assert!(matches!(
            other.commit_profile(stale_profile, Some(profile())),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(other
            .commit_directory(stale_directory, DirectoryChange::Saved(Some(vec![])))
            .is_err());
        assert!(other
            .commit_preferences(
                &stale_prefs,
                "late",
                &[Value {
                    slot: 1,
                    payload: vec![9],
                    gallery_revision: None
                }]
            )
            .is_err());
        for (p, d, e, s) in [
            (P, "other-deployment", E, "untouched"),
            (P, D, "other-enrollment", "other-scope"),
            ("user:43", D, E, S),
        ] {
            assert!(db.profile_slot(p, d, e).unwrap().row.is_some());
            assert!(db
                .preference_snapshot(p, s)
                .unwrap()
                .entry(1)
                .unwrap()
                .payload()
                .is_some());
            assert!(db
                .directory_lists(&db.directory_fence(p, s).unwrap())
                .unwrap()
                .contacts
                .is_some());
        }
        assert_retained(&db);
        other
            .finish_account_runtime(P, D, E, "replacement", 0)
            .unwrap();
    }

    #[test]
    fn recovery_is_atomic_and_repeated_recovery_is_noop() {
        let db = Storage::open_in_memory().unwrap();
        seed(&db, P, D, E, S);
        seed(&db, P, D, E, "requested");
        db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
        let before = projections(&db);
        db.lock().unwrap().execute_batch("CREATE TRIGGER fail_runtime_delete BEFORE DELETE ON account_runtime_v1 BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        assert!(db.recover_account_runtime(P, D, E, "requested", 0).is_err());
        assert_eq!(before, projections(&db));
        db.check_account_runtime(P, D, E, T, 0).unwrap();
        db.lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_runtime_delete;")
            .unwrap();
        let mut wakes = db.chat_wakes();
        db.recover_account_runtime(P, D, E, "requested", 0).unwrap();
        assert!(wakes.has_changed().unwrap());
        wakes.borrow_and_update();
        assert_withdrawn(&db, P, D, E, S);
        assert_withdrawn(&db, P, D, E, "requested");
        let after = projections(&db);
        db.recover_account_runtime(P, D, E, "requested", 0).unwrap();
        assert!(!wakes.has_changed().unwrap());
        assert_eq!(after, projections(&db));
    }

    #[test]
    fn failed_replacement_preserves_old_marker_and_all_projections() {
        let db = Storage::open_in_memory().unwrap();
        seed(&db, P, D, E, S);
        seed(&db, P, D, E, "requested");
        db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
        let before = projections(&db);
        db.lock().unwrap().execute_batch("CREATE TRIGGER fail_runtime_replace BEFORE UPDATE ON account_runtime_v1 BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        assert!(db
            .begin_account_runtime(P, D, E, "requested", "new", 0)
            .is_err());
        assert_eq!(before, projections(&db));
        db.check_account_runtime(P, D, E, T, 0).unwrap();
    }

    #[test]
    fn wipe_deletes_marker_and_all_old_incarnation_calls_fail_without_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        let old = Storage::open(path.to_str().unwrap()).unwrap();
        seed(&db, P, D, E, S);
        db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
        db.clear_principal(P).unwrap();
        assert!(marker(&db.lock().unwrap(), P, D, E).unwrap().is_none());
        assert!(matches!(
            old.begin_account_runtime(P, D, E, S, T, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.recover_account_runtime(P, D, E, S, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.check_account_runtime(P, D, E, T, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            old.finish_account_runtime(P, D, E, T, 0),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(projections(&db).is_empty());
        let now = db.principal_cache_incarnation(P).unwrap();
        old.begin_account_runtime(P, D, E, S, "new", now).unwrap();
        let before = projections(&db);
        assert!(old.recover_account_runtime(P, D, E, S, 0).is_err());
        old.check_account_runtime(P, D, E, "new", now).unwrap();
        assert_eq!(before, projections(&db));
    }

    fn make_legacy(db: &Storage, version: i64) {
        let conn = db.lock().unwrap();
        conn.execute_batch("DROP TRIGGER account_runtime_clear_insert; DROP TRIGGER account_runtime_clear_update; DROP TABLE account_runtime_v1;").unwrap();
        // Legacy caches used one identity for both snapshots and retained authored operations.
        conn.execute_batch(
            "UPDATE meta SET value=(SELECT value FROM meta WHERE key='authored_database_id')
               WHERE key='search_database_id';
             DELETE FROM meta WHERE key='authored_database_id';",
        )
        .unwrap();
        conn.execute(
            "UPDATE meta SET value=? WHERE key='schema_version'",
            [version],
        )
        .unwrap();
    }

    #[test]
    fn reopen_keeps_marker_armed_and_legacy_wipes_remove_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        seed(&db, P, D, E, S);
        db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
        let before = projections(&db);
        drop(db);
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        db.check_account_runtime(P, D, E, T, 0).unwrap();
        assert_eq!(before, projections(&db));
        // Already-open older connections perform the wipe through this shared fence.
        let legacy = Connection::open(&path).unwrap();
        for incarnation in 1..=2 {
            legacy.execute("INSERT INTO cache_incarnations VALUES(?1,?2) ON CONFLICT(principal) DO UPDATE SET incarnation=excluded.incarnation",(P,incarnation as i64)).unwrap();
            assert!(marker(&db.lock().unwrap(), P, D, E).unwrap().is_none());
            assert!(db
                .recover_account_runtime(P, D, E, S, incarnation - 1)
                .is_err());
            assert!(projections(&db).is_empty());
            db.begin_account_runtime(P, D, E, S, T, incarnation)
                .unwrap();
        }
    }

    #[test]
    fn revision_overflow_rolls_back_withdrawal_and_keeps_old_marker() {
        for sql in [
            "UPDATE self_profile_v1 SET revision=9223372036854775807",
            "UPDATE directory_v1 SET revision=9223372036854775807 WHERE user_id=0",
            "UPDATE account_preferences_v1 SET revision=9223372036854775807 WHERE slot=12",
        ] {
            let db = Storage::open_in_memory().unwrap();
            seed(&db, P, D, E, S);
            db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
            db.lock().unwrap().execute_batch(sql).unwrap();
            let before = projections(&db);
            assert!(db
                .begin_account_runtime(P, D, E, "requested", "new", 0)
                .is_err());
            assert_eq!(before, projections(&db));
            db.check_account_runtime(P, D, E, T, 0).unwrap();
            assert!(db.recover_account_runtime(P, D, E, "requested", 0).is_err());
            assert_eq!(before, projections(&db));
            db.check_account_runtime(P, D, E, T, 0).unwrap();
        }
    }

    #[test]
    fn migration_fences_sparse_scopes_and_absent_preference_slots() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        seed(&db, P, D, E, S);
        db.lock().unwrap().execute_batch("DELETE FROM account_preferences_v1 WHERE slot<>11;
            INSERT INTO directory_v1(principal,scope,user_id,revision,basic,extended) VALUES('user:42','peer-only',9,0,x'01',x'02');").unwrap();
        let stale_preferences = db.preference_snapshot(P, S).unwrap();
        make_legacy(&db, 10);
        let migrated = Storage::open(path.to_str().unwrap()).unwrap();
        assert_withdrawn(&migrated, P, D, E, S);
        let sparse = migrated.directory_fence(P, "peer-only").unwrap();
        assert_eq!(sparse.revision(), 1);
        assert_eq!(migrated.directory_ids(&sparse, 0).unwrap(), vec![9]);
        assert!(migrated.directory_peers(&sparse, &[9]).unwrap()[0]
            .basic
            .is_none());
        assert!(db
            .commit_preferences(
                &stale_preferences,
                "late",
                &[Value {
                    slot: 1,
                    payload: vec![9],
                    gallery_revision: None
                }]
            )
            .is_err());
        assert_eq!(
            migrated
                .lock()
                .unwrap()
                .query_row(
                    "SELECT count(*) FROM account_preferences_v1 WHERE principal=? AND scope=?",
                    (P, S),
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            12
        );
    }

    #[test]
    fn migration_fences_empty_v10_snapshots_without_wiping_other_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let legacy = open();
        retain_work(&legacy);
        let authored_identity = legacy.authored_cache_identity().unwrap();
        let incarnation = legacy.principal_cache_incarnation(P).unwrap();
        let job = OutgoingJob {
            job_id: format!("authored:daily-7:legacy.{}", "a".repeat(64)),
            source: "b".repeat(64),
            target_key: "target:user:7".into(),
            method: "/tinkle.v1.MessagesService/SendMessage".into(),
            payload: vec![1],
            state: OutgoingState::Unconfirmed,
            response: vec![],
            last_outcome: None,
            revision: 0,
            cache_generation: 0,
            cache_incarnation: incarnation,
        };
        let adopt = |db: &Storage| {
            db.adopt_authored_send(
                P,
                &job,
                (&authored_identity, "daily:9", 9),
                "unconfirmed",
                |_, _| false,
                |_, _| true,
            )
            .unwrap()
        };
        legacy
            .block_authored_lane(P, &job.source, &job.target_key, "daily-7", incarnation)
            .unwrap();
        assert!(adopt(&legacy));
        make_legacy(&legacy, 10);

        // Include an owner absent from every table; SQL cannot enumerate these scopes.
        let owner = "user:99";
        let profile_slot = legacy.profile_slot(owner, D, E).unwrap();
        let directory = legacy.directory_fence(owner, S).unwrap();
        let prefs = legacy.preference_snapshot(owner, S).unwrap();
        assert_eq!(profile_slot.revision, 0);
        assert_eq!(directory.revision(), 0);
        assert_eq!(prefs.revision(), 0);
        let migrated = open();

        assert!(matches!(
            legacy.commit_profile(profile_slot, Some(profile())),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            legacy.try_check_directory(&directory),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            legacy.commit_directory(directory, DirectoryChange::Saved(Some(vec![1]))),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(matches!(
            legacy.try_check_preference_slot(&prefs, 1),
            Err(StorageError::CacheScopeChanged)
        ));
        let values = [Value {
            slot: 1,
            payload: vec![1],
            gallery_revision: None,
        }];
        assert!(matches!(
            legacy.commit_preferences(&prefs, "late", &values),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(projections(&migrated).is_empty());
        assert_eq!(
            migrated.authored_cache_identity().unwrap(),
            authored_identity
        );
        assert_eq!(
            migrated.principal_cache_incarnation(P).unwrap(),
            incarnation
        );
        assert_retained(&migrated);

        let fresh_profile = migrated.profile_slot(owner, D, E).unwrap();
        let fresh_directory = migrated.directory_fence(owner, S).unwrap();
        let fresh_prefs = migrated.preference_snapshot(owner, S).unwrap();
        let reopened = open();
        let (identity, original, state) = reopened
            .authored_import_origin(P, &job.source, &job.job_id)
            .unwrap();
        assert_eq!(
            (identity.as_str(), original.as_str(), state.as_str()),
            (authored_identity.as_str(), "daily:9", "unconfirmed")
        );
        assert!(adopt(&reopened));
        reopened
            .commit_profile(fresh_profile, Some(profile()))
            .unwrap();
        reopened
            .commit_directory(fresh_directory, DirectoryChange::Saved(Some(vec![1])))
            .unwrap();
        reopened
            .commit_preferences(&fresh_prefs, "fresh", &values)
            .unwrap();
    }

    #[test]
    fn marker_alone_requires_wire_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
        db.lock()
            .unwrap()
            .execute("DELETE FROM meta WHERE key='media_encoding'", [])
            .unwrap();
        drop(db);
        assert!(Storage::open(path.to_str().unwrap()).is_err());
    }

    #[test]
    fn migration_9_and_10_withdraws_legacy_once_and_preserves_work() {
        for version in [9, 10] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let db = Storage::open(path.to_str().unwrap()).unwrap();
            seed(&db, P, D, E, S);
            seed(&db, "user:43", "other", "second", "another");
            retain_work(&db);
            let profile_revision = db.profile_slot(P, D, E).unwrap().revision;
            let directory_revision = db.directory_revision(P, S).unwrap();
            let preference_revision = db.preference_revision(P, S).unwrap();
            make_legacy(&db, version);
            drop(db);
            let db = Storage::open(path.to_str().unwrap()).unwrap();
            assert_withdrawn(&db, P, D, E, S);
            assert_withdrawn(&db, "user:43", "other", "second", "another");
            assert_eq!(
                db.profile_slot(P, D, E).unwrap().revision,
                profile_revision + 1
            );
            assert_eq!(db.directory_revision(P, S).unwrap(), directory_revision + 1);
            assert_eq!(
                db.preference_revision(P, S).unwrap(),
                preference_revision + 1
            );
            assert_retained(&db);
            assert_eq!(
                db.lock()
                    .unwrap()
                    .query_row(
                        "SELECT value FROM meta WHERE key='schema_version'",
                        [],
                        |r| r.get::<_, String>(0)
                    )
                    .unwrap(),
                crate::SCHEMA_VERSION.to_string()
            );
            let before = projections(&db);
            db.begin_account_runtime("user:99", D, E, "fresh", T, 0)
                .unwrap();
            db.recover_account_runtime("user:98", D, E, "fresh", 0)
                .unwrap();
            assert_eq!(before, projections(&db));
            drop(db);
            let db = Storage::open(path.to_str().unwrap()).unwrap();
            assert_eq!(before, projections(&db));
            assert_retained(&db);
        }
    }

    #[test]
    fn migration_failure_before_stamp_rolls_back_schema_and_every_withdrawal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        seed(&db, P, D, E, S);
        retain_work(&db);
        make_legacy(&db, 9);
        db.lock().unwrap().execute_batch(&format!(
            "CREATE TRIGGER fail_runtime_stamp BEFORE UPDATE ON meta
             WHEN NEW.key='schema_version' AND NEW.value='{}'
               AND EXISTS(SELECT 1 FROM sqlite_master WHERE name='account_runtime_v1')
               AND (SELECT value FROM meta WHERE key='search_database_id') <>
                   (SELECT value FROM meta WHERE key='authored_database_id')
               AND EXISTS(SELECT 1 FROM self_profile_v1 WHERE phone IS NULL AND display_name IS NULL)
               AND NOT EXISTS(SELECT 1 FROM self_details_v1)
               AND NOT EXISTS(SELECT 1 FROM directory_v1 WHERE contacts IS NOT NULL OR saved IS NOT NULL
                   OR blocked IS NOT NULL OR basic IS NOT NULL OR extended IS NOT NULL)
               AND (SELECT count(*) FROM account_preferences_v1 WHERE payload IS NULL AND generation IS NULL)=12
             BEGIN SELECT RAISE(ABORT,'runtime final stamp'); END;",
            crate::SCHEMA_VERSION
        )).unwrap();
        let before = projections(&db);
        let miss = db.profile_slot(P, D, "unknown").unwrap();
        assert!(matches!(Storage::open(path.to_str().unwrap()),
            Err(StorageError::Unavailable(e)) if e == "runtime final stamp"));
        assert_eq!(before, projections(&db));
        assert_retained(&db);
        let conn = db.lock().unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT value FROM meta WHERE key='schema_version'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "9"
        );
        assert!(!conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='account_runtime_v1')",
                [],
                |r| r.get::<_, bool>(0)
            )
            .unwrap());
        conn.execute_batch("DROP TRIGGER fail_runtime_stamp;")
            .unwrap();
        drop(conn);
        // A failed stamp rolls back the global snapshot fence as well as the withdrawals.
        db.commit_profile(miss, None).unwrap();
        drop(db);
        let db = Storage::open(path.to_str().unwrap()).unwrap();
        assert_withdrawn(&db, P, D, E, S);
    }

    #[test]
    fn invalid_inputs_are_rejected_without_echoing_values_or_mutating() {
        let db = Storage::open_in_memory().unwrap();
        for p in [
            "user:042",
            "user:+42",
            "user:0",
            "room:42",
            "user:9223372036854775808",
        ] {
            assert!(matches!(
                db.begin_account_runtime(p, D, E, S, T, 0),
                Err(StorageError::InvalidInput(_))
            ));
        }
        for bad in [String::new(), "x".repeat(257), "a\0b".into()] {
            for result in [
                db.begin_account_runtime(P, &bad, E, S, T, 0),
                db.begin_account_runtime(P, D, &bad, S, T, 0),
                db.begin_account_runtime(P, D, E, &bad, T, 0),
                db.begin_account_runtime(P, D, E, S, &bad, 0),
            ] {
                assert!(matches!(result, Err(StorageError::InvalidInput(_))));
            }
        }
        assert!(matches!(
            db.begin_account_runtime(P, D, E, S, T, u64::MAX),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(marker(&db.lock().unwrap(), P, D, E).unwrap().is_none());
        assert!(projections(&db).is_empty());
    }

    #[test]
    fn process_exit_before_hint_and_during_transaction_recovers_from_prearmed_marker() {
        const CHILD: &str = "TINKLE_ACCOUNT_RUNTIME_CRASH_DB";
        if let Ok(path) = std::env::var(CHILD) {
            let db = Storage::open(&path).unwrap();
            db.begin_account_runtime(P, D, E, S, T, 0).unwrap();
            if std::env::var("TINKLE_ACCOUNT_RUNTIME_CRASH_PHASE").unwrap() == "during" {
                let mut conn = db.lock().unwrap();
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .unwrap();
                withdraw(&tx, P, D, E, S, "requested").unwrap();
                tx.execute("DELETE FROM account_runtime_v1 WHERE principal=?", [P])
                    .unwrap();
                std::process::exit(74);
            }
            // Simulate death after remote disclosure changed but before any hint/negative write.
            std::process::exit(73);
        }
        for (phase, exit) in [("before-hint", 73), ("during", 74)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let db = Storage::open(path.to_str().unwrap()).unwrap();
            seed(&db, P, D, E, S);
            seed(&db, P, D, E, "requested");
            retain_work(&db);
            let before = projections(&db);
            drop(db);
            let status=std::process::Command::new(std::env::current_exe().unwrap())
                .args(["account_runtime::tests::process_exit_before_hint_and_during_transaction_recovers_from_prearmed_marker","--exact"])
                .env(CHILD,&path).env("TINKLE_ACCOUNT_RUNTIME_CRASH_PHASE",phase).status().unwrap();
            assert_eq!(status.code(), Some(exit));
            let db = Storage::open(path.to_str().unwrap()).unwrap();
            assert_eq!(before, projections(&db));
            db.check_account_runtime(P, D, E, T, 0).unwrap();
            db.recover_account_runtime(P, D, E, "requested", 0).unwrap();
            assert_withdrawn(&db, P, D, E, S);
            assert_withdrawn(&db, P, D, E, "requested");
            assert_retained(&db);
            assert!(matches!(
                db.check_account_runtime(P, D, E, T, 0),
                Err(StorageError::CacheScopeChanged)
            ));
        }
    }
}
