//! Private self profile for one account, deployment and enrollment. Never used for peer reads.
use crate::{check_account_principal, valid_account_scope_key, Storage, StorageError};
use rusqlite::{OptionalExtension, TransactionBehavior};

// A v9 connection already open during migration still advances the incarnation on logout.
pub(super) const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS self_profile_v1(
        principal TEXT NOT NULL, deployment TEXT NOT NULL, enrollment TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
        phone TEXT, display_name TEXT,
        CHECK((phone IS NULL) = (display_name IS NULL)),
        PRIMARY KEY(principal,deployment,enrollment));
    CREATE TABLE IF NOT EXISTS self_details_v1(
        principal TEXT NOT NULL, deployment TEXT NOT NULL, enrollment TEXT NOT NULL,
        revision INTEGER NOT NULL, username TEXT, about TEXT,
        PRIMARY KEY(principal,deployment,enrollment));
    CREATE TABLE IF NOT EXISTS self_profile_hidden_v1(
        principal TEXT NOT NULL, deployment TEXT NOT NULL, enrollment TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(revision>0),
        created_at INTEGER NOT NULL DEFAULT (unixepoch()), updated_at INTEGER NOT NULL DEFAULT (unixepoch()),
        PRIMARY KEY(principal,deployment,enrollment),
        FOREIGN KEY(principal,deployment,enrollment) REFERENCES self_profile_v1 ON DELETE CASCADE);
    CREATE TRIGGER IF NOT EXISTS self_profile_hidden_retire AFTER UPDATE ON self_profile_v1
        BEGIN DELETE FROM self_profile_hidden_v1 WHERE principal=OLD.principal AND deployment=OLD.deployment AND enrollment=OLD.enrollment; END;
    CREATE TRIGGER IF NOT EXISTS self_details_replace AFTER UPDATE ON self_profile_v1
        BEGIN DELETE FROM self_details_v1 WHERE principal=OLD.principal AND deployment=OLD.deployment AND enrollment=OLD.enrollment; END;
    CREATE TRIGGER IF NOT EXISTS self_details_clear AFTER DELETE ON self_profile_v1
        BEGIN DELETE FROM self_details_v1 WHERE principal=OLD.principal AND deployment=OLD.deployment AND enrollment=OLD.enrollment; END;
    CREATE TRIGGER IF NOT EXISTS self_profile_clear_insert AFTER INSERT ON cache_incarnations
        BEGIN DELETE FROM self_profile_v1 WHERE principal=NEW.principal; END;
    CREATE TRIGGER IF NOT EXISTS self_profile_clear_update AFTER UPDATE OF incarnation ON cache_incarnations
        WHEN OLD.incarnation != NEW.incarnation
        BEGIN DELETE FROM self_profile_v1 WHERE principal=NEW.principal; END;";

const PHONE_BYTES: usize = 64;
const NAME_BYTES: usize = 512;

/// Personal data; intentionally not Debug.
pub struct ProfileRow {
    /// Account phone number.
    pub phone: String,
    /// Display name as supplied by the account service.
    pub display_name: String,
    /// Owner-only details, never copied into the searchable directory.
    pub username: Option<String>,
    /// Missing and explicitly empty remain distinct.
    pub about: Option<String>,
}

/// Snapshot and single-use write proof for one enrollment.
pub struct ProfileSlot {
    principal: String,
    deployment: String,
    enrollment: String,
    database: String,
    // Public observations can be edited by callers; retain the original CAS values.
    expected: (u64, i64),
    /// Principal wipe fence.
    pub incarnation: u64,
    /// Local revision, zero only before the first commit in this incarnation.
    pub revision: i64,
    /// Absent before the first write or after invalidation.
    pub row: Option<ProfileRow>,
}

impl Storage {
    /// Withdraw even an unknown projection, fencing reads already in flight on other connections.
    pub fn invalidate_profile(
        &self,
        principal: &str,
        deployment: &str,
        enrollment: &str,
    ) -> Result<(), StorageError> {
        self.invalidate_profile_fenced(principal, deployment, enrollment, None)
    }

    /// A queued withdrawal belongs to the cache that received the hint. `None`
    /// preserves unconditional invalidation for callers without a bound cache.
    pub fn invalidate_profile_fenced(
        &self,
        principal: &str,
        deployment: &str,
        enrollment: &str,
        expected: Option<u64>,
    ) -> Result<(), StorageError> {
        check_profile_scope(principal, deployment, enrollment)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(cache) = expected {
            if Self::cache_incarnation(&tx, principal)? != cache {
                return Err(StorageError::CacheScopeChanged);
            }
        }
        tx.execute(
            "INSERT INTO self_profile_v1(principal,deployment,enrollment,revision) VALUES(?1,?2,?3,1)
             ON CONFLICT(principal,deployment,enrollment) DO UPDATE SET
             revision=revision+1,phone=NULL,display_name=NULL",
            (principal, deployment, enrollment),
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Read one profile and its fences together. Deployment and enrollment keys
    /// must be opaque, non-secret identifiers of 1–256 UTF-8 bytes without NUL.
    pub fn profile_slot(
        &self,
        principal: &str,
        deployment: &str,
        enrollment: &str,
    ) -> Result<ProfileSlot, StorageError> {
        check_profile_scope(principal, deployment, enrollment)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let incarnation = Self::cache_incarnation(&tx, principal)?;
        let database = Self::search_snapshot(&tx, principal)?.database_id;
        // Bound both columns before materializing them, even for externally modified caches.
        let stored = tx
            .query_row(
                "SELECT revision, phone IS NULL AND display_name IS NULL,
                    CASE WHEN octet_length(phone)<=?4 THEN phone END,
                    CASE WHEN octet_length(display_name)<=?5 THEN display_name END,
                    CASE WHEN octet_length(username)<=64 THEN username END,
                    CASE WHEN octet_length(about)<=2000 THEN about END
                 FROM self_profile_v1 LEFT JOIN self_details_v1 USING(principal,deployment,enrollment,revision)
                 WHERE principal=?1 AND deployment=?2 AND enrollment=?3",
                (
                    principal,
                    deployment,
                    enrollment,
                    PHONE_BYTES as i64,
                    NAME_BYTES as i64,
                ),
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .optional()?;
        let (revision, row) = match stored {
            None => (0, None),
            Some((rev, true, None, None, None, None)) if rev > 0 => (rev, None),
            Some((rev, false, Some(phone), Some(display_name), username, about)) if rev > 0 => (
                rev,
                Some(ProfileRow {
                    phone,
                    display_name,
                    username,
                    about,
                }),
            ),
            _ => return Err(StorageError::Corrupt("invalid self profile".into())),
        };
        tx.commit()?;
        Ok(ProfileSlot {
            principal: principal.into(),
            deployment: deployment.into(),
            enrollment: enrollment.into(),
            database,
            expected: (incarnation, revision),
            incarnation,
            revision,
            row,
        })
    }

    /// Replace the captured slot if unchanged. `None` clears both fields but advances
    /// the revision even on a miss, so an earlier read cannot restore the profile.
    pub fn commit_profile(
        &self,
        slot: ProfileSlot,
        row: Option<ProfileRow>,
    ) -> Result<(), StorageError> {
        self.write_profile(slot, row, false, || true)
    }

    /// Commit an authoritative owner read. None means a verified non-disclosure,
    /// never a failed read or a local invalidation. Recheck demand after SQLite waits.
    pub fn commit_profile_read(
        &self,
        slot: ProfileSlot,
        row: Option<ProfileRow>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let hidden = row.is_none();
        self.write_profile(slot, row, hidden, current)
    }

    fn write_profile(
        &self,
        slot: ProfileSlot,
        row: Option<ProfileRow>,
        hidden: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if row.as_ref().is_some_and(|r| {
            r.phone.len() > PHONE_BYTES
                || r.display_name.len() > NAME_BYTES
                || r.username.as_ref().is_some_and(|s| s.len() > 64)
                || r.about.as_ref().is_some_and(|s| s.chars().count() > 500)
        }) {
            return Err(StorageError::InvalidInput(
                "profile exceeds cache budget".into(),
            ));
        }
        let next = slot
            .revision
            .checked_add(1)
            .ok_or(StorageError::CacheScopeChanged)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if slot.expected != (slot.incarnation, slot.revision)
            || Self::cache_incarnation(&tx, &slot.principal)? != slot.incarnation
            || Self::search_snapshot(&tx, &slot.principal)?.database_id != slot.database
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let (phone, name) = row.as_ref().map(|r| (&r.phone, &r.display_name)).unzip();
        let (p, d, e) = (&slot.principal, &slot.deployment, &slot.enrollment);
        let changed = if slot.revision == 0 {
            tx.execute(
                "INSERT INTO self_profile_v1(principal,deployment,enrollment,revision,phone,display_name)
                 VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(principal,deployment,enrollment) DO NOTHING",
                (p, d, e, next, phone, name),
            )?
        } else {
            tx.execute(
                "UPDATE self_profile_v1 SET revision=?4,phone=?5,display_name=?6
                 WHERE principal=?1 AND deployment=?2 AND enrollment=?3 AND revision=?7",
                (p, d, e, next, phone, name, slot.revision),
            )?
        };
        if changed != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        // The update trigger also clears details for writers predating this projection.
        if let Some(row) = row.filter(|r| r.username.is_some() || r.about.is_some()) {
            tx.execute("INSERT INTO self_details_v1(principal,deployment,enrollment,revision,username,about) VALUES(?,?,?,?,?,?)",
                (p,d,e,next,row.username,row.about))?;
        }
        if hidden && tx.execute(
            "INSERT INTO self_profile_hidden_v1(principal,deployment,enrollment,revision) VALUES(?,?,?,?)",
            (p, d, e, next),
        )? != 1 {
            return Err(StorageError::CacheScopeChanged);
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

fn check_profile_scope(
    principal: &str,
    deployment: &str,
    enrollment: &str,
) -> Result<(), StorageError> {
    check_account_principal(principal)?;
    if !valid_account_scope_key(deployment) || !valid_account_scope_key(enrollment) {
        return Err(StorageError::InvalidInput("invalid profile scope".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn slot(db: &Storage) -> ProfileSlot {
        db.profile_slot("user:1", "a", "first").unwrap()
    }

    fn profile(name: &str) -> ProfileRow {
        ProfileRow {
            phone: "+123".into(),
            display_name: name.into(),
            username: None,
            about: None,
        }
    }

    #[test]
    fn details_cannot_survive_a_legacy_refresh_or_partial_commit() {
        let db = Storage::open_in_memory().unwrap();
        let details = || ProfileRow {
            username: Some("owner42".into()),
            about: Some("Bio".into()),
            ..profile("Owner")
        };
        db.commit_profile(slot(&db), Some(details())).unwrap();
        db.lock().unwrap().execute_batch("CREATE TRIGGER fail_details BEFORE INSERT ON self_details_v1 BEGIN SELECT RAISE(ABORT,'stop'); END;").unwrap();
        let before = slot(&db);
        let revision = before.revision;
        assert!(db.commit_profile(before, Some(details())).is_err());
        assert_eq!(slot(&db).revision, revision);
        assert_eq!(slot(&db).row.unwrap().about.as_deref(), Some("Bio"));
        db.lock()
            .unwrap()
            .execute_batch("UPDATE self_profile_v1 SET revision=revision+1,display_name='Legacy'")
            .unwrap();
        let row = slot(&db).row.unwrap();
        assert_eq!(row.display_name, "Legacy");
        assert!(row.username.is_none() && row.about.is_none());
    }

    #[test]
    fn stale_writes_and_invalidations_cannot_win_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let path = path.to_str().unwrap();
        let db = Storage::open(path).unwrap();
        let miss = slot(&db);
        assert_eq!(miss.revision, 0);
        db.invalidate_profile("user:1", "a", "first").unwrap();
        assert!(matches!(
            db.commit_profile(miss, Some(profile("late"))),
            Err(StorageError::CacheScopeChanged)
        ));
        db.commit_profile(slot(&db), Some(profile("current")))
            .unwrap();
        drop(db);

        let db = Storage::open(path).unwrap();
        let saved = slot(&db);
        assert_eq!(saved.revision, 2);
        let row = saved.row.unwrap();
        assert_eq!(row.phone, "+123");
        assert_eq!(row.display_name, "current");
        let stale = slot(&db);
        let writer = Storage::open(path).unwrap();
        writer.commit_profile(slot(&writer), None).unwrap();
        assert!(matches!(
            db.commit_profile(stale, Some(profile("late"))),
            Err(StorageError::CacheScopeChanged)
        ));
        drop(writer);
        drop(db);

        let db = Storage::open(path).unwrap();
        let cleared = slot(&db);
        assert!(cleared.row.is_none());
        assert_eq!(cleared.revision, 3);
        db.commit_profile(slot(&db), Some(profile("fresh")))
            .unwrap();
        assert!(matches!(
            db.commit_profile(cleared, None),
            Err(StorageError::CacheScopeChanged)
        ));
        assert_eq!(slot(&db).row.unwrap().display_name, "fresh");
    }

    #[test]
    fn delayed_profile_invalidation_cannot_withdraw_same_key_after_wipe() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let path = path.to_str().unwrap();
        let writer = Storage::open(path).unwrap();
        let db = Storage::open(path).unwrap();
        let invalidate =
            |cache| writer.invalidate_profile_fenced("user:1", "a", "first", Some(cache));
        db.commit_profile(slot(&db), Some(profile("original")))
            .unwrap();
        let old = slot(&db);
        db.clear_principal("user:1").unwrap();
        assert!(matches!(
            invalidate(old.incarnation),
            Err(StorageError::CacheScopeChanged)
        ));
        assert_eq!(slot(&db).revision, 0);
        let replacement = ProfileRow {
            about: Some("new details".into()),
            ..profile("replacement")
        };
        db.commit_profile(slot(&db), Some(replacement)).unwrap();
        assert!(matches!(
            invalidate(old.incarnation),
            Err(StorageError::CacheScopeChanged)
        ));
        let current = slot(&db);
        assert_eq!(current.revision, old.revision);
        let row = current.row.unwrap();
        assert_eq!(row.display_name, "replacement");
        assert_eq!(row.about.as_deref(), Some("new details"));
        invalidate(current.incarnation).unwrap();
        let cleared = slot(&db);
        assert_eq!(cleared.revision, current.revision + 1);
        assert!(cleared.row.is_none());
    }

    #[test]
    fn logout_clears_all_deployments_and_enrollments_only_for_the_owner() {
        let db = Storage::open_in_memory().unwrap();
        let scopes = [
            ("user:1", "a", "first", "one"),
            ("user:1", "a", "second", "two"),
            ("user:1", "b", "first", "three"),
            ("user:2", "a", "first", "four"),
        ];
        let read = |p, d, e| db.profile_slot(p, d, e).unwrap();
        for (p, d, e, name) in scopes {
            let empty = read(p, d, e);
            assert!(empty.row.is_none());
            db.commit_profile(empty, Some(profile(name))).unwrap();
        }
        for (p, d, e, name) in scopes {
            assert_eq!(read(p, d, e).row.unwrap().display_name, name);
        }
        let missing = read("user:1", "a", "third");
        let old = slot(&db);
        db.clear_principal("user:1").unwrap();
        for (p, d, e, _) in &scopes[..3] {
            let empty = read(p, d, e);
            assert!(empty.row.is_none() && empty.revision == 0);
            assert!(empty.incarnation > old.incarnation);
        }
        assert_eq!(
            read("user:2", "a", "first").row.unwrap().display_name,
            "four"
        );
        assert!(matches!(
            db.commit_profile(missing, Some(profile("late"))),
            Err(StorageError::CacheScopeChanged)
        ));
        db.commit_profile(slot(&db), Some(profile("new"))).unwrap();
        assert!(matches!(
            db.commit_profile(old, None),
            Err(StorageError::CacheScopeChanged)
        ));
    }

    #[test]
    fn v9_migration_is_atomic_and_legacy_logout_removes_profiles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let path = path.to_str().unwrap();
        drop(Storage::open(path).unwrap());
        let legacy = Connection::open(path).unwrap();
        legacy.execute_batch(&format!(
            "DROP TRIGGER self_profile_clear_insert; DROP TRIGGER self_profile_clear_update;
              DROP TABLE self_profile_v1;
              DROP TABLE self_details_v1;
              DROP TRIGGER directory_clear_insert; DROP TRIGGER directory_clear_update;
              DROP TABLE directory_v1;
              DROP TRIGGER preferences_clear_insert; DROP TRIGGER preferences_clear_update;
              DROP TABLE account_preferences_v1;
              DROP TRIGGER account_runtime_clear_insert; DROP TRIGGER account_runtime_clear_update;
              DROP TABLE account_runtime_v1;
              DROP TABLE account_deletion_v1;
              DELETE FROM meta WHERE key='authored_database_id';
              UPDATE meta SET value='9' WHERE key='schema_version';
             INSERT INTO checkpoints VALUES('user:2','target:user:1',7);
             CREATE TRIGGER fail_upgrade BEFORE UPDATE ON meta
              WHEN NEW.key='schema_version' AND NEW.value='{}'
                AND (SELECT count(*) FROM sqlite_master WHERE name IN
                    ('self_profile_v1','self_details_v1','self_profile_clear_insert','self_profile_clear_update'))=4
              BEGIN SELECT RAISE(ABORT,'profile final stamp'); END;",
            crate::SCHEMA_VERSION
        )).unwrap();
        let version = || {
            legacy
                .query_row(
                    "SELECT value FROM meta WHERE key='schema_version'",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .unwrap()
        };
        assert!(
            matches!(Storage::open(path), Err(StorageError::Unavailable(e)) if e == "profile final stamp")
        );
        assert_eq!(version(), "9");
        assert!(!Storage::has_column(&legacy, "self_profile_v1", "revision").unwrap());
        legacy.execute_batch("DROP TRIGGER fail_upgrade").unwrap();
        let db = Storage::open(path).unwrap();
        assert_eq!(version(), crate::SCHEMA_VERSION.to_string());
        assert_eq!(
            legacy
                .query_row("SELECT cursor FROM checkpoints", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            7
        );
        for incarnation in 1..=2 {
            db.commit_profile(slot(&db), Some(profile("private")))
                .unwrap();
            legacy
                .execute(
                    "INSERT INTO cache_incarnations VALUES('user:1',?1)
                     ON CONFLICT(principal) DO UPDATE SET incarnation=excluded.incarnation",
                    [incarnation],
                )
                .unwrap();
            assert!(slot(&db).row.is_none());
        }
    }

    #[test]
    fn failed_write_and_failed_logout_roll_back_profile_and_fences() {
        let db = Storage::open_in_memory().unwrap();
        db.commit_profile(slot(&db), Some(profile("original")))
            .unwrap();
        let before = slot(&db);
        db.lock().unwrap().execute_batch(
            "CREATE TRIGGER fail_write AFTER UPDATE ON self_profile_v1 BEGIN SELECT RAISE(FAIL,'stop'); END;
             CREATE TRIGGER fail_clear AFTER DELETE ON self_profile_v1 BEGIN SELECT RAISE(FAIL,'stop'); END;",
        ).unwrap();
        assert!(db.commit_profile(slot(&db), None).is_err());
        assert!(db.clear_principal("user:1").is_err());
        let after = slot(&db);
        assert_eq!(after.incarnation, before.incarnation);
        assert_eq!(after.revision, before.revision);
        assert_eq!(after.row.unwrap().display_name, "original");
    }

    #[test]
    fn invalid_profile_scope_keys_are_rejected_before_writing() {
        let db = Storage::open_in_memory().unwrap();
        for (principal, deployment, enrollment) in [
            ("room:1", "a", "first"),
            ("user:01", "a", "first"),
            ("user:+1", "a", "first"),
            ("user:1", "", "first"),
            ("user:1", "a", ""),
            ("user:1", "a\0b", "first"),
            ("user:1", "a", "first\0second"),
            ("user:1", &"x".repeat(257), "first"),
            ("user:1", "a", &"é".repeat(129)),
        ] {
            assert!(matches!(
                db.profile_slot(principal, deployment, enrollment),
                Err(StorageError::InvalidInput(_))
            ));
            assert!(matches!(
                db.invalidate_profile(principal, deployment, enrollment),
                Err(StorageError::InvalidInput(_))
            ));
        }
        let max_bytes = "é".repeat(128);
        let valid = db
            .profile_slot("user:9223372036854775807", &max_bytes, &max_bytes)
            .unwrap();
        db.commit_profile(valid, Some(profile("valid"))).unwrap();
    }

    #[test]
    fn oversized_fields_are_rejected() {
        let db = Storage::open_in_memory().unwrap();
        let oversized = profile(&"x".repeat(NAME_BYTES + 1));
        assert!(db.commit_profile(slot(&db), Some(oversized)).is_err());
        db.commit_profile(slot(&db), Some(profile("valid")))
            .unwrap();
        db.lock()
            .unwrap()
            .execute_batch("UPDATE self_profile_v1 SET phone=CAST(zeroblob(65536) AS TEXT)")
            .unwrap();
        assert!(matches!(
            db.profile_slot("user:1", "a", "first"),
            Err(StorageError::Corrupt(_))
        ));
    }

    #[test]
    fn profile_alone_requires_a_wire_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let path = path.to_str().unwrap();
        let db = Storage::open(path).unwrap();
        db.commit_profile(slot(&db), Some(profile("private")))
            .unwrap();
        db.lock()
            .unwrap()
            .execute("DELETE FROM meta WHERE key='media_encoding'", [])
            .unwrap();
        drop(db);
        assert!(matches!(Storage::open(path), Err(StorageError::Corrupt(_))));
    }
}
