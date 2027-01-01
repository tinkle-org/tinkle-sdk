//! Durable transfer observations. Neither a cached copy nor completion is a read grant.
use super::{check_principal, transfer_intent, FileTransferJob, Storage, StorageError as Error};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

mod cache;
mod import;
pub use import::RetainedUpload;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS media_revisions_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
    PRIMARY KEY(principal,deployment));
CREATE TABLE IF NOT EXISTS media_transfers_v1(
    principal TEXT NOT NULL, job_id TEXT NOT NULL, deployment TEXT NOT NULL,
    token TEXT NOT NULL DEFAULT (lower(hex(randomblob(16)))) UNIQUE,
    total INTEGER NOT NULL CHECK(total>=0), digest BLOB NOT NULL CHECK(length(digest)=32),
    representation BLOB CHECK(length(representation)=8),
    confirmed INTEGER NOT NULL CHECK(confirmed BETWEEN 0 AND total),
    abort_pending INTEGER NOT NULL DEFAULT 0 CHECK(abort_pending IN (0,1)),
    revision INTEGER NOT NULL DEFAULT 1 CHECK(typeof(revision)='integer' AND revision>0),
    PRIMARY KEY(principal,job_id),
    FOREIGN KEY(principal,job_id) REFERENCES file_transfers ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS media_by_owner ON media_transfers_v1(principal,deployment);
CREATE TRIGGER IF NOT EXISTS media_created AFTER INSERT ON media_transfers_v1 BEGIN
    INSERT INTO media_revisions_v1 VALUES(NEW.principal,NEW.deployment,1)
    ON CONFLICT DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS media_changed AFTER UPDATE ON media_transfers_v1 BEGIN
    INSERT INTO media_revisions_v1 VALUES(NEW.principal,NEW.deployment,1)
    ON CONFLICT DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS media_removed AFTER DELETE ON media_transfers_v1 BEGIN
    INSERT INTO media_revisions_v1 VALUES(OLD.principal,OLD.deployment,1)
    ON CONFLICT DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS media_phase AFTER UPDATE OF state ON file_transfers
WHEN OLD.state<>NEW.state BEGIN
    UPDATE media_transfers_v1 SET revision=revision+1,
        confirmed=CASE WHEN NEW.state='complete' THEN total ELSE confirmed END,
        abort_pending=CASE WHEN NEW.state IN ('complete','expired','aborted') THEN 0 ELSE abort_pending END
    WHERE principal=NEW.principal AND job_id=NEW.job_id;
END;
CREATE TRIGGER IF NOT EXISTS media_window AFTER UPDATE OF updated_at,upload_id,file_id,file_scope ON file_transfers
WHEN OLD.state=NEW.state AND (OLD.updated_at<>NEW.updated_at OR OLD.upload_id<>NEW.upload_id
    OR OLD.file_id<>NEW.file_id OR OLD.file_scope<>NEW.file_scope) BEGIN
    UPDATE media_transfers_v1 SET revision=revision+1
    WHERE principal=NEW.principal AND job_id=NEW.job_id;
END;
CREATE TRIGGER IF NOT EXISTS media_available AFTER INSERT ON file_cache_entries BEGIN
    UPDATE media_transfers_v1 SET revision=revision+1 WHERE principal=NEW.principal AND
        job_id IN (SELECT job_id FROM file_transfers WHERE principal=NEW.principal
        AND file_scope=NEW.scope AND file_id=NEW.file_id AND kind='download');
END;
CREATE TRIGGER IF NOT EXISTS media_replaced AFTER UPDATE ON file_cache_entries
WHEN OLD.relative_path<>NEW.relative_path OR OLD.actual_size<>NEW.actual_size OR OLD.availability<>NEW.availability
    OR OLD.principal<>NEW.principal OR OLD.scope<>NEW.scope OR OLD.file_id<>NEW.file_id BEGIN
    UPDATE media_transfers_v1 SET revision=revision+1 WHERE (principal,job_id) IN (
        SELECT principal,job_id FROM file_transfers WHERE kind='download' AND (
            (principal=OLD.principal AND file_scope=OLD.scope AND file_id=OLD.file_id) OR
            (principal=NEW.principal AND file_scope=NEW.scope AND file_id=NEW.file_id)));
END;
CREATE TRIGGER IF NOT EXISTS media_evicted AFTER DELETE ON file_cache_entries BEGIN
    UPDATE media_transfers_v1 SET revision=revision+1 WHERE principal=OLD.principal AND
        job_id IN (SELECT job_id FROM file_transfers WHERE principal=OLD.principal
        AND file_scope=OLD.scope AND file_id=OLD.file_id AND kind='download');
END;";

/// Facts measured from the frozen source or verified against an exact file reference.
#[derive(Clone)]
pub struct Measurement {
    pub deployment: String,
    pub incarnation: u64,
    pub total: i64,
    pub digest: [u8; 32],
    pub representation: Option<u64>,
}

impl Measurement {
    pub(super) fn record(
        &self,
        tx: &Connection,
        principal: &str,
        job: &FileTransferJob,
    ) -> Result<(), Error> {
        if self.deployment.is_empty()
            || self.deployment.len() > 128
            || self.representation == Some(0)
            || self.total < 0
            || Storage::cache_incarnation(tx, principal)? != self.incarnation
        {
            return Err(Error::CacheScopeChanged);
        }
        let representation = self.representation.map(u64::to_be_bytes);
        let args = params![
            principal,
            job.job_id,
            self.deployment,
            self.total,
            self.digest,
            representation
        ];
        tx.execute(
            "INSERT INTO media_transfers_v1(principal,job_id,deployment,total,digest,representation,confirmed)
             VALUES(?,?,?,?,?,?,0) ON CONFLICT(principal,job_id) DO NOTHING", args,
        )?;
        if !tx.query_row(
            "SELECT deployment=?3 AND total=?4 AND digest=?5 AND representation IS ?6
             FROM media_transfers_v1 WHERE principal=?1 AND job_id=?2",
            args,
            |r| r.get::<_, bool>(0),
        )? {
            return Err(Error::IntentConflict);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Progress {
    pub token: String,
    pub revision: i64,
    pub upload: bool,
    pub state: String,
    pub confirmed: i64,
    pub total: i64,
    pub representation: Option<u64>,
    pub available: bool,
    pub abort_pending: bool,
    pub can_abort: bool,
}

pub struct Upload {
    pub checkpoint: transfer_intent::TransferIntentCheckpoint,
    pub part_size: i64,
    pub total: i64,
    pub digest: [u8; 32],
}

fn check(tx: &Connection, p: &str, incarnation: u64) -> Result<(), Error> {
    check_principal(p)?;
    if Storage::cache_incarnation(tx, p)? != incarnation {
        return Err(Error::CacheScopeChanged);
    }
    Ok(())
}

impl Storage {
    /// A fsynced prefix, its digest and optional cache publication share one commit.
    pub fn save_download(
        &self,
        principal: &str,
        job: &FileTransferJob,
        facts: &Measurement,
        published: Option<&str>,
    ) -> Result<(), Error> {
        if job.kind != "download"
            || job.file_id <= 0
            || !job.job_id.starts_with("download:")
            || !(0..=facts.total).contains(&job.resume_offset)
            || !matches!(job.state.as_str(), "active" | "complete")
            || (job.state == "complete" && job.resume_offset != facts.total)
            || published.is_some_and(|path| {
                job.state != "complete"
                    || path.contains(['/', '\\', '\0'])
                    || path != format!("{}.bin", &job.job_id["download:".len()..])
            })
        {
            return Err(Error::IntentConflict);
        }
        let mut db = self.lock()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check(&tx, principal, facts.incarnation)?;
        Self::write_file_transfer(&tx, principal, job)?;
        facts.record(&tx, principal, job)?;
        tx.execute(
            "UPDATE media_transfers_v1 SET confirmed=?3,revision=revision+1
             WHERE principal=?1 AND job_id=?2 AND confirmed<>?3",
            params![principal, job.job_id, job.resume_offset],
        )?;
        if let Some(path) = published {
            tx.execute(
                "INSERT INTO file_cache_entries(principal,scope,file_id,relative_path,actual_size,availability,last_access)
                 VALUES(?,?,?,?,?,'complete',?) ON CONFLICT(principal,scope,file_id) DO UPDATE SET
                    relative_path=excluded.relative_path,actual_size=excluded.actual_size,
                    availability='complete',last_access=excluded.last_access",
                params![principal, job.file_scope, job.file_id, path, facts.total, job.updated_at],
            )?;
        } else if job.state == "active" {
            tx.execute(
                "DELETE FROM file_cache_entries WHERE principal=? AND scope=? AND file_id=?",
                params![principal, job.file_scope, job.file_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Use the committed clock to avoid retaining a listener while the app is suspended.
    pub fn transfer_revision(
        &self,
        p: &str,
        deployment: &str,
        incarnation: u64,
    ) -> Result<i64, Error> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        check(&tx, p, incarnation)?;
        clock(&tx, p, deployment)
    }

    /// Returns a bounded local window. No paths, upload IDs or original request bytes.
    pub fn transfer_progress(
        &self,
        principal: &str,
        deployment: &str,
        incarnation: u64,
        token: Option<&str>,
    ) -> Result<(i64, Vec<Progress>), Error> {
        let mut db = self.lock()?;
        let tx = db.transaction()?;
        check(&tx, principal, incarnation)?;
        let revision = clock(&tx, principal, deployment)?;
        let mut stmt = tx.prepare(
            "SELECT m.token,m.revision,j.kind='upload',j.state,m.confirmed,m.total,m.representation,
                j.kind='download' AND j.state='complete' AND c.file_id IS NOT NULL,
                m.abort_pending, j.kind='upload' AND j.upload_id<>'' AND m.abort_pending=0
                AND j.state IN ('active','completing')
             FROM media_transfers_v1 m JOIN file_transfers j USING(principal,job_id)
             LEFT JOIN file_cache_entries c ON c.principal=j.principal AND c.scope=j.file_scope
                AND c.file_id=j.file_id AND c.actual_size=m.total AND c.availability='complete'
                AND c.relative_path=substr(j.job_id,10)||'.bin'
             WHERE m.principal=?1 AND m.deployment=?2 AND (?3 IS NULL OR m.token=?3)
             ORDER BY j.state IN ('aborted','expired','complete'),j.updated_at DESC,m.rowid DESC LIMIT 100",
        )?;
        let rows = stmt.query_map(params![principal, deployment, token], |r| {
            Ok(Progress {
                token: r.get(0)?,
                revision: r.get(1)?,
                upload: r.get(2)?,
                state: r.get(3)?,
                confirmed: r.get(4)?,
                total: r.get(5)?,
                representation: r.get::<_, Option<[u8; 8]>>(6)?.map(u64::from_be_bytes),
                available: r.get(7)?,
                abort_pending: r.get(8)?,
                can_abort: r.get(9)?,
            })
        })?;
        Ok((revision, rows.collect::<Result<_, _>>()?))
    }

    /// An unresolved abort can be inspected, but cannot start a second mutation.
    pub fn select_upload(
        &self,
        p: &str,
        deployment: &str,
        incarnation: u64,
        token: &str,
        abort_revision: Option<i64>,
    ) -> Result<Upload, Error> {
        let mut db = self.lock()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check(&tx, p, incarnation)?;
        let (id, total, digest, part_size) = tx
            .query_row(
                "SELECT j.job_id,m.total,m.digest,n.part_size
             FROM media_transfers_v1 m JOIN file_transfers j USING(principal,job_id)
             JOIN file_transfer_intents_v1 i USING(principal,job_id)
             JOIN file_upload_negotiations_v1 n USING(principal,job_id)
             WHERE m.principal=? AND m.deployment=? AND m.token=? AND j.kind='upload'
                AND j.state IN ('active','completing') AND j.upload_id=n.upload_id
                AND i.incarnation=n.incarnation AND i.proof=j.session_json",
                params![p, deployment, token],
                |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?
            .ok_or(Error::IntentConflict)?;
        let checkpoint = transfer_intent::read(&tx, p, &id)?.ok_or(Error::IntentConflict)?;
        if let Some(revision) = abort_revision {
            if tx.execute(
                "UPDATE media_transfers_v1 SET abort_pending=1,revision=revision+1
                 WHERE token=? AND revision=? AND abort_pending=0",
                params![token, revision],
            )? != 1
            {
                return Err(Error::IntentConflict);
            }
        }
        tx.commit()?;
        Ok(Upload {
            checkpoint,
            total,
            digest,
            part_size,
        })
    }

    /// Release only the reservation made from this displayed revision, after
    /// proof of non-dispatch or definitive refusal. Completion may already have won.
    pub fn release_upload_abort(
        &self,
        principal: &str,
        deployment: &str,
        incarnation: u64,
        token: &str,
        displayed_revision: i64,
    ) -> Result<(), Error> {
        let mut db = self.lock()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check(&tx, principal, incarnation)?;
        tx.execute(
            "UPDATE media_transfers_v1 SET abort_pending=0,revision=revision+1
             WHERE principal=? AND deployment=? AND token=? AND revision=?+1 AND abort_pending=1",
            params![principal, deployment, token, displayed_revision],
        )?;
        tx.commit()?;
        Ok(())
    }
}

fn clock(conn: &Connection, p: &str, deployment: &str) -> Result<i64, Error> {
    Ok(conn.query_row(
        "SELECT coalesce((SELECT revision FROM media_revisions_v1 WHERE principal=? AND deployment=?),0)",
        params![p, deployment], |r| r.get(0),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    const P: &str = "user:42";
    const D: &str = "east";

    fn transfer() -> (FileTransferJob, Measurement) {
        let job = FileTransferJob {
            job_id: "upload:work".into(),
            kind: "upload".into(),
            file_scope: D.into(),
            file_id: 0,
            upload_id: String::new(),
            state: "begin".into(),
            session_json: "original".into(),
            temp_path: String::new(),
            resume_offset: 0,
            updated_at: 1,
        };
        let facts = Measurement {
            deployment: D.into(),
            incarnation: 0,
            total: 65537,
            digest: [1; 32],
            representation: None,
        };
        (job, facts)
    }

    #[test]
    fn interrupted_upgrade_retains_intents_without_fabricating_progress() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Storage::open(path.to_str().unwrap());
        let db = open().unwrap();
        let (job, _) = transfer();
        db.create_or_compare_file_transfer_intent(P, &job, &job.session_json)
            .unwrap();
        db.lock()
            .unwrap()
            .execute_batch(
                "DROP TRIGGER media_phase; DROP TRIGGER media_evicted;
             DROP TABLE media_transfers_v1; DROP TABLE media_revisions_v1;
             UPDATE meta SET value=15 WHERE key='schema_version';
             CREATE TRIGGER interrupt BEFORE UPDATE ON meta WHEN NEW.key='schema_version'
             BEGIN SELECT RAISE(ABORT,'interrupted'); END;",
            )
            .unwrap();
        drop(db);
        assert!(open().is_err());
        let sql = Connection::open(&path).unwrap();
        assert!(!sql.table_exists(None, "media_transfers_v1").unwrap());
        sql.execute_batch("DROP TRIGGER interrupt").unwrap();
        let db = open().unwrap();
        assert!(db.file_transfer_intent(P, &job.job_id).unwrap().is_some());
        assert_eq!(db.transfer_progress(P, D, 0, None).unwrap(), (0, vec![]));
        drop(db);
        sql.execute_batch("DROP TABLE media_transfers_v1").unwrap();
        assert!(matches!(open(), Err(Error::Corrupt(_))));
    }

    #[test]
    fn unscoped_checkpoint_rotation_rolls_back_and_fences_the_previous_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("uploads");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let database = db.authored_cache_identity().unwrap();
        let (mut job, facts) = transfer();
        job.file_scope.clear();
        job.state = "active".into();
        job.upload_id = "session".into();
        let original = db
            .create_or_compare_file_transfer_intent(P, &job, &job.session_json)
            .unwrap();
        db.bind_upload_part_size(P, &original, &job.upload_id, 65536)
            .unwrap();
        let adopt = |db: &Storage| {
            db.adopt_upload(
                P,
                RetainedUpload {
                    database: &database,
                    job_id: &job.job_id,
                    proof: &job.session_json,
                    upload_id: Some(&job.upload_id),
                    file_id: None,
                    facts: &facts,
                },
            )
        };
        db.lock()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER stop_import BEFORE INSERT ON media_transfers_v1
             BEGIN SELECT RAISE(ABORT,'interrupted'); END;",
            )
            .unwrap();
        assert!(adopt(&db).is_err());
        drop(db);
        let db = open();
        let rolled_back = db.file_transfer_intent(P, &job.job_id).unwrap().unwrap();
        assert!(rolled_back.job.file_scope.is_empty());
        assert_eq!(rolled_back.job.session_json, job.session_json);
        assert_eq!(rolled_back.revision, original.revision);
        db.bind_upload_part_size(P, &original, &job.upload_id, 65536)
            .unwrap();
        db.lock()
            .unwrap()
            .execute_batch("DROP TRIGGER stop_import")
            .unwrap();
        adopt(&db).unwrap();
        drop(db);
        let db = open();
        adopt(&db).unwrap();
        assert!(db
            .compare_and_swap_file_transfer(P, &original, &job)
            .unwrap()
            .is_none());
        let (_, rows) = db.transfer_progress(P, D, 0, None).unwrap();
        let migrated = db.select_upload(P, D, 0, &rows[0].token, None).unwrap();
        assert_eq!(migrated.checkpoint.job.file_scope, D);
        assert_eq!(migrated.part_size, 65536);
        assert_eq!(migrated.checkpoint.revision, original.revision + 1);
        assert!(db
            .bind_upload_part_size(P, &migrated.checkpoint, "session", 131072)
            .is_err());
    }

    #[test]
    fn short_last_part_and_remote_abort_are_independent_of_local_waiters() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let (mut job, facts) = transfer();
        let claim = db.register_upload(P, &job, &facts).unwrap();
        db.bind_upload_part_size(P, &claim, "u", 65536).unwrap();
        job.upload_id = "u".into();
        job.state = "active".into();
        job.resume_offset = 1;
        db.advance_measured_upload(P, &claim, &job, Some(1))
            .unwrap();
        let (revision, rows) = db.transfer_progress(P, D, 0, None).unwrap();
        assert_eq!(rows[0].confirmed, 1);
        assert!(rows[0].can_abort);
        assert_eq!(
            db.transfer_progress(P, "west", 0, None).unwrap(),
            (0, vec![])
        );
        let row = &rows[0];
        assert!(db
            .select_upload(P, D, 0, &row.token, Some(row.revision - 1))
            .is_err());
        let reservation = db
            .select_upload(P, D, 0, &row.token, Some(row.revision))
            .unwrap();
        drop(db);
        let db = open();
        assert!(db.transfer_revision(P, D, 0).unwrap() > revision);
        assert!(db
            .select_upload(P, D, 0, &row.token, Some(row.revision))
            .is_err());
        assert!(db
            .advance_measured_upload(P, &claim, &job, Some(65537))
            .is_err());
        assert!(db.transfer_progress(P, D, 0, None).unwrap().1[0].abort_pending);
        job.state = "complete".into();
        job.file_id = 4;
        db.advance_measured_upload(P, &reservation.checkpoint, &job, Some(65537))
            .unwrap();
        let row = &db.transfer_progress(P, D, 0, None).unwrap().1[0];
        assert_eq!(row.confirmed, 65537);
        assert!(!row.can_abort && !row.abort_pending && !row.available);
        db.clear_principal(P).unwrap();
        assert!(db.transfer_progress(P, D, 0, None).is_err());
        assert!(db.register_upload(P, &job, &facts).is_err());
        assert_eq!(
            db.transfer_progress(P, D, db.cache_principal_incarnation(P).unwrap(), None)
                .unwrap(),
            (0, vec![])
        );
    }

    #[test]
    fn cache_publication_replacement_and_reordering_always_advance_the_window() {
        let db = Storage::open_in_memory().unwrap();
        let (mut job, facts) = transfer();
        job.kind = "download".into();
        job.file_scope = "item".into();
        job.job_id = "download:first".into();
        job.file_id = 4;
        job.state = "complete".into();
        job.resume_offset = facts.total;
        let window = || db.transfer_progress(P, D, 0, None).unwrap();
        db.save_download(P, &job, &facts, None).unwrap();
        let (a, rows) = window();
        assert!(!rows[0].available);
        db.save_download(P, &job, &facts, Some("first.bin"))
            .unwrap();
        let (b, rows) = window();
        assert!(b > a && rows[0].available);
        let mut next = job.clone();
        next.job_id = "download:next".into();
        db.save_download(P, &next, &facts, Some("next.bin"))
            .unwrap();
        let (c, rows) = window();
        assert!(c > b && rows[0].available && !rows[1].available);
        let first = rows[1].token.clone();
        job.updated_at += 1;
        db.save_download(P, &job, &facts, None).unwrap();
        let (d, rows) = window();
        assert!(d > c);
        assert_eq!(rows[0].token, first);
        assert!(!rows[0].available && rows[1].available);
        db.save_download(P, &job, &facts, Some("first.bin"))
            .unwrap();
        let (e, rows) = window();
        assert!(e > d && rows[0].available && !rows[1].available);
        db.save_download(P, &job, &facts, Some("first.bin"))
            .unwrap();
        assert_eq!(window(), (e, rows));
    }

    #[test]
    fn download_prefix_and_verified_copy_are_distinct_after_rollback_and_eviction() {
        let db = Storage::open_in_memory().unwrap();
        let (mut job, mut facts) = transfer();
        job.kind = "download".into();
        job.job_id = "download:one".into();
        job.file_scope = "item".into();
        job.file_id = 4;
        job.state = "active".into();
        job.resume_offset = 65536;
        facts.representation = Some(u64::MAX);
        db.save_download(P, &job, &facts, None).unwrap();
        let old = db.transfer_progress(P, D, 0, None).unwrap();
        assert!(!old.1[0].available);
        assert_eq!(old.1[0].representation, Some(u64::MAX));
        job.resume_offset += 1;
        job.state = "complete".into();
        facts.digest = [2; 32];
        assert!(db.save_download(P, &job, &facts, Some("one.bin")).is_err());
        assert_eq!(db.transfer_progress(P, D, 0, None).unwrap(), old);
        facts.digest = [1; 32];
        db.save_download(P, &job, &facts, Some("one.bin")).unwrap();
        assert!(db.transfer_progress(P, D, 0, None).unwrap().1[0].available);
        db.delete_file_cache_entry(P, "item", 4).unwrap();
        let row = &db.transfer_progress(P, D, 0, None).unwrap().1[0];
        assert!(!row.available);
        assert_eq!(row.confirmed, 65537);
    }
}
