//! Attachment lane ownership is attached to outgoing_jobs. Import receipts outlive the
//! job so losing the Keychain-deletion acknowledgement cannot resurrect a settled send.
use super::*;

pub const SELECTOR_ONLY: &str = "local:chat-selector";
const MAX_KEYS: usize = 10;

pub(crate) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    if !Storage::has_column(tx, "outgoing_jobs", "attachment_lane")? {
        tx.execute_batch("ALTER TABLE outgoing_jobs ADD COLUMN attachment_lane TEXT;")?;
    }
    tx.execute_batch("CREATE UNIQUE INDEX IF NOT EXISTS outgoing_attachment_lane ON outgoing_jobs(principal,source,target_key,attachment_lane) WHERE attachment_lane IS NOT NULL;
        CREATE TABLE IF NOT EXISTS outgoing_attachment_imports(principal TEXT NOT NULL, source TEXT NOT NULL, job_id TEXT NOT NULL, target_key TEXT NOT NULL, lane TEXT NOT NULL, keys BLOB NOT NULL, asset INTEGER, PRIMARY KEY(principal,source,job_id));")?;
    Ok(())
}

pub(super) fn claim(
    tx: &Transaction<'_>,
    p: &str,
    s: &str,
    target: &str,
    lane: &str,
) -> Result<(), StorageError> {
    let args = params![p, s, target, lane];
    if tx.query_row("SELECT EXISTS(SELECT 1 FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND target_key=?3 AND attachment_lane=?4 AND state NOT IN (16,17,18))",args,|r|r.get::<_,bool>(0))? { return Err(StorageError::IntentConflict); }
    tx.execute("DELETE FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND target_key=?3 AND attachment_lane=?4 AND state IN (16,17,18)",args)?;
    Ok(())
}

pub struct Import<'a> {
    pub id: &'a str,
    pub target: &'a str,
    pub lane: &'a str,
    pub keys: &'a [i64],
    pub asset: Option<i64>,
    pub incarnation: u64,
}

// Legacy UUIDs may be uppercase; retain the exact spelling used by the original job.
fn valid_import_id(id: &str) -> bool {
    id.len() == 36
        && id != "00000000-0000-0000-0000-000000000000"
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

impl Storage {
    /// A protected service may be empty while a pre-mirror enqueue is still live.
    pub fn check_attachment_inventory(
        &self,
        p: &str,
        source: &str,
        target: &str,
        incarnation: u64,
        conflicts: impl Fn(&str, &[u8]) -> bool,
    ) -> Result<(), StorageError> {
        let mut db = self.lock()?;
        let tx = db.transaction()?;
        if Self::cache_incarnation(&tx, p)? != incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        Self::check_unclaimed_attachments(&tx, p, source, target, conflicts)
    }

    fn check_unclaimed_attachments(
        tx: &Transaction<'_>,
        p: &str,
        source: &str,
        target: &str,
        conflicts: impl Fn(&str, &[u8]) -> bool,
    ) -> Result<(), StorageError> {
        // Tagged jobs already have exclusive owners. A different enrollment or
        // the other lane's selector is not an unclaimed enqueue in this lane.
        let mut stmt = tx.prepare(
            "SELECT method,payload FROM outgoing_jobs WHERE principal=? AND source=?
            AND target_key=? AND attachment_lane IS NULL AND state NOT IN (3,4,16,17,18) LIMIT 257",
        )?;
        let mut rows = stmt.query(params![p, source, target])?;
        let mut count = 0;
        while let Some(row) = rows.next()? {
            count += 1;
            if count > 256 || conflicts(&row.get::<_, String>(0)?, &row.get::<_, Vec<u8>>(1)?) {
                return Err(StorageError::IntentConflict);
            }
        }
        Ok(())
    }

    /// Claim and insert the exact prepared request in one transaction.
    pub fn insert_attachment(
        &self,
        p: &str,
        job: &OutgoingJob,
        lane: &str,
    ) -> Result<(), StorageError> {
        self.insert_outgoing_inner(p, job, false, Some(lane))
    }

    /// Validate retained evidence against the exact immutable row inside the write transaction.
    pub fn adopt_attachment(
        &self,
        p: &str,
        s: &str,
        i: Import<'_>,
        validate: impl FnOnce(&str, &[u8]) -> bool,
    ) -> Result<(), StorageError> {
        self.commit_attachment(p, s, i, false, validate)
    }

    /// Commit the exact import or match an existing receipt without altering it.
    pub fn commit_attachment(
        &self,
        p: &str,
        s: &str,
        i: Import<'_>,
        receipt_only: bool,
        validate: impl FnOnce(&str, &[u8]) -> bool,
    ) -> Result<(), StorageError> {
        self.commit_attachment_inner(p, s, i, receipt_only, validate, |_, _| Ok(()))
    }

    /// Claim the exact selector and check the remaining inventory in one transaction.
    /// An inventory conflict leaves both the lane and its import receipt unchanged.
    pub fn admit_attachment_import(
        &self,
        p: &str,
        s: &str,
        i: Import<'_>,
        receipt_only: bool,
        validate: impl FnOnce(&str, &[u8]) -> bool,
        conflicts: impl Fn(&str, &[u8]) -> bool,
    ) -> Result<(), StorageError> {
        self.commit_attachment_inner(p, s, i, receipt_only, validate, |tx, target| {
            Self::check_unclaimed_attachments(tx, p, s, target, conflicts)
        })
    }

    fn commit_attachment_inner(
        &self,
        p: &str,
        s: &str,
        i: Import<'_>,
        receipt_only: bool,
        validate: impl FnOnce(&str, &[u8]) -> bool,
        check_inventory: impl FnOnce(&Transaction<'_>, &str) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        check_principal(p)?;
        check_target_key(i.target)?;
        let keys = i.keys;
        let prefix = match i.asset {
            None => i.lane.strip_suffix(":media"),
            Some(id) if id > 0 && keys.len() == 1 => i.lane.strip_suffix(":sticker"),
            _ => None,
        };
        if !valid_digest(s)
            || !valid_import_id(i.id)
            || !prefix.is_some_and(valid_digest)
            || !(1..=MAX_KEYS).contains(&keys.len())
            || keys.contains(&0)
            || keys.iter().enumerate().any(|(n, k)| keys[..n].contains(k))
        {
            return Err(StorageError::InvalidInput(
                "invalid attachment import".into(),
            ));
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, p)? != i.incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        let keys: Vec<_> = keys.iter().flat_map(|k| k.to_be_bytes()).collect();
        let args = params![p, s, i.id, i.target, i.lane, keys, i.asset];
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM outgoing_attachment_imports WHERE principal=?1 AND source=?2 AND job_id=?3 AND target_key=?4 AND lane=?5 AND keys=?6 AND asset IS ?7)",args,|r|r.get::<_,bool>(0))? {
            return check_inventory(&tx, i.target);
        }
        if receipt_only {
            return Err(StorageError::IntentConflict);
        }
        // A known UUID in another scope is conflicting evidence, not a missing request.
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM outgoing_attachment_imports WHERE job_id=?1 UNION ALL SELECT 1 FROM outgoing_jobs WHERE job_id=?1 AND (principal!=?2 OR source!=?3))",params![i.id,p,s],|r|r.get::<_,bool>(0))? {return Err(StorageError::IntentConflict);}
        let row=tx.query_row("SELECT target_key,method,payload,state,attachment_lane FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND job_id=?3",params![p,s,i.id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Vec<u8>>(2)?,r.get::<_,i64>(3)?,r.get::<_,Option<String>>(4)?))).optional()?;
        claim(&tx, p, s, i.target, i.lane)?;
        if let Some((target, method, payload, state, lane)) = row {
            if target != i.target
                || lane.is_some()
                || !(14..=21).contains(&state)
                || !validate(&method, &payload)
            {
                return Err(StorageError::IntentConflict);
            }
            // Invalidate any generic dispatcher which read the row immediately before adoption.
            tx.execute("UPDATE outgoing_jobs SET attachment_lane=?4, revision=revision+1 WHERE principal=?1 AND source=?2 AND job_id=?3",params![p,s,i.id,i.lane])?;
        } else {
            if tx.query_row(
                "SELECT count(*) FROM outgoing_jobs WHERE principal=?1",
                [p],
                |r| r.get::<_, i64>(0),
            )? >= 256
            {
                return Err(StorageError::IntentConflict);
            }
            let incarnation =
                i64::try_from(i.incarnation).map_err(|_| StorageError::CacheScopeChanged)?;
            tx.execute("INSERT INTO outgoing_jobs(principal,source,job_id,target_key,attachment_lane,method,payload,state,cache_incarnation) VALUES(?1,?2,?3,?4,?5,?6,X'',21,?7)",params![p,s,i.id,i.target,i.lane,SELECTOR_ONLY,incarnation])?;
        }
        tx.execute("INSERT INTO outgoing_attachment_imports(principal,source,job_id,target_key,lane,keys,asset) VALUES(?1,?2,?3,?4,?5,?6,?7)",args)?;
        // A matching retained job is already tagged in this transaction, so
        // only the remaining unclaimed inventory can block admission.
        check_inventory(&tx, i.target)?;
        tx.commit()?;
        Ok(())
    }

    /// Snapshot the lane pointer and any legacy operation keys. This is not permission to send.
    pub fn attachment_pointer(
        &self,
        p: &str,
        s: &str,
        target: &str,
        lane: &str,
    ) -> Result<Option<(String, Vec<i64>)>, StorageError> {
        let row=self.lock()?.query_row("SELECT j.job_id,i.keys FROM outgoing_jobs j LEFT JOIN outgoing_attachment_imports i USING(principal,source,job_id) WHERE j.principal=?1 AND j.source=?2 AND j.target_key=?3 AND j.attachment_lane=?4",params![p,s,target,lane],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<Vec<u8>>>(1)?))).optional()?;
        row.map(|(id, bytes)| {
            let bytes = bytes.unwrap_or_default();
            if bytes.len() % 8 != 0 || bytes.len() > MAX_KEYS * 8 {
                return Err(StorageError::IntentConflict);
            }
            let keys = bytes
                .as_chunks::<8>()
                .0
                .iter()
                .copied()
                .map(i64::from_be_bytes)
                .collect();
            Ok((id, keys))
        })
        .transpose()
    }

    /// A local cancel races the same revision/state CAS as dispatch; never cancel uncertain work locally.
    pub fn cancel_prepared_attachment(
        &self,
        p: &str,
        job: &OutgoingJob,
        lane: &str,
    ) -> Result<(), StorageError> {
        if self.lock()?.execute("UPDATE outgoing_jobs SET state=18, revision=revision+1 WHERE principal=?1 AND source=?2 AND job_id=?3 AND attachment_lane=?4 AND state=19 AND revision=?5",params![p,job.source,job.job_id,lane,job.revision])?!=1 { return Err(StorageError::IntentConflict); }
        Ok(())
    }

    /// Generic coordinators have no attachment lane. A stale job snapshot must not acquire
    /// the capability granted to a subsequently admitted owner of the same UUID.
    pub fn check_attachment_lane(
        &self,
        p: &str,
        job: &OutgoingJob,
        lane: Option<&str>,
        read_prefix: Option<&str>,
    ) -> Result<(), StorageError> {
        let valid=self.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND job_id=?3 AND revision=?5 AND (attachment_lane IS ?4 OR (?6 IS NOT NULL AND substr(attachment_lane,1,length(?6))=?6)))",params![p,job.source,job.job_id,lane,job.revision,read_prefix],|r|r.get::<_,bool>(0))?;
        if valid {
            Ok(())
        } else {
            Err(StorageError::IntentConflict)
        }
    }
}

#[test]
fn invalid_imports_leave_the_lane_and_receipt_available() {
    let db = Storage::open_in_memory().unwrap();
    let source = "a".repeat(64);
    let lane = format!("{}:media", "b".repeat(64));
    let id = "AAAAAAAA-1111-4111-8111-111111111111";
    let target = "target:room:7";
    let adopt = |p: &str, s: &str, id: &str, target: &str, lane: &str, keys: &[i64]| {
        let import = Import {
            id,
            target,
            lane,
            keys,
            asset: None,
            incarnation: 0,
        };
        db.adopt_attachment(p, s, import, |_, _| false)
    };
    let p = "user:1";
    let keys = [i64::MIN, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11];
    for result in [
        adopt("", &source, id, target, &lane, &[1]),
        adopt(p, "", id, target, &lane, &[1]),
        adopt(p, &source, "bad", target, &lane, &[1]),
        adopt(p, &source, id, "", &lane, &[1]),
        adopt(p, &source, id, target, "", &[1]),
        adopt(p, &source, id, target, &lane, &[]),
        adopt(p, &source, id, target, &lane, &[0]),
        adopt(p, &source, id, target, &lane, &[2, 3, 2]),
        adopt(p, &source, id, target, &lane, &keys),
    ] {
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }
    adopt(p, &source, id, target, &lane, &keys[..10]).unwrap();
    assert_eq!(
        db.attachment_pointer(p, &source, target, &lane).unwrap(),
        Some((id.into(), keys[..10].to_vec()))
    );
}
