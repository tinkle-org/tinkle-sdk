//! Protected inventory and SQLite inventory are independent requirements.
use super::*;
use StorageError::IntentConflict;

/// Examine every possible competing request, including generic pre-mirror rows.
pub(super) fn check(
    tx: &Transaction<'_>,
    p: &str,
    source: &str,
    except: Option<&str>,
    conflicts: impl Fn(&str, &str, &str, &[u8]) -> bool,
) -> Result<(), StorageError> {
    let mut stmt = tx.prepare(
        "SELECT job_id,target_key,method,payload FROM outgoing_jobs
         WHERE principal=?1 AND source=?2 AND job_id IS NOT ?3 LIMIT 257",
    )?;
    let mut rows = stmt.query(params![p, source, except])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        count += 1;
        if count > 256
            || conflicts(
                row.get_ref(0)?.as_str().map_err(|_| IntentConflict)?,
                row.get_ref(1)?.as_str().map_err(|_| IntentConflict)?,
                row.get_ref(2)?.as_str().map_err(|_| IntentConflict)?,
                row.get_ref(3)?.as_blob().map_err(|_| IntentConflict)?,
            )
        {
            return Err(IntentConflict);
        }
    }
    Ok(())
}

impl Storage {
    /// Generic writers may not enqueue or resume a fenced or migrated native lane.
    pub fn check_legacy_writer(
        &self,
        p: &str,
        job: &OutgoingJob,
        lane: &str,
    ) -> Result<(), StorageError> {
        let conn = self.lock()?;
        let slot = format!("{}:{lane}", job.target_key);
        if tombstone(&conn, p, &job.source, &format!("blocked:{slot}"))?
            || tombstone(&conn, p, &job.source, &format!("fresh:{slot}"))?
            || conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM outgoing_authored_imports
                 WHERE principal=?1 AND source=?2 AND slot=?3)",
                params![p, job.source, slot],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(IntentConflict);
        }
        Ok(())
    }

    /// Release a fence only for an independently attested never-written native lane.
    /// A subsequent check may find the new writer's own retained gesture.
    pub fn verify_authored_inventory(
        &self,
        p: &str,
        source: &str,
        target: &str,
        lane: &str,
        cache: (&str, u64),
        conflicts: impl Fn(&str, &[u8]) -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, p)? != cache.1
            || Self::authored_database_id(&tx)? != cache.0
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let slot = format!("{target}:{lane}");
        if tx.execute(
            "DELETE FROM outgoing_authored_dismissed WHERE principal=?1 AND source=?2 AND job_id=?3",
            params![p, source, format!("blocked:{slot}")],
        )? != 1 || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM outgoing_authored_imports
             WHERE principal=?1 AND source=?2 AND slot=?3)",
            params![p, source, slot],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(IntentConflict);
        }
        let fresh = format!("fresh:{slot}");
        let retained: Option<String> = tx.query_row(
            "SELECT job_id FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND target_key=?3
             AND job_id GLOB ?4 AND cache_incarnation=?5",
            params![p, source, target, format!("authored:{lane}:*"), cache.1],
            |r| r.get(0),
        ).optional()?;
        if let Some(id) = &retained {
            if authored_send_lane(id) != Some(lane)
                || id.contains(":legacy.")
                || !tombstone(&tx, p, source, &fresh)?
            {
                return Err(IntentConflict);
            }
        }
        check(
            &tx,
            p,
            source,
            retained.as_deref(),
            |_, _, method, bytes| conflicts(method, bytes),
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO outgoing_authored_dismissed VALUES(?1,?2,?3)",
            params![p, source, fresh],
        )?;
        tx.commit()?;
        Ok(())
    }
}
