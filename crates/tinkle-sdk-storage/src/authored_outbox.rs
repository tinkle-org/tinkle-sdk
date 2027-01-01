//! Authoring lanes and terminal tombstones share outgoing_jobs, not a second dispatch queue.
use super::*;

mod inventory;
mod profile_photo;
pub(crate) mod schedules;
pub(super) use profile_photo::{check_profile_competitors, reserve_retained_channels};

// Save the original database identity before account migration rotates the snapshot fence.
pub(crate) const SCHEMA: &str = "INSERT OR IGNORE INTO meta(key,value)
      SELECT 'authored_database_id', value FROM meta WHERE key='search_database_id';
    CREATE TABLE IF NOT EXISTS outgoing_authored_dismissed(
    principal TEXT NOT NULL, source TEXT NOT NULL, job_id TEXT NOT NULL,
    PRIMARY KEY(principal,source,job_id));
    CREATE TABLE IF NOT EXISTS outgoing_authored_imports(
    principal TEXT NOT NULL, source TEXT NOT NULL, original TEXT NOT NULL,
    operation TEXT NOT NULL, send_key INTEGER NOT NULL, retained_state TEXT NOT NULL,
    slot TEXT NOT NULL, UNIQUE(principal,source,slot),
    PRIMARY KEY(principal,source,original), UNIQUE(principal,source,send_key),
    UNIQUE(principal,source,operation), FOREIGN KEY(principal,source,original)
    REFERENCES outgoing_authored_dismissed(principal,source,job_id) ON DELETE CASCADE);
    CREATE TRIGGER IF NOT EXISTS outgoing_authored_block_dispatch BEFORE UPDATE OF state ON outgoing_jobs
    WHEN NEW.state=1 AND OLD.job_id GLOB 'authored:*:*' AND EXISTS(
        SELECT 1 FROM outgoing_authored_dismissed WHERE principal=OLD.principal AND source=OLD.source
        AND job_id='blocked:' || OLD.target_key || ':' || substr(OLD.job_id,10,instr(substr(OLD.job_id,10),':')-1))
    BEGIN SELECT RAISE(IGNORE); END;";

/// Strict namespace parsing keeps unrelated legacy and ordinary text jobs out of these lanes.
pub fn authored_send_lane(id: &str) -> Option<&str> {
    let (lane, gesture) = id.strip_prefix("authored:")?.split_once(':')?;
    if let Some(digest) = gesture.strip_prefix("legacy.") {
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
    } else if gesture.is_empty()
        || gesture.len() > 80
        || !gesture
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return None;
    }
    if matches!(lane, "reply" | "poll" | "schedule")
        || lane
            .strip_prefix("daily-")
            .is_some_and(|s| s.parse::<i64>().is_ok_and(|n| n > 0 && n.to_string() == s))
    {
        Some(lane)
    } else {
        None
    }
}

pub(crate) fn claim(tx: &Transaction<'_>, p: &str, job: &OutgoingJob) -> Result<(), StorageError> {
    if job.job_id.starts_with("authored:") && job.job_id.contains(":legacy.") {
        return Err(StorageError::IntentConflict);
    }
    // A room import also retires the generic UUID used by the old writer.
    if tombstone(tx, p, &job.source, &job.job_id)? {
        return Err(StorageError::IntentConflict);
    }
    if job.method == tinkle_sdk_schema::methods::channelsservice::EDIT_PHOTO {
        profile_photo::claim_channel(tx, p, job)?;
    }
    use tinkle_sdk_schema::methods::stickersservice as stickers;
    if matches!(
        job.method.as_str(),
        stickers::CREATE_STICKER_ASSET | stickers::UPDATE_STICKER_ASSET
    ) {
        let id = tinkle_sdk_schema::wire::asset_change_key(&job.method, &job.payload)
            .map_err(|_| StorageError::IntentConflict)?;
        if job.target_key != format!("target:{p}") || !reserve_asset(tx, p, &job.source, &id)? {
            return Err(StorageError::IntentConflict);
        }
    }
    let Some(lane) = authored_send_lane(&job.job_id) else {
        return Ok(());
    };
    check_lane(tx, p, job, lane)
}

// The UUID belongs to the actor, not the method, asset ID or local job.
fn reserve_asset(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    id: &str,
) -> Result<bool, StorageError> {
    Ok(tx.execute(
        "INSERT OR IGNORE INTO outgoing_authored_dismissed(principal,source,job_id)
         VALUES(?1,?2,?3)",
        params![principal, source, format!("asset-change:{id}")],
    )? == 1)
}

pub(super) fn reserve_retained_assets(tx: &Transaction<'_>) -> Result<(), StorageError> {
    use tinkle_sdk_schema::methods::stickersservice as s;
    if tx.execute(
        "INSERT OR IGNORE INTO meta(key,value) VALUES('asset_change_reservations','1')",
        [],
    )? == 0
    {
        return Ok(());
    }
    let mut stmt = tx.prepare(
        "SELECT principal,source,method,payload FROM outgoing_jobs
        WHERE method IN (?1,?2) AND state NOT BETWEEN 7 AND 13",
    )?;
    let mut rows = stmt.query(params![s::CREATE_STICKER_ASSET, s::UPDATE_STICKER_ASSET])?;
    while let Some(row) = rows.next()? {
        let p: String = row.get(0)?;
        let source: String = row.get(1)?;
        let method: String = row.get(2)?;
        let wire = row
            .get_ref(3)?
            .as_blob()
            .map_err(|_| StorageError::IntentConflict)?;
        let keys = tinkle_sdk_schema::wire::retained_asset_keys(&method, wire)
            .map_err(|_| StorageError::IntentConflict)?;
        for id in &keys {
            if !reserve_asset(tx, &p, &source, id)? || keys.len() != 1 {
                tx.execute(
                    "INSERT OR IGNORE INTO outgoing_authored_dismissed(principal,source,job_id)
                    VALUES(?1,?2,?3)",
                    params![p, source, format!("blocked:asset-change:{id}")],
                )?;
            }
        }
    }
    Ok(())
}

pub(super) fn check_asset_key(
    tx: &Transaction<'_>,
    p: &str,
    source: &str,
    id: &str,
) -> Result<(), StorageError> {
    if !tombstone(tx, p, source, &format!("asset-change:{id}"))?
        || tombstone(tx, p, source, &format!("blocked:asset-change:{id}"))?
    {
        return Err(StorageError::IntentConflict);
    }
    Ok(())
}

fn tombstone(tx: &Connection, p: &str, source: &str, id: &str) -> Result<bool, StorageError> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM outgoing_authored_dismissed
         WHERE principal=?1 AND source=?2 AND job_id=?3)",
        params![p, source, id],
        |r| r.get(0),
    )?)
}

fn check_lane(
    tx: &Transaction<'_>,
    p: &str,
    job: &OutgoingJob,
    lane: &str,
) -> Result<(), StorageError> {
    let block = format!("blocked:{}:{lane}", job.target_key);
    if tombstone(tx, p, &job.source, &block)? {
        return Err(StorageError::IntentConflict);
    }
    let mut stmt = tx.prepare(
        "SELECT job_id FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND target_key=?3",
    )?;
    for id in stmt.query_map(params![p, job.source, job.target_key], |r| {
        r.get::<_, String>(0)
    })? {
        if authored_send_lane(&id?).is_some_and(|v| v == lane) {
            return Err(StorageError::IntentConflict);
        }
    }
    Ok(())
}

impl Storage {
    /// Check a retained operation against the receipt before returning retry capability.
    pub fn authored_import_origin(
        &self,
        p: &str,
        source: &str,
        operation: &str,
    ) -> Result<(String, String, String), StorageError> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT m.value,i.original,i.retained_state FROM outgoing_authored_imports i
             JOIN meta m ON m.key='authored_database_id'
             WHERE i.principal=?1 AND i.source=?2 AND i.operation=?3",
            params![p, source, operation],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or(StorageError::IntentConflict)
    }

    /// A blocked slot cannot confer retry authority, including on an older prepared job.
    pub fn check_authored_lane(&self, p: &str, job: &OutgoingJob) -> Result<(), StorageError> {
        let lane = authored_send_lane(&job.job_id).ok_or(StorageError::IntentConflict)?;
        let conn = self.lock()?;
        if tombstone(
            &conn,
            p,
            &job.source,
            &format!("blocked:{}:{lane}", job.target_key),
        )? {
            return Err(StorageError::IntentConflict);
        }
        Ok(())
    }

    /// Non-secret database identity for comparing original protected provenance across reopen.
    pub fn authored_cache_identity(&self) -> Result<String, StorageError> {
        let conn = self.lock()?;
        Self::authored_database_id(&conn)
    }

    pub(crate) fn authored_database_id(conn: &Connection) -> Result<String, StorageError> {
        Ok(conn.query_row(
            "SELECT value FROM meta WHERE key='authored_database_id'",
            [],
            |r| r.get(0),
        )?)
    }

    /// Fence replacement before reading a protected slot. Only successful adoption releases it.
    pub fn block_authored_lane(
        &self,
        p: &str,
        source: &str,
        target: &str,
        lane: &str,
        incarnation: u64,
    ) -> Result<(), StorageError> {
        check_principal(p)?;
        check_target_key(target)?;
        if authored_send_lane(&format!("authored:{lane}:check")) != Some(lane) {
            return Err(StorageError::IntentConflict);
        }
        let mut conn = self.lock()?;
        if conn.path().is_none_or(str::is_empty) {
            return Err(StorageError::Unavailable(
                "durable authored cache required".into(),
            ));
        }
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, p)? != incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute(
            "INSERT OR IGNORE INTO outgoing_authored_dismissed VALUES(?1,?2,?3)",
            params![p, source, format!("blocked:{target}:{lane}")],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Adopt an already validated immutable request. The original ID tombstone owns the
    /// receipt so principal cleanup and unmarked-cache rejection cover both together.
    /// `false` means the exact import was already explicitly dismissed.
    pub fn adopt_authored_send(
        &self,
        p: &str,
        job: &OutgoingJob,
        origin: (&str, &str, i64),
        retained_state: &str,
        conflicts: impl Fn(&str, &[u8]) -> bool,
        valid_response: impl FnOnce(OutgoingState, &[u8]) -> bool,
    ) -> Result<bool, StorageError> {
        self.commit_authored_import(
            p,
            job,
            origin,
            (retained_state, false),
            |method, bytes, _| conflicts(method, bytes),
            valid_response,
        )
        .map(|(live, _)| live)
    }

    /// Return (live, newly imported). Receipt-only recovery cannot create an import,
    /// even when the original protected payload is still available independently.
    pub fn commit_authored_import(
        &self,
        p: &str,
        job: &OutgoingJob,
        origin: (&str, &str, i64),
        evidence: (&str, bool),
        conflicts: impl Fn(&str, &[u8], bool) -> bool,
        valid_response: impl FnOnce(OutgoingState, &[u8]) -> bool,
    ) -> Result<(bool, bool), StorageError> {
        let (retained_state, receipt_only) = evidence;
        let (database_id, original, key) = origin;
        check_principal(p)?;
        check_target_key(&job.target_key)?;
        check_job_id(original)?;
        let lane = authored_send_lane(&job.job_id).ok_or(StorageError::IntentConflict)?;
        let daily = lane.starts_with("daily-");
        let method = if lane == "poll" {
            "/tinkle.v1.MessagesService/SendMedia"
        } else {
            "/tinkle.v1.MessagesService/SendMessage"
        };
        if !job.job_id.contains(":legacy.")
            || job.source.len() != 64
            || !job.source.bytes().all(|b| b.is_ascii_hexdigit())
            || job.method != method
            || key == 0
            || !(1..=262144).contains(&job.payload.len())
            || job.state != OutgoingState::Unconfirmed
            || job.revision != 0
            || !job.response.is_empty()
            || job.last_outcome.is_some()
            || (daily
                && (key < 1
                    || original != format!("daily:{key}")
                    || retained_state != "unconfirmed"))
            || (!daily && original.len() != 36)
        {
            return Err(StorageError::IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let fence = Self::message_scope_tx(&tx, p, &job.target_key)?;
        if fence.incarnation != job.cache_incarnation
            || Self::authored_database_id(&tx)? != database_id
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let incarnation = fence.incarnation as i64;
        let slot = format!("{}:{lane}", job.target_key);
        // A failed transaction leaves the pre-read fence intact.
        let fenced = tx.execute("DELETE FROM outgoing_authored_dismissed WHERE principal=?1 AND source=?2 AND job_id=?3",
            params![p,job.source,format!("blocked:{slot}")])?;
        let args = params![
            p,
            job.source,
            original,
            job.job_id,
            key,
            retained_state,
            slot
        ];
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM outgoing_authored_imports WHERE
            principal=?1 AND source=?2 AND original=?3 AND operation=?4 AND send_key=?5 AND retained_state=?6 AND slot=?7)",
            args, |r| r.get::<_,bool>(0))? {
            let dismissed = tombstone(&tx, p, &job.source, &job.job_id)?;
            let live: Option<bool> = tx.query_row("SELECT target_key=?4 AND method=?5 AND payload=?6
                AND cache_incarnation=?7 AND revision>0 AND attachment_lane IS NULL FROM outgoing_jobs
                WHERE principal=?1 AND source=?2 AND job_id=?3",
                params![p,job.source,job.job_id,job.target_key,method,job.payload,incarnation],
                |r| r.get(0)).optional()?;
            let result = match (dismissed, live) {
                (true, None) => false,
                (false, Some(true)) => true,
                _ => return Err(StorageError::IntentConflict),
            };
            // Once the original has been dismissed, a later explicit gesture can
            // own this slot. It still must not reuse the imported operation key.
            inventory::check(&tx, p, &job.source, Some(&job.job_id), |id, target, method, bytes| {
                let successor = dismissed && target == job.target_key
                    && method == job.method && authored_send_lane(id) == Some(lane)
                    && !id.contains(":legacy.");
                conflicts(method, bytes, successor)
            })?;
            tx.commit()?;
            return Ok((result, false));
        }
        if receipt_only || fenced != 1 || tombstone(&tx, p, &job.source, &format!("fresh:{slot}"))?
            || tx.query_row("SELECT EXISTS(SELECT 1 FROM outgoing_authored_imports WHERE
            principal=?1 AND source=?2 AND (original=?3 OR operation=?4 OR send_key=?5 OR slot=?6)
            UNION ALL SELECT 1 FROM outgoing_attachment_imports WHERE job_id=?3
            UNION ALL SELECT 1 FROM outgoing_jobs WHERE job_id=?3 AND (principal!=?1 OR source!=?2))",
            params![p,job.source,original,job.job_id,key,slot], |r| r.get::<_,bool>(0))?
            || tombstone(&tx, p, &job.source, &job.job_id)?
            || tombstone(&tx, p, &job.source, original)?
        {
            return Err(StorageError::IntentConflict);
        }
        check_lane(&tx, p, job, lane)?;
        inventory::check(
            &tx,
            p,
            &job.source,
            (!daily).then_some(original),
            |_, _, method, bytes| conflicts(method, bytes, false),
        )?;
        if daily {
            if tx.query_row(
                "SELECT count(*) FROM outgoing_jobs WHERE principal=?1",
                [p],
                |r| r.get::<_, i64>(0),
            )? >= 256
            {
                return Err(StorageError::IntentConflict);
            }
            tx.execute("INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,
                cache_generation,cache_incarnation,state,revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,2,1)",
                params![p,job.source,job.job_id,job.target_key,method,job.payload,fence.generation as i64,incarnation])?;
        } else {
            // The mirror can lag a committed RPC result. Never replace that result with uncertainty.
            let changed = tx.query_row("UPDATE outgoing_jobs SET job_id=?4,revision=revision+1,
                state=CASE WHEN state IN (0,1) THEN 2 ELSE state END
                WHERE principal=?1 AND source=?2 AND job_id=?3 AND target_key=?5 AND method=?6
                AND payload=?7 AND cache_incarnation=?8 AND attachment_lane IS NULL
                AND typeof(revision)='integer' AND revision BETWEEN 0 AND ?11 AND state BETWEEN 0 AND 6
                AND cache_generation>=0 AND length(response)<=4194304
                AND (state!=6 OR ?9='schedule') AND (state IN (3,6) OR length(response)=0)
                AND (?10='unconfirmed' OR (?10='accepted' AND state=3) OR (?10='rejected' AND state=4)
                     OR (?10='scheduled' AND state=6)) RETURNING state,response",
                params![p,job.source,original,job.job_id,job.target_key,method,job.payload,incarnation,lane,retained_state,i64::MAX-3],
                |r| Ok((r.get::<_,i64>(0)?,r.get::<_,Vec<u8>>(1)?))).optional()?;
            let (state, response) = changed.ok_or(StorageError::IntentConflict)?;
            if !valid_response(OutgoingState::decode(state)?, &response) {
                return Err(StorageError::IntentConflict);
            }
        }
        tx.execute(
            "INSERT INTO outgoing_authored_dismissed VALUES(?1,?2,?3)",
            params![p, job.source, original],
        )?;
        tx.execute(
            "INSERT INTO outgoing_authored_imports VALUES(?1,?2,?3,?4,?5,?6,?7)",
            args,
        )?;
        tx.commit()?;
        Ok((true, true))
    }

    /// Dismiss only exact terminal evidence and atomically prevent resurrection of the gesture.
    pub fn dismiss_authored_send(&self, p: &str, job: &OutgoingJob) -> Result<(), StorageError> {
        check_principal(p)?;
        let lane = authored_send_lane(&job.job_id).ok_or(StorageError::IntentConflict)?;
        if !(job.state == OutgoingState::Rejected
            || (lane != "schedule" && job.state == OutgoingState::Accepted))
        {
            return Err(StorageError::IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, p)? != job.cache_incarnation {
            return Err(StorageError::CacheScopeChanged);
        }
        if tombstone(
            &tx,
            p,
            &job.source,
            &format!("blocked:{}:{lane}", job.target_key),
        )? {
            return Err(StorageError::IntentConflict);
        }
        let deleted = tx.execute("DELETE FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND job_id=?3 AND target_key=?4 AND method=?5 AND payload=?6 AND response=?7 AND state=?8 AND revision=?9 AND cache_incarnation=?10 AND cache_generation=?11",
            params![p, job.source, job.job_id, job.target_key, job.method, job.payload, job.response, job.state as i64, job.revision, job.cache_incarnation as i64, job.cache_generation as i64])?;
        if deleted != 1 {
            return Err(StorageError::IntentConflict);
        }
        tx.execute(
            "INSERT INTO outgoing_authored_dismissed(principal,source,job_id) VALUES(?1,?2,?3)",
            params![p, job.source, job.job_id],
        )?;
        tx.commit()?;
        Ok(())
    }
}
