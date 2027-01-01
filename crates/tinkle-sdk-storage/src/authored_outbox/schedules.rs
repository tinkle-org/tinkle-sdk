//! A single unresolved intent per authored schedule. The parent job owns the CAS clock.
use super::*;
use StorageError::IntentConflict;

pub(crate) const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS outgoing_schedule_changes(
        principal TEXT NOT NULL, source TEXT NOT NULL, job_id TEXT NOT NULL,
        revision INTEGER NOT NULL, action INTEGER CHECK(action BETWEEN -2 AND 2147483647),
        PRIMARY KEY(principal,source,job_id),
        FOREIGN KEY(principal,source,job_id) REFERENCES outgoing_jobs(principal,source,job_id)
            ON DELETE CASCADE);";

fn check(tx: &Transaction<'_>, p: &str, job: &OutgoingJob) -> Result<(), StorageError> {
    if authored_send_lane(&job.job_id) != Some("schedule")
        || job.method != tinkle_sdk_schema::methods::messagesservice::SEND_MESSAGE
        || !matches!(
            job.state,
            OutgoingState::AcceptedPending
                | OutgoingState::Accepted
                | OutgoingState::Dispatching
                | OutgoingState::Unconfirmed
                | OutgoingState::Transient
        )
        || Storage::cache_incarnation(tx, p)? != job.cache_incarnation
        || tombstone(
            tx,
            p,
            &job.source,
            &format!("blocked:{}:schedule", job.target_key),
        )?
        || Storage::outgoing_row(tx, p, &job.source, &job.job_id)?.as_ref() != Some(job)
    {
        return Err(IntentConflict);
    }
    Ok(())
}

// A fresh lookup grants one displayed revision (-1 pending, -2 terminal). A later sender settlement
// invalidates that grant, but never erases an unresolved cancel (0) or due (>0).
fn action(tx: &Transaction<'_>, p: &str, job: &OutgoingJob) -> Result<Option<i32>, StorageError> {
    Ok(tx
        .query_row(
            "SELECT CASE WHEN revision=?4 OR action>=0 THEN action END
         FROM outgoing_schedule_changes WHERE principal=?1 AND source=?2 AND job_id=?3",
            params![p, job.source, job.job_id, job.revision],
            |r| r.get(0),
        )
        .optional()?
        .flatten())
}

impl Storage {
    /// Read the sender's private lifecycle evidence and journal at one revision.
    #[doc(hidden)]
    pub fn schedule_record(
        &self,
        p: &str,
        job: &OutgoingJob,
    ) -> Result<(Option<Vec<u8>>, Option<i32>), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        check(&tx, p, job)?;
        Ok((
            Self::outgoing_evidence_row(&tx, p, &job.source, &job.job_id)?,
            action(&tx, p, job)?,
        ))
    }

    /// Consume a revision before dispatch or commit a checked descriptor afterwards.
    /// Neither the original send bytes nor its history disclosure are replaced by a lookup.
    #[doc(hidden)]
    pub fn advance_schedule(
        &self,
        p: &str,
        job: &OutgoingJob,
        intent: Option<i32>,
        evidence: Option<&[u8]>,
    ) -> Result<OutgoingJob, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        check(&tx, p, job)?;
        let revision = job.revision.checked_add(1).ok_or(IntentConflict)?;
        let old = action(&tx, p, job)?;
        if evidence.is_none() && intent.is_some_and(|v| v < 0 || old != Some(-1) && old != Some(v))
            || evidence.is_some_and(|v| !v.starts_with(b"\0S\x01") || v.len() > 16384)
        {
            return Err(IntentConflict);
        }
        // An exact owned descriptor establishes submission, not delivery.
        let confirmed = evidence.is_some()
            && matches!(
                job.state,
                OutgoingState::Dispatching | OutgoingState::Unconfirmed | OutgoingState::Transient
            );
        let next = if confirmed {
            OutgoingState::Accepted
        } else {
            job.state
        };
        let outcome = if confirmed {
            None
        } else {
            job.last_outcome.as_ref()
        };
        if !Self::write_outgoing(&tx, p, job, next, &job.response, outcome, evidence)? {
            return Err(IntentConflict);
        }
        tx.execute(
            "INSERT INTO outgoing_schedule_changes(principal,source,job_id,revision,action)
             VALUES(?1,?2,?3,?4,?5) ON CONFLICT(principal,source,job_id)
             DO UPDATE SET revision=excluded.revision,action=excluded.action",
            params![p, job.source, job.job_id, revision, intent],
        )?;
        let updated =
            Self::outgoing_row(&tx, p, &job.source, &job.job_id)?.ok_or(IntentConflict)?;
        tx.commit()?;
        Ok(updated)
    }

    /// Retire exactly the displayed terminal evidence and permanently reserve its gesture.
    #[doc(hidden)]
    pub fn dismiss_schedule(
        &self,
        p: &str,
        job: &OutgoingJob,
        evidence: &[u8],
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        check(&tx, p, job)?;
        if action(&tx, p, job)? != Some(-2)
            || Self::outgoing_evidence_row(&tx, p, &job.source, &job.job_id)?.as_deref()
                != Some(evidence)
            || tx.execute(
                "DELETE FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND job_id=?3",
                params![p, job.source, job.job_id],
            )? != 1
        {
            return Err(IntentConflict);
        }
        tx.execute(
            "INSERT INTO outgoing_authored_dismissed(principal,source,job_id) VALUES(?1,?2,?3)",
            params![p, job.source, job.job_id],
        )?;
        tx.commit()?;
        Ok(())
    }
}
