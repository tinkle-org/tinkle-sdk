//! Match the bounded outbox under the same write lock as recipient progress.
use super::*;
use std::collections::{BTreeMap, HashSet};

/// The SDK validates the frozen protobuf and returns the matched key and bodyless receipt.
type Receipt =
    fn(&OutgoingJob, &BTreeMap<i64, i64>) -> Result<Option<(i64, Vec<u8>)>, StorageError>;

/// One page of (target, signed command key) -> disclosed identity, scoped to provisioned trust.
pub struct Acceptances {
    source: String,
    receipt: Receipt,
    targets: BTreeMap<String, BTreeMap<i64, i64>>,
}

impl Acceptances {
    /// The outbox namespace is not the installation-specific recipient checkpoint namespace.
    pub fn new(source: String, receipt: Receipt) -> Self {
        Self {
            source,
            receipt,
            targets: BTreeMap::new(),
        }
    }

    /// Coalesce duplicates but never choose between contradictory identities.
    pub fn insert(&mut self, target: String, key: i64, id: i64) -> Result<(), StorageError> {
        check_target_key(&target)?;
        if key == 0 || id <= 0 {
            return Err(StorageError::IntentConflict);
        }
        if self.targets.get(&target).and_then(|ids| ids.get(&key)) == Some(&id) {
            return Ok(());
        }
        if self.targets.values().map(BTreeMap::len).sum::<usize>() >= 100 {
            return Err(StorageError::InvalidInput("oversized update work".into()));
        }
        let ids = self.targets.entry(target).or_default();
        if ids.contains_key(&key) || ids.values().any(|&v| v == id) {
            return Err(StorageError::IntentConflict);
        }
        ids.insert(key, id);
        Ok(())
    }

    pub(super) fn settle(&self, tx: &Transaction<'_>, pass: &Pass) -> Result<(), StorageError> {
        use OutgoingState as S;
        if self.source.len() != 64 || !self.source.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(StorageError::CacheScopeChanged);
        }
        // A cut can retire the original hydration generation, not the send identity.
        // Match each retained request at most once; don't load unrelated targets' bodies.
        let mut stmt = tx.prepare(
            "SELECT job_id,method,payload,state,response,revision,cache_generation,
                    length(payload) BETWEEN 1 AND 262144 AND length(response)<=4194304
             FROM outgoing_jobs
             WHERE principal=?1 AND source=?2 AND target_key=?3 AND cache_incarnation=?4
             AND method IN ('/tinkle.v1.MessagesService/SendMessage','/tinkle.v1.MessagesService/SendMedia')
             AND state IN (?5,?6,?7,?8) AND attachment_lane IS NULL LIMIT 257",
        )?;
        for (target, ids) in &self.targets {
            let mut rows = stmt.query(params![
                pass.principal,
                self.source,
                target,
                i64::try_from(pass.incarnation).map_err(|_| StorageError::CacheScopeChanged)?,
                S::Dispatching as i64,
                S::Unconfirmed as i64,
                S::Transient as i64,
                S::Accepted as i64
            ])?;
            let mut seen = HashSet::new();
            let mut writes = Vec::new();
            let mut count = 0;
            while let Some(row) = rows.next()? {
                count += 1;
                if count > 256 || !row.get::<_, bool>(7)? {
                    return Err(StorageError::IntentConflict);
                }
                let job = OutgoingJob {
                    job_id: row.get(0)?,
                    source: self.source.clone(),
                    target_key: target.clone(),
                    method: row.get(1)?,
                    payload: row.get(2)?,
                    state: S::decode(row.get(3)?)?,
                    response: row.get(4)?,
                    revision: row.get(5)?,
                    cache_generation: u64::try_from(row.get::<_, i64>(6)?)
                        .map_err(|_| StorageError::CacheScopeChanged)?,
                    cache_incarnation: pass.incarnation,
                    last_outcome: None,
                };
                let Some((key, receipt)) = (self.receipt)(&job, ids)? else {
                    continue;
                };
                if !ids.contains_key(&key) || !seen.insert(key) {
                    return Err(StorageError::IntentConflict);
                }
                if job.state != S::Accepted {
                    if !job.response.is_empty()
                        || !(1..i64::MAX).contains(&job.revision)
                        || !(1..=4 * 1024 * 1024).contains(&receipt.len())
                    {
                        return Err(StorageError::IntentConflict);
                    }
                    writes.push((job, receipt));
                }
            }
            drop(rows);
            for (job, receipt) in writes {
                if !Storage::write_outgoing(
                    tx,
                    &pass.principal,
                    &job,
                    S::Accepted,
                    &receipt,
                    None,
                    None,
                )? {
                    return Err(StorageError::IntentConflict);
                }
            }
        }
        Ok(())
    }
}
