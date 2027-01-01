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
    actions: Vec<Action>,
    observed: Vec<Observation>,
}

/// Settled jobs can be discarded and replaced at the same local revision.
/// Keep only a fingerprint, not up to 256 retained responses.
struct Observation {
    row: OutgoingJobSummary,
    generation: u64,
    fingerprint: fn(&[u8], &[u8]) -> [u8; 32],
    expected: [u8; 32],
    confirmed: Option<[u8; 32]>,
    schedule: Option<(OutgoingState, Vec<u8>)>,
}

struct Action {
    job: OutgoingJob,
    state: OutgoingState,
    response: Vec<u8>,
    evidence: Vec<u8>,
}

// A synchronous send can acquire an ID after its terminal reply was withheld.
// Zero cannot start a protobuf. Keep the prior status (if any) intact after the
// private ID, without manufacturing a status revision or a disclosure decision.
fn split_identity(bytes: &[u8]) -> Result<(Option<i64>, &[u8]), StorageError> {
    let Some(rest) = bytes.strip_prefix(&[0]) else {
        return Ok((None, bytes));
    };
    let (id, status) = rest
        .split_first_chunk::<8>()
        .ok_or(StorageError::IntentConflict)?;
    let id = i64::from_be_bytes(*id);
    if id <= 0 {
        return Err(StorageError::IntentConflict);
    }
    Ok((Some(id), status))
}

fn remember_identity(
    tx: &Transaction<'_>,
    user: &str,
    job: &OutgoingJob,
    id: i64,
) -> Result<(), StorageError> {
    let old: Option<Vec<u8>> = tx.query_row(
        "SELECT evidence FROM outgoing_action_evidence_v1 WHERE principal=? AND source=? AND job_id=?",
        params![user, job.source, job.job_id], |r| r.get(0),
    ).optional()?;
    let (prior, status) = split_identity(old.as_deref().unwrap_or_default())?;
    if status.len() > 16384 - 9 {
        return Err(StorageError::IntentConflict);
    }
    if let Some(prior) = prior {
        return if prior == id {
            Ok(())
        } else {
            Err(StorageError::IntentConflict)
        };
    }
    let evidence = [&[0][..], &id.to_be_bytes(), status].concat();
    write_evidence(tx, user, job, &evidence)
}

// An accepted job's public revision cannot fence changes to its private evidence.
// Recheck both under the page lock and only fill a missing terminal snapshot.
fn remember_status(
    tx: &Transaction<'_>,
    user: &str,
    job: &OutgoingJob,
    snapshot: &[u8],
) -> Result<(), StorageError> {
    let incarnation =
        i64::try_from(job.cache_incarnation).map_err(|_| StorageError::CacheScopeChanged)?;
    let generation =
        i64::try_from(job.cache_generation).map_err(|_| StorageError::CacheScopeChanged)?;
    let old: Option<Vec<u8>> = tx
        .query_row(
            "SELECT evidence FROM outgoing_jobs LEFT JOIN outgoing_action_evidence_v1
             USING(principal,source,job_id) WHERE principal=? AND source=? AND job_id=?
             AND target_key=? AND method=? AND payload=? AND state=? AND revision=?
             AND response=? AND cache_incarnation=? AND cache_generation=? AND attachment_lane IS NULL",
            params![user, job.source, job.job_id, job.target_key, job.method, job.payload,
                job.state as i64, job.revision, job.response, incarnation, generation],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(StorageError::IntentConflict)?;
    let old = old.as_deref().unwrap_or_default();
    let (_, prior) = split_identity(old)?;
    if prior == snapshot {
        return Ok(());
    }
    if !prior.is_empty() || old.len() + snapshot.len() > 16384 {
        return Err(StorageError::IntentConflict);
    }
    write_evidence(tx, user, job, &[old, snapshot].concat())
}

fn write_evidence(
    tx: &Transaction<'_>,
    user: &str,
    job: &OutgoingJob,
    evidence: &[u8],
) -> Result<(), StorageError> {
    if tx.execute(
        "INSERT INTO outgoing_action_evidence_v1(principal,source,job_id,evidence) VALUES(?,?,?,?)
         ON CONFLICT(principal,source,job_id) DO UPDATE SET evidence=excluded.evidence",
        params![user, job.source, job.job_id, evidence],
    )? != 1
    {
        return Err(StorageError::IntentConflict);
    }
    Ok(())
}

impl Acceptances {
    /// The outbox namespace is not the installation-specific recipient checkpoint namespace.
    pub fn new(source: String, receipt: Receipt) -> Self {
        Self {
            source,
            receipt,
            targets: BTreeMap::new(),
            actions: Vec::new(),
            observed: Vec::new(),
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

    /// A single disclosed member is insufficient to settle a file send or an album.
    pub fn identities(&self) -> &BTreeMap<String, BTreeMap<i64, i64>> {
        &self.targets
    }

    /// A read without a lifecycle write still depends on the original outbox revision.
    pub fn observe_sender(
        &mut self,
        job: &OutgoingJob,
        fingerprint: fn(&[u8], &[u8]) -> [u8; 32],
    ) -> Result<(), StorageError> {
        if self.source != job.source || self.observed.len() >= 256 {
            return Err(StorageError::IntentConflict);
        }
        self.observed.push(Observation {
            row: OutgoingJobSummary {
                job_id: job.job_id.clone(),
                method: job.method.clone(),
                target_key: job.target_key.clone(),
                revision: job.revision,
                state: job.state,
            },
            generation: job.cache_generation,
            fingerprint,
            expected: fingerprint(&job.payload, &job.response),
            confirmed: None,
            schedule: None,
        });
        Ok(())
    }

    /// An accepted send can gain private identity evidence without a revision bump.
    /// Fence that evidence too when another operation relies on its original ID.
    pub fn observe_confirmed(
        &mut self,
        job: &OutgoingJob,
        fingerprint: fn(&[u8], &[u8]) -> [u8; 32],
        evidence: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        self.observe_sender(job, fingerprint)?;
        let observed = self
            .observed
            .last_mut()
            .ok_or(StorageError::IntentConflict)?;
        observed.confirmed = Some(fingerprint(&[], evidence.unwrap_or_default()));
        Ok(())
    }

    /// The optional status is independent of an identity disclosed by a later receipt.
    pub fn immediate_evidence(bytes: &[u8]) -> Result<(Option<i64>, &[u8]), StorageError> {
        split_identity(bytes)
    }

    /// Stage only the validated status and private identity evidence, never result bodies.
    pub fn stage_send(
        &mut self,
        job: OutgoingJob,
        state: OutgoingState,
        response: Vec<u8>,
        evidence: Vec<u8>,
    ) -> Result<(), StorageError> {
        use crate::attachment_outbox::SELECTOR_ONLY;
        use tinkle_sdk_schema::methods::messagesservice::{SEND_ALBUM, SEND_MEDIA, SEND_MESSAGE};
        use OutgoingState as S;
        if job.source != self.source
            || self.actions.iter().any(|a| a.job.job_id == job.job_id)
            || response.len() > 16384
            || !(1..=16384).contains(&evidence.len())
        {
            return Err(StorageError::IntentConflict);
        }
        // Schedule observations are local records, not SendStatus protobufs.
        // Only a complete explicit delivery may replace a submission receipt.
        if evidence.starts_with(b"\0S\x01") {
            let observed = self
                .observed
                .iter_mut()
                .find(|o| o.row.job_id == job.job_id)
                .ok_or(StorageError::IntentConflict)?;
            if !matches!(job.method.as_str(), SEND_MESSAGE | SEND_MEDIA | SEND_ALBUM)
                || !matches!(
                    job.state,
                    S::Dispatching
                        | S::Transient
                        | S::Unconfirmed
                        | S::AcceptedPending
                        | S::Accepted
                )
                || !(1..i64::MAX).contains(&job.revision)
                || !job.payload.is_empty()
                || !job.response.is_empty()
                || !response.is_empty()
                || !(state == job.state || state == S::Accepted)
                || observed.row.method != job.method
                || observed.row.target_key != job.target_key
                || observed.row.state != job.state
                || observed.row.revision != job.revision
                || observed.generation != job.cache_generation
                || observed.schedule.is_some()
            {
                return Err(StorageError::IntentConflict);
            }
            observed.schedule = Some((state, evidence));
            return Ok(());
        }
        let private_album = state == S::ActionSucceeded
            && matches!(job.method.as_str(), SEND_ALBUM | SELECTOR_ONLY)
            && evidence.starts_with(b"\0A\x01");
        if self.actions.len() >= 32 || (evidence[0] == 0 && !private_album) {
            return Err(StorageError::IntentConflict);
        }
        if state == S::Accepted {
            if !matches!(job.method.as_str(), SEND_MESSAGE | SEND_MEDIA)
                || !matches!(
                    job.state,
                    S::Dispatching | S::Unconfirmed | S::Transient | S::Accepted
                )
                || (job.state != S::Accepted && !job.response.is_empty())
                || (job.state == S::Accepted && !response.is_empty())
                || job.revision <= 0
                || (job.state != S::Accepted && job.revision == i64::MAX)
            {
                return Err(StorageError::IntentConflict);
            }
            if !response.is_empty() {
                let ids = self
                    .targets
                    .get(&job.target_key)
                    .ok_or(StorageError::IntentConflict)?;
                let (_, receipt) =
                    (self.receipt)(&job, ids)?.ok_or(StorageError::IntentConflict)?;
                if response != receipt {
                    return Err(StorageError::IntentConflict);
                }
            }
        } else {
            if response.is_empty()
                || !matches!(job.method.as_str(), SEND_MEDIA | SEND_ALBUM | SELECTOR_ONLY)
                || !matches!(
                    state,
                    S::ActionPending
                        | S::ActionProcessing
                        | S::ActionSucceeded
                        | S::ActionFailed
                        | S::ActionCanceled
                )
            {
                return Err(StorageError::IntentConflict);
            }
            Storage::validate_outgoing_transition(&job, state, &response, true)?;
        }
        self.actions.push(Action {
            job,
            state,
            response,
            evidence,
        });
        Ok(())
    }

    pub(super) fn settle(&self, tx: &Transaction<'_>, pass: &Pass) -> Result<(), StorageError> {
        self.settle_scoped(tx, &pass.principal, pass.incarnation)
    }

    fn settle_scoped(
        &self,
        tx: &Transaction<'_>,
        principal: &str,
        incarnation: u64,
    ) -> Result<(), StorageError> {
        use OutgoingState as S;
        if self.source.len() != 64 || !self.source.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(StorageError::CacheScopeChanged);
        }
        if !self.observed.is_empty() {
            let mut lookup = tx.prepare(
                "SELECT payload,response FROM outgoing_jobs WHERE principal=? AND source=?
                 AND job_id=? AND revision=? AND state=? AND cache_incarnation=?
                 AND method=? AND target_key=? AND cache_generation=?
                 AND length(payload)<=262144 AND length(response)<=4194304",
            )?;
            for observation in &self.observed {
                let row = &observation.row;
                let mut rows = lookup.query(params![
                    principal,
                    self.source,
                    row.job_id,
                    row.revision,
                    row.state as i64,
                    i64::try_from(incarnation).map_err(|_| StorageError::CacheScopeChanged)?,
                    row.method,
                    row.target_key,
                    i64::try_from(observation.generation)
                        .map_err(|_| StorageError::IntentConflict)?,
                ])?;
                let current = rows.next()?.ok_or(StorageError::IntentConflict)?;
                let payload = current
                    .get_ref(0)?
                    .as_blob()
                    .map_err(|_| StorageError::IntentConflict)?;
                let response = current
                    .get_ref(1)?
                    .as_blob()
                    .map_err(|_| StorageError::IntentConflict)?;
                if (observation.fingerprint)(payload, response) != observation.expected {
                    return Err(StorageError::IntentConflict);
                }
                drop(rows);
                if let Some(expected) = observation.confirmed {
                    let evidence =
                        Storage::outgoing_evidence_row(tx, principal, &self.source, &row.job_id)?;
                    if (observation.fingerprint)(&[], evidence.as_deref().unwrap_or_default())
                        != expected
                    {
                        return Err(StorageError::IntentConflict);
                    }
                }
                if let Some((state, evidence)) = &observation.schedule {
                    // Reload one validated intent at a time under the same write
                    // lock. Never retain a page of potentially 4 MiB responses.
                    let job = Storage::outgoing_row(tx, principal, &self.source, &row.job_id)?
                        .ok_or(StorageError::IntentConflict)?;
                    let unchanged = *state == job.state;
                    if !Storage::write_outgoing(
                        tx,
                        principal,
                        &job,
                        *state,
                        if unchanged { &job.response } else { &[] },
                        if unchanged {
                            job.last_outcome.as_ref()
                        } else {
                            None
                        },
                        Some(evidence),
                    )? {
                        return Err(StorageError::IntentConflict);
                    }
                }
            }
        }
        for action in &self.actions {
            if action.job.cache_incarnation != incarnation {
                return Err(StorageError::IntentConflict);
            }
            if action.job.state == S::Accepted {
                remember_status(tx, principal, &action.job, &action.evidence)?;
                continue;
            }
            if !Storage::write_outgoing(
                tx,
                principal,
                &action.job,
                action.state,
                &action.response,
                None,
                Some(&action.evidence),
            )? {
                return Err(StorageError::IntentConflict);
            }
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
                principal,
                self.source,
                target,
                i64::try_from(incarnation).map_err(|_| StorageError::CacheScopeChanged)?,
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
                    cache_incarnation: incarnation,
                    last_outcome: None,
                };
                let Some((key, receipt)) = (self.receipt)(&job, ids)? else {
                    continue;
                };
                let id = *ids.get(&key).ok_or(StorageError::IntentConflict)?;
                if !seen.insert(key) {
                    return Err(StorageError::IntentConflict);
                }
                if job.state == S::Accepted {
                    remember_identity(tx, principal, &job, id)?;
                } else {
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
                if !Storage::write_outgoing(tx, principal, &job, S::Accepted, &receipt, None, None)?
                {
                    return Err(StorageError::IntentConflict);
                }
            }
        }
        Ok(())
    }
}

impl DialogCacheFence {
    /// Live and command receipts own no cursor, body, schedule or action status.
    pub fn settle_sender_receipts(
        &self,
        db: &Storage,
        owner: i64,
        receipts: &Acceptances,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let principal = &self.snapshot.principal;
        check_account_principal(principal)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let scope = Storage::dialog_scope_tx(&tx, principal)?;
        if scope.incarnation != self.incarnation
            || scope.snapshot.database_id != self.snapshot.database_id
            || *principal != format!("user:{owner}")
            || !receipts.actions.is_empty()
            || receipts.observed.iter().any(|row| row.schedule.is_some())
        {
            return Err(StorageError::CacheScopeChanged);
        }
        receipts.settle_scoped(&tx, principal, self.incarnation)?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

impl Position {
    /// Check the pre-list proof before using retained private selectors for a read.
    pub fn check_sender_scope(
        &self,
        db: &Storage,
        pass: &Pass,
        deployment: &str,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.checkpoint().is_none()
            || &self.pass != pass
            || self.deployment != deployment
            || Storage::dialog_scope_tx(&tx, &pass.principal)? != self.proof
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }
}
