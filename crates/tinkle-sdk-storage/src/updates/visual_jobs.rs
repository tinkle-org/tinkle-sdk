//! Apply reduced visual receipts under the recipient position's write lock.
use super::*;
use std::collections::HashMap;
use stickersservice::{CREATE_STICKER_ASSET, UPDATE_STICKER_ASSET};
use tinkle_sdk_schema::methods::{
    accountservice, channelsservice, messagesservice, stickersservice,
};
use OutgoingState as S;
use StorageError::IntentConflict;

type PhotoUuid = fn(&[u8]) -> Result<String, StorageError>;
type ChatOperation = fn(&[u8]) -> Result<i64, StorageError>;

/// Bounded writes tied to the pre-list proof and the provisioned outbox namespace.
pub struct VisualJobs {
    pass: Pass,
    deployment: String,
    revision: i64,
    source: String,
    writes: Vec<Receipt>,
    profile_uuid: PhotoUuid,
    channel_uuid: Option<PhotoUuid>,
    chat_operation: Option<ChatOperation>,
}

struct Receipt {
    job: OutgoingJob,
    state: S,
    response: Vec<u8>,
    evidence: Vec<u8>,
    prior: Option<Vec<u8>>,
}

fn asset_key(job: &OutgoingJob) -> Result<String, StorageError> {
    tinkle_sdk_schema::wire::asset_change_key(&job.method, &job.payload).map_err(|_| IntentConflict)
}

// Include undispatched preparations. A second claim must not direct an old
// status read at a different create/update, even if the result has no body.
pub(crate) fn check_assets<'a>(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    jobs: impl Iterator<Item = &'a OutgoingJob>,
) -> Result<(), StorageError> {
    let mut claims = HashMap::new();
    for job in jobs {
        if matches!(
            job.method.as_str(),
            CREATE_STICKER_ASSET | UPDATE_STICKER_ASSET
        ) && claims
            .insert(asset_key(job)?, job.job_id.as_str())
            .is_some()
        {
            return Err(IntentConflict);
        }
    }
    if claims.is_empty() {
        return Ok(());
    }
    for id in claims.keys() {
        crate::authored_outbox::check_asset_key(tx, principal, source, id)?;
    }
    let mut stmt = tx.prepare(
        "SELECT job_id,method,payload FROM outgoing_jobs WHERE principal=?1 AND source=?2
         AND method IN (?3,?4) LIMIT 257",
    )?;
    let mut rows = stmt.query(params![
        principal,
        source,
        CREATE_STICKER_ASSET,
        UPDATE_STICKER_ASSET
    ])?;
    let mut count = 0;
    let mut remaining = 4usize * 1024 * 1024;
    while let Some(row) = rows.next()? {
        count += 1;
        if count > 256 {
            return Err(IntentConflict);
        }
        let method = row.get_ref(1)?.as_str().map_err(|_| IntentConflict)?;
        let bytes = row.get_ref(2)?.as_blob().map_err(|_| IntentConflict)?;
        remaining = remaining.checked_sub(bytes.len()).ok_or(IntentConflict)?;
        for key in tinkle_sdk_schema::wire::retained_asset_keys(method, bytes)
            .map_err(|_| IntentConflict)?
        {
            if let Some(&id) = claims.get(key) {
                if row.get_ref(0)?.as_str().map_err(|_| IntentConflict)? != id {
                    return Err(IntentConflict);
                }
            }
        }
    }
    Ok(())
}

impl Storage {
    /// Read only the exact retained asset job under its original private claim.
    #[doc(hidden)]
    pub fn asset_change_evidence(
        &self,
        principal: &str,
        job: &OutgoingJob,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        check_account_principal(principal)?;
        if !matches!(
            job.method.as_str(),
            CREATE_STICKER_ASSET | UPDATE_STICKER_ASSET
        ) || job.target_key != format!("target:{principal}")
        {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != job.cache_incarnation
            || Self::outgoing_row(&tx, principal, &job.source, &job.job_id)?.as_ref() != Some(job)
        {
            return Err(IntentConflict);
        }
        check_assets(&tx, principal, &job.source, std::iter::once(job))?;
        let evidence = Self::outgoing_evidence_row(&tx, principal, &job.source, &job.job_id)?;
        tx.commit()?;
        Ok(evidence)
    }
}

impl Position {
    /// Check the original cut before the SDK reads any private job selectors.
    /// The SDK supplies a pure decoder for comparing frozen profile UUIDs under the write lock.
    pub fn visual_jobs(
        &self,
        db: &Storage,
        pass: &Pass,
        deployment: &str,
        source: &str,
        profile_uuid: PhotoUuid,
    ) -> Result<VisualJobs, StorageError> {
        self.check_sender_scope(db, pass, deployment)?;
        check_account_principal(&pass.principal)?;
        if source.len() != 64 || !source.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(VisualJobs {
            pass: pass.clone(),
            deployment: deployment.into(),
            revision: self.revision,
            source: source.into(),
            writes: Vec::new(),
            profile_uuid,
            channel_uuid: None,
            chat_operation: None,
        })
    }
}

impl VisualJobs {
    /// An unchanged asset receipt still needs to prove continued ownership.
    pub fn stage_asset(
        &mut self,
        job: OutgoingJob,
        state: S,
        response: Vec<u8>,
        prior: Option<Vec<u8>>,
        evidence: Vec<u8>,
    ) -> Result<(), StorageError> {
        if !matches!(
            job.method.as_str(),
            CREATE_STICKER_ASSET | UPDATE_STICKER_ASSET
        ) {
            return Err(IntentConflict);
        }
        self.stage_receipt(job, state, response, prior, evidence)
    }

    /// Photo receipts require the pre-read evidence and a method-specific selector check.
    pub fn stage(
        &mut self,
        job: OutgoingJob,
        state: S,
        response: Vec<u8>,
        evidence: Vec<u8>,
    ) -> Result<(), StorageError> {
        if matches!(
            job.method.as_str(),
            accountservice::SET_PROFILE_PHOTO
                | messagesservice::EDIT_CHAT_PHOTO
                | channelsservice::EDIT_PHOTO
        ) {
            return Err(IntentConflict);
        }
        self.stage_receipt(job, state, response, None, evidence)
    }

    /// The numeric operation belongs to the actor across all groups, including prepared jobs.
    pub fn stage_chat_photo(
        &mut self,
        job: OutgoingJob,
        state: S,
        response: Vec<u8>,
        prior: Option<Vec<u8>>,
        evidence: Vec<u8>,
        operation: ChatOperation,
    ) -> Result<(), StorageError> {
        if job.method != messagesservice::EDIT_CHAT_PHOTO {
            return Err(IntentConflict);
        }
        self.chat_operation = Some(operation);
        self.stage_receipt(job, state, response, prior, evidence)
    }

    /// The original channel UUID must still identify one job, including preparations.
    pub fn stage_channel_photo(
        &mut self,
        job: OutgoingJob,
        state: S,
        response: Vec<u8>,
        prior: Option<Vec<u8>>,
        evidence: Vec<u8>,
        uuid: PhotoUuid,
    ) -> Result<(), StorageError> {
        if job.method != channelsservice::EDIT_PHOTO {
            return Err(IntentConflict);
        }
        self.channel_uuid = Some(uuid);
        self.stage_receipt(job, state, response, prior, evidence)
    }

    /// Stage a profile status with the evidence seen before the exact read.
    /// An unchanged receipt still has to match the retained job at commit.
    pub fn stage_profile(
        &mut self,
        job: OutgoingJob,
        state: S,
        response: Vec<u8>,
        prior: Option<Vec<u8>>,
        evidence: Vec<u8>,
    ) -> Result<(), StorageError> {
        if job.method != accountservice::SET_PROFILE_PHOTO {
            return Err(IntentConflict);
        }
        self.stage_receipt(job, state, response, prior, evidence)
    }

    fn stage_receipt(
        &mut self,
        job: OutgoingJob,
        state: S,
        response: Vec<u8>,
        prior: Option<Vec<u8>>,
        evidence: Vec<u8>,
    ) -> Result<(), StorageError> {
        if self.writes.len() >= 32
            || self.writes.iter().any(|r| r.job.job_id == job.job_id)
            || job.source != self.source
            || job.cache_incarnation != self.pass.incarnation
            || job.revision <= 0
            || !(1..=262144).contains(&job.payload.len())
            || job.response.len() > 16384
            || prior.as_ref().is_some_and(|v| v.len() > 16384)
            || !(1..=16384).contains(&response.len())
            || !(1..=16384).contains(&evidence.len())
            || !matches!(
                state,
                S::ActionPending
                    | S::ActionProcessing
                    | S::ActionSucceeded
                    | S::ActionFailed
                    | S::ActionCanceled
            )
        {
            return Err(IntentConflict);
        }
        check_target_key(&job.target_key)?;
        let target = match job.method.as_str() {
            messagesservice::EDIT_CHAT_PHOTO | channelsservice::EDIT_PHOTO => {
                job.target_key.starts_with("target:room:")
            }
            accountservice::SET_PROFILE_PHOTO
            | stickersservice::CREATE_STICKER_ASSET
            | stickersservice::UPDATE_STICKER_ASSET => {
                job.target_key == format!("target:{}", self.pass.principal)
            }
            _ => false,
        };
        if !target {
            return Err(IntentConflict);
        }
        Storage::validate_outgoing_transition(&job, state, &response, true)?;
        self.writes.push(Receipt {
            job,
            state,
            response,
            evidence,
            prior,
        });
        Ok(())
    }

    fn check_photo_keys<K: Eq + std::hash::Hash>(
        &self,
        tx: &Transaction<'_>,
        method: &str,
        key: fn(&[u8]) -> Result<K, StorageError>,
    ) -> Result<(), StorageError> {
        let mut claimed = HashMap::new();
        for receipt in &self.writes {
            let job = &receipt.job;
            if job.method == method
                && claimed
                    .insert(key(&job.payload)?, job.job_id.as_str())
                    .is_some()
            {
                return Err(IntentConflict);
            }
        }
        if claimed.is_empty() {
            return Ok(());
        }
        // A second writer can claim the same key while the status read is in flight.
        let mut stmt = tx.prepare(
            "SELECT job_id,payload FROM outgoing_jobs WHERE principal=?1 AND source=?2
             AND method=?3 LIMIT 257",
        )?;
        let mut rows = stmt.query(params![self.pass.principal, self.source, method,])?;
        let mut count = 0;
        while let Some(row) = rows.next()? {
            count += 1;
            let payload = row.get_ref(1)?.as_blob().map_err(|_| IntentConflict)?;
            if count > 256 || !(1..=262144).contains(&payload.len()) {
                return Err(IntentConflict);
            }
            if let Some(&id) = claimed.get(&key(payload)?) {
                if row.get_ref(0)?.as_str().map_err(|_| IntentConflict)? != id {
                    return Err(IntentConflict);
                }
            }
        }
        Ok(())
    }

    pub(super) fn settle(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        if self.pass != pos.pass
            || self.deployment != pos.deployment
            || self.revision != pos.revision
        {
            return Err(StorageError::CacheScopeChanged);
        }
        self.check_photo_keys(tx, accountservice::SET_PROFILE_PHOTO, self.profile_uuid)?;
        if let Some(key) = self.chat_operation {
            self.check_photo_keys(tx, messagesservice::EDIT_CHAT_PHOTO, key)?;
        }
        if let Some(key) = self.channel_uuid {
            self.check_photo_keys(tx, channelsservice::EDIT_PHOTO, key)?;
        }
        check_assets(
            tx,
            &self.pass.principal,
            &self.source,
            self.writes.iter().map(|r| &r.job),
        )?;
        for r in &self.writes {
            let j = &r.job;
            let current: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM outgoing_jobs LEFT JOIN outgoing_action_evidence_v1
                     USING(principal,source,job_id) WHERE principal=?1 AND source=?2 AND job_id=?3
                     AND target_key=?4 AND method=?5 AND payload=?6 AND state=?7 AND revision=?8
                     AND response=?9 AND cache_incarnation=?10 AND cache_generation=?11
                     AND attachment_lane IS NULL AND evidence IS ?12)",
                params![
                    self.pass.principal,
                    j.source,
                    j.job_id,
                    j.target_key,
                    j.method,
                    j.payload,
                    j.state as i64,
                    j.revision,
                    j.response,
                    i64::try_from(j.cache_incarnation).map_err(|_| IntentConflict)?,
                    i64::try_from(j.cache_generation).map_err(|_| IntentConflict)?,
                    r.prior
                ],
                |row| row.get(0),
            )?;
            if !current {
                return Err(IntentConflict);
            }
            if j.state == r.state
                && j.response == r.response
                && r.prior.as_ref() == Some(&r.evidence)
            {
                continue;
            }
            if !Storage::write_outgoing(
                tx,
                &self.pass.principal,
                &r.job,
                r.state,
                &r.response,
                None,
                Some(&r.evidence),
            )? {
                return Err(IntentConflict);
            }
        }
        Ok(())
    }
}
