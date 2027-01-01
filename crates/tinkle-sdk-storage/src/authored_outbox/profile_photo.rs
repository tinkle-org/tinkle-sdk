//! Recover a profile command under its original ID without granting first dispatch.
use super::*;
use tinkle_sdk_schema::methods::stickersservice::{CREATE_STICKER_ASSET, UPDATE_STICKER_ASSET};
use tinkle_sdk_schema::methods::{
    accountservice::SET_PROFILE_PHOTO, channelsservice::EDIT_PHOTO,
    messagesservice::EDIT_CHAT_PHOTO, UNARY_REQUEST_LIMIT,
};
use OutgoingState as S;
use StorageError::{CacheScopeChanged, IntentConflict};

#[cfg(test)]
mod tests;

fn channel_key(id: &str) -> String {
    format!("channel-photo:{id}")
}

fn visual_claim(
    tx: &Transaction<'_>,
    principal: &str,
    job: &OutgoingJob,
    operation: Option<i64>,
    inserting: bool,
    conflicts: impl Fn(&[u8]) -> bool,
) -> Result<(), StorageError> {
    // A different unresolved operation in the same protected slot is not an
    // empty slot, even if its Keychain write never completed.
    if job.method != SET_PROFILE_PHOTO
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM outgoing_jobs WHERE principal=?1 AND source=?2
         AND job_id<>?3 AND target_key=?4 AND (method=?5 OR (method IN (?6,?7) AND ?5 IN (?6,?7)))
         AND state NOT IN (?8,?9,?10,?11))",
            params![
                principal,
                job.source,
                job.job_id,
                job.target_key,
                job.method,
                CREATE_STICKER_ASSET,
                UPDATE_STICKER_ASSET,
                S::ActionSucceeded as i64,
                S::ActionFailed as i64,
                S::ActionCanceled as i64,
                S::Rejected as i64
            ],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Err(IntentConflict);
    }
    if job.method == EDIT_CHAT_PHOTO {
        let id = operation.filter(|id| *id > 0).ok_or(IntentConflict)?;
        let key = format!("chat-photo:{id}");
        let claimed = if inserting {
            reserve(tx, principal, &job.source, &key)?
        } else {
            tombstone(tx, principal, &job.source, &key)?
        };
        if !claimed {
            return Err(IntentConflict);
        }
    } else if operation.is_some() {
        return Err(IntentConflict);
    }
    if matches!(
        job.method.as_str(),
        CREATE_STICKER_ASSET | UPDATE_STICKER_ASSET
    ) {
        return crate::updates::check_assets(tx, principal, &job.source, std::iter::once(job));
    }
    check_profile_competitors(tx, principal, job, conflicts)
}

/// Older writers retained the UUID only in the payload. Reserve it before a
/// discard can erase that evidence. Ambiguous ownership never picks a winner.
pub(crate) fn reserve_retained_channels(tx: &Transaction<'_>) -> Result<(), StorageError> {
    if tx.execute(
        "INSERT OR IGNORE INTO meta(key,value) VALUES('channel_photo_reservations','1')",
        [],
    )? == 0
    {
        return Ok(());
    }
    let mut stmt = tx.prepare(
        "SELECT principal,source,payload FROM outgoing_jobs WHERE method=?1 AND state NOT BETWEEN 7 AND 13",
    )?;
    let mut rows = stmt.query([EDIT_PHOTO])?;
    while let Some(row) = rows.next()? {
        let principal: String = row.get(0)?;
        let source: String = row.get(1)?;
        let bytes = row.get_ref(2)?.as_blob().map_err(|_| IntentConflict)?;
        for id in tinkle_sdk_schema::wire::channel_photo_keys(bytes).map_err(|_| IntentConflict)? {
            let key = channel_key(id);
            if !reserve(tx, &principal, &source, &key)? {
                reserve(tx, &principal, &source, &format!("blocked:{key}"))?;
            }
        }
    }
    Ok(())
}

fn reserve(tx: &Transaction<'_>, p: &str, source: &str, key: &str) -> Result<bool, StorageError> {
    Ok(tx.execute(
        "INSERT OR IGNORE INTO outgoing_authored_dismissed(principal,source,job_id) VALUES(?1,?2,?3)",
        params![p, source, key],
    )? == 1)
}

/// Called only on insertion, not comparison of an identical retained row.
pub(super) fn claim_channel(
    tx: &Transaction<'_>,
    p: &str,
    job: &OutgoingJob,
) -> Result<(), StorageError> {
    Storage::check_photo_owner(p, job)?;
    tinkle_sdk_schema::sync::validate_action_selector(EDIT_PHOTO, &job.payload)
        .map_err(|_| IntentConflict)?;
    let ids =
        tinkle_sdk_schema::wire::channel_photo_keys(&job.payload).map_err(|_| IntentConflict)?;
    let [id] = ids.as_slice() else {
        return Err(IntentConflict);
    };
    if !reserve(tx, p, &job.source, &channel_key(id))? {
        return Err(IntentConflict);
    }
    Ok(())
}

/// Hold the same writer lock from checking provenance and exclusive ID ownership through CAS.
fn profile_transaction<'a>(
    conn: &'a mut Connection,
    principal: &str,
    job: &OutgoingJob,
    database: Option<&str>,
) -> Result<Transaction<'a>, StorageError> {
    check_account_principal(principal)?;
    match job.method.as_str() {
        CREATE_STICKER_ASSET | UPDATE_STICKER_ASSET
            if job.target_key == format!("target:{principal}") => {}
        _ => Storage::check_photo_owner(principal, job)?,
    }
    if !tinkle_sdk_schema::sync::session_id(&job.job_id)
        || job.source.len() != 64
        || !job
            .source
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        || !(1..=UNARY_REQUEST_LIMIT).contains(&job.payload.len())
        || job.cache_generation > i64::MAX as u64
        || job.last_outcome.is_some()
    {
        return Err(IntentConflict);
    }
    if conn.path().is_none_or(str::is_empty) {
        return Err(StorageError::Unavailable(
            "durable profile cache required".into(),
        ));
    }
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    if Storage::cache_incarnation(&tx, principal)? != job.cache_incarnation {
        return Err(CacheScopeChanged);
    }
    if let Some(expected) = database {
        if expected.is_empty() || Storage::authored_database_id(&tx)? != expected {
            return Err(CacheScopeChanged);
        }
    }

    // A UUID already claimed elsewhere is not a missing profile job. Bound retained
    // blobs before loading the exact row and its private evidence for the SDK.
    let conflict: bool = tx.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM outgoing_attachment_imports WHERE job_id=?3 COLLATE NOCASE
            UNION ALL SELECT 1 FROM outgoing_authored_imports
                WHERE original=?3 COLLATE NOCASE OR operation=?3 COLLATE NOCASE
            UNION ALL SELECT 1 FROM outgoing_authored_dismissed WHERE job_id=?3 COLLATE NOCASE
                AND (job_id<>?3 OR principal<>?1 OR source<>?2)
            UNION ALL SELECT 1 FROM outgoing_jobs WHERE job_id=?3 COLLATE NOCASE AND (
                job_id<>?3 OR principal<>?1 OR source<>?2 OR attachment_lane IS NOT NULL OR target_key<>?4
                OR method<>?5 OR payload<>?6 OR cache_incarnation<>?7 OR length(response)>16384)
            UNION ALL SELECT 1 FROM outgoing_action_evidence_v1 e
                LEFT JOIN outgoing_jobs j USING(principal,source,job_id)
                WHERE e.principal=?1 AND e.source=?2 AND e.job_id=?3
                AND (j.job_id IS NULL OR length(e.evidence) NOT BETWEEN 1 AND 16384))",
        params![
            principal,
            job.source,
            job.job_id,
            job.target_key,
            job.method,
            job.payload,
            job.cache_incarnation as i64
        ],
        |r| r.get(0),
    )?;
    if conflict {
        return Err(IntentConflict);
    }
    Ok(tx)
}

/// Reserve the ID even when adopting a preexisting row, before the final owner check.
fn reserve_and_commit(
    tx: Transaction<'_>,
    principal: &str,
    job: &OutgoingJob,
    current: impl FnOnce() -> bool,
) -> Result<(), StorageError> {
    if !tombstone(&tx, principal, &job.source, &job.job_id)?
        && tx.execute(
            "INSERT INTO outgoing_authored_dismissed(principal,source,job_id) VALUES(?1,?2,?3)",
            params![principal, job.source, job.job_id],
        )? != 1
    {
        return Err(IntentConflict);
    }
    if !current() {
        return Err(CacheScopeChanged);
    }
    tx.commit()?;
    Ok(())
}

/// A photo key belongs to the actor, not the room or the local job ID.
/// Include preparations: they could still be dispatched independently.
pub(crate) fn check_profile_competitors(
    tx: &Transaction<'_>,
    principal: &str,
    job: &OutgoingJob,
    conflicts: impl Fn(&[u8]) -> bool,
) -> Result<(), StorageError> {
    if job.method == SET_PROFILE_PHOTO
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM outgoing_authored_dismissed WHERE principal=? AND source=?
         AND job_id GLOB 'profile-photo:*')",
            params![principal, job.source],
            |r| r.get::<_, bool>(0),
        )?
    {
        let ids = tinkle_sdk_schema::wire::profile_photo_keys(&job.payload)
            .map_err(|_| IntentConflict)?;
        let [id] = ids.as_slice() else {
            return Err(IntentConflict);
        };
        if tombstone(tx, principal, &job.source, &format!("profile-photo:{id}"))? {
            return Err(IntentConflict);
        }
    }
    if job.method == EDIT_PHOTO {
        let keys = tinkle_sdk_schema::wire::channel_photo_keys(&job.payload)
            .map_err(|_| IntentConflict)?;
        let [id] = keys.as_slice() else {
            return Err(IntentConflict);
        };
        let key = channel_key(id);
        if !tombstone(tx, principal, &job.source, &key)?
            || tombstone(tx, principal, &job.source, &format!("blocked:{key}"))?
        {
            return Err(IntentConflict);
        }
    }
    check_competitors(
        tx,
        principal,
        &job.source,
        &job.job_id,
        &job.method,
        conflicts,
    )
}

fn check_competitors(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    exclude: &str,
    method: &str,
    conflicts: impl Fn(&[u8]) -> bool,
) -> Result<(), StorageError> {
    let mut stmt = tx.prepare(
        "SELECT payload FROM outgoing_jobs WHERE principal=?1 AND source=?2
         AND job_id<>?3 AND method=?4 LIMIT 256",
    )?;
    let mut rows = stmt.query(params![principal, source, exclude, method])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        count += 1;
        let payload = row.get_ref(0)?.as_blob().map_err(|_| IntentConflict)?;
        if count >= 256 || !(1..=UNARY_REQUEST_LIMIT).contains(&payload.len()) || conflicts(payload)
        {
            return Err(IntentConflict);
        }
    }
    Ok(())
}

/// Bound direct call, retaining cross-handle exclusion through reply validation.
pub struct DirectVisualAction {
    _guard: std::fs::File,
    principal: String,
    source: String,
    incarnation: u64,
    selector: String,
    submit: bool,
}

impl Storage {
    /// The provider acknowledged this exact terminal mirror. Release queue capacity
    /// without releasing the actor's operation selector or the original job ID.
    pub fn dismiss_visual_job(
        &self,
        principal: &str,
        expected: &OutgoingJob,
        database: &str,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        if !matches!(
            expected.method.as_str(),
            SET_PROFILE_PHOTO
                | EDIT_PHOTO
                | EDIT_CHAT_PHOTO
                | CREATE_STICKER_ASSET
                | UPDATE_STICKER_ASSET
        ) || !matches!(
            expected.state,
            S::ActionSucceeded | S::ActionFailed | S::ActionCanceled | S::Rejected
        ) || expected.revision <= 0
        {
            return Err(IntentConflict);
        }
        let mut db = self.lock()?;
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != expected.cache_incarnation
            || Self::authored_database_id(&tx)? != database
        {
            return Err(CacheScopeChanged);
        }
        if Self::outgoing_row(&tx, principal, &expected.source, &expected.job_id)?.as_ref()
            != Some(expected)
        {
            return Err(IntentConflict);
        }
        if expected.method == SET_PROFILE_PHOTO {
            let keys = tinkle_sdk_schema::wire::profile_photo_keys(&expected.payload)
                .map_err(|_| IntentConflict)?;
            let [key] = keys.as_slice() else {
                return Err(IntentConflict);
            };
            if !reserve(
                &tx,
                principal,
                &expected.source,
                &format!("profile-photo:{key}"),
            )? {
                return Err(IntentConflict);
            }
        } else if !tombstone(&tx, principal, &expected.source, &expected.job_id)? {
            return Err(IntentConflict);
        }
        if tx.execute(
            "DELETE FROM outgoing_jobs WHERE principal=? AND source=? AND job_id=?
            AND revision=? AND attachment_lane IS NULL",
            params![
                principal,
                expected.source,
                expected.job_id,
                expected.revision
            ],
        )? != 1
        {
            return Err(IntentConflict);
        }
        reserve_and_commit(tx, principal, expected, current)
    }

    /// A missing native item is inconclusive if enqueue committed before its mirror.
    /// Include unprotected rows, and share one slot across sticker creation and edits.
    pub fn check_visual_inventory(
        &self,
        principal: &str,
        source: &str,
        target: &str,
        method: &str,
        incarnation: u64,
        database: &str,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        let other = match method {
            SET_PROFILE_PHOTO | EDIT_PHOTO | EDIT_CHAT_PHOTO => method,
            CREATE_STICKER_ASSET => UPDATE_STICKER_ASSET,
            _ => return Err(IntentConflict),
        };
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != incarnation
            || Self::authored_database_id(&tx)? != database
        {
            return Err(CacheScopeChanged);
        }
        let occupied: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM outgoing_jobs WHERE principal=?1 AND source=?2
            AND target_key=?3 AND method IN (?4,?5) AND state NOT IN (?6,?7,?8,?9))",
            params![
                principal,
                source,
                target,
                method,
                other,
                S::ActionSucceeded as i64,
                S::ActionFailed as i64,
                S::ActionCanceled as i64,
                S::Rejected as i64
            ],
            |r| r.get(0),
        )?;
        if occupied {
            return Err(IntentConflict);
        }
        Ok(())
    }

    /// One outstanding replacement per room and kind; sticker edits share one slot.
    pub fn prepare_visual_job(
        &self,
        principal: &str,
        job: &OutgoingJob,
        database: &str,
        operation: Option<i64>,
        conflicts: impl Fn(&[u8]) -> bool,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if job.method == SET_PROFILE_PHOTO || job.state != S::ActionPrepared {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = profile_transaction(&mut conn, principal, job, Some(database))?;
        if Self::outgoing_row(&tx, principal, &job.source, &job.job_id)?.is_some() {
            return Err(IntentConflict);
        }
        Self::insert_outgoing_tx(&tx, principal, job, false, None)?;
        visual_claim(&tx, principal, job, operation, true, conflicts)?;
        reserve_and_commit(tx, principal, job, current)
    }

    /// A generic enqueue is not a protected preparation. Check the durable receipt too.
    pub fn visual_job_evidence(
        &self,
        principal: &str,
        job: &OutgoingJob,
        database: &str,
        operation: Option<i64>,
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != job.cache_incarnation
            || Self::authored_database_id(&tx)? != database
            || !tombstone(&tx, principal, &job.source, &job.job_id)?
            || Self::outgoing_row(&tx, principal, &job.source, &job.job_id)?.as_ref() != Some(job)
        {
            return Err(IntentConflict);
        }
        visual_claim(&tx, principal, job, operation, false, conflicts)?;
        let evidence = Self::outgoing_evidence_row(&tx, principal, &job.source, &job.job_id)?;
        if job.state == S::ActionCanceled
            && job.response.is_empty()
            && !tombstone(
                &tx,
                principal,
                &job.source,
                &format!("local-cancel:{}", job.job_id),
            )?
        {
            return Err(IntentConflict);
        }
        tx.commit()?;
        Ok(evidence)
    }

    /// Cancel a protected preparation locally, never an in-flight action. The marker
    /// distinguishes this outcome from a lost or corrupt server cancellation receipt.
    pub fn cancel_prepared_visual(
        &self,
        principal: &str,
        job: &OutgoingJob,
        database: &str,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if job.method == SET_PROFILE_PHOTO
            || job.state != S::ActionPrepared
            || job.revision != 0
            || !job.response.is_empty()
        {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = profile_transaction(&mut conn, principal, job, Some(database))?;
        if !tombstone(&tx, principal, &job.source, &job.job_id)?
            || Self::outgoing_row(&tx, principal, &job.source, &job.job_id)?.as_ref() != Some(job)
            || Self::outgoing_evidence_row(&tx, principal, &job.source, &job.job_id)?.is_some()
            || !reserve(
                &tx,
                principal,
                &job.source,
                &format!("local-cancel:{}", job.job_id),
            )?
            || tx.execute(
                "UPDATE outgoing_jobs SET state=?4,revision=1
                WHERE principal=?1 AND source=?2 AND job_id=?3 AND state=?5 AND revision=0",
                params![
                    principal,
                    job.source,
                    job.job_id,
                    S::ActionCanceled as i64,
                    S::ActionPrepared as i64
                ],
            )? != 1
        {
            return Err(IntentConflict);
        }
        reserve_and_commit(tx, principal, job, current)
    }

    /// Direct selectors cannot bypass a retained job's binding refusal, including
    /// after disposal. Only a validated direct response can open its own selector.
    pub fn direct_channel_photo(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        channel: i64,
        id: &str,
        submit: bool,
    ) -> Result<DirectVisualAction, StorageError> {
        let guard = self.channel_photo_dispatch_guard(principal, id)?;
        if channel <= 0 {
            return Err(CacheScopeChanged);
        }
        self.direct_visual(
            principal,
            source,
            incarnation,
            (channel, channel_key(id)),
            submit,
            guard,
        )
    }

    /// A missing asset locator denotes creation. A later accepted ID must
    /// never become part of the original lookup or cancellation selector.
    #[doc(hidden)]
    pub fn direct_asset_change(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        asset: Option<i64>,
        id: &str,
        submit: bool,
    ) -> Result<DirectVisualAction, StorageError> {
        if asset.is_some_and(|id| id <= 0) {
            return Err(IntentConflict);
        }
        let guard = self.asset_dispatch_guard(principal, id)?;
        self.direct_visual(
            principal,
            source,
            incarnation,
            (asset.unwrap_or(0), format!("asset-change:{id}")),
            submit,
            guard,
        )
    }

    fn direct_visual(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        (locator, key): (i64, String),
        submit: bool,
        guard: std::fs::File,
    ) -> Result<DirectVisualAction, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        let selector = format!("direct:{locator}:{key}");
        if submit {
            if !reserve(&tx, principal, source, &key)? {
                return Err(IntentConflict);
            }
            reserve(&tx, principal, source, &format!("pending:{selector}"))?;
        } else if tombstone(&tx, principal, source, &key)?
            && !tombstone(&tx, principal, source, &selector)?
        {
            return Err(IntentConflict);
        }
        tx.commit()?;
        Ok(DirectVisualAction {
            _guard: guard,
            principal: principal.into(),
            source: source.into(),
            incarnation,
            selector,
            submit,
        })
    }

    /// Mark only an acknowledged direct submission; never infer a binding on loss.
    pub fn confirm_direct_visual(&self, call: DirectVisualAction) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !call.submit || Self::cache_incarnation(&tx, &call.principal)? != call.incarnation
            || tx.execute("UPDATE outgoing_authored_dismissed SET job_id=?4 WHERE principal=?1 AND source=?2 AND job_id=?3",
                params![call.principal,call.source,format!("pending:{}", call.selector),call.selector])? != 1
        {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Share the bounded dispatch exclusion with recovery on other database handles.
    pub fn channel_photo_dispatch_guard(
        &self,
        principal: &str,
        id: &str,
    ) -> Result<std::fs::File, StorageError> {
        if !tinkle_sdk_schema::sync::session_id(id) {
            return Err(IntentConflict);
        }
        let stripe = u8::from_str_radix(&id[34..], 16).map_err(|_| IntentConflict)?;
        self.photo_dispatch_guard(principal, format!(".channel-photo-{}.lock", stripe % 64))
    }

    /// Creates and updates share an asset lock, independent of photo selectors.
    #[doc(hidden)]
    pub fn asset_dispatch_guard(
        &self,
        principal: &str,
        id: &str,
    ) -> Result<std::fs::File, StorageError> {
        if !tinkle_sdk_schema::sync::session_id(id) {
            return Err(IntentConflict);
        }
        let stripe = u8::from_str_radix(&id[34..], 16).map_err(|_| IntentConflict)?;
        self.photo_dispatch_guard(principal, format!(".asset-change-{}.lock", stripe % 64))
    }

    /// Serialize a first dispatch against recovery on another handle or process.
    /// The file carries no state: process exit releases the lock without a lease timeout.
    pub fn chat_photo_dispatch_guard(
        &self,
        principal: &str,
        operation: i64,
    ) -> Result<std::fs::File, StorageError> {
        check_account_principal(principal)?;
        if operation <= 0 {
            return Err(IntentConflict);
        }
        self.photo_dispatch_guard(principal, format!(".photo-{}.lock", operation % 64))
    }

    fn photo_dispatch_guard(
        &self,
        principal: &str,
        name: String,
    ) -> Result<std::fs::File, StorageError> {
        check_account_principal(principal)?;
        let root = self.preparation_directory(principal)?;
        let unavailable = |_| StorageError::Unavailable("photo dispatch guard unavailable".into());
        std::fs::create_dir_all(&root).map_err(unavailable)?;
        // Fixed stripes keep the file count bounded even after many discarded jobs.
        let file = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(name))
            .map_err(unavailable)?;
        file.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => IntentConflict,
            std::fs::TryLockError::Error(e) => unavailable(e),
        })?;
        Ok(file)
    }

    pub(crate) fn check_photo_owner(
        principal: &str,
        job: &OutgoingJob,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        match job.method.as_str() {
            SET_PROFILE_PHOTO if job.target_key == format!("target:{principal}") => Ok(()),
            EDIT_CHAT_PHOTO | EDIT_PHOTO if job.target_key.starts_with("target:room:") => {
                check_target_key(&job.target_key)
            }
            _ => Err(IntentConflict),
        }
    }

    /// Reserve an actor-wide numeric operation even when competing jobs target different rooms.
    pub fn prepare_chat_photo(
        &self,
        principal: &str,
        candidate: &OutgoingJob,
        operation: i64,
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<OutgoingJob, StorageError> {
        if candidate.method != EDIT_CHAT_PHOTO || operation <= 0 {
            return Err(IntentConflict);
        }
        self.prepare_photo(principal, candidate, None, Some(operation), conflicts)
    }

    /// A direct attempt owns no outbox job. Fence the key against a later durable
    /// submission even if this caller drops before learning the server decision.
    pub fn reserve_direct_chat_photo(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        operation: i64,
        fingerprint: &[u8; 32],
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        if operation <= 0 || source.len() != 64 {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        check_competitors(&tx, principal, source, "", EDIT_CHAT_PHOTO, conflicts)?;
        let key = format!("chat-photo:{operation}");
        let mut exact = format!("direct:{key}:");
        for byte in fingerprint {
            use std::fmt::Write;
            write!(exact, "{byte:02x}").map_err(|_| IntentConflict)?;
        }
        if tombstone(&tx, principal, source, &key)? && !tombstone(&tx, principal, source, &exact)? {
            return Err(IntentConflict);
        }
        tx.execute(
            "INSERT OR IGNORE INTO outgoing_authored_dismissed(principal,source,job_id)
            VALUES(?1,?2,?3),(?1,?2,?4)",
            params![principal, source, key, exact],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Create or compare an SDK-validated preparation under the same writer lock as
    /// protected adoption. The SDK's selector check must not reenter this handle.
    pub fn prepare_profile_photo(
        &self,
        principal: &str,
        candidate: &OutgoingJob,
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<OutgoingJob, StorageError> {
        if candidate.method != SET_PROFILE_PHOTO {
            return Err(IntentConflict);
        }
        self.prepare_photo(principal, candidate, None, None, conflicts)
    }

    /// Channel IDs are locators; the original request UUID belongs to the actor.
    pub fn prepare_channel_photo(
        &self,
        principal: &str,
        candidate: &OutgoingJob,
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<OutgoingJob, StorageError> {
        if candidate.method != EDIT_PHOTO {
            return Err(IntentConflict);
        }
        self.prepare_photo(principal, candidate, None, None, conflicts)
    }

    /// A protected writer owns one outstanding slot, even across database handles.
    pub fn prepare_protected_profile_photo(
        &self,
        principal: &str,
        candidate: &OutgoingJob,
        database: &str,
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<OutgoingJob, StorageError> {
        if candidate.method != SET_PROFILE_PHOTO {
            return Err(IntentConflict);
        }
        self.prepare_photo(principal, candidate, Some(database), None, conflicts)
    }

    fn prepare_photo(
        &self,
        principal: &str,
        candidate: &OutgoingJob,
        database: Option<&str>,
        operation: Option<i64>,
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<OutgoingJob, StorageError> {
        Self::check_photo_owner(principal, candidate)?;
        let mut conn = self.lock()?;
        let tx = if let Some(database) = database {
            let tx = profile_transaction(&mut conn, principal, candidate, Some(database))?;
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM outgoing_jobs WHERE principal=?1 AND source=?2
                 AND method=?3 AND (job_id=?4 OR state NOT IN (?5,?6,?7)))",
                params![
                    principal,
                    candidate.source,
                    SET_PROFILE_PHOTO,
                    candidate.job_id,
                    S::ActionSucceeded as i64,
                    S::ActionFailed as i64,
                    S::ActionCanceled as i64
                ],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(IntentConflict);
            }
            tx
        } else {
            conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?
        };
        if let Some(operation) = operation {
            let key = format!("chat-photo:{operation}");
            if tombstone(&tx, principal, &candidate.source, &key)?
                && Self::outgoing_row(&tx, principal, &candidate.source, &candidate.job_id)?
                    .is_none()
            {
                return Err(IntentConflict);
            }
        }
        Self::insert_outgoing_tx(&tx, principal, candidate, false, None)?;
        check_profile_competitors(&tx, principal, candidate, conflicts)?;
        if let Some(operation) = operation {
            tx.execute("INSERT OR IGNORE INTO outgoing_authored_dismissed(principal,source,job_id) VALUES(?1,?2,?3)",
                params![principal, candidate.source, format!("chat-photo:{operation}")])?;
        }
        // Do not reselect by local ID after commit: a discard/reinsert can replace the intent.
        let retained = Self::outgoing_row(&tx, principal, &candidate.source, &candidate.job_id)?
            .ok_or(IntentConflict)?;
        if retained.payload != candidate.payload
            || retained.method != candidate.method
            || retained.target_key != candidate.target_key
            || retained.cache_incarnation != candidate.cache_incarnation
        {
            return Err(IntentConflict);
        }
        tx.commit()?;
        Ok(retained)
    }

    /// Check retained evidence before using a selector shared by multiple writers.
    pub fn check_profile_photo_claim(
        &self,
        principal: &str,
        job: &OutgoingJob,
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        if job.method != SET_PROFILE_PHOTO {
            return Err(IntentConflict);
        }
        self.check_photo_claim(principal, job, conflicts)
    }

    /// Compare an exact room or profile job, competing selectors and private evidence in one read.
    pub fn check_photo_claim(
        &self,
        principal: &str,
        job: &OutgoingJob,
        conflicts: impl Fn(&[u8]) -> bool,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        Self::check_photo_owner(principal, job)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != job.cache_incarnation
            || Self::outgoing_row(&tx, principal, &job.source, &job.job_id)?.as_ref() != Some(job)
        {
            return Err(IntentConflict);
        }
        check_profile_competitors(&tx, principal, job, conflicts)?;
        let evidence = Self::outgoing_evidence_row(&tx, principal, &job.source, &job.job_id)?;
        tx.commit()?;
        Ok(evidence)
    }

    /// Read a profile intent and its private evidence at the same local revision.
    #[allow(clippy::type_complexity)]
    pub fn profile_photo_snapshot(
        &self,
        principal: &str,
        source: &str,
        id: &str,
    ) -> Result<Option<(OutgoingJob, Option<Vec<u8>>)>, StorageError> {
        check_account_principal(principal)?;
        check_job_id(id)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let Some(job) = Self::outgoing_row(&tx, principal, source, id)? else {
            return Ok(None);
        };
        if job.method != SET_PROFILE_PHOTO || job.target_key != format!("target:{principal}") {
            return Err(IntentConflict);
        }
        if job.cache_incarnation != Self::cache_incarnation(&tx, principal)? {
            return Err(CacheScopeChanged);
        }
        let evidence = Self::outgoing_evidence_row(&tx, principal, source, id)?;
        tx.commit()?;
        Ok(Some((job, evidence)))
    }

    /// Adopt an SDK-validated original request and, for pending work, its bodyless
    /// Set receipt and private evidence. Existing jobs are compared, never rewritten.
    /// Callbacks run under the writer lock and must not reenter this storage handle.
    #[allow(clippy::too_many_arguments)]
    pub fn adopt_profile_photo(
        &self,
        principal: &str,
        candidate: &OutgoingJob,
        database: &str,
        evidence: Option<&[u8]>,
        conflicts: impl Fn(&[u8]) -> bool,
        compatible: impl FnOnce(&OutgoingJob, Option<&[u8]>) -> bool,
        current: impl FnOnce() -> bool,
    ) -> Result<OutgoingJob, StorageError> {
        if candidate.method != SET_PROFILE_PHOTO {
            return Err(IntentConflict);
        }
        self.adopt_visual_job(
            principal, candidate, database, None, evidence, conflicts, compatible, current,
        )
    }

    /// Import an independently authenticated original. Reserve the domain key and local
    /// UUID in the same transaction as the non-dispatchable job and progress evidence.
    #[allow(clippy::too_many_arguments)]
    pub fn adopt_visual_job(
        &self,
        principal: &str,
        candidate: &OutgoingJob,
        database: &str,
        operation: Option<i64>,
        evidence: Option<&[u8]>,
        conflicts: impl Fn(&[u8]) -> bool,
        compatible: impl FnOnce(&OutgoingJob, Option<&[u8]>) -> bool,
        current: impl FnOnce() -> bool,
    ) -> Result<OutgoingJob, StorageError> {
        let valid = match (candidate.state, evidence) {
            (S::ActionUnconfirmed, None) => candidate.response.is_empty(),
            (S::ActionPending | S::ActionProcessing, Some(bytes)) => {
                (1..=16384).contains(&candidate.response.len())
                    && (1..=16384).contains(&bytes.len())
            }
            _ => false,
        };
        if candidate.revision != 1 || !valid {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = profile_transaction(&mut conn, principal, candidate, Some(database))?;
        let source = &candidate.source;
        let id = &candidate.job_id;
        let existing = Self::outgoing_row(&tx, principal, source, id)?;
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM (SELECT 1 FROM outgoing_jobs WHERE principal=?1 LIMIT 257)",
            [principal],
            |r| r.get(0),
        )?;
        if count > 256 || (count == 256 && existing.is_none()) {
            return Err(IntentConflict);
        }
        if existing.is_none() {
            claim(&tx, principal, candidate)?;
        }
        visual_claim(
            &tx,
            principal,
            candidate,
            operation,
            existing.is_none(),
            conflicts,
        )?;
        let retained = if let Some(job) = existing {
            let prior = Self::outgoing_evidence_row(&tx, principal, source, id)?;
            if !compatible(&job, prior.as_deref())
                || !(1..i64::MAX).contains(&job.revision)
                || !matches!(
                    job.state,
                    S::ActionDispatching
                        | S::ActionUnconfirmed
                        | S::ActionPending
                        | S::ActionProcessing
                        | S::ActionSucceeded
                        | S::ActionFailed
                        | S::ActionCanceled
                )
            {
                return Err(IntentConflict);
            }
            job
        } else {
            if tombstone(&tx, principal, source, id)? {
                return Err(IntentConflict);
            }
            if tx.execute(
                "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,
                    cache_generation,cache_incarnation,state,revision,response)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                params![
                    principal,
                    source,
                    id,
                    candidate.target_key,
                    candidate.method,
                    candidate.payload,
                    candidate.cache_generation as i64,
                    candidate.cache_incarnation as i64,
                    candidate.state as i64,
                    candidate.revision,
                    candidate.response
                ],
            )? != 1
            {
                return Err(IntentConflict);
            }
            if let Some(bytes) = evidence {
                if tx.execute(
                    "INSERT INTO outgoing_action_evidence_v1(principal,source,job_id,evidence)
                     VALUES(?1,?2,?3,?4)",
                    params![principal, source, id, bytes],
                )? != 1
                {
                    return Err(IntentConflict);
                }
            }
            candidate.clone()
        };
        reserve_and_commit(tx, principal, &retained, current)?;
        Ok(retained)
    }

    /// Retire only the displayed, never-dispatched profile command. A racing dispatch,
    /// replacement or private receipt prevents deletion. `current` runs before commit.
    pub fn discard_prepared_profile_photo(
        &self,
        principal: &str,
        job: &OutgoingJob,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if job.method != SET_PROFILE_PHOTO {
            return Err(IntentConflict);
        }
        self.discard_prepared_visual(principal, job, None, current)
    }

    pub fn discard_prepared_visual(
        &self,
        principal: &str,
        job: &OutgoingJob,
        database: Option<&str>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if job.state != S::ActionPrepared
            || job.revision != 0
            || !job.response.is_empty()
            || (database.is_none() && job.method != SET_PROFILE_PHOTO)
        {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = profile_transaction(&mut conn, principal, job, database)?;
        let deleted = tx.execute(
            "DELETE FROM outgoing_jobs WHERE principal=?1 AND source=?2 AND job_id=?3
             AND state=?4 AND revision=0 AND response=X'' AND cache_generation=?5
             AND outcome_code IS NULL AND outcome_raw IS NULL AND outcome_unknown IS NULL
             AND NOT EXISTS(SELECT 1 FROM outgoing_action_evidence_v1
                            WHERE principal=?1 AND source=?2 AND job_id=?3)",
            params![
                principal,
                job.source,
                job.job_id,
                job.state as i64,
                job.cache_generation as i64
            ],
        )?;
        if deleted != 1 {
            return Err(IntentConflict);
        }
        reserve_and_commit(tx, principal, job, current)
    }
}
