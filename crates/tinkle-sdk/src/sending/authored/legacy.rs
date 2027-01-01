//! Protected-provider handoff only. Neither the current install nor decoding establishes origin.
use super::*;
use tinkle_sdk_schema::methods::messagesservice::{SEND_ALBUM, SEND_MEDIA, SEND_MESSAGE};

/// Captured before reading the protected slot. Dropping it grants no migration clearance.
pub struct LegacySlot {
    scope: Arc<Scope>,
    target: p::Target,
    target_key: String,
    lane: String,
    owner: i64,
}

/// The provider attested the original namespace, wire epoch and cache continuity.
pub struct ProvenSlot {
    slot: LegacySlot,
    database: String,
}

impl Sending<'_> {
    /// Pin the ACTIVE owner and durably block a canonical slot before a protected read.
    /// The provider must drain writers and serialize protected reads throughout handoff.
    pub async fn legacy_authored_slot(
        &self,
        owner: i64,
        target: p::Target,
        account: &str,
    ) -> Result<LegacySlot, SendError> {
        let scope = self.authored_scope(owner, &target).await?;
        binding(&scope)?;
        let kind = target.kind.ok_or(SendError::InvalidRequest)?;
        let target_key = tinkle_sdk_schema::sync::target_key_for(&kind);
        let (name, selector) = account.split_once('.').ok_or(SendError::InvalidRequest)?;
        let lane = if matches!(name, "reply" | "poll" | "schedule")
            && target_key.strip_prefix("target:") == Some(selector)
        {
            name.to_owned()
        } else {
            let p::target::Kind::UserId(author) = kind else {
                return Err(SendError::InvalidRequest);
            };
            let (_, daily) = selector.split_once('.').ok_or(SendError::InvalidRequest)?;
            let daily = daily
                .parse::<i64>()
                .map_err(|_| SendError::InvalidRequest)?;
            if owner == author || daily <= 0 || account != format!("reply.{author}.{daily}") {
                return Err(SendError::InvalidRequest);
            }
            format!("daily-{daily}")
        };
        let slot = LegacySlot {
            scope,
            target,
            target_key,
            lane,
            owner,
        };
        let incarnation = slot.scope.incarnation;
        let key = slot.target_key.clone();
        let lane = slot.lane.clone();
        slot.scope
            .store(move |s, p, source| s.block_authored_lane(p, source, &key, &lane, incarnation))
            .await?;
        Ok(slot)
    }
}

/// Recheck the installed Returning owner independently of the mutable cache principal.
fn binding(scope: &Scope) -> Result<Sha256, SendError> {
    let client = &scope.client;
    let _install = client
        .enrollment_lock
        .try_read()
        .map_err(|_| SendError::Busy)?;
    let source = client
        .trust_source
        .try_read()
        .map_err(|_| SendError::Busy)?;
    let crate::TrustSource::Returning { trust, enrollment } = &*source else {
        return Err(SendError::NoPrincipal);
    };
    let owner = enrollment.active_user_id.ok_or(SendError::NoPrincipal)?;
    scope.check()?;
    if client.config().fallback_port.is_some()
        || client.is_locally_suspended()
        || client.retirement.has_pending_loss()
        || scope.principal != format!("user:{owner}")
        || scope.source != trust.outbox_namespace()
    {
        return Err(SendError::ScopeChanged);
    }
    let (handle, epoch) = enrollment.binding();
    let mut digest = Sha256::new();
    digest.update(b"authored-import-v1");
    digest.update(env!("TINKLE_SCHEMA_WIRE_ID"));
    digest.update(owner.to_be_bytes());
    digest.update(scope.source.as_bytes());
    digest.update(handle);
    digest.update(epoch.to_be_bytes());
    digest.update(scope.incarnation.to_be_bytes());
    digest.update(client.config().primary_port.to_be_bytes());
    digest.update(Sha256::digest(client.config().host.as_bytes()));
    Ok(digest)
}

fn operation(
    scope: &Scope,
    job: &OutgoingJob,
    database: &str,
    original: &str,
    state: &str,
    lane: &str,
) -> Result<String, SendError> {
    let mut digest = binding(scope)?;
    for field in [
        database,
        original,
        state,
        lane,
        &job.target_key,
        &job.method,
    ] {
        digest.update(field.as_bytes());
        digest.update([0]);
    }
    digest.update(&job.payload);
    Ok(format!("authored:{lane}:legacy.{:x}", digest.finalize()))
}

pub(super) async fn verify_job(scope: &Arc<Scope>, job: &OutgoingJob) -> Result<(), SendError> {
    let lane = tinkle_sdk_storage::authored_send_lane(&job.job_id).ok_or(SendError::Conflict)?;
    let lookup = job.job_id.clone();
    let (db, original, state) = scope
        .store(move |s, p, source| s.authored_import_origin(p, source, &lookup))
        .await?;
    if state == "scheduled" && job.state == OutgoingState::Accepted {
        use crate::sending::schedules::evidence::{Lifecycle, SCHEDULE_V1};
        let retained = job.clone();
        let bytes = scope
            .store(move |db, p, _| db.schedule_record(p, &retained))
            .await?
            .0
            .ok_or(SendError::Conflict)?;
        let evidence =
            Lifecycle::decode(bytes.strip_prefix(SCHEDULE_V1).ok_or(SendError::Conflict)?)
                .map_err(|_| SendError::Conflict)?;
        let [row] = evidence.rows.as_slice() else {
            return Err(SendError::Conflict);
        };
        let req = p::SendMessageRequest::decode(&*job.payload).map_err(|_| SendError::Conflict)?;
        if lane != "schedule"
            || req.schedule_date.is_none()
            || row.key != req.idempotency_key
            || row.id <= 0
            || row.state != p::ScheduleState::Delivered as i32
            || row.album.is_some()
        {
            return Err(SendError::Conflict);
        }
    }
    if job.revision <= 0
        || job.cache_incarnation != scope.incarnation
        || operation(scope, job, &db, &original, &state, lane)? != job.job_id
        || !valid_response(job, job.state, &job.response)
        || !matches!(
            (state.as_str(), job.state),
            (
                "unconfirmed",
                OutgoingState::Unconfirmed
                    | OutgoingState::Dispatching
                    | OutgoingState::Transient
                    | OutgoingState::Rejected
                    | OutgoingState::Accepted
                    | OutgoingState::AcceptedPending
            ) | ("accepted", OutgoingState::Accepted)
                | (
                    "scheduled",
                    OutgoingState::AcceptedPending | OutgoingState::Accepted
                )
                | ("rejected", OutgoingState::Rejected)
        )
    {
        return Err(SendError::Conflict);
    }
    Ok(())
}

impl LegacySlot {
    /// The two protected services have different record formats and selectors.
    pub fn is_daily(&self) -> bool {
        self.lane.starts_with("daily-")
    }

    /// Compare independent protected provenance, never values inferred from this client.
    /// `cache` is the original database identity and principal incarnation, not a new capture.
    pub async fn bind_origin(
        self,
        owner: i64,
        trust: &crate::ServerTrust,
        endpoint: (&str, u16),
        wire_epoch: Option<&str>,
        cache: (&str, u64),
    ) -> Result<ProvenSlot, SendError> {
        binding(&self.scope)?;
        let config = self.scope.client.config();
        if owner != self.owner
            || trust.validate().is_err()
            || config.validate().is_err()
            || trust.outbox_namespace() != self.scope.source
            || endpoint != (config.host.as_str(), config.primary_port)
            || wire_epoch != Some(env!("TINKLE_SCHEMA_WIRE_ID"))
            || cache.1 != self.scope.incarnation
            || cache.0.is_empty()
            || cache.0
                != self
                    .scope
                    .store(|s, _, _| s.authored_cache_identity())
                    .await?
        {
            return Err(SendError::ScopeChanged);
        }
        Ok(ProvenSlot {
            slot: self,
            database: cache.0.into(),
        })
    }

    /// Reconstruct only the permitted shape for equality testing. Never use it as retry bytes.
    fn validate(&self, payload: &[u8]) -> Result<(&'static str, i64), SendError> {
        if payload.is_empty() || payload.len() > 262144 {
            return Err(SendError::InvalidRequest);
        }
        let invalid = |_| SendError::InvalidRequest;
        let (input, key) = if self.lane == "poll" {
            let req = p::SendMediaRequest::decode(payload).map_err(invalid)?;
            let Some(p::media_source::Media::Poll(poll)) = req.media.and_then(|m| m.media) else {
                return Err(SendError::InvalidRequest);
            };
            (
                AuthoredSendInput::Poll {
                    question: poll.question,
                    answers: poll.answers.into_iter().map(|a| a.text).collect(),
                },
                req.idempotency_key,
            )
        } else {
            let req = p::SendMessageRequest::decode(payload).map_err(invalid)?;
            let text = req.message;
            if text.len() > 262000 {
                return Err(SendError::InvalidRequest);
            }
            let input = match (req.reply_to, req.schedule_date) {
                (Some(r), None) => match (r.daily_id, self.target.kind) {
                    (Some(daily_id), Some(p::target::Kind::UserId(author_id)))
                        if text.len() < 65536 && req.idempotency_key > 0 =>
                    {
                        AuthoredSendInput::DailyReply {
                            text,
                            author_id,
                            daily_id,
                        }
                    }
                    (None, _) => AuthoredSendInput::Reply {
                        text,
                        message_id: r.reply_to_message_id,
                        thread_root_id: r.thread_root_id,
                    },
                    _ => return Err(SendError::InvalidRequest),
                },
                (None, Some(due)) => AuthoredSendInput::ScheduledText { text, due },
                _ => return Err(SendError::InvalidRequest),
            };
            (input, req.idempotency_key)
        };
        if key == 0 || input.lane() != self.lane {
            return Err(SendError::InvalidRequest);
        }
        let mut request = input.request(self.target, self.owner)?;
        match &mut request {
            OutgoingRequest::Text(r) => r.idempotency_key = key,
            OutgoingRequest::Media(r) => r.idempotency_key = key,
            _ => return Err(SendError::InvalidRequest),
        }
        let (method, _, expected) = request.encode().map_err(|_| SendError::InvalidRequest)?;
        if expected != payload {
            return Err(SendError::InvalidRequest);
        }
        Ok((method, key))
    }
}

impl ProvenSlot {
    /// Only for a provider-authenticated never-written capture, not a missing item.
    pub async fn verify_fresh(self) -> Result<(), SendError> {
        let slot = self.slot;
        binding(&slot.scope)?;
        let incarnation = slot.scope.incarnation;
        slot.scope
            .store(move |s, p, source| {
                s.verify_authored_inventory(
                    p,
                    source,
                    &slot.target_key,
                    &slot.lane,
                    (&self.database, incarnation),
                    |method, bytes| conflicts(method, bytes, slot.target, Some(&slot.lane), 0),
                )
            })
            .await
    }

    /// Import the strictly decoded RetainedRoomSend fields, including the signed decimal key.
    /// None means the exact receipt already survived dismissal.
    pub async fn adopt_room(
        self,
        id: &str,
        key: &str,
        state: &str,
        request: Vec<u8>,
    ) -> Result<Option<AuthoredSendSnapshot>, SendError> {
        self.commit(Some((id, key, state)), request, false)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    /// Import the exact private Daily bytes. There is no native UUID or completion flag.
    pub async fn adopt_daily(
        self,
        request: Vec<u8>,
    ) -> Result<Option<AuthoredSendSnapshot>, SendError> {
        self.commit(None, request, false)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    /// Return the current local snapshot and whether this call inserted the receipt.
    /// A provider replay without a present original must require an existing receipt.
    pub async fn commit(
        self,
        room: Option<(&str, &str, &str)>,
        payload: Vec<u8>,
        receipt_only: bool,
    ) -> Result<(Option<AuthoredSendSnapshot>, bool), SendError> {
        let slot = &self.slot;
        let scope = &slot.scope;
        let (method, key) = slot.validate(&payload)?;
        let daily = slot.lane.starts_with("daily-");
        let (original, state) = match room {
            Some((id, k, state))
                if !daily
                    && tinkle_sdk_schema::sync::session_id(id)
                    && k == key.to_string()
                    && matches!(state, "accepted" | "scheduled" | "rejected" | "unconfirmed") =>
            {
                (id.to_owned(), state.to_owned())
            }
            None if daily => (format!("daily:{key}"), "unconfirmed".into()),
            _ => return Err(SendError::InvalidRequest),
        };
        let mut job = OutgoingJob {
            job_id: String::new(),
            source: scope.source.clone(),
            target_key: slot.target_key.clone(),
            method: method.into(),
            payload,
            state: OutgoingState::Unconfirmed,
            response: vec![],
            last_outcome: None,
            revision: 0,
            cache_generation: 0,
            cache_incarnation: scope.incarnation,
        };
        job.job_id = operation(scope, &job, &self.database, &original, &state, &slot.lane)?;
        let id = job.job_id.clone();
        let db = self.database;
        let target = slot.target;
        let lane = slot.lane.clone();
        let (live, inserted) = scope
            .store(move |s, p, _| {
                s.commit_authored_import(
                    p,
                    &job,
                    (&db, &original, key),
                    (&state, receipt_only),
                    |method, bytes, successor| {
                        conflicts(method, bytes, target, (!successor).then_some(&lane), key)
                    },
                    |state, bytes| valid_response(&job, state, bytes),
                )
            })
            .await?;
        if !live {
            return Ok((None, false));
        }
        let snapshot = snapshot(&Sending::authored_job(scope, target, id).await?)?;
        Ok((Some(snapshot), inserted))
    }
}

/// Generic SQLite writers share the provider's lane fence. Direct RPC writers
/// must still be drained by the host before inventory begins.
pub(in crate::sending) fn check_old_writer(
    storage: &tinkle_sdk_storage::Storage,
    principal: &str,
    job: &OutgoingJob,
) -> Result<(), tinkle_sdk_storage::StorageError> {
    use tinkle_sdk_storage::StorageError::IntentConflict;
    if tinkle_sdk_storage::authored_send_lane(&job.job_id).is_some() {
        return Ok(());
    }
    let check = |lane| storage.check_legacy_writer(principal, job, lane);
    match job.method.as_str() {
        SEND_MESSAGE => {
            let req = p::SendMessageRequest::decode(job.payload.as_slice())
                .map_err(|_| IntentConflict)?;
            if req.schedule_date.is_some() {
                check("schedule")?;
            }
            if let Some(reply) = req.reply_to {
                match reply.daily_id {
                    Some(id) => {
                        storage.check_legacy_writer(principal, job, &format!("daily-{id}"))?
                    }
                    None => check("reply")?,
                }
            }
        }
        SEND_MEDIA => {
            let req =
                p::SendMediaRequest::decode(job.payload.as_slice()).map_err(|_| IntentConflict)?;
            if matches!(
                req.media.and_then(|m| m.media),
                Some(p::media_source::Media::Poll(_))
            ) {
                check("poll")?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// A scheduled acknowledgement needs a matching pending body. Withheld is never pending.
fn valid_response(job: &OutgoingJob, state: OutgoingState, bytes: &[u8]) -> bool {
    if !matches!(
        state,
        OutgoingState::Accepted | OutgoingState::AcceptedPending
    ) {
        return bytes.is_empty();
    }
    accepted_messages(job, bytes).is_ok_and(|(messages, _, _)| {
        let pending = messages
            .first()
            .is_some_and(|m| m.scheduled_state == p::MessageScheduledState::Pending as i32);
        pending == (state == OutgoingState::AcceptedPending)
    })
}

/// Include orphaned generic jobs (SQLite committed before the Keychain mirror).
fn conflicts(method: &str, bytes: &[u8], target: p::Target, lane: Option<&str>, key: i64) -> bool {
    if bytes.len() > 262144 {
        return true;
    }
    match method {
        SEND_MESSAGE => p::SendMessageRequest::decode(bytes).map_or(true, |r| {
            r.idempotency_key == key
                || (r.target == Some(target)
                    && ((lane == Some("schedule") && r.schedule_date.is_some())
                        || r.reply_to.is_some_and(|reply| match reply.daily_id {
                            None => lane == Some("reply"),
                            Some(id) => lane.is_some_and(|v| v == format!("daily-{id}")),
                        })))
        }),
        SEND_MEDIA => p::SendMediaRequest::decode(bytes).map_or(true, |r| {
            r.idempotency_key == key
                || (lane == Some("poll")
                    && r.target == Some(target)
                    && matches!(
                        r.media.and_then(|m| m.media),
                        Some(p::media_source::Media::Poll(_))
                    ))
        }),
        SEND_ALBUM => p::SendAlbumRequest::decode(bytes)
            .map_or(true, |r| r.items.iter().any(|i| i.idempotency_key == key)),
        _ => false,
    }
}
