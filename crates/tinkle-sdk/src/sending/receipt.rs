//! Bind a send result to its frozen input, independently of current file access.
use super::*;
use p::update::Change;
use tinkle_sdk_schema::methods::messagesservice::{SEND_ALBUM, SEND_MEDIA, SEND_MESSAGE};

pub(super) fn check_sender(principal: &str, messages: &[p::Message]) -> Result<(), SendError> {
    if messages.iter().any(|m| {
        !(m.from_id == 0 && m.scheduled_state == p::MessageScheduledState::Pending as i32)
            && principal != format!("user:{}", m.from_id)
    }) {
        return Err(SendError::InvalidRequest);
    }
    Ok(())
}

pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<OutgoingRequest, SendError> {
    match method {
        SEND_MESSAGE => p::SendMessageRequest::decode(bytes).map(OutgoingRequest::Text),
        SEND_MEDIA => p::SendMediaRequest::decode(bytes).map(OutgoingRequest::Media),
        SEND_ALBUM => p::SendAlbumRequest::decode(bytes).map(OutgoingRequest::Album),
        _ => return Err(SendError::InvalidRequest),
    }
    .map_err(|_| SendError::InvalidRequest)
}

pub(super) fn original(job: &OutgoingJob) -> Result<OutgoingRequest, SendError> {
    let bytes = job.payload.as_slice();
    let request = decode(&job.method, bytes)?;
    let (_, target, payload) = request.encode().map_err(|_| SendError::InvalidRequest)?;
    if payload != bytes || crate::client::target_key_of(&target)? != job.target_key {
        return Err(SendError::InvalidRequest);
    }
    if let Some(key) = text::operation_key(&job.job_id) {
        if !matches!(&request, OutgoingRequest::Text(r) if r.idempotency_key == key && r.schedule_date.is_none())
        {
            return Err(SendError::InvalidRequest);
        }
    }
    Ok(request)
}

pub(super) fn revoked(body: &p::Message, entries: &[p::Update]) -> bool {
    entries.iter().any(|entry| match &entry.change {
        Some(Change::ConversationAccessChanged(x)) => x.target == body.target,
        Some(Change::DialogRemoved(x)) => x.target == body.target,
        Some(Change::ChatRemoved(x)) => {
            body.target.and_then(|t| t.kind) == Some(p::target::Kind::ChatId(x.chat_id))
        }
        Some(Change::MessagesRemoved(x)) => {
            x.target == body.target
                && crate::response_updates::valid_removals(x)
                && x.removals.iter().any(|r| r.message_id == body.message_id)
        }
        _ => false,
    })
}

pub(super) fn withheld(
    users: Vec<p::User>,
    chats: Vec<p::Chat>,
) -> Result<AcceptedBodies, SendError> {
    if !users.is_empty() || !chats.is_empty() {
        return Err(SendError::InvalidRequest);
    }
    Ok((vec![], users, chats))
}

pub(super) fn identity(
    target: Option<p::Target>,
    key: i64,
    schedule: Option<i32>,
    body: Option<&p::Message>,
    updates: &[p::Update],
) -> Result<Option<i64>, SendError> {
    let mut id = body.map(|m| m.message_id);
    for update in updates {
        if let Some(Change::MessageAccepted(a)) = &update.change {
            if schedule.is_some()
                || a.target != target
                || a.idempotency_key != key
                || a.message_id <= 0
                || id.is_some_and(|v| v != a.message_id)
            {
                return Err(SendError::InvalidRequest);
            }
            id = Some(a.message_id);
        }
    }
    Ok(id)
}

/// A validated immediate send may keep its identity even when its body is withdrawn.
fn identity_only(request: &OutgoingRequest, id: i64) -> Result<Vec<u8>, SendError> {
    let update = |target, idempotency_key| p::Update {
        change: Some(Change::MessageAccepted(p::MessageAccepted {
            target,
            idempotency_key,
            message_id: id,
        })),
    };
    Ok(match request {
        OutgoingRequest::Text(r) if r.schedule_date.is_none() => p::SendMessageResponse {
            updates: vec![update(r.target, r.idempotency_key)],
            ..Default::default()
        }
        .encode_to_vec(),
        OutgoingRequest::Media(r) if r.schedule_date.is_none() => p::SendMediaResponse {
            updates: vec![update(r.target, r.idempotency_key)],
            ..Default::default()
        }
        .encode_to_vec(),
        _ => return Err(SendError::InvalidRequest),
    })
}

/// Live siblings have already been split and deduplicated. Stored evidence must
/// itself be exactly one matching identity, never an empty or merged response.
pub(super) fn check_identity_only(
    request: &OutgoingRequest,
    id: Option<i64>,
    bytes: &[u8],
) -> Result<(), SendError> {
    if identity_only(request, id.ok_or(SendError::InvalidRequest)?)? != bytes {
        return Err(SendError::InvalidRequest);
    }
    Ok(())
}

struct Body {
    id: i64,
    seq: i64,
    revision: Option<i64>,
    proto: Vec<u8>,
}

/// A delivered album and its sidecars are one disclosure, never a subset.
pub(super) struct Disclosure {
    rows: Vec<Body>,
    pub withheld: Vec<u8>,
}

impl Disclosure {
    /// Called after validating the original request, every body and the sender.
    pub fn new(job: &OutgoingJob, messages: &[p::Message]) -> Result<Option<Self>, SendError> {
        let Some(first) = messages.first() else {
            return Ok(None);
        };
        if first.scheduled_state == p::MessageScheduledState::Pending as i32 {
            return Ok(None);
        }
        // Scheduled deliveries never carry MessageAccepted. The terminal outbox
        // state retains acceptance even when none of the response can be shown.
        let withheld = if first.scheduled_state == p::MessageScheduledState::Sent as i32 {
            Vec::new()
        } else {
            identity_only(&original(job)?, first.message_id)?
        };
        let mut rows = Vec::with_capacity(messages.len());
        for m in messages {
            rows.push(Body {
                id: m.message_id,
                seq: m.accept_seq.ok_or(SendError::InvalidRequest)?,
                revision: m.body_revision,
                proto: m.encode_to_vec(),
            });
        }
        Ok(Some(Self { rows, withheld }))
    }

    /// Run only in Scope::store. The current page guard checks row-level withdrawals
    /// and revision floors; it cannot replace the original enqueue generation.
    pub fn visible(&self, scope: &Scope, job: &OutgoingJob) -> bool {
        let db = &scope.storage;
        let p = &scope.principal;
        let key = &job.target_key;
        let Some(first) = self.rows.first() else {
            return false;
        };
        let Ok(proof) = db.capture_thread_scope(p, key, first.id) else {
            return false;
        };
        // Outgoing hydration cannot restore a body *at* its invalidation floor.
        // The page guard uses an inclusive upper bound. Only an identical, already
        // visible cache winner can justify equality; never manufacture a revision.
        let mut checks = Vec::with_capacity(self.rows.len());
        for body in &self.rows {
            let Ok(cached) = db.local_message_candidate(p, key, body.id, 2_000_000) else {
                return false;
            };
            let ceiling = match cached {
                Some(row) if row.proto == body.proto => body.revision,
                Some(_) if body.revision.is_none() => return false,
                _ => body.revision.map(|v| v - 1),
            };
            checks.push((body.id, body.seq, ceiling));
        }
        db.check_thread_page(&proof, &checks).is_ok()
            && db.capture_message_scope(p, key).is_ok_and(|proof| {
                proof.incarnation() == job.cache_incarnation
                    && proof.generation() == job.cache_generation
            })
            && scope.client.cache_read_admission(&job.method, p).is_ok()
    }

    pub fn filter(&self, scope: &Scope, job: &OutgoingJob, bytes: &mut Vec<u8>) {
        if *bytes != self.withheld && !self.visible(scope, job) {
            bytes.clone_from(&self.withheld);
        }
    }
}

impl Scope {
    /// A cache principal alone cannot authorize another enrollment's send result.
    pub(super) fn retained_bodies(&self, job: &OutgoingJob) -> Result<AcceptedBodies, SendError> {
        self.check()?;
        if job.cache_incarnation != self.incarnation || job.source != self.source {
            return Err(SendError::ScopeChanged);
        }
        let source = self
            .client
            .trust_source
            .try_read()
            .map_err(|_| SendError::Busy)?;
        if let crate::TrustSource::Returning { enrollment, .. } = &*source {
            if !enrollment
                .active_user_id
                .is_some_and(|id| id > 0 && self.principal == format!("user:{id}"))
                || self.client.retirement.has_pending_loss()
            {
                return Err(SendError::ScopeChanged);
            }
        }
        drop(source);
        let bodies = accepted_messages(job, &job.response)?;
        check_sender(&self.principal, &bodies.0)?;
        let pending = bodies
            .0
            .first()
            .is_some_and(|m| m.scheduled_state == p::MessageScheduledState::Pending as i32);
        if pending != (job.state == OutgoingState::AcceptedPending) {
            return Err(SendError::InvalidRequest);
        }
        Ok(bodies)
    }

    fn project_job(&self, mut job: OutgoingJob) -> Result<OutgoingJob, SendError> {
        if matches!(
            job.state,
            OutgoingState::Accepted | OutgoingState::AcceptedPending
        ) {
            let (messages, _, _) = self.retained_bodies(&job)?;
            if let Some(body) = Disclosure::new(&job, &messages)? {
                if !body.visible(self, &job) {
                    job.response = body.withheld;
                }
            }
        }
        Ok(job)
    }

    /// Inspecting or re-enqueuing an old result must not revive a withdrawn body.
    /// Only the immediately succeeding identity-only commit can win this race.
    pub(super) async fn receipt_winner(
        self: &Arc<Self>,
        mut sent: OutgoingJob,
    ) -> Result<OutgoingJob, SendError> {
        let winner = self
            .store(move |db, principal, source| {
                let winner = db
                    .outgoing(principal, source, &sent.job_id)?
                    .ok_or(tinkle_sdk_storage::StorageError::IntentConflict)?;
                sent.state = OutgoingState::Accepted;
                sent.revision = sent
                    .revision
                    .checked_add(1)
                    .ok_or(tinkle_sdk_storage::StorageError::IntentConflict)?;
                sent.response.clone_from(&winner.response);
                if winner != sent || winner.response.is_empty() {
                    return Err(tinkle_sdk_storage::StorageError::IntentConflict);
                }
                Ok(winner)
            })
            .await?;
        self.check_action()?;
        if !self.retained_bodies(&winner)?.0.is_empty() {
            return Err(SendError::Conflict);
        }
        Ok(winner)
    }

    pub(super) async fn read_job(self: &Arc<Self>, id: String) -> Result<OutgoingJob, SendError> {
        let reader = self.clone();
        self.store(move |db, principal, source| {
            Ok(db
                .outgoing(principal, source, &id)?
                .ok_or(SendError::NotFound)
                .and_then(|job| reader.project_job(job)))
        })
        .await?
    }
}

fn reply_matches(input: Option<&p::ReplyInput>, header: Option<&p::MessageReplyHeader>) -> bool {
    match (input, header) {
        (None, None) => true,
        (Some(r), Some(h)) => {
            r.daily_id == h.daily_id
                && r.reply_to_message_id == h.reply_to_message_id
                && r.thread_root_id.unwrap_or_default() == h.thread_root_id
                && r.quote_text == h.quote_text
                && r.quote_entities == h.quote_entities
                && (r.daily_id.is_none() || h.reply_to_peer_id == 0)
        }
        _ => false,
    }
}

/// Compare original main files, not mutable thumbnail or representation metadata.
pub(super) fn bodies(
    req: &OutgoingRequest,
    messages: &[p::Message],
    schedule: Option<i32>,
) -> bool {
    use p::MessageScheduledState as State;
    let (target, reply, count) = match req {
        OutgoingRequest::Text(r) => (r.target, &r.reply_to, 1),
        OutgoingRequest::Media(r) => (r.target, &r.reply_to, 1),
        OutgoingRequest::Album(r) => (r.target, &r.reply_to, r.items.len()),
    };
    if messages.len() != count || messages.is_empty() {
        return false;
    }
    let album = messages[0].album_id;
    if (count == 1 && album.is_some()) || (count > 1 && album.is_none_or(|n| n <= 0)) {
        return false;
    }
    let mut ids = std::collections::HashSet::new();
    messages.iter().enumerate().all(|(i, m)| {
        if m.message_id <= 0
            || !ids.insert(m.message_id)
            || m.target != target
            || m.album_id != album
            || m.body_revision.is_some_and(|v| v <= 0)
            || m.call_summary.is_some()
            || m.edit_date.is_some()
            || m.schedule_date != schedule
            || m.scheduled_state != messages[0].scheduled_state
            || !reply_matches(reply.as_ref(), m.reply_to.as_ref())
        {
            return false;
        }
        match (schedule, State::try_from(m.scheduled_state), m.accept_seq) {
            (None, Ok(State::NotScheduled | State::Unspecified), Some(1..))
            | (Some(1..), Ok(State::Sent), Some(1..)) => {
                if i > 0 && messages[i - 1].accept_seq >= m.accept_seq {
                    return false;
                }
            }
            (Some(1..), Ok(State::Pending), None) => (),
            _ => return false,
        }
        let (text, entities, source) = match req {
            OutgoingRequest::Text(r) => (r.message.as_str(), &r.entities, None),
            OutgoingRequest::Media(r) => (
                r.message.as_deref().unwrap_or_default(),
                &r.entities,
                r.media.as_ref(),
            ),
            OutgoingRequest::Album(r) => {
                let item = &r.items[i];
                (item.message.as_str(), &item.entities, item.media.as_ref())
            }
        };
        text == m.message
            && entities == &m.entities
            && match source {
                None => m.media.is_none(),
                Some(media) => crate::chats::check_edit_patch(
                    &p::EditMessageRequest {
                        target,
                        message_id: m.message_id,
                        media: Some(media.clone()),
                        ..Default::default()
                    },
                    m,
                )
                .is_ok(),
            }
    })
}
