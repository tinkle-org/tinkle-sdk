//! Explicit owned job reads and cancellation receipts. Neither path settles a send.
use super::*;
use prost::encoding::{decode_key, decode_varint, WireType};
use std::collections::{HashMap, HashSet};
use tinkle_sdk_storage::{MessageCacheFence, StorageError::IntentConflict};

pub(super) fn owns(path: &str) -> bool {
    matches!(
        path,
        m::GET_SCHEDULED_MESSAGES | m::CANCEL_SCHEDULED_MESSAGES
    )
}

fn invalid() -> TinkleError {
    TinkleError::Codec("inconsistent scheduled jobs".into())
}

pub(super) struct Selection {
    target: p::Target,
    selectors: Vec<i64>,
    by_key: bool,
    cancel: bool,
}

impl Selection {
    pub(super) fn decode(
        method: &str,
        bytes: &[u8],
    ) -> Result<(Self, p::Target, Vec<u8>), TinkleError> {
        let cancel = method == m::CANCEL_SCHEDULED_MESSAGES;
        let (target, ids, keys, encoded) = if cancel {
            let r = p::CancelScheduledMessagesRequest::decode(bytes).map_err(|_| invalid())?;
            let encoded = r.encode_to_vec();
            (r.target, r.message_ids, vec![], encoded)
        } else {
            let r = p::GetScheduledMessagesRequest::decode(bytes).map_err(|_| invalid())?;
            let encoded = r.encode_to_vec();
            (r.target, r.message_ids, r.idempotency_keys, encoded)
        };
        crate::services::validate_target(target.as_ref())?;
        let target = target.ok_or_else(invalid)?;
        let by_key = !keys.is_empty();
        if keys.is_empty() == ids.is_empty() {
            return Err(invalid());
        }
        let selectors = if by_key { keys } else { ids };
        let mut seen = HashSet::new();
        if selectors.len() > 100
            || selectors
                .iter()
                .any(|&v| v == 0 || (!by_key && v < 0) || !seen.insert(v))
        {
            return Err(invalid());
        }
        Ok((
            Self {
                target,
                selectors,
                by_key,
                cancel,
            },
            target,
            encoded,
        ))
    }

    pub(super) fn validate(
        self,
        principal: &str,
        manifests: &[Manifest],
        raw: Vec<u8>,
        entries: &mut Vec<p::Update>,
    ) -> Result<Checked, TinkleError> {
        let bytes = if self.cancel {
            // Split even a rejected receipt: independently framed withdrawals still apply.
            let receipt =
                mutation_response::action_receipt(m::CANCEL_SCHEDULED_MESSAGES, &raw, entries);
            let owner = principal
                .strip_prefix("user:")
                .and_then(|s| s.parse().ok())
                .ok_or_else(closed)?;
            entries.retain(|entry| {
                crate::response_updates::valid_action_sibling(owner, entry)
                    && match &entry.change {
                        Some(Change::MessagesRemoved(v)) => {
                            crate::services::validate_target(v.target.as_ref()).is_ok()
                                && crate::response_updates::valid_removals(v)
                        }
                        Some(
                            Change::MessageAccepted(_)
                            | Change::MessageAdded(_)
                            | Change::MessageEdited(_)
                            | Change::PollChanged(_)
                            | Change::MessageReactionsChanged(_),
                        ) => false,
                        _ => true,
                    }
            });
            receipt?
        } else {
            raw
        };
        let jobs = descriptors(
            &bytes,
            if self.cancel {
                1000
            } else {
                self.selectors.len()
            },
        )?;
        let mut ids = HashSet::new();
        let mut keys = HashSet::new();
        let mut positions = HashSet::new();
        let mut albums = HashMap::new();
        let mut bodies = vec![];
        let mut order = self.selectors.iter();
        for job in &jobs {
            if job.target != Some(self.target)
                || job.message_id <= 0
                || job.idempotency_key == 0
                || !ids.insert(job.message_id)
                || !keys.insert(job.idempotency_key)
                || !(1..=5).contains(&job.state)
                || !job.scheduled_at.is_some_and(|t| {
                    (1..=253_402_300_799).contains(&t.seconds)
                        && (0..1_000_000_000).contains(&t.nanos)
                })
            {
                return Err(invalid());
            }
            if let Some(album) = job.album_id {
                use p::ScheduleState::{Canceled, Delivered, Failed};
                // The group owns both the due time and the terminal decision.
                // Members need not be adjacent in an ordered selector lookup.
                let (count, due, terminal) =
                    albums.entry(album).or_insert((0, job.scheduled_at, None));
                *count += 1;
                if album <= 0 || *count > 10 || *due != job.scheduled_at {
                    return Err(invalid());
                }
                if matches!(job.state(), Canceled | Delivered | Failed)
                    && terminal
                        .replace(job.state)
                        .is_some_and(|old| old != job.state)
                {
                    return Err(invalid());
                }
            }
            if self.cancel {
                if job.state != p::ScheduleState::Canceled as i32 || job.message.is_some() {
                    return Err(invalid());
                }
            } else {
                let selected = if self.by_key {
                    job.idempotency_key
                } else {
                    job.message_id
                };
                // A subsequence, not a set: omissions do not authorize extra album members.
                if !order.any(|&n| n == selected) {
                    return Err(invalid());
                }
                if let Some(body) = &job.message {
                    snapshot(principal, job, body)?;
                    if body.accept_seq.is_some_and(|seq| !positions.insert(seq)) {
                        return Err(invalid());
                    }
                    bodies.push((
                        body.message_id,
                        body.accept_seq.unwrap_or(0),
                        body.body_revision,
                    ));
                }
            }
        }
        if self.cancel {
            self.groups(&jobs)?;
        }
        for manifest in manifests {
            manifest.check(&jobs, self.cancel)?;
        }
        // No job, body or sibling on these routes authorizes a history write.
        Ok(Checked {
            bytes,
            positives: vec![],
            bodies,
        })
    }

    /// Group position comes from the earliest selected member, not the first
    /// returned member. IDs are opaque and need not increase in manifest order.
    fn groups(&self, jobs: &[p::ScheduledMessage]) -> Result<(), TinkleError> {
        let mut seen = HashSet::new();
        let mut next = 0;
        for group in jobs.chunk_by(|a, b| a.album_id.is_some() && a.album_id == b.album_id) {
            if let Some(album) = group[0].album_id {
                if !seen.insert(album) || group.len() < 2 {
                    return Err(invalid());
                }
            }
            let first = self
                .selectors
                .iter()
                .position(|&id| group.iter().any(|job| job.message_id == id))
                .ok_or_else(invalid)?;
            if first < next {
                return Err(invalid());
            }
            next = first + 1;
        }
        Ok(())
    }
}

/// Check count before allocating repeated descriptors. Large lookup replies
/// can contain several independently bounded current snapshots.
fn descriptors(mut bytes: &[u8], limit: usize) -> Result<Vec<p::ScheduledMessage>, TinkleError> {
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(invalid());
    }
    let mut jobs = vec![];
    while !bytes.is_empty() {
        if jobs.len() == limit
            || decode_key(&mut bytes).map_err(|_| invalid())? != (1, WireType::LengthDelimited)
        {
            return Err(invalid());
        }
        let size = usize::try_from(decode_varint(&mut bytes).map_err(|_| invalid())?)
            .map_err(|_| invalid())?;
        let (raw, rest) = bytes.split_at_checked(size).ok_or_else(invalid)?;
        mutation_response::exact_fields(".tinkle.v1.ScheduledMessage", raw)?;
        jobs.push(p::ScheduledMessage::decode(raw).map_err(|_| invalid())?);
        bytes = rest;
    }
    Ok(jobs)
}

fn snapshot(
    principal: &str,
    job: &p::ScheduledMessage,
    body: &p::Message,
) -> Result<(), TinkleError> {
    use p::{MessageScheduledState as Body, ScheduleState as Job};
    let state = matches!(
        (job.state(), body.scheduled_state(), body.accept_seq),
        (Job::Pending, Body::Pending, None) | (Job::Delivered, Body::Sent, Some(1..))
    );
    if !state
        || body.target != job.target
        || body.message_id != job.message_id
        || body.album_id != job.album_id
        || body.from_id <= 0
        || principal != format!("user:{}", body.from_id)
        || body.schedule_date.map(i64::from) != job.scheduled_at.map(|t| t.seconds)
        || body.body_revision.is_some_and(|r| r <= 0)
        || body.ttl_period < 0
        || body.call_summary.is_some()
        || !crate::chats::engagement::valid_engagement(body)
        || tinkle_sdk_schema::representations::validate_message_representations(body).is_err()
    {
        return Err(invalid());
    }
    Ok(())
}

/// Use local evidence only to reject substitutions. Never add selectors, use
/// an old snapshot as a result, or change the retained operation on omission.
pub(super) struct Manifest {
    keys: Vec<i64>,
    identities: Vec<(i64, Option<i64>)>,
    album: Option<i64>,
    delivered: bool,
}

impl Manifest {
    fn check(&self, jobs: &[p::ScheduledMessage], cancel: bool) -> Result<(), TinkleError> {
        let mut group = None;
        // Get returns selector order. Compare disclosed positions in frozen
        // album order instead, including nonadjacent selected members.
        let mut positions = vec![None; self.keys.len()];
        for (index, job) in jobs.iter().enumerate() {
            let key = self.keys.iter().position(|&k| k == job.idempotency_key);
            let id = self
                .identities
                .iter()
                .position(|&(n, _)| n == job.message_id);
            if key.is_none()
                && id.is_none()
                && !(self.album.is_some() && self.album == job.album_id)
            {
                continue;
            }
            let slot = key.ok_or_else(invalid)?;
            if (!self.identities.is_empty() && (id != key || self.album != job.album_id))
                || (self.delivered && job.state != p::ScheduleState::Delivered as i32)
                || (self.keys.len() > 1) != job.album_id.is_some()
            {
                return Err(invalid());
            }
            if let Some(seq) = job.message.as_ref().and_then(|body| body.accept_seq) {
                if matches!(self.identities.get(slot), Some((_, Some(old))) if *old != seq) {
                    return Err(invalid());
                }
                positions[slot] = Some(seq);
            }
            if let Some(album) = job.album_id {
                if group.replace(album).is_some_and(|old| old != album) {
                    return Err(invalid());
                }
                if cancel {
                    let start = index.checked_sub(slot).ok_or_else(invalid)?;
                    let members = jobs
                        .get(start..start + self.keys.len())
                        .ok_or_else(invalid)?;
                    if !members
                        .iter()
                        .zip(&self.keys)
                        .all(|(m, &k)| m.album_id == Some(album) && m.idempotency_key == k)
                        || jobs.iter().filter(|m| m.album_id == Some(album)).count()
                            != self.keys.len()
                    {
                        return Err(invalid());
                    }
                }
            }
        }
        if !positions.into_iter().flatten().is_sorted() {
            return Err(invalid());
        }
        Ok(())
    }
}

pub(super) async fn retained(
    caller: &Client,
    principal: &str,
    target: p::Target,
    fence: &MessageCacheFence,
) -> Result<Vec<Manifest>, TinkleError> {
    use OutgoingState as S;
    let db = caller.sqlite_storage().ok_or_else(closed)?;
    let source = caller.cloud_namespace.clone();
    let principal = principal.to_owned();
    let target = crate::client::target_key_of(&target)?;
    let cache = fence.incarnation();
    let generation = fence.generation();
    crate::cache_read::read_db(move || {
        let mut manifests = vec![];
        for row in db.list_outgoing(&principal, &source)? {
            if row.target_key != target
                || !matches!(
                    row.state,
                    S::AcceptedPending | S::Accepted | S::Dispatching | S::Unconfirmed
                )
                || !matches!(
                    row.method.as_str(),
                    m::SEND_MESSAGE | m::SEND_MEDIA | m::SEND_ALBUM
                )
            {
                continue;
            }
            let job = db
                .outgoing(&principal, &source, &row.job_id)?
                .ok_or(IntentConflict)?;
            if job.cache_incarnation != cache
                || job.revision != row.revision
                || job.target_key != target
            {
                return Err(IntentConflict);
            }
            let keys = match receipt::original(&job).map_err(|_| IntentConflict)? {
                OutgoingRequest::Text(r) if r.schedule_date.is_some() => vec![r.idempotency_key],
                OutgoingRequest::Media(r) if r.schedule_date.is_some() => vec![r.idempotency_key],
                OutgoingRequest::Album(r) if r.schedule_date.is_some() => {
                    r.items.iter().map(|item| item.idempotency_key).collect()
                }
                _ => continue,
            };
            let bodies = if matches!(row.state, S::AcceptedPending | S::Accepted) {
                accepted_messages(&job, &job.response)
                    .map_err(|_| IntentConflict)?
                    .0
            } else {
                vec![]
            };
            receipt::check_sender(&principal, &bodies).map_err(|_| IntentConflict)?;
            manifests.push(Manifest {
                keys,
                identities: bodies
                    .iter()
                    .map(|b| (b.message_id, b.accept_seq))
                    .collect(),
                album: bodies.first().and_then(|b| b.album_id),
                // Authored text also records AcceptedWithheld as Accepted.
                // Its empty submission receipt proves no delivery state.
                delivered: row.state == S::Accepted
                    && (!bodies.is_empty()
                        || tinkle_sdk_storage::authored_send_lane(&job.job_id) != Some("schedule")),
            });
        }
        let current = db.capture_message_scope(&principal, &target)?;
        if current.incarnation() != cache || current.generation() != generation {
            return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
        }
        Ok(manifests)
    })
    .await
}
