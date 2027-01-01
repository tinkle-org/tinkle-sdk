//! Exact owner reads. Keep lifecycle evidence separate from current message visibility.
use super::*;
use crate::sending::schedules::evidence::{Lifecycle, Observation, SCHEDULE_V1};
use tinkle_sdk_schema::methods::messagesservice::GET_SCHEDULED_MESSAGES;

#[derive(Default)]
pub(super) struct Selectors {
    ids: Vec<i64>,
    refresh_known: bool,
    keys: Vec<i64>,
    retained: BTreeMap<i64, Member>,
    pub(super) originals: Originals,
    groups: BTreeMap<i64, i64>,
    manifests: Vec<Manifest>,
}

struct Manifest {
    job: OutgoingJob,
    keys: Vec<i64>,
    prior: Option<Vec<u8>>,
}

struct Member {
    group: Option<i64>,
    slot: usize,
    delivered: bool,
    position: Option<i64>,
    observation: Option<Observation>,
}

/// An album can span ID and key batches. Only disclosed positions participate
/// in the order check; selector order need not be manifest order.
struct Album {
    group: Option<i64>,
    due: prost_types::Timestamp,
    terminal: Option<i32>,
    members: HashSet<i64>,
    positions: BTreeMap<usize, i64>,
}

impl Selectors {
    pub(super) fn requested(&self) -> bool {
        self.refresh_known || !self.ids.is_empty()
    }

    pub(super) fn reserve(&self, scope: &Scope, guard: &mut Guard) -> Result<(), TinkleError> {
        for manifest in &self.manifests {
            guard
                .flights
                .push(scope.flight(&manifest.job.job_id).map_err(|_| invalid())?);
        }
        Ok(())
    }

    pub(super) fn calls(&self) -> usize {
        self.ids.len().div_ceil(100) + self.keys.len().div_ceil(100)
    }

    pub(super) fn add(&mut self, ids: Vec<i64>) -> Result<(), TinkleError> {
        let mut distinct = HashSet::new();
        if ids.len() > 100 || ids.iter().any(|&id| id <= 0 || !distinct.insert(id)) {
            return Err(invalid());
        }
        self.refresh_known |= ids.is_empty();
        for id in ids {
            if !self.ids.contains(&id) {
                self.ids.push(id);
            }
        }
        Ok(())
    }

    pub(super) fn retain(
        &mut self,
        mut job: OutgoingJob,
        keys: &[i64],
        prior: Option<Vec<u8>>,
        user: &str,
    ) -> Result<(), StorageError> {
        let mut known = BTreeMap::new();
        if let Some(bytes) = &prior {
            if bytes.len() > 16384 {
                return Err(IntentConflict);
            }
            let evidence =
                Lifecycle::decode(bytes.strip_prefix(SCHEDULE_V1).ok_or(IntentConflict)?)
                    .map_err(|_| IntentConflict)?;
            if evidence.rows.is_empty() || evidence.rows.len() > keys.len() {
                return Err(IntentConflict);
            }
            for row in evidence.rows {
                if !keys.contains(&row.key)
                    || row.id <= 0
                    || !(1..=5).contains(&row.state)
                    || !row.due.is_some_and(valid_due)
                    || row.album.is_some() != (keys.len() > 1)
                    || row.album.is_some_and(|a| a <= 0)
                    || row.position.is_some_and(|seq| seq <= 0 || row.state != 3)
                    || known.insert(row.key, row).is_some()
                {
                    return Err(IntentConflict);
                }
            }
        }
        let bytes = job.response.as_slice();
        let bodies: Vec<_> = match job.method.as_str() {
            SEND_MESSAGE => p::SendMessageResponse::decode(bytes)
                .map_err(|_| IntentConflict)?
                .message
                .into_iter()
                .collect(),
            SEND_MEDIA => p::SendMediaResponse::decode(bytes)
                .map_err(|_| IntentConflict)?
                .message
                .into_iter()
                .collect(),
            SEND_ALBUM => {
                p::SendAlbumResponse::decode(bytes)
                    .map_err(|_| IntentConflict)?
                    .messages
            }
            _ => return Err(IntentConflict),
        };
        if !bodies.is_empty() && bodies.len() != keys.len()
            || job.state == S::AcceptedPending && bodies.is_empty()
        {
            return Err(IntentConflict);
        }
        let group = (keys.len() > 1).then_some(keys[0]);
        for (i, &k) in keys.iter().enumerate() {
            let body = bodies.get(i);
            let observation = known.remove(&k);
            if let Some(m) = body {
                if key(m.target).map_err(|_| IntentConflict)? != job.target_key
                    || m.message_id <= 0
                    || !matches!(
                        (job.state, m.scheduled_state(), m.accept_seq),
                        (S::AcceptedPending, p::MessageScheduledState::Pending, None)
                            | (S::Accepted, p::MessageScheduledState::Sent, Some(1..))
                    )
                    || (!(m.from_id == 0 && job.state == S::AcceptedPending)
                        && user != format!("user:{}", m.from_id))
                    || observation.as_ref().is_some_and(|o| {
                        o.id != m.message_id
                            || o.album != m.album_id
                            || o.position.zip(m.accept_seq).is_some_and(|(a, b)| a != b)
                    })
                    || group.is_some() != m.album_id.is_some()
                {
                    return Err(IntentConflict);
                }
            }
            let album = observation
                .as_ref()
                .and_then(|o| o.album)
                .or_else(|| body.and_then(|m| m.album_id));
            if let (Some(first), Some(album)) = (group, album) {
                if album <= 0 || self.groups.insert(first, album).is_some_and(|a| a != album) {
                    return Err(IntentConflict);
                }
            }
            let id = body
                .map(|m| m.message_id)
                .or_else(|| observation.as_ref().map(|o| o.id));
            if let Some(id) = id {
                self.originals.record(k, id).map_err(|_| IntentConflict)?;
            }
            if self.refresh_known && !id.is_some_and(|id| self.ids.contains(&id)) {
                self.keys.push(k);
            }
            self.retained.insert(
                k,
                Member {
                    group,
                    slot: i,
                    delivered: job.state == S::Accepted
                        && (body.is_some()
                            || tinkle_sdk_storage::authored_send_lane(&job.job_id)
                                != Some("schedule")),
                    position: body
                        .and_then(|m| m.accept_seq)
                        .or_else(|| observation.as_ref().and_then(|o| o.position)),
                    observation,
                },
            );
        }
        // observe_sender already fingerprinted both; SQLite rechecks the
        // complete bytes under the page lock before any lifecycle change.
        job.payload = Vec::new();
        job.response = Vec::new();
        self.manifests.push(Manifest {
            job,
            keys: keys.to_vec(),
            prior,
        });
        Ok(())
    }

    pub(super) async fn read(
        mut self,
        client: &Client,
        owner: i64,
        target: &str,
        remaining: &mut usize,
        page: &mut Acceptances,
        guard: &Guard,
    ) -> Result<(), TinkleError> {
        let target = Some(parse_target_key(target)?);
        let mut originals = self.originals;
        let mut groups = self.groups;
        let mut albums = BTreeMap::new();
        let mut positions = BTreeMap::new();
        for (&k, member) in &self.retained {
            if let Some(seq) = member.position {
                if positions
                    .insert(seq, *originals.by_key.get(&k).ok_or_else(invalid)?)
                    .is_some()
                {
                    return Err(invalid());
                }
            }
        }
        let mut refreshed = HashSet::new();
        for (by_key, selectors) in [(false, &self.ids), (true, &self.keys)] {
            for batch in selectors.chunks(100) {
                client.check_owner_read(Some(owner))?;
                let mut request = p::GetScheduledMessagesRequest {
                    target,
                    ..Default::default()
                };
                if by_key {
                    request.idempotency_keys = batch.to_vec();
                } else {
                    request.message_ids = batch.to_vec();
                }
                let bytes = client.update_rpc(GET_SCHEDULED_MESSAGES, &request).await?;
                if !guard.current() {
                    return Err(invalid());
                }
                *remaining = remaining.checked_sub(bytes.len()).ok_or_else(invalid)?;
                let mut wire = bytes.as_slice();
                let mut order = batch.iter();
                while !wire.is_empty() {
                    let (tag, raw) = field(&mut wire)?;
                    if tag != 1 || order.len() == 0 {
                        return Err(invalid());
                    }
                    exact_fields(".tinkle.v1.ScheduledMessage", raw)?;
                    let job = p::ScheduledMessage::decode(raw).map_err(|_| invalid())?;
                    let (id, k) = (job.message_id, job.idempotency_key);
                    let selector = if by_key { k } else { id };
                    if !order.any(|&n| n == selector)
                        || id <= 0
                        || k == 0
                        || job.target != target
                        || job.album_id.is_some_and(|a| a <= 0)
                        || !job.scheduled_at.is_some_and(valid_due)
                        || !(1..=5).contains(&job.state)
                    {
                        return Err(invalid());
                    }
                    originals.record(k, id)?;
                    let seq = job.message.as_ref().and_then(|m| m.accept_seq);
                    if let Some(member) = self.retained.get_mut(&k) {
                        if member.observation.as_ref().is_some_and(|old| {
                            old.state >= 3
                                && (job.state != old.state || job.scheduled_at != old.due)
                                || old.state == 2 && job.state == 1
                        }) {
                            return Err(invalid());
                        }
                        refreshed.insert(k);
                        member.observation = Some(Observation {
                            key: k,
                            id,
                            album: job.album_id,
                            state: job.state,
                            due: job.scheduled_at,
                            position: seq.or(member.position),
                        });
                    }
                    let member = self.retained.get(&k);
                    if let Some(member) = member {
                        if member.delivered && job.state != p::ScheduleState::Delivered as i32 {
                            return Err(invalid());
                        }
                        match (member.group, job.album_id) {
                            (None, None) => (),
                            (Some(first), Some(album)) => {
                                if groups.insert(first, album).is_some_and(|a| a != album) {
                                    return Err(invalid());
                                }
                            }
                            _ => return Err(invalid()),
                        }
                    }
                    if let Some(m) = &job.message {
                        let valid_state = match job.state {
                            1 => {
                                m.accept_seq.is_none()
                                    && m.scheduled_state == p::MessageScheduledState::Pending as i32
                            }
                            3 => {
                                matches!(m.accept_seq, Some(1..))
                                    && m.scheduled_state == p::MessageScheduledState::Sent as i32
                            }
                            _ => false,
                        };
                        if !valid_state
                            || m.target != target
                            || m.message_id != id
                            || m.album_id != job.album_id
                            || m.from_id != owner
                            || m.schedule_date.map(i64::from) != job.scheduled_at.map(|t| t.seconds)
                            || m.body_revision.is_some_and(|r| r <= 0)
                            || m.ttl_period < 0
                            || m.call_summary.is_some()
                            || !crate::chats::engagement::valid_engagement(m)
                            || tinkle_sdk_schema::representations::validate_message_representations(
                                m,
                            )
                            .is_err()
                        {
                            return Err(invalid());
                        }
                    }
                    if let Some(seq) = seq {
                        if positions.insert(seq, id).is_some_and(|old| old != id)
                            || member
                                .and_then(|m| m.position)
                                .is_some_and(|old| old != seq)
                        {
                            return Err(invalid());
                        }
                        if let Some(member) = self.retained.get_mut(&k) {
                            member.position = Some(seq);
                        }
                    }
                    if let Some(album) = job.album_id {
                        let member = self.retained.get(&k);
                        let group = member.and_then(|m| m.group);
                        let due = job.scheduled_at.ok_or_else(invalid)?;
                        let entry = albums.entry(album).or_insert_with(|| Album {
                            group,
                            due,
                            terminal: None,
                            members: HashSet::new(),
                            positions: BTreeMap::new(),
                        });
                        entry.members.insert(k);
                        if entry.group != group
                            || entry.due != due
                            || entry.members.len() > 10
                            || (job.state >= 3
                                && entry
                                    .terminal
                                    .replace(job.state)
                                    .is_some_and(|old| old != job.state))
                        {
                            return Err(invalid());
                        }
                        if let (Some(member), Some(seq)) = (member, seq) {
                            if entry
                                .positions
                                .insert(member.slot, seq)
                                .is_some_and(|old| old != seq)
                            {
                                return Err(invalid());
                            }
                        }
                    }
                }
            }
        }
        for (album, entry) in albums {
            if !entry.positions.values().is_sorted()
                || groups
                    .iter()
                    .any(|(&first, &id)| id == album && Some(first) != entry.group)
            {
                return Err(invalid());
            }
        }
        for Manifest { job, keys, prior } in self.manifests {
            let mut rows = Vec::new();
            let mut terminal = None;
            let mut last = None;
            for &k in &keys {
                let member = self.retained.get(&k).ok_or_else(invalid)?;
                let requested = self.refresh_known
                    || originals
                        .by_key
                        .get(&k)
                        .is_some_and(|id| self.ids.contains(id));
                if requested
                    && !refreshed.contains(&k)
                    && !member.delivered
                    && member.observation.as_ref().is_none_or(|o| o.state < 3)
                {
                    // Omission (including expiry) cannot settle an outstanding job.
                    return Err(invalid());
                }
                if let Some(seq) = member.position {
                    if last.replace(seq).is_some_and(|old| old >= seq) {
                        return Err(invalid());
                    }
                }
                if let Some(row) = &member.observation {
                    if row.state >= 3
                        && terminal
                            .replace((row.state, row.due))
                            .is_some_and(|old| old != (row.state, row.due))
                    {
                        return Err(invalid());
                    }
                    rows.push(row.clone());
                }
            }
            if !keys.iter().any(|k| refreshed.contains(k)) {
                continue;
            }
            let delivered = rows.len() == keys.len()
                && rows
                    .iter()
                    .all(|o| o.state == p::ScheduleState::Delivered as i32);
            let state = if tinkle_sdk_storage::authored_send_lane(&job.job_id) == Some("schedule") {
                // A matching descriptor confirms submission, not history. Keep any
                // original pending body; the separate observation owns the lifecycle.
                let [row] = rows.as_slice() else {
                    return Err(invalid());
                };
                if job.method != SEND_MESSAGE || row.album.is_some() {
                    return Err(invalid());
                }
                crate::sending::schedules::seconds(row.due.ok_or_else(invalid)?)
                    .map_err(|_| invalid())?;
                match job.state {
                    S::Dispatching | S::Unconfirmed | S::Transient => S::Accepted,
                    _ => job.state,
                }
            } else if delivered {
                S::Accepted
            } else {
                job.state
            };
            let mut evidence = SCHEDULE_V1.to_vec();
            Lifecycle { rows }
                .encode(&mut evidence)
                .map_err(|_| invalid())?;
            if state != job.state || prior.as_ref() != Some(&evidence) {
                page.stage_send(job, state, vec![], evidence)
                    .map_err(|_| invalid())?;
            }
        }
        Ok(())
    }
}

fn valid_due(t: prost_types::Timestamp) -> bool {
    (1..=253_402_300_799).contains(&t.seconds) && (0..1_000_000_000).contains(&t.nanos)
}
