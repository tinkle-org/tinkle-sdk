//! Read original sender operations before advancing the recipient position.
use super::*;
use crate::sending::{
    actions::{send_evidence, Status},
    Flight, Scope,
};
use crate::service_catalog::mutation_response::exact_fields;
use sha2::{Digest, Sha256};
use tinkle_sdk_schema::methods::messagesservice::{GET_SEND_STATUS, SEND_ALBUM};
use tinkle_sdk_storage::{attachment_outbox::SELECTOR_ONLY, OutgoingState as S};

#[path = "schedules.rs"]
mod schedules;

#[derive(Default)]
pub(in crate::client::cloud::updates) struct Requests {
    statuses: BTreeMap<String, BTreeMap<i64, u64>>,
    targets: BTreeMap<String, schedules::Selectors>,
}

/// Private, target-local bijection. Remembering a slot is not a disclosure.
#[derive(Default)]
struct Originals {
    by_key: BTreeMap<i64, i64>,
    by_id: BTreeMap<i64, i64>,
}

impl Originals {
    fn status(&mut self, status: &p::SendStatus) -> Result<(), TinkleError> {
        for item in &status.accepted {
            if let Some(id) = item.message_id {
                self.record(item.idempotency_key, id)?;
            }
        }
        Ok(())
    }

    fn record(&mut self, key: i64, id: i64) -> Result<(), TinkleError> {
        if key == 0
            || id <= 0
            || self.by_key.insert(key, id).is_some_and(|old| old != id)
            || self.by_id.insert(id, key).is_some_and(|old| old != key)
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Default)]
pub(in crate::client::cloud::updates) struct Guard {
    flights: Vec<Flight>,
    hints: Option<(Arc<SyncManager>, u64)>,
}

impl Guard {
    pub(in crate::client::cloud::updates) fn current(&self) -> bool {
        self.hints
            .as_ref()
            .is_none_or(|(mgr, before)| mgr.action_hint_revision() == *before)
    }
}

struct Lookup {
    job: OutgoingJob,
    keys: Vec<i64>,
    minimum: u64,
    known: Option<Vec<u8>>,
}

fn fingerprint(request: &[u8], response: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(request.len().to_be_bytes());
    hash.update(request);
    hash.update(response);
    hash.finalize().into()
}

impl Requests {
    pub(super) async fn sender_prefix(client: &Client, owner: i64) -> Result<String, TinkleError> {
        let current = client.trust_source.read().await;
        let TrustSource::Returning { trust, enrollment } = &*current else {
            return Err(invalid());
        };
        if client.cloud_namespace != trust.outbox_namespace()
            || enrollment.active_user_id != Some(owner)
        {
            return Err(invalid());
        }
        let (handle, epoch) = enrollment.binding();
        let mut hash = Sha256::new();
        hash.update(handle);
        hash.update(epoch.to_be_bytes());
        Ok(format!("{:x}:", hash.finalize()))
    }

    pub(in crate::client::cloud::updates) fn status(
        &mut self,
        hint: p::SendStatusChanged,
    ) -> Result<(), TinkleError> {
        if hint.idempotency_key == 0 || hint.revision == 0 {
            return Err(invalid());
        }
        let revision = self
            .statuses
            .entry(key(hint.target)?)
            .or_default()
            .entry(hint.idempotency_key)
            .or_default();
        *revision = (*revision).max(hint.revision);
        Ok(())
    }

    pub(in crate::client::cloud::updates) fn schedule(
        &mut self,
        hint: p::ScheduledMessagesChanged,
    ) -> Result<(), TinkleError> {
        self.targets
            .entry(key(hint.target)?)
            .or_default()
            .add(hint.message_ids)
    }

    pub(in crate::client::cloud::updates) async fn reconcile(
        mut self,
        client: &Client,
        pass: &Pass,
        pos: Position,
        applied: &mut Applied,
    ) -> Result<(Position, Guard), TinkleError> {
        let mut guard = Guard::default();
        if self.statuses.is_empty() && self.targets.is_empty() && applied.accepted.is_none() {
            return Ok((pos, guard));
        }
        let owner = client.check_owner_read(None)?;
        if pass.principal != format!("user:{owner}")
            || client
                .call_generation
                .as_ref()
                .and_then(|g| g.account_incarnation.get())
                .is_some_and(|&cache| cache != pass.incarnation)
        {
            return Err(invalid());
        }
        let source = client.cloud_namespace.clone();
        let prefix = Self::sender_prefix(client, owner).await?;
        let deployment = client.recipient_deployment().await?;
        let mut page = applied
            .accepted
            .take()
            .unwrap_or_else(|| Acceptances::new(source.clone(), receipt));
        let original = pass.clone();
        let (pos, mut page, actions, mut targets) = client
            .cloud_db(move |db| {
                pos.check_sender_scope(db, &original, &deployment)?;
                let actions = self.select(
                    db,
                    &original.principal,
                    original.incarnation,
                    &source,
                    &prefix,
                    &mut page,
                )?;
                pos.check_sender_scope(db, &original, &deployment)?;
                Ok((pos, page, actions, self.targets))
            })
            .await?;
        // Bound the combined turn before issuing any sender reads.
        let calls = actions.len()
            + targets
                .values()
                .map(schedules::Selectors::calls)
                .sum::<usize>();
        if calls > 2 * LIMIT as usize {
            return Err(invalid());
        }
        let mut remaining = 2 * 1024 * 1024;
        if !actions.is_empty() || targets.values().any(schedules::Selectors::requested) {
            let scope = Scope::capture(client).await.map_err(|_| invalid())?;
            if scope.cache_incarnation() != pass.incarnation {
                return Err(invalid());
            }
            let manager = client.live_mgr().await?;
            guard.hints = Some((manager.clone(), manager.action_hint_revision()));
            for selectors in targets.values().filter(|s| s.requested()) {
                selectors.reserve(&scope, &mut guard)?;
            }
            for action in actions {
                client.check_owner_read(Some(owner))?;
                guard
                    .flights
                    .push(scope.flight(&action.job.job_id).map_err(|_| invalid())?);
                let query = p::GetSendStatusRequest {
                    target: Some(parse_target_key(&action.job.target_key)?),
                    idempotency_key: action.keys[0],
                };
                let wire = client.update_rpc(GET_SEND_STATUS, &query).await?;
                if !guard.current() || wire.len() > remaining {
                    return Err(invalid());
                }
                remaining -= wire.len();
                let target = targets.entry(action.job.target_key.clone()).or_default();
                action.apply(&mut page, &mut target.originals, &wire)?;
            }
        }
        for (target, selectors) in targets.into_iter().filter(|(_, s)| s.requested()) {
            selectors
                .read(client, owner, &target, &mut remaining, &mut page, &guard)
                .await?;
        }
        client.check_owner_read(Some(owner))?;
        applied.accepted = Some(page);
        Ok((pos, guard))
    }

    /// Check live receipts for collisions without authorizing status lookups or
    /// schedule progress. Storage matches submitted immediate sends (including
    /// Dispatching) from the page identities under the settlement write lock.
    pub(super) fn check_receipts(
        db: &Storage,
        user: &str,
        incarnation: u64,
        source: &str,
        prefix: &str,
        page: &mut Acceptances,
    ) -> Result<(), StorageError> {
        Self::default().select(db, user, incarnation, source, prefix, page)?;
        Ok(())
    }

    fn select(
        &mut self,
        db: &Storage,
        user: &str,
        incarnation: u64,
        source: &str,
        prefix: &str,
        page: &mut Acceptances,
    ) -> Result<Vec<Lookup>, StorageError> {
        let mut selected = Vec::new();
        let mut claimed = HashSet::new();
        for row in db.list_outgoing(user, source)? {
            let target = &row.target_key;
            let accepted = page.identities().get(target);
            let revisions = self.statuses.get_mut(target);
            if (accepted.is_none() && revisions.is_none() && !self.targets.contains_key(target))
                || !matches!(
                    row.method.as_str(),
                    SEND_MESSAGE | SEND_MEDIA | SEND_ALBUM | SELECTOR_ONLY
                )
                || matches!(row.state, S::Prepared | S::Rejected | S::ActionPrepared)
            {
                continue;
            }
            let job = db
                .outgoing(user, source, &row.job_id)?
                .ok_or(IntentConflict)?;
            if job.cache_incarnation != incarnation
                || job.revision != row.revision
                || job.target_key != *target
                || job.method != row.method
                || job.state != row.state
                || job.payload.len() > 262144
                || job.response.len() > 4194304
            {
                return Err(IntentConflict);
            }
            if job.state == S::ActionCanceled && job.response.is_empty() {
                continue;
            }
            let (keys, scheduled, file) =
                original_keys(&job, db, user, prefix).map_err(|_| IntentConflict)?;
            if keys.iter().any(|k| !claimed.insert((target.clone(), *k))) {
                return Err(IntentConflict);
            }
            if scheduled {
                if keys
                    .iter()
                    .any(|k| accepted.is_some_and(|ids| ids.contains_key(k)))
                {
                    // A scheduled submission has no immediate acceptance receipt.
                    return Err(IntentConflict);
                }
                let selectors = self.targets.entry(target.clone()).or_default();
                let prior = db.outgoing_action_evidence(user, source, &job.job_id)?;
                if selectors.requested() || !job.response.is_empty() || prior.is_some() {
                    page.observe_sender(&job, fingerprint)?;
                    selectors.retain(job, &keys, prior, user)?;
                }
                continue;
            }
            // The hint must name the first item. A disclosed acceptance, on the
            // other hand, may identify any member of the frozen request.
            let minimum = revisions
                .and_then(|m| m.remove(&keys[0]))
                .unwrap_or_default();
            let disclosed = keys
                .iter()
                .any(|k| accepted.is_some_and(|ids| ids.contains_key(k)));
            let query = minimum != 0 || file && disclosed;
            if !query && !matches!(job.state, S::Accepted | S::ActionSucceeded) {
                continue;
            }
            if query && selected.len() >= LIMIT as usize || file && job.response.len() > 16384 {
                return Err(IntentConflict);
            }
            let known = db.outgoing_action_evidence(user, source, &job.job_id)?;
            if known.as_ref().is_some_and(|bytes| bytes.len() > 16384) {
                return Err(IntentConflict);
            }
            let lookup = Lookup {
                job,
                keys,
                minimum,
                known,
            };
            if lookup.job.state == S::Accepted {
                page.observe_confirmed(&lookup.job, fingerprint, lookup.known.as_deref())?;
            }
            if query {
                selected.push(lookup);
            } else {
                // Retained receipts constrain later pages without another RPC.
                let ids = &mut self.targets.entry(target.clone()).or_default().originals;
                lookup.prior(ids).map_err(|_| IntentConflict)?;
                if file {
                    page.observe_sender(&lookup.job, fingerprint)?;
                    let old = lookup.action_response().map_err(|_| IntentConflict)?;
                    ids.status(&old).map_err(|_| IntentConflict)?;
                }
            }
        }
        // Without a retained operation there is no manifest to validate against.
        if self.statuses.values().any(|keys| !keys.is_empty()) {
            return Err(IntentConflict);
        }
        for (target, ids) in page.identities() {
            let originals = &mut self.targets.entry(target.clone()).or_default().originals;
            for (&key, &id) in ids {
                originals.record(key, id).map_err(|_| IntentConflict)?;
            }
        }
        Ok(selected)
    }
}

fn original_keys(
    job: &OutgoingJob,
    db: &Storage,
    user: &str,
    prefix: &str,
) -> Result<(Vec<i64>, bool, bool), TinkleError> {
    use p::media_source::Media;
    let bytes = job.payload.as_slice();
    let (target, date, keys, file) = match job.method.as_str() {
        SEND_MESSAGE => {
            let r = p::SendMessageRequest::decode(bytes).map_err(|_| invalid())?;
            crate::services::validate_send(&r)?;
            if r.encode_to_vec() != bytes {
                return Err(invalid());
            }
            (r.target, r.schedule_date, vec![r.idempotency_key], false)
        }
        SEND_MEDIA => {
            let r = p::SendMediaRequest::decode(bytes).map_err(|_| invalid())?;
            crate::services::validate_send_media(&r)?;
            if r.encode_to_vec() != bytes {
                return Err(invalid());
            }
            let file = !matches!(
                r.media.and_then(|m| m.media),
                Some(Media::Geo(_) | Media::Contact(_) | Media::Poll(_))
            );
            (r.target, r.schedule_date, vec![r.idempotency_key], file)
        }
        SEND_ALBUM => {
            let r = p::SendAlbumRequest::decode(bytes).map_err(|_| invalid())?;
            if !(2..=10).contains(&r.items.len()) || r.encode_to_vec() != bytes {
                return Err(invalid());
            }
            crate::services::validate_draft_clear(
                r.clear_draft,
                r.clear_draft_dialog_id,
                r.clear_draft_revision,
            )?;
            let mut keys = Vec::new();
            for item in r.items {
                if !matches!(
                    item.media.as_ref().and_then(|m| m.media.as_ref()),
                    Some(Media::Photo(_) | Media::Document(_) | Media::Video(_))
                ) {
                    return Err(invalid());
                }
                crate::services::validate_send_media(&p::SendMediaRequest {
                    target: r.target,
                    idempotency_key: item.idempotency_key,
                    media: item.media,
                    message: Some(item.message),
                    entities: item.entities,
                    reply_to: r.reply_to.clone(),
                    schedule_date: r.schedule_date,
                    ..Default::default()
                })?;
                keys.push(item.idempotency_key);
            }
            (r.target, r.schedule_date, keys, true)
        }
        SELECTOR_ONLY if bytes.is_empty() => {
            let mut imported = None;
            for lane in ["media", "sticker"] {
                let pointer = db
                    .attachment_pointer(
                        user,
                        &job.source,
                        &job.target_key,
                        &format!("{prefix}{lane}"),
                    )
                    .map_err(|_| invalid())?;
                if let Some((_, keys)) = pointer.filter(|(id, _)| id == &job.job_id) {
                    if keys.is_empty()
                        || keys.contains(&0)
                        || (lane == "sticker" && keys.len() != 1)
                    {
                        return Err(invalid());
                    }
                    imported = Some(keys);
                }
            }
            (
                Some(parse_target_key(&job.target_key)?),
                None,
                imported.ok_or_else(invalid)?,
                true,
            )
        }
        _ => return Err(invalid()),
    };
    if key(target)? != job.target_key
        || date.is_some_and(|d| d <= 0)
        || (file && date.is_none()) != (job.state as i64 >= S::ActionPending as i64)
    {
        return Err(invalid());
    }
    db.check_attachment_lane(user, job, None, Some(prefix))
        .map_err(|_| invalid())?;
    Ok((keys, date.is_some(), file))
}

fn state(status: &p::SendStatus) -> Result<S, TinkleError> {
    match status.state {
        1 => Ok(S::ActionPending),
        2 => Ok(S::ActionProcessing),
        3 => Ok(S::ActionSucceeded),
        4 => Ok(S::ActionFailed),
        5 => Ok(S::ActionCanceled),
        _ => Err(invalid()),
    }
}

impl Lookup {
    fn validate(&self, status: &p::SendStatus) -> Result<(), TinkleError> {
        status.validate().map_err(|_| invalid())?;
        if key(status.target)? != self.job.target_key
            || status.idempotency_key != self.keys[0]
            || status.state == 3
                && !status
                    .accepted
                    .iter()
                    .map(|r| r.idempotency_key)
                    .eq(self.keys.iter().copied())
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Recover previously disclosed IDs even when the current read withholds them.
    fn prior(&self, ids: &mut Originals) -> Result<Option<p::SendStatus>, TinkleError> {
        let job = &self.job;
        let mut bytes = self.known.as_deref().unwrap_or_default();
        if job.state == S::Accepted {
            let (id, snapshot) = Acceptances::immediate_evidence(bytes).map_err(|_| invalid())?;
            if let Some(id) = id {
                ids.record(self.keys[0], id)?;
            }
            bytes = snapshot;
            let (body, updates) = match job.method.as_str() {
                SEND_MESSAGE => {
                    let r =
                        p::SendMessageResponse::decode(&*job.response).map_err(|_| invalid())?;
                    (r.message, r.updates)
                }
                SEND_MEDIA => {
                    let r = p::SendMediaResponse::decode(&*job.response).map_err(|_| invalid())?;
                    (r.message, r.updates)
                }
                _ => return Err(invalid()),
            };
            if let Some(m) = body {
                if key(m.target)? != job.target_key {
                    return Err(invalid());
                }
                ids.record(self.keys[0], m.message_id)?;
            }
            for update in updates {
                if let Some(p::update::Change::MessageAccepted(a)) = update.change {
                    if key(a.target)? != job.target_key || a.idempotency_key != self.keys[0] {
                        return Err(invalid());
                    }
                    ids.record(a.idempotency_key, a.message_id)?;
                }
            }
        }
        if bytes.is_empty() {
            return Ok(None);
        }
        let (known, private) = send_evidence::read(bytes).map_err(|_| invalid())?;
        self.validate(&known)?;
        for (key, id) in private {
            ids.record(key, id)?;
        }
        ids.status(&known)?;
        Ok(Some(known))
    }

    fn action_response(&self) -> Result<p::SendStatus, TinkleError> {
        let job = &self.job;
        let old = match job.method.as_str() {
            SEND_MEDIA => {
                p::SendMediaResponse::decode(&*job.response)
                    .map_err(|_| invalid())?
                    .send_status
            }
            SEND_ALBUM => {
                p::SendAlbumResponse::decode(&*job.response)
                    .map_err(|_| invalid())?
                    .send_status
            }
            SELECTOR_ONLY => Some(p::SendStatus::decode(&*job.response).map_err(|_| invalid())?),
            _ => None,
        }
        .ok_or_else(invalid)?;
        self.validate(&old)?;
        if state(&old)? != job.state {
            return Err(invalid());
        }
        Ok(old)
    }

    fn apply(
        self,
        page: &mut Acceptances,
        ids: &mut Originals,
        wire: &[u8],
    ) -> Result<(), TinkleError> {
        // Read only the status; even an authorized original body is not a current body.
        let mut rest = wire;
        let mut snapshot = None;
        while !rest.is_empty() {
            let (tag, bytes) = field(&mut rest)?;
            match tag {
                1 if snapshot.is_none() && bytes.len() <= 16384 => {
                    exact_fields(".tinkle.v1.SendStatus", bytes)?;
                    snapshot = Some(p::SendStatus::decode(bytes).map_err(|_| invalid())?);
                }
                2..=4 => (),
                _ => return Err(invalid()),
            }
        }
        let status = snapshot.ok_or_else(invalid)?;
        self.validate(&status)?;
        if status.revision < self.minimum {
            return Err(invalid());
        }
        let job = &self.job;
        if status.state != 3 && self.keys.iter().any(|k| ids.by_key.contains_key(k)) {
            return Err(invalid());
        }
        let mut evidence = status.clone();
        let immediate = (job.state as i64) < S::ActionPending as i64;
        let prior = self.prior(ids)?;
        if let Some(known) = &prior {
            if !status.follows(known) {
                return Err(invalid());
            }
            evidence.remember_disclosed(known);
        }
        if immediate {
            let slot = status.accepted.first().ok_or_else(invalid)?;
            let mut response = Vec::new();
            if let Some(id) = slot.message_id {
                ids.record(self.keys[0], id)?;
                page.insert(job.target_key.clone(), self.keys[0], id)
                    .map_err(|_| invalid())?;
                if job.state != S::Accepted {
                    response = receipt(job, &ids.by_key)
                        .map_err(|_| invalid())?
                        .ok_or_else(invalid)?
                        .1;
                }
            }
            // Disclosure may change, but the first terminal snapshot is immutable.
            // Only a current disclosure can supply a synchronous receipt.
            let snapshot = prior.as_ref().unwrap_or(&status).encode_to_vec();
            return page
                .stage_send(self.job, S::Accepted, response, snapshot)
                .map_err(|_| invalid());
        }
        if !job.response.is_empty() {
            let old = self.action_response()?;
            if !evidence.follows(&old) {
                return Err(invalid());
            }
            evidence.remember_disclosed(&old);
        } else if !matches!(job.state, S::ActionDispatching | S::ActionUnconfirmed) {
            return Err(invalid());
        }
        // A member acceptance does not supply an album ID or change the
        // status owner's explicit per-call disclosure decision.
        ids.status(&evidence)?;
        let evidence = send_evidence::encode(evidence, &ids.by_key).map_err(|_| invalid())?;
        let next = state(&status)?;
        let response = match job.method.as_str() {
            SEND_MEDIA => p::SendMediaResponse {
                send_status: Some(status),
                ..Default::default()
            }
            .encode_to_vec(),
            SEND_ALBUM => p::SendAlbumResponse {
                send_status: Some(status),
                ..Default::default()
            }
            .encode_to_vec(),
            SELECTOR_ONLY => status.encode_to_vec(),
            _ => return Err(invalid()),
        };
        if job.response != response || self.known.as_ref() != Some(&evidence) {
            page.stage_send(self.job, next, response, evidence)
                .map_err(|_| invalid())?;
        } else {
            page.observe_sender(&self.job, fingerprint)
                .map_err(|_| invalid())?;
        }
        Ok(())
    }
}
