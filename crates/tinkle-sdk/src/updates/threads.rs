//! Recipient-only, bounded thread repair. The list is a page, never a deletion set.
use super::*;
use std::collections::BTreeMap;
use tinkle_sdk_storage::updates::ThreadRefresh;

#[derive(Default)]
struct Directions {
    inbox: bool,
    outbox: bool,
}

#[derive(Default)]
pub(super) struct Requests(BTreeMap<(String, i64), Directions>);

impl Requests {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn add(
        &mut self,
        target: Option<p::Target>,
        root: i64,
        direction: Option<p::ReadScope>,
    ) -> Result<(), TinkleError> {
        if root <= 0 {
            return Err(invalid());
        }
        let required = self.0.entry((key(target)?, root)).or_default();
        match direction {
            Some(p::ReadScope::Inbox) => required.inbox = true,
            Some(p::ReadScope::Outbox) => required.outbox = true,
            Some(p::ReadScope::Unspecified) => return Err(invalid()),
            None => {}
        }
        Ok(())
    }
}

impl Client {
    pub(super) async fn refresh_threads(
        &self,
        page: &mut Page,
        pass: &Pass,
        mut pos: Position,
    ) -> Result<Position, TinkleError> {
        let owner = self.check_owner_read(None)?;
        if pass.principal != format!("user:{owner}") {
            return Err(invalid());
        }
        let mut remaining = 2 * 1024 * 1024usize;
        let mut selected = HashSet::new();
        for ((target, root), required) in &page.threads.0 {
            if page.access.contains(target) {
                return Err(invalid());
            }
            let t = parse_target_key(target)?;
            let list = self
                .load_thread_messages(owner, target.clone(), *root, None, 32, None)
                .await
                .map_err(|_| invalid())?;
            let markers = [list.read_inbox_max_id, list.read_outbox_max_id];
            if markers.contains(&Some(*root))
                || list.read_outbox_max_id.is_some()
                    && !matches!(t.kind, Some(p::target::Kind::UserId(_)))
            {
                return Err(invalid());
            }
            let principal = pass.principal.clone();
            let k = target.clone();
            let cached = self
                .cloud_db(move |db| db.thread_candidates(&principal, &k))
                .await?;
            let mut known = BTreeMap::new();
            let mut removed = HashSet::new();
            // Include staged siblings so replay cannot reintroduce a withheld reply.
            for (_, ops) in page.applied.messages.iter().filter(|(k, _)| k == target) {
                removed.extend(ops.remove_messages.iter().map(|(_, id)| *id));
            }
            for (id, bytes) in cached.iter().map(|(id, b)| (*id, b)).chain(
                page.applied
                    .messages
                    .iter()
                    .filter(|(k, _)| k == target)
                    .flat_map(|(_, ops)| ops.messages.iter().map(|m| (m.message_id, &m.proto))),
            ) {
                if removed.contains(&id) {
                    continue;
                }
                let m = p::Message::decode(bytes.as_slice()).map_err(|_| invalid())?;
                if m.target != Some(t) || m.message_id != id {
                    return Err(invalid());
                }
                if id == *root
                    || markers.contains(&Some(id))
                    || list.replies.iter().any(|r| r.message_id == id)
                    || m.reply_to
                        .as_ref()
                        .is_some_and(|h| h.thread_root_id == *root)
                {
                    let rev = validate(&m, t, owner, *root)?;
                    let prior = known.entry(id).or_insert((m.from_id, m.accept_seq, rev));
                    if (prior.0, prior.1) != (m.from_id, m.accept_seq) {
                        return Err(invalid());
                    }
                    prior.2 = prior.2.max(rev);
                }
            }
            let mut ids = vec![*root];
            for reply in &list.replies {
                let rev = reply.body_revision.ok_or_else(invalid)?;
                let facts = (reply.from_id, Some(reply.accept_seq), rev);
                if known
                    .insert(reply.message_id, facts)
                    .is_some_and(|old| (old.0, old.1) != (facts.0, facts.1) || old.2 > rev)
                {
                    return Err(invalid());
                }
            }
            ids.extend(known.keys().copied().filter(|id| id != root));
            // Positive read references can be outside the newest page. Resolve
            // those too; an ID alone cannot establish thread membership.
            for id in markers.into_iter().flatten().filter(|&id| id > 0) {
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
            if ids.len() > 100
                || ids
                    .iter()
                    .any(|id| removed.contains(id) || !selected.insert((target.clone(), *id)))
            {
                return Err(invalid());
            }
            // The application page deliberately omits full bodies. Request the
            // root explicitly, along with all listed and previously cached IDs.
            let request = p::GetMessagesRequest {
                target: Some(t),
                message_ids: ids,
            };
            let bytes = self
                .update_rpc(tinkle_sdk_schema::sync::GET_MESSAGES_METHOD, &request)
                .await?;
            remaining = remaining.checked_sub(bytes.len()).ok_or_else(invalid)?;
            let bodies = decode_bodies(&bytes, request.message_ids.len())?;
            let mut missing: HashSet<_> = request.message_ids.into_iter().collect();
            let mut sequences = HashSet::new();
            for m in &bodies {
                let rev = validate(m, t, owner, *root)?;
                if !sequences.insert(m.accept_seq)
                    || !missing.remove(&m.message_id)
                    || known
                        .get(&m.message_id)
                        .is_some_and(|&(sender, seq, floor)| {
                            m.from_id != sender || m.accept_seq != seq || rev < floor
                        })
                {
                    return Err(invalid());
                }
                if let Some(reply) = list.replies.iter().find(|r| r.message_id == m.message_id) {
                    let plain = m.media.is_none()
                        && m.entities.is_empty()
                        && m.call_summary.is_none()
                        && !m.message.is_empty();
                    if m.body_revision == reply.body_revision
                        && reply.plain_text.as_ref() != plain.then_some(&m.message)
                    {
                        return Err(invalid());
                    }
                }
            }
            // A direct omission withdraws disclosure even if a later sibling
            // blocks progress. A list omission alone proves nothing.
            if !missing.is_empty() {
                let caller = self.background_clone();
                let key = target.clone();
                let root = *root;
                let ids: Vec<_> = known
                    .iter()
                    .filter(|(id, _)| missing.contains(&root) || missing.contains(id))
                    .map(|(&id, &(_, _, rev))| (id, rev))
                    .collect();
                pos = self
                    .cloud_db(move |db| {
                        pos.withhold_thread(db, &key, root, &ids, || {
                            caller.check_owner_read(Some(owner)).is_ok()
                        })
                    })
                    .await?;
                // Page::body stages a single projection including its file refs.
                for (k, ops) in &page.applied.messages {
                    if k == target && ops.messages.iter().any(|m| missing.contains(&m.message_id)) {
                        return Err(invalid());
                    }
                }
            }
            if missing.contains(root)
                || list.replies.iter().any(|r| missing.contains(&r.message_id))
                || markers
                    .into_iter()
                    .flatten()
                    .any(|id| missing.contains(&id))
                || required.inbox && list.read_inbox_max_id.is_none()
                || required.outbox && list.read_outbox_max_id.is_none()
                || bodies.len().saturating_sub(1) > list.total_count as usize
            {
                return Err(invalid());
            }
            let mut ops =
                crate::cache_projector::project_messages_to_ops(target, &bodies, &HashSet::new())
                    .map_err(|_| invalid())?;
            ops.dialogs.clear();
            page.applied.threads.push(ThreadRefresh {
                target: target.clone(),
                root: *root,
                count: list.total_count,
                inbox: list.read_inbox_max_id,
                outbox: list.read_outbox_max_id,
                bodies: ops,
            });
        }
        Ok(pos)
    }
}

fn validate(m: &p::Message, target: p::Target, owner: i64, root: i64) -> Result<i64, TinkleError> {
    if m.target != Some(target)
        || m.message_id <= 0
        || m.from_id <= 0
        || matches!(target.kind, Some(p::target::Kind::UserId(peer)) if m.from_id != owner && m.from_id != peer)
        || m.ttl_period != 0
        || !matches!(m.scheduled_state, 0 | 1 | 3)
        || !matches!(m.accept_seq, Some(1..))
    {
        return Err(invalid());
    }
    if m.message_id == root {
        if m.reply_to.as_ref().is_some_and(|h| h.thread_root_id != 0) {
            return Err(invalid());
        }
    } else if m.reply_to.as_ref().is_none_or(|h| {
        h.thread_root_id != root
            || h.daily_id.is_some()
            || h.reply_to_peer_id != 0
            || h.reply_to_message_id < 0
            || h.reply_to_message_id == m.message_id
    }) {
        return Err(invalid());
    }
    m.body_revision.filter(|r| *r > 0).ok_or_else(invalid)
}

fn decode_bodies(mut wire: &[u8], limit: usize) -> Result<Vec<p::Message>, TinkleError> {
    let mut bodies = Vec::new();
    while !wire.is_empty() {
        match field(&mut wire)? {
            (1, body) if bodies.len() < limit => {
                let message = p::Message::decode(body).map_err(|_| invalid())?;
                // Test-only pin: reject ambiguous duplicate selectors or fields
                // we cannot round-trip before retaining a complete body.
                if message.encode_to_vec() != body {
                    return Err(invalid());
                }
                bodies.push(message);
            }
            (2 | 3, _) => {} // No entity grants from a thread refresh.
            _ => return Err(invalid()),
        }
    }
    Ok(bodies)
}
