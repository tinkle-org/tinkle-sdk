use super::*;
use tinkle_sdk_storage::{updates::ThreadWork, CacheOps};

#[path = "unread.rs"]
mod unread;
use unread::Unread;

enum Source {
    Sibling,
    Thread,
    Unread,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct Item {
    #[prost(int64, tag = "1")]
    pub id: i64,
    #[prost(int64, tag = "2")]
    sender: i64,
    #[prost(int64, tag = "3")]
    sequence: i64,
    #[prost(int64, tag = "4")]
    revision: i64,
    #[prost(bytes = "vec", tag = "5")]
    listed_hash: Vec<u8>,
    #[prost(bool, tag = "6")]
    required: bool,
    #[prost(uint32, tag = "7")]
    bytes: u32,
    #[prost(bool, tag = "8")]
    unread: bool,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct Scan {
    #[prost(message, repeated, tag = "1")]
    pub items: Vec<Item>,
    #[prost(int64, optional, tag = "2")]
    pub edge: Option<i64>,
    #[prost(int64, tag = "3")]
    last: i64,
    #[prost(int32, tag = "4")]
    pub count: i32,
    #[prost(int64, optional, tag = "5")]
    pub inbox: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    pub outbox: Option<i64>,
    #[prost(bool, tag = "7")]
    pub listed: bool,
    #[prost(uint32, tag = "8")]
    offset: u32,
    #[prost(uint32, tag = "9")]
    pub visible: u32,
    #[prost(int32, tag = "10")]
    pub limit: i32,
    #[prost(int64, repeated, tag = "11")]
    forbidden: Vec<i64>,
    #[prost(uint32, tag = "12")]
    estimate: u32,
    #[prost(message, optional, tag = "13")]
    pub mentions: Option<Unread>,
    #[prost(message, optional, tag = "14")]
    pub reactions: Option<Unread>,
}

impl Scan {
    pub fn new(
        page: &Page,
        key: &str,
        t: p::Target,
        owner: i64,
        root: i64,
        cached: Vec<ThreadWork>,
        required: &Required,
    ) -> Result<Self, TinkleError> {
        let mut scan = Self {
            limit: 32,
            mentions: required.mentions.then(Unread::default),
            reactions: required.reactions.then(Unread::default),
            ..Default::default()
        };
        scan.items.push(Item {
            id: root,
            required: true,
            ..Default::default()
        });
        let siblings = page
            .applied
            .messages
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, ops)| ops);
        for ops in siblings.clone() {
            scan.forbidden
                .extend(ops.remove_messages.iter().map(|(_, id)| *id));
        }
        for row in cached {
            if scan.forbidden.contains(&row.id) {
                continue;
            }
            if row.id <= 0 || row.sequence <= 0 || row.revision <= 0 || row.sender <= 0 {
                return Err(invalid());
            }
            let item = Item {
                id: row.id,
                sender: row.sender,
                sequence: row.sequence,
                revision: row.revision,
                required: row.id == root,
                bytes: row.bytes,
                ..Default::default()
            };
            if row.id == root {
                scan.items[0] = item;
            } else {
                scan.items.push(item);
            }
        }
        for row in siblings.flat_map(|ops| &ops.messages) {
            let m = p::Message::decode(row.proto.as_slice()).map_err(|_| invalid())?;
            if m.target != Some(t) || m.message_id != row.message_id {
                return Err(invalid());
            }
            if m.message_id == root
                || m.reply_to
                    .as_ref()
                    .is_some_and(|h| h.thread_root_id == root)
            {
                scan.merge(&m, t, owner, root, Source::Sibling)?;
            } else {
                scan.forbidden.push(m.message_id);
            }
        }
        for &id in &required.pins {
            scan.require(id)?;
        }
        if scan
            .items
            .iter()
            .any(|item| scan.forbidden.contains(&item.id))
        {
            return Err(invalid());
        }
        Ok(scan)
    }

    fn merge(
        &mut self,
        m: &p::Message,
        t: p::Target,
        owner: i64,
        root: i64,
        source: Source,
    ) -> Result<(), TinkleError> {
        let revision = validate(m, t, owner, root)?;
        let item = self.require(m.message_id)?;
        let seq = m.accept_seq.ok_or_else(invalid)?;
        if item.sender != 0 && (item.sender != m.from_id || item.sequence != seq) {
            return Err(invalid());
        }
        if !matches!(source, Source::Sibling) {
            let hash = Sha256::digest(m.encode_to_vec());
            if revision < item.revision
                || !item.listed_hash.is_empty()
                    && (matches!(source, Source::Thread)
                        || revision == item.revision && item.listed_hash[..] != hash[..]
                        || item.unread && revision != item.revision)
            {
                return Err(invalid());
            }
            item.listed_hash = hash.to_vec();
            item.unread = matches!(source, Source::Unread);
        }
        item.sender = m.from_id;
        item.sequence = seq;
        item.revision = item.revision.max(revision);
        item.bytes = m.encoded_len() as u32;
        Ok(())
    }

    fn require(&mut self, id: i64) -> Result<&mut Item, TinkleError> {
        if self.forbidden.contains(&id) {
            return Err(invalid());
        }
        let index = self
            .items
            .iter()
            .position(|i| i.id == id)
            .unwrap_or_else(|| {
                self.items.push(Item {
                    id,
                    ..Default::default()
                });
                self.items.len() - 1
            });
        self.items[index].required = true;
        Ok(&mut self.items[index])
    }

    pub fn discover(
        &mut self,
        bytes: &[u8],
        t: p::Target,
        owner: i64,
        root: i64,
    ) -> Result<Vec<(i64, i64, Option<i64>)>, TinkleError> {
        if self.listed {
            return self.discover_unread(bytes, t, owner, root);
        }
        let page: p::ListThreadMessagesResponse =
            decode_list(bytes, &[self.limit, 200, 100, 1, 1, 1])?;
        let mut rows = Vec::with_capacity(page.messages.len());
        let summary = (page.count, page.read_inbox_max_id, page.read_outbox_max_id);
        if page.count < page.messages.len() as i32
            || [summary.1, summary.2]
                .into_iter()
                .flatten()
                .any(|id| id < 0 || id == root)
            || summary.2.is_some() && !matches!(t.kind, Some(p::target::Kind::UserId(_)))
            || self.edge.is_some() && summary != (self.count, self.inbox, self.outbox)
        {
            return Err(invalid());
        }
        (self.count, self.inbox, self.outbox) = summary;
        if page.messages.is_empty() {
            for id in [self.inbox, self.outbox]
                .into_iter()
                .flatten()
                .filter(|id| *id > 0)
            {
                self.require(id)?;
            }
            self.listed = true;
            self.reset_limit();
        } else {
            self.estimate = bytes.len() as u32;
            for m in page.messages {
                let seq = m.accept_seq.ok_or_else(invalid)?;
                if m.message_id == root || self.edge.is_some() && seq >= self.last {
                    return Err(invalid());
                }
                self.merge(&m, t, owner, root, Source::Thread)?;
                rows.push((m.message_id, seq, m.body_revision));
                self.edge = Some(m.message_id);
                self.last = seq;
            }
            if self
                .items
                .iter()
                .filter(|i| !i.listed_hash.is_empty())
                .count()
                > self.count as usize
            {
                return Err(invalid());
            }
        }
        Ok(rows)
    }

    pub fn done(&self) -> bool {
        self.ready() && self.offset as usize == self.items.len()
    }

    pub fn resumable(&self, root: i64, required: &Required) -> bool {
        if self.items.is_empty() {
            return *self == Self::default();
        }
        self.items[0].id == root
            && self.items[0].required
            && self.count >= 0
            && self.offset as usize <= self.items.len()
            && self.visible <= self.offset
            && self.mentions.is_some() == required.mentions
            && self.reactions.is_some() == required.reactions
            && (self.ready() || self.offset == 0)
            && (1..=if self.ready() { 100 } else { 32 }).contains(&self.limit)
            && self.estimate as usize <= BYTES
    }

    pub fn batch(&self) -> &[Item] {
        let start = self.offset as usize;
        let mut size = 0;
        let mut end = start;
        for item in self.items[start..].iter().take(self.limit as usize) {
            size += item.bytes as usize + 16;
            if size > BYTES && end > start {
                break;
            }
            end += 1;
        }
        &self.items[start..end]
    }

    pub fn estimate(&self) -> usize {
        if self.ready() {
            self.batch()
                .iter()
                .map(|i| i.bytes as usize + 16)
                .sum::<usize>()
                .min(BYTES)
        } else {
            self.estimate as usize
        }
    }

    pub fn exact(
        &mut self,
        bytes: &[u8],
        t: p::Target,
        owner: i64,
        root: i64,
        required: &Required,
        delta: &mut ThreadAdvance,
    ) -> Result<(), TinkleError> {
        let batch = self.batch();
        let bodies = decode_bodies(bytes, batch.len())?;
        let mut seen = HashSet::new();
        for m in &bodies {
            let rev = validate(m, t, owner, root)?;
            let item = batch
                .iter()
                .find(|i| i.id == m.message_id)
                .ok_or_else(invalid)?;
            if !seen.insert(item.id)
                || item.sender != 0
                    && (item.sender != m.from_id
                        || Some(item.sequence) != m.accept_seq
                        || rev < item.revision)
                || item.unread && rev != item.revision
                || rev == item.revision
                    && !item.listed_hash.is_empty()
                    && item.listed_hash[..] != Sha256::digest(m.encode_to_vec())[..]
            {
                return Err(invalid());
            }
        }
        let missing_root = self.offset == 0 && !seen.contains(&root);
        let withdraw = if missing_root { &self.items[..] } else { batch };
        delta.withheld = withdraw
            .iter()
            .filter(|i| i.revision > 0 && (missing_root || !seen.contains(&i.id)))
            .map(|i| (i.id, i.revision))
            .collect();
        if batch.iter().any(|i| i.required && !seen.contains(&i.id)) {
            return Err(invalid());
        }
        self.offset += batch.len() as u32;
        self.visible += bodies.len() as u32;
        if self.visible.saturating_sub(1) > self.count as u32
            || self.done()
                && (required.inbox && self.inbox.is_none()
                    || required.outbox && self.outbox.is_none())
        {
            return Err(invalid());
        }
        delta.bodies = p::GetMessagesResponse {
            messages: bodies,
            ..Default::default()
        }
        .encode_to_vec();
        Ok(())
    }
}

fn validate(m: &p::Message, t: p::Target, owner: i64, root: i64) -> Result<i64, TinkleError> {
    if m.target != Some(t)
        || m.message_id <= 0
        || m.from_id <= 0
        || matches!(t.kind,Some(p::target::Kind::UserId(peer)) if m.from_id!=owner && m.from_id!=peer)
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

// Count before allocating and reject merged singular selectors in the pinned response.
fn decode_list<M: Message + Default>(bytes: &[u8], limits: &[i32]) -> Result<M, TinkleError> {
    use prost::encoding::{decode_key, skip_field};
    let mut counts = limits.to_vec();
    let mut wire = bytes;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        let n = counts.get_mut((tag - 1) as usize).ok_or_else(invalid)?;
        *n -= 1;
        if *n < 0 {
            return Err(invalid());
        }
        skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
    }
    let page = M::decode(bytes).map_err(|_| invalid())?;
    if page.encode_to_vec() != bytes {
        return Err(invalid());
    }
    Ok(page)
}

fn decode_bodies(mut wire: &[u8], limit: usize) -> Result<Vec<p::Message>, TinkleError> {
    let mut bodies = Vec::new();
    while !wire.is_empty() {
        match field(&mut wire)? {
            (1, body) if bodies.len() < limit => {
                let message = p::Message::decode(body).map_err(|_| invalid())?;
                if message.encode_to_vec() != body {
                    return Err(invalid());
                }
                bodies.push(message);
            }
            (2 | 3, _) => {}
            _ => return Err(invalid()),
        }
    }
    Ok(bodies)
}

pub(super) fn project(target: &str, root: i64, bytes: &[u8]) -> Result<CacheOps, StorageError> {
    let bodies = decode_bodies(bytes, 100).map_err(|_| StorageError::CacheScopeChanged)?;
    if bodies.iter().any(|m| {
        m.message_id != root && m.reply_to.as_ref().is_none_or(|h| h.thread_root_id != root)
    }) {
        return Err(StorageError::CacheScopeChanged);
    }
    let mut ops = crate::cache_projector::project_messages_to_ops(target, &bodies, &HashSet::new())
        .map_err(|_| StorageError::CacheScopeChanged)?;
    ops.dialogs.clear();
    Ok(ops)
}
