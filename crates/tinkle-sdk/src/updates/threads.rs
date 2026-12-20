//! Recipient-only thread repair. Only an empty page ends discovery; only exact
//! lookups withdraw bodies. Positive data stays private until the recipient commit.
use super::*;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use tinkle_sdk_storage::updates::{ThreadAdvance, ThreadRefresh};

#[path = "threads/scan.rs"]
mod scan;
#[path = "threads/seal.rs"]
mod seal;
use scan::{project, Scan};

pub(super) fn page_digest(wire: &[u8]) -> [u8; 32] {
    Sha256::digest(wire).into()
}

const BYTES: usize = 2 * 1024 * 1024;
const CALLS: usize = 32;
const SELECTORS: usize = 8192;

#[derive(Default)]
pub(super) struct Required {
    inbox: bool,
    outbox: bool,
    pub(super) mentions: bool,
    pub(super) reactions: bool,
    pins: BTreeSet<i64>,
}

#[derive(Default)]
pub(super) struct Requests {
    threads: BTreeMap<(String, i64), Required>,
    chats: BTreeMap<String, BTreeSet<i64>>,
}

impl Requests {
    pub(super) fn is_empty(&self) -> bool {
        self.threads.is_empty() && self.chats.is_empty()
    }

    pub(super) fn scope(
        &mut self,
        target: Option<p::Target>,
        root: i64,
    ) -> Result<&mut Required, TinkleError> {
        if root <= 0 {
            return Err(invalid());
        }
        Ok(self.threads.entry((key(target)?, root)).or_default())
    }

    pub(super) fn pins(&mut self, hint: p::MessagePinsChanged) -> Result<(), TinkleError> {
        let target = Page::pin_target(&hint)?;
        if let Some(root) = hint.thread_root_id {
            self.scope(hint.target, root)?.pins.extend(hint.message_ids);
        } else {
            self.chats
                .entry(target)
                .or_default()
                .extend(hint.message_ids);
        }
        Ok(())
    }

    pub(super) fn add(
        &mut self,
        target: Option<p::Target>,
        root: i64,
        direction: Option<p::ReadScope>,
    ) -> Result<(), TinkleError> {
        let required = self.scope(target, root)?;
        match direction {
            Some(p::ReadScope::Inbox) => required.inbox = true,
            Some(p::ReadScope::Outbox) => required.outbox = true,
            Some(p::ReadScope::Unspecified) => return Err(invalid()),
            None => {}
        }
        Ok(())
    }
}

// Local cursor, not a service response. Slots follow the coalesced request map;
// SQLite binds them to the digest of the entire original recipient page.
#[derive(Message)]
struct Round {
    #[prost(uint32, tag = "1")]
    next: u32,
    #[prost(message, repeated, tag = "2")]
    scans: Vec<Scan>,
}

impl Client {
    async fn save_thread(
        &self,
        pos: Position,
        owner: i64,
        target: &str,
        root: i64,
        round: &Round,
        mut delta: ThreadAdvance,
    ) -> Result<Position, TinkleError> {
        delta.cursor = round.encode_to_vec();
        let caller = self.background_clone();
        let key = target.to_owned();
        self.cloud_db(move |db| {
            pos.advance_thread(db, &key, root, delta, || {
                caller.check_owner_read(Some(owner)).is_ok()
            })
        })
        .await
    }

    pub(super) async fn refresh_threads(
        &self,
        page: &mut Page,
        pass: &Pass,
        pos: Position,
        wire: &[u8],
    ) -> Result<Option<Position>, TinkleError> {
        let owner = self.check_owner_read(None)?;
        if pass.principal != format!("user:{owner}") {
            return Err(invalid());
        }
        // Commit the repair obligation with the checkpoint even for empty
        // selectors. A bounded exact read can also refresh small named sets.
        // Never compete with a resumable thread scan for its per-turn budget.
        let chats = std::mem::take(&mut page.threads.chats);
        let exact = page.threads.is_empty() && chats.len() == 1;
        for (target, ids) in chats {
            let t = parse_target_key(&target)?;
            if t.kind == Some(p::target::Kind::UserId(owner)) {
                return Err(invalid());
            }
            if exact
                && !ids.is_empty()
                && ids.len() + page.applied.messages.len() <= 100
                && !page.access.contains(&target)
            {
                let request = p::GetMessagesRequest {
                    target: Some(t),
                    message_ids: ids.iter().copied().collect(),
                };
                let bytes = self
                    .update_rpc(
                        tinkle_sdk_schema::methods::messagesservice::GET_MESSAGES,
                        &request,
                    )
                    .await?;
                let result = p::GetMessagesResponse::decode(&*bytes).map_err(|_| invalid())?;
                let mut remaining = ids;
                for m in result.messages {
                    if m.target != Some(t)
                        || !remaining.remove(&m.message_id)
                        || matches!(t.kind, Some(p::target::Kind::UserId(peer)) if m.from_id != owner && m.from_id != peer)
                    {
                        return Err(invalid());
                    }
                    page.disclosure(Some(m))?;
                }
            }
            page.repair(target);
        }
        if page.threads.is_empty() {
            return Ok(Some(pos));
        }
        let requests: Vec<_> = page.threads.threads.iter().collect();
        if requests.len() > LIMIT as usize
            || requests
                .iter()
                .any(|((target, _), _)| page.access.contains(target))
        {
            return Err(invalid());
        }
        let digest = page_digest(wire);
        let cipher = match &*self.trust_source.read().await {
            TrustSource::Returning { enrollment, .. }
                if enrollment.active_user_id == Some(owner) =>
            {
                Box::new(seal::Scratch(enrollment.secret(), digest))
            }
            _ => return Err(invalid()),
        };
        let caller = self.background_clone();
        let (mut pos, cursor) = self
            .cloud_db(move |db| {
                pos.resume_threads(db, &digest, cipher, || {
                    caller.check_owner_read(Some(owner)).is_ok()
                })
            })
            .await?;
        let mut round = Round::decode(cursor.as_slice()).map_err(|_| invalid())?;
        let n = requests.len();
        // If a complete round is still here, its final projection failed. Do not
        // retry a permanently rejected winner against the same stale bodies.
        if round.scans.iter().all(Scan::done) {
            round = Round {
                next: 0,
                scans: vec![Scan::default(); n],
            };
        }
        if round.scans.len() != n
            || round.next as usize >= n
            || round
                .scans
                .iter()
                .zip(&requests)
                .any(|(scan, ((_, root), required))| !scan.resumable(*root, required))
        {
            return Err(invalid());
        }
        let start = round.next as usize;
        let mut remaining = BYTES;
        let mut calls = CALLS;
        let started = tokio::time::Instant::now();
        // Leave room for a full encrypted result, even if the preceding page
        // drastically underestimates the next one. Never spin on an empty turn.
        let exhausted = |calls, remaining| {
            calls == 0
                || remaining < BYTES / 2
                || calls < CALLS && started.elapsed() >= PAGE_TIME / 2
        };
        for slot in (start..n).chain(0..start) {
            if round.scans[slot].done() {
                continue;
            }
            if exhausted(calls, remaining) {
                return Ok(None);
            }
            let ((target, root), required) = requests[slot];
            let t = parse_target_key(target)?;
            if t.kind == Some(p::target::Kind::UserId(owner)) {
                return Err(invalid());
            }
            // Rotate before the network wait, including on timeout or failure.
            round.next = ((slot + 1) % n) as u32;
            let fresh = round.scans[slot].items.is_empty();
            let principal = pass.principal.clone();
            let k = target.clone();
            let id = *root;
            let (scope, cached) = self
                .cloud_db(move |db| {
                    let scope = db.capture_thread_scope(&principal, &k, id)?;
                    let cached = if fresh {
                        db.thread_members(&principal, &k, id)?
                    } else {
                        Vec::new()
                    };
                    Ok((scope, cached))
                })
                .await?;
            let scope = Arc::new(scope);
            if fresh {
                round.scans[slot] = Scan::new(page, target, t, owner, *root, cached, required)?;
            }
            let mut delta = ThreadAdvance {
                restart: fresh,
                ..Default::default()
            };
            loop {
                if round.scans.iter().map(|s| s.items.len()).sum::<usize>() > SELECTORS {
                    return Err(invalid());
                }
                pos = self
                    .save_thread(pos, owner, target, *root, &round, delta)
                    .await?;
                let scan = &mut round.scans[slot];
                if scan.done() {
                    break;
                }
                if exhausted(calls, remaining) || scan.estimate() > remaining {
                    return Ok(None);
                }
                self.check_owner_read(Some(owner))?;
                calls -= 1;
                let bytes = scan.fetch(self, &pass.principal, t, *root).await;
                self.check_owner_read(Some(owner))?;
                delta = ThreadAdvance::default();
                let outcome = match bytes {
                    Ok(bytes) if bytes.len() <= remaining => {
                        remaining -= bytes.len();
                        if scan.ready() {
                            scan.exact(&bytes, t, owner, *root, required, &mut delta)
                        } else {
                            match scan.discover(&bytes, t, owner, *root) {
                                Ok(rows) => {
                                    let proof = scope.clone();
                                    self.cloud_db(move |db| db.check_thread_page(&proof, &rows))
                                        .await
                                }
                                Err(error) => Err(error),
                            }
                        }
                    }
                    // An unexpectedly large response cannot consume the next
                    // turn's allowance. Retry this exact edge on a fresh budget.
                    Ok(_) => return Ok(None),
                    Err(error) => {
                        if matches!(
                            error,
                            TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                                code: syntra_core::ErrorCode::ResourceExhausted,
                                ..
                            })
                        ) {
                            let requested = if scan.ready() {
                                scan.batch().len() as i32
                            } else {
                                scan.limit
                            };
                            if requested > 1 {
                                scan.limit = requested / 2;
                                self.save_thread(pos, owner, target, *root, &round, delta)
                                    .await?;
                                return Ok(None);
                            }
                        }
                        return Err(error);
                    }
                };
                if let Err(error) = outcome {
                    *scan = Scan::default();
                    delta.restart = true;
                    delta.bodies.clear();
                    self.save_thread(pos, owner, target, *root, &round, delta)
                        .await?;
                    return Err(error);
                }
            }
        }
        for (((target, root), _), scan) in requests.into_iter().zip(round.scans) {
            page.applied.threads.push(ThreadRefresh {
                target: target.clone(),
                root: *root,
                count: scan.count,
                inbox: scan.inbox,
                outbox: scan.outbox,
                mentions: scan.mentions.map(|list| list.ids),
                reactions: scan.reactions.map(|list| list.ids),
                expected: scan.visible as usize,
                project,
            });
        }
        Ok(Some(pos))
    }
}
