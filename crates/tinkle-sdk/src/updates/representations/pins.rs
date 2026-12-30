//! A winning body selects a scoped read, never an asset disclosure. Do not
//! manufacture a message reference from a file ID, a head, or a page hint.
use super::*;
use tinkle_sdk_storage::SearchPosition;

type Pins = BTreeMap<(i64, u64), Demand>;

struct Scan {
    after: Option<SearchPosition>,
    pending: Pins,
    matches: Vec<Pin>,
    shadowed: BTreeMap<String, HashSet<i64>>,
    hidden: HashSet<String>,
}

struct Pin {
    id: i64,
    version: u64,
    demand: Demand,
    context: p::MessageFileReference,
    fallback: String,
}

impl Scan {
    fn new(page: &Applied, pending: Pins) -> Self {
        let mut scan = Self {
            after: None,
            pending,
            matches: Vec::new(),
            shadowed: BTreeMap::new(),
            hidden: page.hidden.iter().cloned().collect(),
        };
        for (kind, id) in &page.absent {
            scan.hidden.insert(format!("target:{kind}:{id}"));
        }
        // Never fall back to the pre-page copy, even if the winning
        // edit no longer contains a pin or the body was removed.
        for (target, ops) in page.messages.iter().chain(&page.restored) {
            let ids = scan.shadowed.entry(target.clone()).or_default();
            ids.extend(ops.messages.iter().map(|m| m.message_id));
            ids.extend(ops.remove_messages.iter().map(|(_, id)| *id));
            ids.extend(ops.body_invalidations.iter().map(|(_, id, _)| *id));
        }
        scan
    }

    fn capture(
        &mut self,
        principal: &str,
        target: &str,
        id: i64,
        sender: i64,
        seq: i64,
        proto: &[u8],
    ) {
        if self.pending.is_empty() || self.hidden.contains(target) {
            return;
        }
        let Ok(body) = p::Message::decode(proto) else {
            return;
        };
        if body.message_id != id
            || body.from_id != sender
            || body.from_id <= 0
            || body.accept_seq != Some(seq)
            || body.body_revision.is_some_and(|v| v <= 0)
            || !key(body.target).is_ok_and(|k| k == target)
            || !crate::chats::visible_for(principal, &body)
        {
            return;
        }
        let mut add = |id, version: Option<u64>, fallback: &str| {
            let Some(version) = version else { return };
            let Some(demand) = self.pending.remove(&(id, version)) else {
                return;
            };
            self.matches.push(Pin {
                id,
                version,
                demand,
                fallback: fallback.to_owned(),
                context: p::MessageFileReference {
                    target: body.target,
                    message_id: body.message_id,
                },
            });
        };
        let spans = std::iter::once((&body.message, &body.entities)).chain(
            body.reply_to
                .as_ref()
                .filter(|r| r.reply_to_message_id > 0 && r.daily_id.is_none())
                .map(|reply| (&reply.quote_text, &reply.quote_entities)),
        );
        for (text, entities) in spans {
            if entities.is_empty() || crate::services::entities(text, entities).is_err() {
                continue;
            }
            for e in entities.iter().filter(|e| e.r#type == 16) {
                if let Some(fallback) = &e.fallback_text {
                    add(e.custom_emoji_id, e.asset_version, fallback);
                }
            }
        }
        if let Some(r) = body
            .reactions
            .as_ref()
            .filter(|_| crate::chats::engagement::valid_engagement(&body))
        {
            for reaction in r.results.iter().filter_map(|v| v.reaction.as_ref()).chain(
                r.recent_reactions
                    .iter()
                    .filter(|v| v.peer_id > 0)
                    .filter_map(|v| v.reaction.as_ref()),
            ) {
                if (1..=64).contains(&reaction.emoticon.len()) {
                    add(
                        reaction.custom_emoji_id,
                        reaction.asset_version,
                        &reaction.emoticon,
                    );
                }
            }
        }
    }
}

impl Reads<'_> {
    /// Probe one visible context per omitted exact pair. A message-scoped
    /// response (including an omission) has no reusable catalog or file state.
    /// Each window releases the DB gate; the enclosing page deadline still
    /// covers the whole scan and the Position fences the original bodies.
    pub(super) async fn recheck_pins(
        &mut self,
        pass: &Pass,
        mut pos: Position,
        applied: &mut Applied,
        pending: Pins,
    ) -> Result<Position, TinkleError> {
        if pending.is_empty() {
            return Ok(pos);
        }
        let deployment = self.client.recipient_deployment().await?;
        let original = pass.clone();
        let scope = deployment.clone();
        let page = std::mem::take(applied);
        let (position, page, snapshot, mut scan) = self
            .client
            .cloud_db(move |db| {
                pos.check_sender_scope(db, &original, &scope)?;
                let mut scan = Scan::new(&page, pending);
                let snapshot = pos.preview_representation_pins(
                    db,
                    &page,
                    |target, id, sender, seq, proto| {
                        scan.capture(&original.principal, target, id, sender, seq, proto);
                    },
                )?;
                Ok((pos, page, snapshot, scan))
            })
            .await?;
        *applied = page;
        pos = position;
        loop {
            for pin in scan.matches.drain(..) {
                let original = pass.clone();
                let scope = deployment.clone();
                pos = self
                    .client
                    .cloud_db(move |db| {
                        pos.check_sender_scope(db, &original, &scope)?;
                        Ok(pos)
                    })
                    .await?;
                if self
                    .asset(applied, pin.id, pin.version, pin.demand, Some(pin.context))
                    .await?
                    .is_some_and(|v| v.kind != 2 || v.fallback_text != pin.fallback)
                {
                    return Err(invalid());
                }
            }
            if scan.pending.is_empty() {
                return Ok(pos);
            }
            let original = pass.clone();
            let scope = deployment.clone();
            let snapshot = snapshot.clone();
            let (position, window, more) = self
                .client
                .cloud_db(move |db| {
                    pos.check_sender_scope(db, &original, &scope)?;
                    let read = |limit| {
                        db.local_message_candidates(
                            &snapshot,
                            None,
                            scan.after.as_ref(),
                            false,
                            limit,
                            2 * 1024 * 1024,
                        )
                    };
                    let mut limit = 128;
                    let (rows, more) = loop {
                        // A single valid cached message can fill the byte window.
                        match read(limit) {
                            Err(StorageError::InvalidInput(_)) if limit > 1 => limit /= 2,
                            other => break other?,
                        }
                    };
                    for row in rows {
                        scan.after = Some(row.position);
                        if scan
                            .shadowed
                            .get(&row.target_key)
                            .is_some_and(|ids| ids.contains(&row.message_id))
                        {
                            continue;
                        }
                        scan.capture(
                            &original.principal,
                            &row.target_key,
                            row.message_id,
                            row.sender_id,
                            row.accept_seq,
                            &row.proto,
                        );
                        if scan.pending.is_empty() {
                            break;
                        }
                    }
                    Ok((pos, scan, more))
                })
                .await?;
            pos = position;
            scan = window;
            if !more {
                scan.pending.clear();
            }
        }
    }
}
