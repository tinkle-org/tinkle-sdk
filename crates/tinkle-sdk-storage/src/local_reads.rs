//! Storage projections for one-shot local reads, independent of paged chat queries.
use super::*;
use tinkle_sdk_schema::dialog_index;

#[cfg(test)]
mod tests;

// Early schema 12 stores already have the activity view, but not the space column.
pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    if !Storage::has_column(tx, "dialogs", "space_id")? {
        tx.execute_batch("ALTER TABLE dialogs ADD COLUMN space_id INTEGER CHECK(space_id>=0);")?;
        let mut select = tx.prepare("SELECT rowid,peer_kind,peer_id,proto FROM dialogs")?;
        let mut update = tx.prepare("UPDATE dialogs SET space_id=? WHERE rowid=?")?;
        let mut rows = select.query([])?;
        while let Some(r) = rows.next()? {
            let proto = r
                .get_ref(3)?
                .as_blob()
                .map_err(|_| StorageError::Corrupt("bad dialog".into()))?;
            if proto.len() > 1_000_000 {
                return Err(StorageError::Corrupt("oversized dialog".into()));
            }
            let space = dialog_index::space(&r.get::<_, String>(1)?, r.get(2)?, proto);
            update.execute(params![space, r.get::<_, i64>(0)?])?;
        }
    }
    tx.execute_batch("CREATE INDEX IF NOT EXISTS dialogs_by_space ON dialogs(principal,space_id,pinned DESC,peer_kind,peer_id);")?;
    Ok(())
}

impl DialogRow {
    pub(super) fn space_id(&self) -> Option<i64> {
        dialog_index::space(&self.peer_kind, self.peer_id, &self.proto)
    }
}

pub(super) const PAGE_BYTES: usize = 2 * 1024 * 1024;

pub(super) fn charge_proto(remaining: &mut usize, size: usize) -> Result<(), StorageError> {
    *remaining = remaining
        .checked_sub(size)
        .ok_or_else(|| StorageError::InvalidInput("local read exceeds page byte budget".into()))?;
    Ok(())
}

/// Visible logical dialog identity and its cached projection, read in one snapshot.
pub struct LocalDialogHead {
    pub target_key: String,
    pub top_message: i64,
    pub read_state_pending: bool,
    pub proto: Vec<u8>,
}

/// Last inspected logical peer, including the unknown-date partition.
#[derive(Clone)]
pub struct DialogPosition {
    pinned: bool,
    seconds: Option<i64>,
    nanos: Option<i32>,
    kind: String,
    id: i64,
}

/// Coverage is independent of whether this local window has a successor.
pub struct LocalDialogPage {
    pub heads: Vec<LocalDialogHead>,
    pub next: Option<DialogPosition>,
    pub complete: Option<bool>,
}

/// Exact membership, all spaces, or one space (including zero).
pub enum DialogFilter<'a> {
    Peer(&'a str, i64),
    Space(Option<i64>),
}

/// Check only the scoped peer entity, never a message, draft or unrelated sender.
pub type DialogMatch<'a> = dyn Fn(&str, i64, &[u8]) -> Result<bool, StorageError> + 'a;

impl Storage {
    /// A canonical room row takes precedence over its legacy chat alias. Membership masks,
    /// deduplication and ordering apply before LIMIT; sort only keys and sizes, not blobs.
    pub fn local_dialog_heads(
        &self,
        principal: &str,
        limit: u32,
    ) -> Result<Vec<LocalDialogHead>, StorageError> {
        Ok(self
            .local_dialog_page(principal, "", DialogFilter::Space(None), None, None, limit)?
            .heads)
    }

    /// Seek in list order. Bound both search work and returned blobs; a sparse
    /// search can continue after a nonmatching candidate without consuming a hit.
    pub fn local_dialog_page(
        &self,
        principal: &str,
        source: &str,
        filter: DialogFilter<'_>,
        matches: Option<&DialogMatch<'_>>,
        after: Option<&DialogPosition>,
        limit: u32,
    ) -> Result<LocalDialogPage, StorageError> {
        check_principal(principal)?;
        if !(1..=100).contains(&limit) {
            return Err(StorageError::InvalidInput(
                "invalid local dialog limit".into(),
            ));
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let complete = tx.query_row(
            "SELECT coalesce((SELECT complete FROM dialog_coverage WHERE principal=?1 AND source=?2),
                CASE WHEN EXISTS(SELECT 1 FROM visible_dialog_heads WHERE principal=?1) THEN 0 END)",
            params![principal, source], |r| r.get(0),
        )?;
        let mut sql = String::from(
            "SELECT rid,target,top_message,read_state_pending,length(proto),pinned,sent_secs,sent_nanos,kind,peer_id
             FROM visible_dialog_heads d WHERE principal=? AND NOT EXISTS (
               SELECT 1 FROM stream_state s WHERE s.principal=d.principal AND s.stream=d.target AND s.valid=0)");
        let mut args: Vec<&dyn rusqlite::ToSql> = vec![&principal];
        match &filter {
            DialogFilter::Peer(kind, id) => {
                sql.push_str(match *kind {
                    "room" => " AND peer_kind IN ('room','chat') AND peer_id=?",
                    "user" => " AND peer_kind='user' AND peer_id=?",
                    _ => return Err(StorageError::InvalidInput("invalid peer kind".into())),
                });
                args.push(id);
            }
            DialogFilter::Space(Some(space)) => {
                sql.push_str(" AND space_id=?");
                args.push(space);
            }
            DialogFilter::Space(None) => {}
        }
        if let Some(p) = after {
            // SQLite sorts NULL last for DESC. Keep it distinct even from epoch zero.
            sql.push_str(" AND (-pinned,sent_secs IS NULL,-ifnull(sent_secs,0),-ifnull(sent_nanos,0),kind,peer_id)
                > (-?,? IS NULL,-ifnull(?,0),-ifnull(?,0),?,?)");
            args.extend_from_slice(&[&p.pinned, &p.seconds, &p.seconds, &p.nanos, &p.kind, &p.id]);
        }
        sql.push_str(" ORDER BY pinned DESC,sent_secs DESC,sent_nanos DESC,kind,peer_id LIMIT ?");
        let window = if matches.is_some() { 512 } else { limit };
        let lookahead = window + 1;
        args.push(&lookahead);
        let mut select = tx.prepare(&sql)?;
        let mut rows = select.query(args.as_slice())?;
        let mut payload =
            tx.prepare("SELECT proto FROM dialogs WHERE rowid=?1 AND principal=?2")?;
        let mut remaining = PAGE_BYTES;
        let mut search_budget = PAGE_BYTES;
        let mut heads = Vec::new();
        let mut last = None;
        let mut inspected = 0;
        while let Some(r) = rows.next()? {
            if inspected == window {
                return Ok(LocalDialogPage {
                    heads,
                    next: last,
                    complete,
                });
            }
            inspected += 1;
            let position = DialogPosition {
                pinned: r.get(5)?,
                seconds: r.get(6)?,
                nanos: r.get(7)?,
                kind: r.get(8)?,
                id: r.get(9)?,
            };
            if let Some(test) = matches {
                let sql = match position.kind.as_str() {
                    "user" => "SELECT proto FROM users WHERE principal=? AND user_id=?",
                    "room" => "SELECT proto FROM chats WHERE principal=? AND chat_id=?",
                    _ => return Err(StorageError::Corrupt("invalid peer kind".into())),
                };
                let mut select = tx.prepare_cached(sql)?;
                let mut entities = select.query(params![principal, position.id])?;
                let Some(entity) = entities.next()? else {
                    last = Some(position);
                    continue;
                };
                let bytes = entity
                    .get_ref(0)?
                    .as_blob()
                    .map_err(|_| StorageError::Corrupt("bad chat entity".into()))?;
                if bytes.len() > search_budget && last.is_some() {
                    return Ok(LocalDialogPage {
                        heads,
                        next: last,
                        complete,
                    });
                }
                charge_proto(&mut search_budget, bytes.len())?;
                if !test(&position.kind, position.id, bytes)? {
                    last = Some(position);
                    continue;
                }
            }
            if heads.len() == limit as usize {
                return Ok(LocalDialogPage {
                    heads,
                    next: last,
                    complete,
                });
            }
            last = Some(position);
            charge_proto(&mut remaining, r.get::<_, u32>(4)? as usize)?;
            heads.push(LocalDialogHead {
                target_key: r.get(1)?,
                top_message: r.get(2)?,
                read_state_pending: r.get(3)?,
                proto: payload.query_row(params![r.get::<_, i64>(0)?, principal], |r| r.get(0))?,
            });
        }
        Ok(LocalDialogPage {
            heads,
            next: None,
            complete,
        })
    }
}
