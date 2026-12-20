//! SDK-internal, snapshot-fenced candidates in conversation source order, without snippets.

use super::*;

/// Opaque local scan position; never a server cursor or journal checkpoint.
#[derive(Debug, Clone)]
pub struct SearchPosition(String, i64, i64);

/// Bounded cached protobuf and its post-consumption scan position.
pub struct SearchCandidate {
    pub target_key: String,
    pub message_id: i64,
    pub sender_id: i64,
    pub accept_seq: i64,
    pub proto: Vec<u8>,
    pub position: SearchPosition,
}

// Exact lookups and ordered reads must agree, including for a restored body at its floor.
pub(super) const CANDIDATES: &str = "SELECT m.conversation_key,m.message_id,m.from_id,m.accept_seq,m.proto,length(m.proto)
    FROM messages m JOIN stream_state s ON s.principal=m.principal AND s.stream=m.conversation_key AND s.valid=1
    WHERE m.principal=?1 AND m.accept_seq>0 AND m.message_id>0
    AND NOT EXISTS(SELECT 1 FROM conversation_quarantine q WHERE q.principal=m.principal AND q.target=m.conversation_key)
    AND NOT EXISTS(SELECT 1 FROM message_tombstones t WHERE t.principal=m.principal AND t.conversation_key=m.conversation_key AND t.message_id=m.message_id)
    AND NOT EXISTS(SELECT 1 FROM message_body_floors f WHERE f.principal=m.principal AND f.conversation_key=m.conversation_key AND f.message_id=m.message_id AND f.minimum_revision>coalesce(m.body_revision,0))";

fn candidate(
    row: &rusqlite::Row<'_>,
    remaining: &mut usize,
) -> Result<SearchCandidate, StorageError> {
    let size = row.get::<_, u32>(5)? as usize;
    if size > 2_000_000 {
        return Err(StorageError::Corrupt(
            "search message exceeds cache budget".into(),
        ));
    }
    local_reads::charge_proto(remaining, size)?;
    let target_key: String = row.get(0)?;
    let message_id = row.get(1)?;
    let accept_seq = row.get(3)?;
    Ok(SearchCandidate {
        position: SearchPosition(target_key.clone(), accept_seq, message_id),
        target_key,
        message_id,
        sender_id: row.get(2)?,
        accept_seq,
        proto: row.get(4)?,
    })
}

/// Constant-only SQL choices let SQLite seek the source-order index without sorting
/// whole cached protobufs or scanning preceding cursor pages. All values remain bound.
fn scan_sql(target: bool, after: bool, ascending: bool) -> String {
    let scope = if target {
        "AND m.conversation_key=?2"
    } else {
        "AND ?2 IS NULL"
    };
    let (direction, comparison) = if ascending {
        ("ASC", ">")
    } else {
        ("DESC", "<")
    };
    let cursor = if after && target {
        format!("AND (m.accept_seq,m.message_id){comparison}(?4,?5)")
    } else if after {
        format!("AND (m.conversation_key,m.accept_seq,m.message_id){comparison}(?3,?4,?5)")
    } else {
        "AND ?3 IS NULL".into()
    };
    format!("{CANDIDATES} {scope} {cursor}
        ORDER BY m.conversation_key {direction},m.accept_seq {direction},m.message_id {direction} LIMIT ?6")
}

impl Storage {
    /// Only a verified head prefix proves partial (false) or complete (true) history.
    pub fn history_coverage(
        &self,
        principal: &str,
        target: &str,
    ) -> Result<Option<bool>, StorageError> {
        check_principal(principal)?;
        check_target_key(target)?;
        self.lock()?.query_row(
            "SELECT h.complete FROM history_pages h JOIN stream_state s
             ON s.principal=h.principal AND s.stream=h.conversation_key AND s.valid=1
             WHERE h.principal=?1 AND h.conversation_key=?2 AND h.anchor=0
             AND (h.covered_oldest IS NOT NULL OR h.complete=1)
             AND NOT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target=?2)",
            params![principal, target],
            |r| r.get(0),
        ).optional().map_err(Into::into)
    }

    /// A bound equality lookup, including at the largest representable message ID.
    pub fn local_message_candidate(
        &self,
        principal: &str,
        target: &str,
        id: i64,
        mut remaining: usize,
    ) -> Result<Option<SearchCandidate>, StorageError> {
        check_principal(principal)?;
        check_target_key(target)?;
        let conn = self.lock()?;
        let mut stmt = conn.prepare_cached(&format!(
            "{CANDIDATES} AND m.conversation_key=?2 AND m.message_id=?3"
        ))?;
        let mut rows = stmt.query(params![principal, target, id])?;
        rows.next()?
            .map(|r| candidate(r, &mut remaining))
            .transpose()
    }

    /// Require the same indexed role, winning revision and unambiguous acceptance
    /// position as a local thread read. The caller checks the actual reply header.
    pub fn matches_thread_candidate(
        &self,
        principal: &str,
        row: &SearchCandidate,
        revision: Option<i64>,
        root: i64,
    ) -> Result<bool, StorageError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM messages m JOIN message_facts f
             USING(principal,conversation_key,message_id)
             WHERE m.principal=?1 AND m.conversation_key=?2 AND m.message_id=?3
             AND m.accept_seq=?4 AND m.body_revision IS ?5 AND f.thread_root_id IS ?6
             AND NOT EXISTS(SELECT 1 FROM messages WHERE principal=?1 AND conversation_key=?2
                 AND message_id>0 AND message_id<>?3 AND accept_seq>0 AND accept_seq=?4))",
        )?;
        Ok(stmt.query_row(
            params![
                principal,
                row.target_key,
                row.message_id,
                row.accept_seq,
                revision,
                (row.message_id != root).then_some(root),
            ],
            |r| r.get(0),
        )?)
    }

    /// Capture a cache-only revision, never changing any journal progress.
    pub fn capture_search_snapshot(
        &self,
        principal: &str,
    ) -> Result<MessageSearchSnapshot, StorageError> {
        check_principal(principal)?;
        let conn = self.lock()?;
        Self::search_snapshot(&conn, principal)
    }

    /// Resolve a target-local boundary only from a valid, non-tombstoned cached body.
    pub fn search_reference(
        &self,
        snapshot: &MessageSearchSnapshot,
        target: &str,
        id: i64,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        check_target_key(target)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::search_snapshot(&tx, &snapshot.principal)? != *snapshot {
            return Err(StorageError::SearchChanged);
        }
        tx.query_row("SELECT m.proto,length(m.proto) FROM messages m
            JOIN stream_state s ON s.principal=m.principal AND s.stream=m.conversation_key AND s.valid=1
            WHERE m.principal=?1 AND m.conversation_key=?2 AND m.message_id=?3
            AND NOT EXISTS(SELECT 1 FROM message_tombstones t WHERE t.principal=m.principal AND t.conversation_key=m.conversation_key AND t.message_id=m.message_id)",
            params![snapshot.principal,target,id], |r| {
                let size: i64 = r.get(1)?;
                if size > 2_000_000 { return Err(rusqlite::Error::InvalidQuery); }
                r.get(0)
            }).optional().map_err(Into::into)
    }

    /// Scan at most sixteen bodies under one revision. Source positions are comparable
    /// only within a target; global cache traversal groups targets lexically, not by rank.
    /// The unicode61 token FTS cannot supply arbitrary literal-substring candidates;
    /// the SDK applies that predicate and typed filters after this bounded read.
    pub fn search_candidates(
        &self,
        snapshot: &MessageSearchSnapshot,
        target: Option<&str>,
        after: Option<&SearchPosition>,
        ascending: bool,
        limit: u32,
    ) -> Result<Vec<SearchCandidate>, StorageError> {
        if !(1..=16).contains(&limit) {
            return Err(StorageError::InvalidInput("bad scan limit".into()));
        }
        self.scan_candidates(snapshot, target, after, ascending, limit, usize::MAX)
            .map(|(rows, _)| rows)
    }

    /// One local history batch shares a single input-byte budget, including rows which
    /// the SDK later withholds. Ordinary search retains its existing scan/output budgets.
    pub fn local_history_candidates(
        &self,
        snapshot: &MessageSearchSnapshot,
        target: &str,
        limit: u32,
    ) -> Result<Vec<SearchCandidate>, StorageError> {
        if !(1..=16).contains(&limit) {
            return Err(StorageError::InvalidInput("bad scan limit".into()));
        }
        self.local_message_candidates(
            snapshot,
            Some(target),
            None,
            false,
            limit,
            local_reads::PAGE_BYTES,
        )
        .map(|(rows, _)| rows)
    }

    /// Return whether another candidate exists without copying its body into this window.
    pub fn local_message_candidates(
        &self,
        snapshot: &MessageSearchSnapshot,
        target: Option<&str>,
        after: Option<&SearchPosition>,
        ascending: bool,
        limit: u32,
        remaining: usize,
    ) -> Result<(Vec<SearchCandidate>, bool), StorageError> {
        if !(1..=200).contains(&limit) || remaining > local_reads::PAGE_BYTES {
            return Err(StorageError::InvalidInput("bad scan limit".into()));
        }
        self.scan_candidates(snapshot, target, after, ascending, limit, remaining)
    }

    fn scan_candidates(
        &self,
        snapshot: &MessageSearchSnapshot,
        target: Option<&str>,
        after: Option<&SearchPosition>,
        ascending: bool,
        limit: u32,
        mut remaining: usize,
    ) -> Result<(Vec<SearchCandidate>, bool), StorageError> {
        if let Some(target) = target {
            check_target_key(target)?;
            if after.is_some_and(|p| p.0 != target) {
                return Err(StorageError::SearchChanged);
            }
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::search_snapshot(&tx, &snapshot.principal)? != *snapshot {
            return Err(StorageError::SearchChanged);
        }
        let sql = scan_sql(target.is_some(), after.is_some(), ascending);
        let mut stmt = tx.prepare_cached(&sql)?;
        let mut rows = stmt.query(params![
            snapshot.principal,
            target,
            after.map(|p| &p.0),
            after.map(|p| p.1),
            after.map(|p| p.2),
            limit + 1
        ])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            if out.len() == limit as usize {
                return Ok((out, true));
            }
            out.push(candidate(row, &mut remaining)?);
        }
        Ok((out, false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Source-order traversal uses the additive key-only index, never a temporary body sort.
    #[test]
    fn source_scan_uses_index_for_both_directions_and_global_continuation() {
        let storage = Storage::open_in_memory().unwrap();
        let conn = storage.lock().unwrap();
        for target in [false, true] {
            for after in [false, true] {
                for ascending in [false, true] {
                    let mut stmt = conn
                        .prepare(&format!(
                            "EXPLAIN QUERY PLAN {}",
                            scan_sql(target, after, ascending)
                        ))
                        .unwrap();
                    let plan = stmt
                        .query_map(
                            params![
                                "user:42",
                                target.then_some("target:room:7"),
                                after.then_some("target:room:7"),
                                after.then_some(2),
                                after.then_some(2),
                                16
                            ],
                            |r| r.get::<_, String>(3),
                        )
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap()
                        .join("\n");
                    assert!(plan.contains("idx_messages_search_source"), "{plan}");
                    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
                }
            }
        }
    }
}
