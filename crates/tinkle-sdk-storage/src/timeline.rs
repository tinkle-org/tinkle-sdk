//! Derived keys belong to the selected message, not to the page that supplied it.
use super::*;

#[cfg(test)]
mod tests;

pub(super) fn install(tx: &Transaction<'_>, backfill: bool) -> Result<(), StorageError> {
    let missing = !tx.table_exists(None, "message_facts")?;
    if tx.table_exists(None, "history_pages")?
        && !Storage::has_column(tx, "history_pages", "covered_oldest")?
    {
        // Bounds alone cannot seed a verified prefix. Retain bodies and sync work.
        tx.execute_batch(
            "DROP TRIGGER IF EXISTS history_new_head;
             DROP TABLE history_pages;",
        )?;
    }
    tx.execute_batch(include_str!("timeline.sql"))?;
    if backfill || missing {
        let mut stmt = tx.prepare(
            "SELECT principal,conversation_key,message_id,accept_seq,length(proto),proto FROM messages",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            if row.get::<_, i64>(4)? > 2_000_000 {
                return Err(StorageError::Corrupt("oversized stored message".into()));
            }
            index(
                tx,
                &row.get::<_, String>(0)?,
                &row.get::<_, String>(1)?,
                row.get(2)?,
                row.get(3)?,
                &row.get::<_, Vec<u8>>(5)?,
            )?;
        }
    }
    Ok(())
}

pub(super) fn index(
    tx: &Transaction<'_>,
    principal: &str,
    target: &str,
    id: i64,
    seq: Option<i64>,
    bytes: &[u8],
) -> Result<(), StorageError> {
    let facts = tinkle_sdk_schema::message_index::extract(target, id, seq, bytes);
    let root = facts.as_ref().and_then(|f| f.thread_root);
    let (seconds, nanos) = facts.and_then(|f| f.sent_at).unzip();
    tx.prepare_cached(
        "INSERT INTO message_facts(principal,conversation_key,message_id,thread_root_id,sent_secs,sent_nanos)
         VALUES(?,?,?,?,?,?) ON CONFLICT(principal,conversation_key,message_id) DO UPDATE SET
         thread_root_id=excluded.thread_root_id,sent_secs=excluded.sent_secs,sent_nanos=excluded.sent_nanos",
    )?
    .execute(params![principal, target, id, root, seconds, nanos])?;
    Ok(())
}

/// Only the exact next request of this scan may extend its head. A resumed tail
/// from another scan still hydrates bodies, but must wait for the head revisit.
pub(super) fn record_page(
    tx: &Transaction<'_>,
    pass: &cloud::Pass,
    work: &cloud::Work,
    ops: &CacheOps,
    visible: usize,
    progress: cloud::Progress,
    next: Option<i64>,
) -> Result<(), StorageError> {
    let principal = &pass.principal;
    let anchor = work.offset.unwrap_or(0);
    let terminal = progress == cloud::Progress::Complete;
    // Consume a link even if this advancing page turns out to be unusable. A
    // later cursor cycle must not reconnect across an unverified page.
    let prefix = if work.offset.is_some() && progress != cloud::Progress::Unknown {
        tx.query_row(
            "UPDATE history_pages SET next_anchor=NULL
             WHERE principal=? AND conversation_key=? AND anchor=0 AND scan=? AND next_anchor=?
             RETURNING newest,covered_oldest,reported_count",
            params![principal, work.target, pass.id, anchor],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, Option<i32>>(2)?,
                ))
            },
        )
        .optional()?
    } else {
        None
    };
    tx.execute(
        "DELETE FROM history_pages WHERE principal=? AND conversation_key=? AND anchor=?",
        params![principal, work.target, anchor],
    )?;
    if visible != ops.messages.len()
        || !ops.body_invalidations.is_empty()
        || !ops.remove_messages.is_empty()
    {
        return Ok(());
    }
    let mut positions = Vec::with_capacity(visible);
    let mut eligible = true;
    for m in &ops.messages {
        let Some(seq) = m.accept_seq else {
            return Ok(());
        };
        eligible &= tinkle_sdk_schema::message_index::extract(
            &work.target,
            m.message_id,
            m.accept_seq,
            &m.proto,
        )
        .is_some_and(|f| f.sent_at.is_some());
        positions.push((seq, m.message_id));
    }
    positions.sort_unstable();
    let oldest = positions.first().map(|p| p.0);
    let newest = positions.last().map(|p| p.0);
    if positions.is_empty()
        && anchor == 0
        && (work.reported_count.is_some()
            || tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE principal=? AND conversation_key=?)",
                params![principal, work.target],
                |r| r.get::<_, bool>(0),
            )?)
    {
        return Ok(());
    }
    tx.execute(
        "INSERT INTO history_pages(principal,conversation_key,anchor,oldest,newest,terminal,scan)
         VALUES(?,?,?,?,?,?,?)",
        params![
            principal,
            work.target,
            anchor,
            oldest,
            newest,
            terminal,
            pass.id
        ],
    )?;
    if !work.explicit || !eligible || progress == cloud::Progress::Unknown {
        return Ok(());
    }
    let (top, previous, count) = match prefix {
        Some((top, previous, count)) => (Some(top), Some(previous), count),
        None if anchor == 0 => (newest, None, None),
        None => return Ok(()),
    };
    // Sparse positions may be legitimate. They are not proof of the missing interval.
    if !terminal && positions.first().map(|p| p.1) != next
        || previous.is_some_and(|p| newest.is_some_and(|n| n != p - 1))
        || positions.windows(2).any(|w| w[1].0 - w[0].0 != 1)
        || count.zip(work.reported_count).is_some_and(|(a, b)| a != b)
    {
        return Ok(());
    }
    let lower = oldest.or(previous);
    let total = count.or(work.reported_count);
    let length = top.zip(lower).map_or(0, |(hi, lo)| hi - lo + 1);
    if total.is_some_and(|n| {
        if terminal {
            i64::from(n) != length
        } else {
            i64::from(n) <= length
        }
    }) {
        return Ok(());
    }
    if !matches_slice(tx, principal, &work.target, &positions, previous, terminal)? {
        return Ok(());
    }
    tx.execute(
        "UPDATE history_pages SET covered_oldest=?,next_anchor=?,complete=?,reported_count=?
         WHERE principal=? AND conversation_key=? AND anchor=0",
        params![lower, next, terminal, total, principal, work.target],
    )?;
    Ok(())
}

fn matches_slice(
    tx: &Transaction<'_>,
    principal: &str,
    target: &str,
    positions: &[(i64, i64)],
    previous: Option<i64>,
    terminal: bool,
) -> Result<bool, StorageError> {
    // Compare the whole requested slice, including retained rows omitted by the
    // reply and inserts since scope capture. Stop at the first extra row.
    let unordered = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM messages WHERE principal=? AND conversation_key=?
         AND (accept_seq IS NULL OR accept_seq<=0 OR message_id<=0))",
        params![principal, target],
        |r| r.get::<_, bool>(0),
    )?;
    if unordered {
        return Ok(false);
    }
    let mut stmt = tx.prepare_cached(
        "SELECT m.accept_seq,m.message_id,f.sent_secs IS NOT NULL FROM messages m
         LEFT JOIN message_facts f USING(principal,conversation_key,message_id)
         WHERE m.principal=? AND m.conversation_key=? AND m.accept_seq>0 AND m.message_id>0
         AND m.accept_seq BETWEEN ? AND ? ORDER BY m.accept_seq DESC,m.message_id DESC",
    )?;
    let mut rows = stmt.query(params![
        principal,
        target,
        if terminal { 1 } else { positions[0].0 },
        previous.map_or(i64::MAX, |p| p - 1)
    ])?;
    for &(seq, id) in positions.iter().rev() {
        let Some(row) = rows.next()? else {
            return Ok(false);
        };
        if row.get::<_, i64>(0)? != seq || row.get::<_, i64>(1)? != id || !row.get::<_, bool>(2)? {
            return Ok(false);
        }
    }
    Ok(rows.next()?.is_none())
}
