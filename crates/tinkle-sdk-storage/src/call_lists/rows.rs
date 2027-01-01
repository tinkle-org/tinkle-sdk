use super::*;

fn valid_history(p: &str, rows: &[LocalCallHistoryEntry]) -> bool {
    let mut seen = HashSet::new();
    let mut prior = i64::MAX;
    // Server nanoseconds have already been truncated. Preserve wire order
    // within a millisecond instead of inventing a secondary order.
    rows.len() <= 3100
        && rows.iter().all(|r| {
            let ordered = r.ended_at_millis <= prior;
            prior = r.ended_at_millis;
            ordered
                && r.ended_at_millis > 0
                && r.id > 0
                && r.peer_id > 0
                && (r.group || p != format!("user:{}", r.peer_id))
                && seen.insert((r.group, r.id))
                && matches!(
                    (r.group, r.event.as_str()),
                    (_, "unknown") | (true, "group") | (false, "incoming" | "outgoing" | "missed")
                )
        })
}

fn valid_active(p: &str, rows: &[LocalActiveCall]) -> bool {
    let mut seen = HashSet::new();
    rows.len() <= 100
        && rows.iter().all(|r| {
            r.id > 0
                && r.peer_id > 0
                && p != format!("user:{}", r.peer_id)
                && seen.insert(r.id)
                && matches!(
                    (r.state.as_str(), r.expires_at_millis),
                    ("ringing" | "connecting", Some(1..)) | ("active", None)
                )
        })
}

impl CallListScope {
    pub(super) fn history(
        &self,
        tx: &Transaction<'_>,
        count: Option<usize>,
    ) -> Result<Option<Vec<LocalCallHistoryEntry>>, StorageError> {
        let Some(count) = count else {
            return Ok(None);
        };
        let mut stmt = tx.prepare(
            "SELECT h.id,h.grouped,h.peer,h.event,h.ended,h.duration FROM call_history_v1 h
             WHERE principal=? AND deployment=? AND NOT EXISTS(SELECT 1 FROM call_removed_v1 r
             WHERE r.principal=h.principal AND r.deployment=h.deployment
             AND r.grouped=h.grouped AND r.id=h.id) ORDER BY ordinal LIMIT 3101",
        )?;
        let rows = stmt
            .query_map(self.keys(), |r| {
                Ok(LocalCallHistoryEntry {
                    id: r.get(0)?,
                    group: r.get(1)?,
                    peer_id: r.get(2)?,
                    event: r.get(3)?,
                    ended_at_millis: r.get(4)?,
                    duration_seconds: r.get(5)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if count != rows.len() || !valid_history(&self.principal, &rows) {
            return Err(CacheScopeChanged);
        }
        Ok(Some(rows))
    }

    pub(super) fn active(
        &self,
        tx: &Transaction<'_>,
        count: Option<usize>,
    ) -> Result<Option<Vec<LocalActiveCall>>, StorageError> {
        let Some(count) = count else {
            return Ok(None);
        };
        let mut stmt = tx.prepare(
            "SELECT id,peer,incoming,state,expires,video,relay FROM call_active_v1
             WHERE principal=? AND deployment=? ORDER BY ordinal LIMIT 101",
        )?;
        let rows = stmt
            .query_map(self.keys(), |r| {
                Ok(LocalActiveCall {
                    id: r.get(0)?,
                    peer_id: r.get(1)?,
                    incoming: r.get(2)?,
                    state: r.get(3)?,
                    expires_at_millis: r.get(4)?,
                    video: r.get(5)?,
                    relay_supported: r.get(6)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if count != rows.len() || !valid_active(&self.principal, &rows) {
            return Err(CacheScopeChanged);
        }
        Ok(Some(rows))
    }

    pub(super) fn replace_history(
        &self,
        tx: &Transaction<'_>,
        state: &State,
        rows: &[LocalCallHistoryEntry],
    ) -> Result<(), StorageError> {
        let (p, d) = self.keys();
        if !valid_history(p, rows) {
            return Err(StorageError::InvalidInput("invalid call history".into()));
        }
        let mut removed = tx.prepare(
            "SELECT EXISTS(SELECT 1 FROM call_removed_v1
             WHERE principal=? AND deployment=? AND grouped=? AND id=?)",
        )?;
        let mut kept = Vec::with_capacity(rows.len());
        for r in rows {
            if !removed.query_row(params![p, d, r.group, r.id], |row| row.get::<_, bool>(0))? {
                kept.push(r.clone());
            }
        }
        let changed = self.history(tx, state.history_count)?.as_ref() != Some(&kept);
        if changed {
            tx.execute(
                "DELETE FROM call_history_v1 WHERE principal=? AND deployment=?",
                self.keys(),
            )?;
            let mut insert = tx.prepare("INSERT INTO call_history_v1 VALUES(?,?,?,?,?,?,?,?,?)")?;
            for (ordinal, r) in kept.iter().enumerate() {
                insert.execute(params![
                    p,
                    d,
                    sql_count(ordinal)?,
                    r.group,
                    r.id,
                    r.peer_id,
                    r.event,
                    r.ended_at_millis,
                    r.duration_seconds
                ])?;
            }
        }
        tx.execute(
            "UPDATE call_lists_v1 SET history_epoch=history_epoch+1,history_count=min(?1,1000),
             history_extra=max(0,?1-1000),version=version+?2 WHERE principal=?3 AND deployment=?4",
            params![sql_count(kept.len())?, changed, p, d],
        )?;
        Ok(())
    }

    pub(super) fn replace_active(
        &self,
        tx: &Transaction<'_>,
        state: &State,
        session: u128,
        rows: &[LocalActiveCall],
    ) -> Result<(), StorageError> {
        let (p, d) = self.keys();
        if !valid_active(p, rows) {
            return Err(StorageError::InvalidInput("invalid active calls".into()));
        }
        let at = now()?.max(state.observed_ms);
        let kept: Vec<_> = rows
            .iter()
            .filter(|r| r.expires_at_millis.is_none_or(|end| end > at))
            .cloned()
            .collect();
        let known = rows.is_empty() || !kept.is_empty();
        let session = known.then_some(session.to_be_bytes());
        let changed = state.session != session
            || self.active(tx, state.active_count)?.as_ref() != known.then_some(&kept);
        if changed {
            tx.execute(
                "DELETE FROM call_active_v1 WHERE principal=? AND deployment=?",
                self.keys(),
            )?;
            let mut insert =
                tx.prepare("INSERT INTO call_active_v1 VALUES(?,?,?,?,?,?,?,?,?,?)")?;
            for (ordinal, r) in kept.iter().enumerate() {
                insert.execute(params![
                    p,
                    d,
                    sql_count(ordinal)?,
                    r.id,
                    r.peer_id,
                    r.incoming,
                    r.state,
                    r.expires_at_millis,
                    r.video,
                    r.relay_supported
                ])?;
            }
        }
        tx.execute(
            "UPDATE call_lists_v1 SET active_epoch=active_epoch+1,active_count=?,session=?,
             observed_ms=?,version=version+? WHERE principal=? AND deployment=?",
            params![
                known.then_some(sql_count(kept.len())?),
                session,
                at,
                changed,
                p,
                d
            ],
        )?;
        Ok(())
    }
}
