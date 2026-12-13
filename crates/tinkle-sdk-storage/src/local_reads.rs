//! Storage projections for the one-shot local reads, independent of classic view windows.
use super::*;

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

impl Storage {
    /// A canonical room row takes precedence over its legacy chat alias. Membership masks,
    /// deduplication and ordering apply before LIMIT; sort only keys and sizes, not blobs.
    pub fn local_dialog_heads(
        &self,
        principal: &str,
        limit: u32,
    ) -> Result<Vec<LocalDialogHead>, StorageError> {
        check_principal(principal)?;
        if !(1..=100).contains(&limit) {
            return Err(StorageError::InvalidInput(
                "invalid local dialog limit".into(),
            ));
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let mut select = tx.prepare("WITH heads AS (
            SELECT rowid AS rid, *, CASE peer_kind WHEN 'chat' THEN 'room' ELSE peer_kind END AS kind
            FROM dialogs WHERE principal=?1
        ) SELECT rid, 'target:'||kind||':'||peer_id AS target, top_message, read_state_pending, length(proto)
          FROM heads d WHERE NOT EXISTS (
            SELECT 1 FROM dialog_absences a WHERE a.principal=?1 AND a.peer_id=d.peer_id
            AND (a.peer_kind=d.kind OR (d.kind='room' AND a.peer_kind='chat')))
          AND NOT (d.peer_kind='chat' AND EXISTS (SELECT 1 FROM dialogs r
            WHERE r.principal=?1 AND r.peer_kind='room' AND r.peer_id=d.peer_id))
          AND NOT EXISTS (SELECT 1 FROM message_tombstones t WHERE t.principal=?1
            AND t.conversation_key='target:'||d.kind||':'||d.peer_id AND t.message_id=d.top_message)
          ORDER BY pinned DESC, top_message DESC, kind, peer_id LIMIT ?2")?;
        let mut rows = select.query(params![principal, limit])?;
        let mut payload =
            tx.prepare("SELECT proto FROM dialogs WHERE rowid=?1 AND principal=?2")?;
        let mut remaining = PAGE_BYTES;
        let mut heads = Vec::new();
        while let Some(r) = rows.next()? {
            charge_proto(&mut remaining, r.get::<_, u32>(4)? as usize)?;
            heads.push(LocalDialogHead {
                target_key: r.get(1)?,
                top_message: r.get(2)?,
                read_state_pending: r.get(3)?,
                proto: payload.query_row(params![r.get::<_, i64>(0)?, principal], |r| r.get(0))?,
            });
        }
        Ok(heads)
    }
}
