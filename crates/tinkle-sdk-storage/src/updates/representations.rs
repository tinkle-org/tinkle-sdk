//! Revalidate the selected entity inside the checkpoint transaction. Never create
//! an entity or promote its stream provenance on a representation read.
use super::*;
use StorageError::CacheScopeChanged;

impl Position {
    /// Visit the winning bodies of page-touched messages, not the raw disclosures.
    /// Reuse the commit projector (including merges, floors and terminal removals)
    /// in a rollback-only transaction. The visitor must not reenter storage.
    /// The returned snapshot is the original, unmodified cache for untouched rows.
    #[doc(hidden)]
    pub fn preview_representation_pins(
        &self,
        db: &Storage,
        page: &Applied,
        mut visit: impl FnMut(&str, i64, i64, i64, &[u8]),
    ) -> Result<MessageSearchSnapshot, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        let p = &self.pass.principal;
        if self.checkpoint().is_none()
            || page.messages.len() > 100
            || page.restored.len() + page.hidden.len() > 100
            || page.restored.len() + page.hidden.len() != self.withdrawn.len()
            || Storage::dialog_scope_tx(&tx, p)? != self.proof
        {
            return Err(CacheScopeChanged);
        }
        let mut withdrawn = self.withdrawn.clone();
        for target in &page.hidden {
            if !withdrawn.remove(target) {
                return Err(CacheScopeChanged);
            }
        }
        let mut touched = std::collections::BTreeSet::new();
        for (target, ops) in &page.restored {
            if !withdrawn.remove(target) {
                return Err(CacheScopeChanged);
            }
            Self::restore_head(&tx, p, target, ops)?;
            touched.extend(ops.messages.iter().map(|m| (target, m.message_id)));
        }
        for (target, ops) in &page.messages {
            if self.withdrawn.contains(target) && !ops.messages.is_empty() {
                return Err(CacheScopeChanged);
            }
            if page.hidden.contains(target) {
                messages::hidden_removals(&tx, p, target, ops)?;
                continue;
            }
            let scope = Storage::message_scope_tx(&tx, p, target)?;
            Storage::apply_page_tx(
                &tx,
                p,
                target,
                ops,
                scope.generation,
                CacheWrite::Update(&scope),
            )?;
            touched.extend(ops.messages.iter().map(|m| (target, m.message_id)));
        }
        {
            let mut stmt = tx.prepare(&format!(
                "{} AND m.conversation_key=?2 AND m.message_id=?3",
                crate::search::CANDIDATES
            ))?;
            for (target, id) in touched {
                let mut rows = stmt.query(params![p, target, id])?;
                if let Some(row) = rows.next()? {
                    if row.get::<_, u32>(5)? > 2_000_000 {
                        return Err(CacheScopeChanged);
                    }
                    let proto: Vec<u8> = row.get(4)?;
                    visit(target, id, row.get(2)?, row.get(3)?, &proto);
                }
            }
        }
        tx.rollback()?;
        Ok(self.proof.snapshot.clone())
    }
}

/// An exact avatar refresh, or an invalidation. No new entity can be inserted.
pub enum Representation {
    /// The application adapter returns the complete set for an existing entity.
    Avatar(Box<CacheOps>),
    /// The current read withheld the avatar.
    WithdrawChat(i64),
    /// The current gallery withheld the selected avatar.
    WithdrawUser(i64),
    /// Legacy sticker pins do not distinguish versions; never install new pins.
    Sticker(i64, i64),
}

fn advance(tx: &Transaction<'_>, p: &str, ops: &CacheOps) -> Result<(), StorageError> {
    let (kind, id, bytes, sql) = match (ops.users.as_slice(), ops.chats.as_slice()) {
        ([u], []) => (
            "user",
            u.user_id,
            &u.proto,
            "SELECT proto FROM users WHERE principal=? AND user_id=?",
        ),
        ([], [c]) => (
            "chat",
            c.chat_id,
            &c.proto,
            "SELECT proto FROM chats WHERE principal=? AND chat_id=?",
        ),
        _ => return Err(CacheScopeChanged),
    };
    let old: Vec<u8> = tx.query_row(sql, (p, id), |r| r.get(0))?;
    if old == *bytes {
        return Ok(());
    }
    if !tinkle_sdk_schema::representations::entity_representation_advance(kind, &old, bytes)
        .map_err(|_| CacheScopeChanged)?
        || ops.entity_representation_advance.is_none()
        || ops.replace_entity_files != [(kind.to_owned(), id)]
        || !(1..=2).contains(&ops.entity_files.len())
        || ops
            .entity_files
            .iter()
            .any(|r| r.entity_id != id || r.kind != kind)
    {
        return Err(CacheScopeChanged);
    }
    let global: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM entity_provenance WHERE principal=? AND kind=? AND entity_id=? AND stream='')",
        (p, kind, id), |r| r.get(0),
    )?;
    Storage::hydrate_entity_snapshot_tx(tx, p, ops)?;
    if !global {
        tx.execute("DELETE FROM entity_provenance WHERE principal=? AND kind=? AND entity_id=? AND stream=''", (p, kind, id))?;
    }
    Ok(())
}

pub(super) fn commit(
    tx: &Transaction<'_>,
    pos: &Position,
    changes: &[Representation],
) -> Result<(), StorageError> {
    apply(tx, &pos.pass.principal, changes)
}

impl DialogCacheFence {
    /// A current basic room read, unlike an unversioned sidecar, may replace
    /// the selected entity. Representation reads retain the narrower CAS.
    #[doc(hidden)]
    pub fn repair_reply_chat(
        &self,
        db: &Storage,
        id: i64,
        basic: bool,
        room: Option<&CacheOps>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let p = &self.snapshot.principal;
        check_account_principal(p)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Storage::dialog_scope_tx(&tx, p)? != *self
            || room.is_some_and(|ops| {
                !matches!(&ops.chats[..], [row] if row.chat_id == id)
                    || !ops.users.is_empty()
                    || ops
                        .entity_files
                        .iter()
                        .any(|r| r.kind != "chat" || r.entity_id != id)
                    || ops
                        .replace_entity_files
                        .iter()
                        .any(|(k, i)| k != "chat" || *i != id)
            })
        {
            return Err(CacheScopeChanged);
        }
        if let (false, Some(ops)) = (basic, room) {
            advance(&tx, p, ops)?;
        } else {
            apply(&tx, p, &[Representation::WithdrawChat(id)])?;
            if let Some(ops) = room {
                Storage::hydrate_entity_snapshot_tx(&tx, p, ops)?;
            }
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// A live reply can withdraw named chat entities without owning a recipient
    /// checkpoint or invalidating the conversation, its history or its journal.
    #[doc(hidden)]
    pub fn withdraw_reply_chats(
        &self,
        db: &Storage,
        ids: &[i64],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        if !(1..=100).contains(&ids.len()) {
            return Err(CacheScopeChanged);
        }
        let p = &self.snapshot.principal;
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = Storage::dialog_scope_tx(&tx, p)?;
        if self.incarnation != now.incarnation
            || self.snapshot.database_id != now.snapshot.database_id
        {
            return Err(CacheScopeChanged);
        }
        let tracked = self.reply_room.as_ref().filter(|r| !ids.contains(&r.id));
        let before = tracked
            .map(|_| Storage::entity_read_epoch(&tx, p))
            .transpose()?;
        for chunk in ids.chunks(32) {
            let changes: Vec<_> = chunk
                .iter()
                .copied()
                .map(Representation::WithdrawChat)
                .collect();
            apply(&tx, p, &changes)?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        let after = tracked
            .map(|_| Storage::entity_read_epoch(&tx, p))
            .transpose()?;
        tx.commit()?;
        // Advance only across this committed, disjoint write. A competing
        // withdrawal before, between or after our batches still fences delivery.
        if let (Some(room), Some(before), Some(after)) = (tracked, before, after) {
            use std::sync::atomic::Ordering::SeqCst;
            let _ = room
                .expected
                .compare_exchange(before, after, SeqCst, SeqCst);
        }
        Ok(())
    }
}

fn apply(tx: &Transaction<'_>, p: &str, changes: &[Representation]) -> Result<(), StorageError> {
    if changes.is_empty() {
        return Ok(());
    }
    if changes.len() > 32 {
        return Err(CacheScopeChanged);
    }
    check_account_principal(p)?;
    for change in changes {
        let (kind, id, delete) = match change {
            Representation::Avatar(ops) => {
                advance(tx, p, ops)?;
                continue;
            }
            Representation::WithdrawChat(id) => (
                "chat",
                *id,
                "DELETE FROM chats WHERE principal=? AND chat_id=?",
            ),
            Representation::WithdrawUser(id) => (
                "user",
                *id,
                "DELETE FROM users WHERE principal=? AND user_id=?",
            ),
            Representation::Sticker(id, main) => {
                check_file_id(*main)?;
                if *id <= 0 {
                    return Err(CacheScopeChanged);
                }
                tx.execute("DELETE FROM entity_files WHERE principal=?1 AND kind='sticker' AND entity_id=?2
                    AND EXISTS(SELECT 1 FROM entity_files WHERE principal=?1 AND kind='sticker' AND entity_id=?2 AND role='sticker' AND file_id=?3)", (p, id, main))?;
                continue;
            }
        };
        if id <= 0 {
            return Err(CacheScopeChanged);
        }
        tx.execute(
            "DELETE FROM entity_files WHERE principal=? AND kind=? AND entity_id=?",
            (p, kind, id),
        )?;
        tx.execute(delete, (p, id))?;
        tx.execute(
            "DELETE FROM entity_provenance WHERE principal=? AND kind=? AND entity_id=?",
            (p, kind, id),
        )?;
    }
    // Even an absent row can have readers in flight in another conversation.
    tx.execute(
        "INSERT INTO entity_read_epochs VALUES(?,1)
         ON CONFLICT(principal) DO UPDATE SET epoch=epoch+1",
        [p],
    )?;
    Storage::bump_search_revision(tx, p)
}
