//! Display-only records. Neither a local sticker nor a known pack grants access to files.
use super::*;

impl StickerRefresh {
    /// Refresh only previously disclosed owned heads. Membership and message pins
    /// never create a request for a newer version.
    pub fn owned_heads_after(&self, db: &Storage, after: i64) -> Result<Vec<i64>, StorageError> {
        let p = &self.pass.principal;
        let d = &self.deployment;
        let account = self
            .account
            .as_ref()
            .ok_or(StorageError::CacheScopeChanged)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.pass.check(&tx)?;
        if snapshot::serial(&tx, p, d, Some(account))? != self.serial {
            return Err(StorageError::CacheScopeChanged);
        }
        if self.serial == 0 || !tx.table_exists(None, "sticker_head_recheck_v1")? {
            return Ok(vec![]);
        }
        let mut stmt = tx.prepare(
            "SELECT asset_id FROM sticker_items_v1 WHERE principal=?1 AND deployment=?2
                AND lane='head' AND 'user:'||owner=?1 AND asset_id>?3
             UNION SELECT asset_id FROM sticker_head_recheck_v1 WHERE principal=?1 AND deployment=?2
                AND asset_id>?3 AND account=?4 AND database_id=?5
             ORDER BY asset_id LIMIT 15",
        )?;
        let ids = stmt
            .query_map(
                params![p, d, after, account, Storage::authored_database_id(&tx)?],
                |r| r.get(0),
            )?
            .collect::<Result<Vec<i64>, _>>()?;
        if ids.iter().any(|id| *id <= 0) {
            return Err(IntentConflict);
        }
        Ok(ids)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct StickerPackDetails {
    pub id: i64,
    pub owner_id: i64,
    pub kind: i32,
    pub name: String,
    pub short_name: String,
    pub pack_revision: u64,
    pub published: bool,
    pub installed: bool,
    pub stickers: Vec<LocalSticker>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct LocalOwnedSticker {
    pub id: i64,
    pub version: u64,
    pub kind: i32,
    pub emoji: String,
    pub representation_revision: Option<u64>,
}

pub(super) fn withdraw_alias(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    name: &str,
    current: Option<i64>,
) -> Result<(), StorageError> {
    let params = (p, d, name, current);
    tx.execute(
        "UPDATE sticker_lists_v1 SET installed=0 WHERE principal=?1 AND deployment=?2 AND EXISTS(
           SELECT 1 FROM sticker_packs_v1 WHERE principal=?1 AND deployment=?2
           AND short_name=?3 COLLATE NOCASE AND pack_id IS NOT ?4 AND ordinal IS NOT NULL)",
        params,
    )?;
    // Only withdraw the disclosure. A renamed pack can be learned again by its own ID.
    tx.execute(
        "DELETE FROM sticker_packs_v1 WHERE principal=?1 AND deployment=?2
         AND short_name=?3 COLLATE NOCASE AND pack_id IS NOT ?4",
        params,
    )?;
    Ok(())
}

pub(super) fn admitted(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    account: &str,
    revision: i64,
) -> Result<bool, StorageError> {
    check_account_principal(p)?;
    if crate::chat_queries::observation_revision(tx, p)? != revision {
        return Err(StorageError::CacheScopeChanged);
    }
    Ok(snapshot::serial(tx, p, d, Some(account))? != 0 && !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=? AND deployment=? AND pending=1)",
        (p,d), |r| r.get::<_,bool>(0),
    )?)
}

impl Storage {
    pub fn local_sticker_pack(
        &self,
        p: &str,
        d: &str,
        account: &str,
        revision: i64,
        id: i64,
    ) -> Result<Option<StickerPackDetails>, StorageError> {
        if id <= 0 {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if !admitted(&tx, p, d, account, revision)? {
            return Ok(None);
        }
        let Some((pack,installed)) = tx.query_row(
            "SELECT * FROM sticker_packs_v1 WHERE principal=? AND deployment=? AND pack_id=? AND detail=1",
            (p,d,id), |row| Ok((snapshot::summary(row)?,row.get::<_,bool>("installed")?)),
        ).optional()? else {return Ok(None)};
        if pack.owner_id <= 0
            || pack.pack_revision == 0
            || !matches!(pack.kind, 1 | 2)
            || (!pack.published && (installed || p != format!("user:{}", pack.owner_id)))
            || (pack.published && pack.sticker_count == 0)
        {
            return Err(IntentConflict);
        }
        let stickers = snapshot::display_items(&tx, p, d, "member", Some(&pack), 100)?;
        if usize::try_from(pack.sticker_count) != Ok(stickers.len()) {
            return Err(IntentConflict);
        }
        Ok(Some(StickerPackDetails {
            id,
            owner_id: pack.owner_id,
            kind: pack.kind,
            name: pack.name,
            short_name: pack.short_name,
            pack_revision: pack.pack_revision,
            published: pack.published,
            installed,
            stickers,
        }))
    }

    /// Never substitute a known head for an unavailable version, or vice versa.
    pub fn local_owned_sticker(
        &self,
        p: &str,
        d: &str,
        account: &str,
        revision: i64,
        id: i64,
        version: Option<u64>,
    ) -> Result<Option<LocalOwnedSticker>, StorageError> {
        if id <= 0 || version == Some(0) {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if !admitted(&tx, p, d, account, revision)? {
            return Ok(None);
        }
        let lane = if version.is_some() { "exact" } else { "head" };
        let row = tx.query_row(
            "SELECT i.version,i.kind,coalesce(nullif(m.emoji,''),i.fallback),m.revision
             FROM sticker_items_v1 i JOIN sticker_media_v1 m USING(principal,deployment,asset_id,version)
             WHERE principal=?1 AND deployment=?2 AND lane=?3 AND asset_id=?4
             AND (?5 IS NULL OR i.version=?5) AND ('user:' || i.owner)=?1",
            params![p,d,lane,id,version.map(u64::to_be_bytes)],
            |r| Ok(LocalOwnedSticker { id, version:u64::from_be_bytes(r.get(0)?),kind:r.get(1)?,
                emoji:r.get(2)?,representation_revision:r.get::<_,Option<[u8;8]>>(3)?.map(u64::from_be_bytes) }),
        ).optional()?;
        if row.as_ref().is_some_and(|v| {
            v.version == 0
                || !matches!(v.kind, 1 | 2)
                || v.emoji.len() > 256
                || v.representation_revision == Some(0)
        }) {
            return Err(IntentConflict);
        }
        Ok(row)
    }
}
