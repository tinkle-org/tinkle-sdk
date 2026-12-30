//! Reset discards disclosures, not the identities needed to recheck them.
//! These rows have no display or file-read path. The recipient row owns their
//! lifetime, including a wipe while an interrupted build has no catalog yet.
use super::*;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sticker_recheck_v1(
 principal TEXT NOT NULL, deployment TEXT NOT NULL, account TEXT NOT NULL, database_id TEXT NOT NULL,
 pack INTEGER NOT NULL, id INTEGER NOT NULL, version BLOB NOT NULL, main INTEGER NOT NULL,
 owner INTEGER NOT NULL, kind INTEGER NOT NULL, fallback TEXT NOT NULL, floor BLOB,
 PRIMARY KEY(principal,deployment,pack,id,version),
 FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS sticker_retain_v1 BEFORE DELETE ON sticker_lists_v1
 WHEN EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=OLD.principal
             AND deployment=OLD.deployment AND pending=1) BEGIN
 INSERT OR REPLACE INTO sticker_recheck_v1
 SELECT s.principal,s.deployment,s.account,s.database_id,1,k.pack_id,X'',0,k.owner,k.kind,'',k.revision
 FROM sticker_scope_v1 s JOIN sticker_packs_v1 k USING(principal,deployment)
 WHERE s.principal=OLD.principal AND s.deployment=OLD.deployment AND s.account IS NOT NULL AND k.detail=1;
 INSERT OR REPLACE INTO sticker_recheck_v1
 SELECT DISTINCT s.principal,s.deployment,s.account,s.database_id,0,i.asset_id,i.version,i.main,
                 i.owner,i.kind,i.fallback,m.revision
 FROM sticker_scope_v1 s JOIN sticker_items_v1 i USING(principal,deployment)
 JOIN sticker_media_v1 m USING(principal,deployment,asset_id,version)
 WHERE s.principal=OLD.principal AND s.deployment=OLD.deployment AND s.account IS NOT NULL;
END;";

// The trigger snapshots exactly one catalog scope. Refuse adoption even when
// reset has already removed its parent catalog and the live serial is zero.
pub(super) fn check_scope(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    account: Option<&str>,
) -> Result<(), StorageError> {
    if !tx.table_exists(None, "sticker_recheck_v1")? {
        return Ok(());
    }
    let matches = tx
        .query_row(
            "SELECT account IS ? AND database_id=? FROM sticker_recheck_v1
         WHERE principal=? AND deployment=? LIMIT 1",
            params![account, Storage::authored_database_id(tx)?, p, d],
            |r| r.get::<_, bool>(0),
        )
        .optional()?;
    if matches == Some(false) {
        return Err(StorageError::CacheScopeChanged);
    }
    Ok(())
}

/// Reuse the representation reducer only for a previously disclosed main.
/// A head change cannot redirect this cleanup to another version or a message.
pub(super) fn retire_legacy(
    tx: &Transaction<'_>,
    pos: &Position,
    id: i64,
    version: [u8; 8],
) -> Result<(), StorageError> {
    let main = tx
        .query_row(
            "SELECT main FROM sticker_items_v1 WHERE principal=?1 AND deployment=?2
         AND asset_id=?3 AND version=?4
         UNION ALL SELECT main FROM sticker_recheck_v1 WHERE principal=?1 AND deployment=?2
         AND pack=0 AND id=?3 AND version=?4 LIMIT 1",
            params![pos.pass.principal, pos.deployment, id, version],
            |r| r.get::<_, i64>(0),
        )
        .optional()?;
    if let Some(main) = main {
        representations::commit(tx, pos, &[Representation::Sticker(id, main)])?;
    }
    Ok(())
}

impl Position {
    /// Start a bounded discovery sweep without reusing a previous cursor.
    pub fn sticker_discovery(
        &self,
        db: &Storage,
        account: String,
        refresh: bool,
    ) -> Result<(StickerRefresh, StickerDiscovery), StorageError> {
        self.sticker_discovery_after(db, account, refresh, 0, (0, 0))
    }

    /// Only reuse a keyset cursor after our own successful commit. Neither the
    /// catalog serial nor the cursor is a recipient checkpoint.
    pub fn sticker_discovery_after(
        &self,
        db: &Storage,
        account: String,
        refresh: bool,
        after_pack: i64,
        after_asset: (i64, u64),
    ) -> Result<(StickerRefresh, StickerDiscovery), StorageError> {
        let views = self.foreground_stickers(db, account)?;
        if refresh || views.serial == 0 {
            return Ok((views, StickerDiscovery::Collections));
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if snapshot::serial(
            &tx,
            &self.pass.principal,
            &self.deployment,
            views.account.as_deref(),
        )? != views.serial
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let request = if !tx.table_exists(None, "sticker_recheck_v1")? {
            StickerDiscovery::Collections
        } else {
            next(&tx, &views, after_pack, after_asset)?
        };
        Ok((views, request))
    }

    /// Compare before advancing either continuation on a superseding page.
    pub fn sticker_serial(&self) -> i64 {
        self.sticker_serial
    }
}

pub(super) fn next(
    tx: &Transaction<'_>,
    views: &StickerRefresh,
    after_pack: i64,
    after_asset: (i64, u64),
) -> Result<StickerDiscovery, StorageError> {
    let p = &views.pass.principal;
    let d = &views.deployment;
    let complete = tx.query_row(
        "SELECT installed AND recent AND favorite FROM sticker_lists_v1 WHERE principal=? AND deployment=?",
        (p,d), |r| r.get::<_,bool>(0))?;
    if !complete {
        return Ok(StickerDiscovery::Collections);
    }
    // A matching installed preview confirms the pack revision, but says
    // nothing about drafts or formerly installed details.
    let pack = tx
        .query_row(
            "SELECT pack_id,revision FROM sticker_packs_v1 WHERE principal=?1 AND deployment=?2
         AND pack_id>?3 AND (detail=0 OR ordinal IS NULL)
         UNION ALL SELECT id,floor FROM sticker_recheck_v1 WHERE principal=?1 AND deployment=?2
         AND pack=1 AND id>?3 AND account=?4 AND database_id=?5
         ORDER BY 1,2 DESC LIMIT 1",
            params![
                p,
                d,
                after_pack,
                views.account,
                Storage::authored_database_id(tx)?
            ],
            |r| {
                Ok(StickerDiscovery::Pack(
                    r.get(0)?,
                    u64::from_be_bytes(r.get(1)?),
                ))
            },
        )
        .optional()?;
    if let Some(pack) = pack {
        return Ok(pack);
    }
    // Big-endian keys preserve the full unsigned version range. Fifteen
    // maximum-size items leave framing room in the two MiB turn budget.
    let mut stmt = tx.prepare(
        "SELECT asset_id,version FROM sticker_items_v1 WHERE principal=?1 AND deployment=?2
         AND (asset_id,version)>(?3,?4)
         UNION SELECT id,version FROM sticker_recheck_v1 WHERE principal=?1 AND deployment=?2
         AND pack=0 AND (id,version)>(?3,?4) AND account=?5 AND database_id=?6
         ORDER BY 1,2 LIMIT 15",
    )?;
    let pins = stmt
        .query_map(
            params![
                p,
                d,
                after_asset.0,
                after_asset.1.to_be_bytes(),
                views.account,
                Storage::authored_database_id(tx)?
            ],
            |r| {
                Ok(p::AssetReference {
                    asset_id: r.get(0)?,
                    asset_version: u64::from_be_bytes(r.get(1)?),
                })
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    if pins.iter().any(|v| v.asset_id <= 0 || v.asset_version == 0) {
        return Err(IntentConflict);
    }
    Ok(if pins.is_empty() {
        StickerDiscovery::Complete
    } else {
        StickerDiscovery::Exact(pins)
    })
}

pub(super) fn check_retained(
    tx: &Transaction<'_>,
    views: &StickerRefresh,
    v: &p::StickerView,
) -> Result<(), StorageError> {
    let conflict: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sticker_recheck_v1 WHERE principal=? AND deployment=?
         AND pack=0 AND id=? AND version=? AND (main<>? OR owner<>? OR kind<>?
         OR fallback<>? OR (floor IS NULL)<>(?9 IS NULL) OR floor>?9))",
        params![
            views.pass.principal,
            views.deployment,
            v.id,
            v.asset_version.to_be_bytes(),
            v.file_id,
            v.owner_id,
            v.kind,
            v.fallback_text,
            v.representation_revision.map(u64::to_be_bytes)
        ],
        |r| r.get(0),
    )?;
    if conflict {
        return Err(IntentConflict);
    }
    Ok(())
}

pub(super) fn finish_pack(
    tx: &Transaction<'_>,
    views: &StickerRefresh,
    id: i64,
    detail: Option<&p::StickerPackDetail>,
) -> Result<(), StorageError> {
    if let Some(v) = detail {
        let conflict: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sticker_recheck_v1 WHERE principal=? AND deployment=?
             AND pack=1 AND id=? AND (owner<>? OR kind<>? OR floor>?))",
            params![
                views.pass.principal,
                views.deployment,
                id,
                v.owner_id,
                v.kind,
                v.pack_revision.to_be_bytes()
            ],
            |r| r.get(0),
        )?;
        if conflict {
            return Err(IntentConflict);
        }
    }
    finish(tx, views, true, id, &[])
}

pub(super) fn finish_asset(
    tx: &Transaction<'_>,
    views: &StickerRefresh,
    id: i64,
    version: [u8; 8],
) -> Result<(), StorageError> {
    finish(tx, views, false, id, &version)
}

fn finish(
    tx: &Transaction<'_>,
    views: &StickerRefresh,
    pack: bool,
    id: i64,
    version: &[u8],
) -> Result<(), StorageError> {
    tx.execute(
        "DELETE FROM sticker_recheck_v1 WHERE principal=? AND deployment=? AND pack=? AND id=?
         AND version=? AND account=? AND database_id=?",
        params![
            views.pass.principal,
            views.deployment,
            pack,
            id,
            version,
            views.account,
            Storage::authored_database_id(tx)?
        ],
    )?;
    Ok(())
}

pub(super) fn forget(tx: &Transaction<'_>, p: &str, d: &str) -> Result<(), StorageError> {
    if tx.table_exists(None, "sticker_recheck_v1")? {
        tx.execute(
            "DELETE FROM sticker_recheck_v1 WHERE principal=? AND deployment=?",
            (p, d),
        )?;
    }
    Ok(())
}
