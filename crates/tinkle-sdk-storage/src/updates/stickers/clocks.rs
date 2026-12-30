//! Comparison evidence only. Losing the last disclosure must remove all
//! renderable data, but must not turn a frozen version into a new asset.
//! Neither discovery nor presentation nor file access reads these markers.
use super::*;
use sha2::{Digest, Sha256};

// Scope the comparison to one installation and asset. The mutable thumbnail
// and premium flag are not part of the authored bytes.
fn authored(
    principal: &str,
    deployment: &str,
    account: &str,
    database: &str,
    view: &p::StickerView,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"sticker-authored-v1");
    for part in [principal, deployment, account, database] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash.update(view.id.to_be_bytes());
    hash.update(view.asset_version.to_be_bytes());
    hash.update([
        view.inline_preview.is_some() as u8,
        view.metadata.is_some() as u8,
    ]);
    if let Some(preview) = &view.inline_preview {
        hash.update(preview.width.to_be_bytes());
        hash.update(preview.height.to_be_bytes());
        hash.update((preview.jpeg.len() as u64).to_be_bytes());
        hash.update(&preview.jpeg);
    }
    if let Some(m) = &view.metadata {
        hash.update((m.emoji.len() as u64).to_be_bytes());
        hash.update(m.emoji.as_bytes());
        hash.update(m.width.to_be_bytes());
        hash.update(m.height.to_be_bytes());
        hash.update(m.format.to_be_bytes());
        hash.update([
            m.animated as u8,
            m.duration_ms.is_some() as u8,
            m.frame_count.is_some() as u8,
            m.validation.is_some() as u8,
        ]);
        if let Some(n) = m.duration_ms {
            hash.update(n.to_be_bytes());
        }
        if let Some(n) = m.frame_count {
            hash.update(n.to_be_bytes());
        }
        if let Some(validation) = &m.validation {
            hash.update(validation.profile.to_be_bytes());
            hash.update(validation.version.to_be_bytes());
        }
    }
    hash.finalize().into()
}

// Migrate while the previous media is still present, before a reset or
// another collection writer can withdraw the last disclosed copy. Older
// withdrawn versions can only learn this comparison on a fresh disclosure.
pub(in crate::updates) fn migrate(tx: &Transaction<'_>) -> Result<(), StorageError> {
    if !tx.table_exists(None, "sticker_clocks_v1")?
        || Storage::has_column(tx, "sticker_clocks_v1", "authored_v1")?
    {
        return Ok(());
    }
    tx.execute_batch(
        "ALTER TABLE sticker_clocks_v1 ADD COLUMN authored_v1 BLOB
        CHECK(authored_v1 IS NULL OR (typeof(authored_v1)='blob' AND length(authored_v1)=32))",
    )?;
    let mut items=tx.prepare(
        "SELECT i.*, m.*, coalesce(s.account,'') AS scope_account, s.database_id
         FROM sticker_items_v1 i JOIN sticker_media_v1 m USING(principal,deployment,asset_id,version)
         JOIN sticker_scope_v1 s USING(principal,deployment)"
    )?;
    let mut update = tx.prepare(
        "UPDATE sticker_clocks_v1 SET authored_v1=?1
         WHERE principal=?2 AND deployment=?3 AND account=?4 AND database_id=?5
           AND asset_id=?6 AND version=?7 AND (authored_v1 IS NULL OR authored_v1=?1)",
    )?;
    let mut rows = items.query([])?;
    while let Some(row) = rows.next()? {
        let principal: String = row.get("principal")?;
        let deployment: String = row.get("deployment")?;
        let account: String = row.get("scope_account")?;
        let database: String = row.get("database_id")?;
        let view = snapshot::item(row)?;
        let digest = authored(&principal, &deployment, &account, &database, &view);
        if update.execute(params![
            digest,
            principal,
            deployment,
            account,
            database,
            view.id,
            view.asset_version.to_be_bytes()
        ])? != 1
        {
            return Err(IntentConflict);
        }
    }
    Ok(())
}

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    if tx.table_exists(None, "sticker_clocks_v1")? {
        return Ok(());
    }
    // Ordinary discovery has no recipient row. A reset or authorization
    // withdrawal retires disclosures; only a cache wipe retires the fences.
    tx.execute_batch(
        "CREATE TABLE sticker_clocks_v1(
         principal TEXT NOT NULL, deployment TEXT NOT NULL, account TEXT NOT NULL, database_id TEXT NOT NULL,
         asset_id INTEGER NOT NULL, version BLOB NOT NULL, main INTEGER NOT NULL,
         owner INTEGER NOT NULL, kind INTEGER NOT NULL, fallback TEXT NOT NULL,
         pw INTEGER, ph INTEGER, revision BLOB, thumb INTEGER, tw INTEGER, th INTEGER,
         PRIMARY KEY(principal,deployment,account,database_id,asset_id,version)) WITHOUT ROWID;
         CREATE TRIGGER sticker_clocks_clear_v1 AFTER INSERT ON cache_incarnations BEGIN
           DELETE FROM sticker_clocks_v1 WHERE principal=NEW.principal;
         END;
         CREATE TRIGGER sticker_clocks_rotate_v1 AFTER UPDATE OF incarnation ON cache_incarnations
         WHEN OLD.incarnation<>NEW.incarnation BEGIN
           DELETE FROM sticker_clocks_v1 WHERE principal=NEW.principal;
         END;
         INSERT INTO sticker_clocks_v1
         SELECT DISTINCT s.principal,s.deployment,coalesce(s.account,''),s.database_id,
             i.asset_id,i.version,i.main,i.owner,i.kind,i.fallback,
             m.pw,m.ph,m.revision,m.thumb,m.tw,m.th
         FROM sticker_scope_v1 s JOIN sticker_items_v1 i USING(principal,deployment)
         JOIN sticker_media_v1 m USING(principal,deployment,asset_id,version);
         -- An interrupted older reset saved the main and floor only. No
         -- evidence of a frozen output is not permission to add one.
         INSERT INTO sticker_clocks_v1
         SELECT principal,deployment,account,database_id,id,version,main,owner,kind,fallback,
                NULL,NULL,floor,NULL,NULL,NULL
         FROM sticker_recheck_v1 WHERE pack=0 AND floor IS NULL
         ON CONFLICT DO NOTHING;",
    )?;
    migrate(tx)
}

/// NULL is a frozen capture, not a lower bound. SQL `<` deliberately excludes
/// both transitions involving NULL. The other branch permits exact repeats only.
pub(super) fn observe(
    tx: &Transaction<'_>,
    views: &StickerRefresh,
    database: &str,
    v: &p::StickerView,
) -> Result<(), StorageError> {
    let preview = v.inline_preview.as_ref();
    let thumb = v.thumbnail.as_ref();
    if tx.execute(
        "INSERT INTO sticker_clocks_v1
         SELECT principal,deployment,coalesce(account,''),database_id,?,?,?,?,?,?,?,?,?,?,?,?,?
         FROM sticker_scope_v1 WHERE principal=? AND deployment=?
         ON CONFLICT DO UPDATE SET revision=excluded.revision,thumb=excluded.thumb,
            tw=excluded.tw,th=excluded.th,authored_v1=excluded.authored_v1
         WHERE (main,owner,kind,fallback,pw,ph) IS
            (excluded.main,excluded.owner,excluded.kind,excluded.fallback,excluded.pw,excluded.ph)
         AND (authored_v1 IS NULL OR authored_v1=excluded.authored_v1)
         AND (revision<excluded.revision OR
            (revision,thumb,tw,th) IS (excluded.revision,excluded.thumb,excluded.tw,excluded.th))",
        params![
            v.id,
            v.asset_version.to_be_bytes(),
            v.file_id,
            v.owner_id,
            v.kind,
            v.fallback_text,
            preview.map(|x| x.width),
            preview.map(|x| x.height),
            v.representation_revision.map(u64::to_be_bytes),
            thumb.map(|x| x.file_id),
            thumb.map(|x| x.width),
            thumb.map(|x| x.height),
            authored(
                &views.pass.principal,
                &views.deployment,
                views.account.as_deref().unwrap_or_default(),
                database,
                v
            ),
            views.pass.principal,
            views.deployment,
        ],
    )? != 1
    {
        return Err(IntentConflict);
    }
    Ok(())
}
