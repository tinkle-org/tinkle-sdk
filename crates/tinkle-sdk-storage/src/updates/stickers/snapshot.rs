//! Exact outputs are shared across authorized lanes, never across versions.
use super::*;

/// An immutable display pin, not a file-read or send capability.
#[derive(Debug, PartialEq, Eq)]
pub struct LocalSticker {
    pub id: i64,
    pub version: u64,
    pub file: i64,
    pub emoji: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct LocalStickerPack {
    pub id: i64,
    pub owner_id: i64,
    pub pack_revision: u64,
    pub kind: i32,
    pub name: String,
    /// A preview, even one with covers, is not a membership list.
    pub stickers: Option<Vec<LocalSticker>>,
}

/// Unknown collections are distinct from authoritative empty lists.
#[derive(Debug, PartialEq, Eq)]
pub struct LocalStickerLibrary {
    pub revision: i64,
    pub installed: Option<Vec<LocalStickerPack>>,
    /// Sticker-only picker rows. Custom emoji remain available in their packs.
    pub recent: Option<Vec<LocalSticker>>,
    pub favorites: Option<Vec<LocalSticker>>,
}

pub(in crate::updates) fn catalog_clock(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
) -> Result<i64, StorageError> {
    if !tx.table_exists(None, "sticker_scope_v1")? {
        return Ok(0);
    }
    Ok(tx
        .query_row(
            "SELECT serial FROM sticker_scope_v1 WHERE principal=? AND deployment=?",
            (p, d),
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or_default())
}

pub(super) fn serial(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    account: Option<&str>,
) -> Result<i64, StorageError> {
    if !tx.table_exists(None, "sticker_lists_v1")?
        || !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sticker_lists_v1 WHERE principal=? AND deployment=?)",
            (p, d),
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(0);
    }
    if !tx.table_exists(None, "sticker_scope_v1")? {
        return Err(StorageError::CacheScopeChanged);
    }
    tx.query_row(
        "SELECT serial FROM sticker_scope_v1 WHERE principal=? AND deployment=?
         AND account IS ? AND database_id=?",
        params![p, d, account, Storage::authored_database_id(tx)?],
        |r| r.get(0),
    )
    .optional()?
    .ok_or(StorageError::CacheScopeChanged)
}

type CommandPack = (p::StickerPackPreview, Option<Vec<LocalSticker>>);

impl Storage {
    /// Command admission never creates a scanner pass or requires a recipient
    /// checkpoint. Read only catalog disclosures, never message references.
    pub fn sticker_command_pack(
        &self,
        p: &str,
        d: &str,
        account: Option<&str>,
        revision: i64,
        id: i64,
    ) -> Result<Option<CommandPack>, StorageError> {
        self.command_catalog(p, d, account, revision, |tx| {
            let mut stmt = tx.prepare(
                "SELECT * FROM sticker_packs_v1 WHERE principal=? AND deployment=? AND pack_id=?",
            )?;
            let mut rows = stmt.query((p, d, id))?;
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            let pack = summary(row)?;
            let pins = if row.get::<_, bool>("detail")? {
                let pins = display_items(tx, p, d, "member", Some(&pack), 100)?;
                if pins.len() != pack.sticker_count as usize {
                    return Err(IntentConflict);
                }
                Some(pins)
            } else {
                None
            };
            Ok(Some((pack, pins)))
        })
    }

    /// An add may use a matching immutable disclosure. A delete must
    /// independently match the current head and have no known membership.
    pub fn sticker_command_asset(
        &self,
        p: &str,
        d: &str,
        account: Option<&str>,
        revision: i64,
        pin: (i64, u64),
        deleting: bool,
    ) -> Result<Option<(i64, i32)>, StorageError> {
        self.command_catalog(p, d, account, revision, |tx| {
            Ok(tx
                .query_row(
                    "SELECT owner,kind FROM sticker_items_v1
                 WHERE principal=?1 AND deployment=?2 AND asset_id=?3 AND version=?4
                 AND (lane='head' OR (NOT ?5 AND lane='exact'))
                 AND (NOT ?5 OR NOT EXISTS(SELECT 1 FROM sticker_items_v1
                      WHERE principal=?1 AND deployment=?2 AND asset_id=?3 AND lane='member'))",
                    params![p, d, pin.0, pin.1.to_be_bytes(), deleting],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?)
        })
    }

    fn command_catalog<T>(
        &self,
        p: &str,
        d: &str,
        account: Option<&str>,
        revision: i64,
        read: impl FnOnce(&Transaction<'_>) -> Result<Option<T>, StorageError>,
    ) -> Result<Option<T>, StorageError> {
        check_account_principal(p)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if crate::chat_queries::observation_revision(&tx, p)? != revision {
            return Err(StorageError::CacheScopeChanged);
        }
        if serial(&tx, p, d, account)? == 0 || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=? AND deployment=? AND pending=1)",
            (p,d), |r| r.get::<_, bool>(0),
        )? {
            return Ok(None);
        }
        read(&tx)
    }

    /// Independent of the running scanner. A single transaction supplies the
    /// ordered lists and every member; no polling position is exposed or created.
    pub fn local_sticker_library(
        &self,
        p: &str,
        d: &str,
        account: Option<&str>,
        revision: i64,
    ) -> Result<LocalStickerLibrary, StorageError> {
        check_account_principal(p)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let mut result = LocalStickerLibrary {
            revision,
            installed: None,
            recent: None,
            favorites: None,
        };
        if crate::chat_queries::observation_revision(&tx, p)? != revision {
            return Err(StorageError::CacheScopeChanged);
        }
        if serial(&tx, p, d, account)? == 0 || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=? AND deployment=? AND pending=1)",
            (p,d), |r| r.get::<_, bool>(0),
        )? {
            return Ok(result);
        }
        if known(&tx, p, d, "installed")? {
            let mut stmt = tx.prepare(
                "SELECT * FROM sticker_packs_v1 WHERE principal=? AND deployment=?
                 AND ordinal IS NOT NULL ORDER BY ordinal LIMIT 513",
            )?;
            let mut rows = stmt.query((p, d))?;
            let mut packs = Vec::new();
            while let Some(row) = rows.next()? {
                let pack = summary(row)?;
                if packs.len() >= 512
                    || pack.id <= 0
                    || pack.owner_id <= 0
                    || !matches!(pack.kind, 1 | 2)
                    || pack.pack_revision == 0
                    || !pack.published
                    || !row.get::<_, bool>("installed")?
                    || !(1..=100).contains(&pack.sticker_count)
                    || !(1..=100).contains(&pack.name.chars().count())
                {
                    return Err(IntentConflict);
                }
                let stickers = if row.get::<_, bool>("detail")? {
                    let members = display_items(&tx, p, d, "member", Some(&pack), 100)?;
                    if members.len() != pack.sticker_count as usize {
                        return Err(IntentConflict);
                    }
                    Some(members)
                } else {
                    None
                };
                packs.push(LocalStickerPack {
                    id: pack.id,
                    owner_id: pack.owner_id,
                    pack_revision: pack.pack_revision,
                    kind: pack.kind,
                    name: pack.name,
                    stickers,
                });
            }
            result.installed = Some(packs);
        }
        if known(&tx, p, d, "recent")? {
            result.recent = Some(display_items(&tx, p, d, "recent", None, 200)?);
        }
        if known(&tx, p, d, "favorite")? {
            result.favorites = Some(display_items(&tx, p, d, "favorite", None, 100)?);
        }
        Ok(result)
    }
}

pub(super) fn display_items(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    lane: &str,
    pack: Option<&p::StickerPackPreview>,
    limit: i64,
) -> Result<Vec<LocalSticker>, StorageError> {
    // Never materialize media bytes for a display read.
    let mut stmt = tx.prepare(
        "SELECT i.asset_id, i.version, i.main, i.kind, i.owner, coalesce(nullif(m.emoji,''),i.fallback),
         i.ordinal, m.asset_id FROM sticker_items_v1 i LEFT JOIN sticker_media_v1 m
         USING(principal,deployment,asset_id,version)
         WHERE principal=? AND deployment=? AND lane=? AND pack_id=? ORDER BY ordinal LIMIT ?",
    )?;
    let mut rows = stmt.query((p, d, lane, pack.map_or(0, |v| v.id), limit + 1))?;
    let mut seen = HashSet::new();
    let mut items = Vec::new();
    while let Some(row) = rows.next()? {
        let id = row.get(0)?;
        let version = u64::from_be_bytes(row.get(1)?);
        let file = row.get(2)?;
        let kind = row.get::<_, i32>(3)?;
        let owner = row.get::<_, i64>(4)?;
        let emoji: String = row.get(5)?;
        if id <= 0
            || version == 0
            || file <= 0
            || owner <= 0
            || !matches!(kind, 1 | 2)
            || pack.is_some_and(|v| v.kind != kind || v.owner_id != owner)
            || seen.len() >= limit as usize
            || row.get::<_, i64>(6)? != seen.len() as i64
            || !seen.insert(id)
            || row.get::<_, i64>(7)? != id
            || emoji.len() > 256
        {
            return Err(IntentConflict);
        }
        // Custom emoji cannot enter a sticker send through a private list.
        if pack.is_none() && kind != 1 {
            continue;
        }
        items.push(LocalSticker {
            id,
            version,
            file,
            emoji,
        });
    }
    Ok(items)
}

pub(super) const MEDIA: &str = "
CREATE TABLE IF NOT EXISTS sticker_media_v1(
 principal TEXT NOT NULL, deployment TEXT NOT NULL, asset_id INTEGER NOT NULL, version BLOB NOT NULL,
 emoji TEXT, width INTEGER, height INTEGER, format INTEGER, animated INTEGER, duration INTEGER,
 frames INTEGER, profile INTEGER, policy INTEGER, jpeg BLOB, pw INTEGER, ph INTEGER,
 revision BLOB, thumb INTEGER, tw INTEGER, th INTEGER,
 PRIMARY KEY(principal,deployment,asset_id,version),
 FOREIGN KEY(principal,deployment) REFERENCES sticker_lists_v1 ON DELETE CASCADE);";

/// Keep the immutable description and accepted preview separate from the
/// independently ordered, replace-all thumbnail (including its removal).
pub(super) fn merge(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    v: &p::StickerView,
) -> Result<(), StorageError> {
    let m = v.metadata.as_ref();
    if m.is_some_and(|metadata| metadata.emoji.len() > 256) {
        return Err(IntentConflict);
    }
    let policy = m.and_then(|m| m.validation.as_ref());
    let duration = m
        .and_then(|x| x.duration_ms)
        .map(|n| u32::try_from(n).map_err(|_| IntentConflict))
        .transpose()?;
    let preview = v.inline_preview.as_ref();
    let thumb = v.thumbnail.as_ref();
    if preview.is_some_and(|x| {
        !(1..=4096).contains(&x.jpeg.len())
            || !(1..=40).contains(&x.width)
            || !(1..=40).contains(&x.height)
    }) || thumb.is_some_and(|x| x.width > 128 || x.height > 128)
        || tinkle_sdk_schema::representations::validate_thumbnail(v.file_id, thumb).is_err()
    {
        return Err(IntentConflict);
    }
    if tx.execute(
        "INSERT INTO sticker_media_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
         ON CONFLICT(principal,deployment,asset_id,version) DO UPDATE SET
          revision=excluded.revision,thumb=excluded.thumb,tw=excluded.tw,th=excluded.th
         WHERE (emoji,width,height,format,animated,duration,frames,profile,policy,jpeg,pw,ph)
          IS (excluded.emoji,excluded.width,excluded.height,excluded.format,excluded.animated,
              excluded.duration,excluded.frames,excluded.profile,excluded.policy,excluded.jpeg,
              excluded.pw,excluded.ph)
          AND (revision<excluded.revision OR
               (revision,thumb,tw,th) IS (excluded.revision,excluded.thumb,excluded.tw,excluded.th))",
        params![p,d,v.id,v.asset_version.to_be_bytes(),m.map(|x| &x.emoji),m.map(|x| x.width),
            m.map(|x| x.height),m.map(|x| x.format),m.map(|x| x.animated),
            duration,m.and_then(|x| x.frame_count),
            policy.map(|x| x.profile),policy.map(|x| x.version),
            preview.map(|x| &x.jpeg[..]),preview.map(|x| x.width),preview.map(|x| x.height),
            v.representation_revision.map(u64::to_be_bytes),thumb.map(|x| x.file_id),
            thumb.map(|x| x.width),thumb.map(|x| x.height)],
    )? != 1 {
        return Err(IntentConflict);
    }
    Ok(())
}

pub(super) fn item(row: &rusqlite::Row<'_>) -> rusqlite::Result<p::StickerView> {
    let metadata = match row.get("emoji")? {
        Some(emoji) => Some(p::StickerMetadata {
            emoji,
            width: row.get("width")?,
            height: row.get("height")?,
            format: row.get("format")?,
            animated: row.get("animated")?,
            duration_ms: row.get::<_, Option<u32>>("duration")?.map(u64::from),
            frame_count: row.get("frames")?,
            validation: match row.get("profile")? {
                Some(profile) => Some(p::MediaValidation {
                    profile,
                    version: row.get("policy")?,
                }),
                None => None,
            },
        }),
        None => None,
    };
    Ok(p::StickerView {
        id: row.get("asset_id")?,
        asset_version: u64::from_be_bytes(row.get("version")?),
        file_id: row.get("main")?,
        kind: row.get("kind")?,
        owner_id: row.get("owner")?,
        fallback_text: row.get("fallback")?,
        is_premium: row.get("premium")?,
        metadata,
        inline_preview: match row.get::<_, Option<Vec<u8>>>("jpeg")? {
            Some(jpeg) => Some(p::InlinePreview {
                jpeg: jpeg.into(),
                width: row.get("pw")?,
                height: row.get("ph")?,
            }),
            None => None,
        },
        representation_revision: row
            .get::<_, Option<[u8; 8]>>("revision")?
            .map(u64::from_be_bytes),
        thumbnail: match row.get("thumb")? {
            Some(file_id) => Some(p::Thumbnail {
                file_id,
                width: row.get("tw")?,
                height: row.get("th")?,
            }),
            None => None,
        },
    })
}

impl Position {
    // Bind every query to this exact committed revision. A caller combining
    // queries must restart on a race rather than mixing two observations.
    fn catalog<T>(
        &self,
        db: &Storage,
        read: impl FnOnce(&Transaction<'_>, &str, &str) -> Result<Option<T>, StorageError>,
    ) -> Result<Option<T>, StorageError> {
        let p = &self.pass.principal;
        check_account_principal(p)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if serial(
            &tx,
            p,
            &self.deployment,
            self.installation.as_ref().map(|v| v.account.as_str()),
        )? != self.sticker_serial
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if self.checkpoint().is_none() || !tx.table_exists(None, "sticker_media_v1")? {
            return Ok(None);
        }
        read(&tx, p, &self.deployment)
    }

    /// Complete shared order, or unknown before a successful refresh/after reset.
    pub fn installed_sticker_packs(
        &self,
        db: &Storage,
    ) -> Result<Option<Vec<p::StickerPackPreview>>, StorageError> {
        self.catalog(db, |tx, p, d| {
            if !known(tx, p, d, "installed")? {
                return Ok(None);
            }
            let mut stmt = tx.prepare(
                "SELECT * FROM sticker_packs_v1 WHERE principal=? AND deployment=?
                 AND ordinal IS NOT NULL ORDER BY ordinal LIMIT 513",
            )?;
            let mut rows = stmt.query((p, d))?;
            let mut packs = Vec::new();
            while let Some(row) = rows.next()? {
                if packs.len() >= 512 {
                    return Err(IntentConflict);
                }
                let mut pack = summary(row)?;
                pack.covers = items(tx, p, d, "cover", pack.id, 5)?;
                packs.push(pack);
            }
            Ok(Some(packs))
        })
    }

    /// Only a full detail disclosure supplies members. Covers are not members.
    pub fn sticker_pack(
        &self,
        db: &Storage,
        id: i64,
    ) -> Result<Option<p::StickerPackDetail>, StorageError> {
        if id <= 0 {
            return Err(IntentConflict);
        }
        self.catalog(db, |tx, p, d| {
            let mut stmt = tx.prepare(
                "SELECT * FROM sticker_packs_v1 WHERE principal=? AND deployment=?
                 AND pack_id=? AND detail=1",
            )?;
            let mut rows = stmt.query((p, d, id))?;
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            let pack = summary(row)?;
            let stickers = items(tx, p, d, "member", id, 100)?;
            if pack.sticker_count as usize != stickers.len() {
                return Err(IntentConflict);
            }
            Ok(Some(p::StickerPackDetail {
                id,
                name: pack.name,
                short_name: pack.short_name,
                kind: pack.kind,
                owner_id: pack.owner_id,
                pack_revision: pack.pack_revision,
                published: pack.published,
                is_installed: row.get("installed")?,
                sticker_count: pack.sticker_count,
                stickers,
            }))
        })
    }

    /// Private recents; `Some([])` is a confirmed empty result.
    pub fn recent_stickers(
        &self,
        db: &Storage,
    ) -> Result<Option<Vec<p::StickerView>>, StorageError> {
        self.catalog(db, |tx, p, d| {
            known(tx, p, d, "recent")?
                .then(|| items(tx, p, d, "recent", 0, 200))
                .transpose()
        })
    }

    /// Private favorites; `None` means unknown, not empty.
    pub fn favorite_stickers(
        &self,
        db: &Storage,
    ) -> Result<Option<Vec<p::StickerView>>, StorageError> {
        self.catalog(db, |tx, p, d| {
            known(tx, p, d, "favorite")?
                .then(|| items(tx, p, d, "favorite", 0, 100))
                .transpose()
        })
    }

    /// Read only the requested catalog lane. Never resolve a pin via head,
    /// message membership, another collection or file access.
    pub fn sticker_asset(
        &self,
        db: &Storage,
        id: i64,
        pin: Option<u64>,
    ) -> Result<Option<p::StickerView>, StorageError> {
        if id <= 0 || pin == Some(0) {
            return Err(IntentConflict);
        }
        self.catalog(db, |tx, p, d| {
            let lane = if pin.is_some() { "exact" } else { "head" };
            Ok(tx
                .query_row(
                    "SELECT * FROM sticker_items_v1 JOIN sticker_media_v1
                 USING(principal,deployment,asset_id,version)
                 WHERE principal=?1 AND deployment=?2 AND lane=?3 AND asset_id=?4
                 AND (?5 IS NULL OR version=?5)",
                    params![p, d, lane, id, pin.map(u64::to_be_bytes)],
                    item,
                )
                .optional()?)
        })
    }
}

pub(super) fn summary(row: &rusqlite::Row<'_>) -> rusqlite::Result<p::StickerPackPreview> {
    Ok(p::StickerPackPreview {
        id: row.get("pack_id")?,
        owner_id: row.get("owner")?,
        kind: row.get("kind")?,
        published: row.get("published")?,
        pack_revision: u64::from_be_bytes(row.get("revision")?),
        name: row.get("name")?,
        short_name: row.get("short_name")?,
        sticker_count: row.get("total")?,
        covers: vec![],
    })
}

fn known(tx: &Transaction<'_>, p: &str, d: &str, lane: &str) -> Result<bool, StorageError> {
    Ok(tx.query_row("SELECT CASE ? WHEN 'installed' THEN installed WHEN 'recent' THEN recent WHEN 'favorite' THEN favorite END
        FROM sticker_lists_v1 WHERE principal=? AND deployment=?", (lane,p,d), |r| r.get(0)).optional()?.unwrap_or(false))
}

fn items(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    lane: &str,
    pack: i64,
    limit: usize,
) -> Result<Vec<p::StickerView>, StorageError> {
    // A left join fails closed on missing output rows (e.g. old partial caches).
    let mut stmt = tx.prepare("SELECT *, m.asset_id AS disclosed FROM sticker_items_v1 LEFT JOIN sticker_media_v1 m USING(principal,deployment,asset_id,version)
        WHERE principal=? AND deployment=? AND lane=? AND pack_id=? ORDER BY ordinal LIMIT ?")?;
    let bound = i64::try_from(limit)
        .map_err(|_| IntentConflict)?
        .checked_add(1)
        .ok_or(IntentConflict)?;
    let rows = stmt.query_map((p, d, lane, pack, bound), |row| {
        row.get::<_, i64>("disclosed")?;
        item(row)
    })?;
    let result = rows.collect::<Result<Vec<_>, _>>()?;
    if result.len() > limit {
        return Err(IntentConflict);
    }
    Ok(result)
}
