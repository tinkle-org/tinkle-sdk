//! A pack can have several independent positions. A preview never establishes membership
//! in another collection or replaces the exact members of an equally revised detail.
use super::*;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sticker_collections_v1(
 principal TEXT NOT NULL, deployment TEXT NOT NULL, collection TEXT NOT NULL,
 total INTEGER NOT NULL CHECK(total BETWEEN 0 AND 512),
 PRIMARY KEY(principal,deployment,collection),
 FOREIGN KEY(principal,deployment) REFERENCES sticker_lists_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS sticker_positions_v1(
 principal TEXT NOT NULL, deployment TEXT NOT NULL, collection TEXT NOT NULL,
 ordinal INTEGER NOT NULL, pack_id INTEGER NOT NULL, archived_ms INTEGER,
 PRIMARY KEY(principal,deployment,collection,ordinal),
 UNIQUE(principal,deployment,collection,pack_id),
 FOREIGN KEY(principal,deployment,collection) REFERENCES sticker_collections_v1 ON DELETE CASCADE,
 FOREIGN KEY(principal,deployment,pack_id) REFERENCES sticker_packs_v1 ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS sticker_pack_collections_v1
 ON sticker_positions_v1(principal,deployment,pack_id);
CREATE TABLE IF NOT EXISTS sticker_search_v1(
 principal TEXT NOT NULL, deployment TEXT NOT NULL, collection TEXT NOT NULL CHECK(collection='search'),
 selection BLOB NOT NULL CHECK(length(selection)=32), complete INTEGER NOT NULL CHECK(complete IN (0,1)),
 PRIMARY KEY(principal,deployment),
 FOREIGN KEY(principal,deployment,collection) REFERENCES sticker_collections_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS sticker_head_recheck_v1(
 principal TEXT NOT NULL, deployment TEXT NOT NULL, account TEXT NOT NULL, database_id TEXT NOT NULL,
 asset_id INTEGER NOT NULL, PRIMARY KEY(principal,deployment,asset_id),
 FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS sticker_retain_heads_v1 BEFORE DELETE ON sticker_lists_v1
 WHEN EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=OLD.principal
             AND deployment=OLD.deployment AND pending=1) BEGIN
 INSERT OR REPLACE INTO sticker_head_recheck_v1
 SELECT s.principal,s.deployment,s.account,s.database_id,i.asset_id
 FROM sticker_scope_v1 s JOIN sticker_items_v1 i USING(principal,deployment)
 WHERE s.principal=OLD.principal AND s.deployment=OLD.deployment AND s.account IS NOT NULL
 AND i.lane='head' AND 'user:'||i.owner=s.principal;
END;";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StickerPackCollection {
    Owned,
    Archived,
}

impl StickerPackCollection {
    fn name(self) -> &'static str {
        match self {
            Self::Owned => "owned",
            Self::Archived => "archived",
        }
    }
}

pub enum StickerCollectionRead {
    Owned(Vec<p::StickerPackPreview>),
    Archived(Vec<p::ArchivedPackEntry>),
    Published {
        selection: [u8; 32],
        complete: bool,
        packs: Vec<p::StickerPackPreview>,
    },
    Unavailable(StickerPackCollection),
}

impl StickerCollectionRead {
    pub(super) fn covers(&self) -> impl Iterator<Item = &p::StickerView> {
        let (owned, archived): (&[_], &[_]) = match self {
            Self::Owned(packs) | Self::Published { packs, .. } => (packs, &[]),
            Self::Archived(entries) => (&[], entries),
            Self::Unavailable(_) => (&[], &[]),
        };
        owned
            .iter()
            .chain(archived.iter().filter_map(|e| e.pack.as_ref()))
            .flat_map(|v| &v.covers)
    }

    pub(super) fn replace(
        &self,
        tx: &Transaction<'_>,
        views: &StickerRefresh,
    ) -> Result<(), StorageError> {
        let p = &views.pass.principal;
        let d = &views.deployment;
        let (key, total) = match self {
            Self::Owned(packs) => (StickerPackCollection::Owned.name(), packs.len()),
            Self::Archived(entries) => (StickerPackCollection::Archived.name(), entries.len()),
            Self::Published { packs, .. } => ("search", packs.len()),
            Self::Unavailable(collection) => (collection.name(), 0),
        };
        if total > 512 || views.account.is_none() {
            return Err(IntentConflict);
        }
        tx.execute("DELETE FROM sticker_collections_v1 WHERE principal=? AND deployment=? AND collection=?", (p,d,key))?;
        if matches!(self, Self::Unavailable(_)) {
            return Ok(());
        }
        tx.execute(
            "INSERT INTO sticker_collections_v1 VALUES(?,?,?,?)",
            (p, d, key, total),
        )?;
        if let Self::Published {
            selection,
            complete,
            ..
        } = self
        {
            tx.execute(
                "INSERT INTO sticker_search_v1 VALUES(?,?,?,?,?)",
                (p, d, key, selection, complete),
            )?;
        }
        let mut seen = HashSet::new();
        let mut names = HashSet::new();
        let mut previous = None;
        for ordinal in 0..total {
            let (pack, archived) = match self {
                Self::Owned(packs) => {
                    let pack = &packs[ordinal];
                    if *p != format!("user:{}", pack.owner_id)
                        || previous.is_some_and(|id| id <= pack.id)
                    {
                        return Err(IntentConflict);
                    }
                    previous = Some(pack.id);
                    (pack, None)
                }
                Self::Archived(entries) => {
                    let entry = &entries[ordinal];
                    let at = entry.uninstalled_at.as_ref().ok_or(IntentConflict)?;
                    if !(0..=253_402_300_799).contains(&at.seconds)
                        || !(0..1_000_000_000).contains(&at.nanos)
                    {
                        return Err(IntentConflict);
                    }
                    (
                        entry.pack.as_ref().ok_or(IntentConflict)?,
                        Some(at.seconds * 1000 + i64::from(at.nanos / 1_000_000)),
                    )
                }
                Self::Published { packs, .. } => {
                    let pack = &packs[ordinal];
                    if !pack.published {
                        return Err(IntentConflict);
                    }
                    (pack, None)
                }
                Self::Unavailable(_) => return Err(IntentConflict),
            };
            if !seen.insert(pack.id)
                || !names.insert(pack.short_name.to_ascii_lowercase())
                || pack.covers.len() > 5
            {
                return Err(IntentConflict);
            }
            let installed: Option<i64> = tx.query_row(
                "SELECT ordinal FROM sticker_packs_v1 WHERE principal=? AND deployment=? AND pack_id=?",
                (p,d,pack.id), |r| r.get(0)
            ).optional()?.flatten();
            if installed.is_some() && (!pack.published || archived.is_some()) {
                return Err(IntentConflict);
            }
            views.pack(tx, pack, installed, installed.is_some(), None)?;
            tx.execute(
                "INSERT INTO sticker_positions_v1 VALUES(?,?,?,?,?,?)",
                (p, d, key, ordinal, pack.id, archived),
            )?;
        }
        Ok(())
    }
}

pub(super) fn prune(tx: &Transaction<'_>, p: &str, d: &str) -> Result<(), StorageError> {
    // A missing row or a reinstallation invalidates coverage. Neither establishes
    // that the rest of this private collection is the complete current list.
    tx.execute(
        "DELETE FROM sticker_collections_v1 AS l WHERE principal=?1 AND deployment=?2
         AND (total<>(SELECT count(*) FROM sticker_positions_v1 a WHERE a.principal=?1
           AND a.deployment=?2 AND a.collection=l.collection) OR
          (collection IN ('archived','search') AND EXISTS(SELECT 1 FROM sticker_positions_v1 a
            JOIN sticker_packs_v1 k USING(principal,deployment,pack_id)
            WHERE a.principal=?1 AND a.deployment=?2 AND a.collection=l.collection
             AND ((a.collection='archived' AND k.installed=1) OR (a.collection='search' AND k.published=0)))))",
        (p,d),
    )?;
    tx.execute(
        "DELETE FROM sticker_packs_v1 AS k WHERE principal=?1 AND deployment=?2 AND ordinal IS NULL
         AND detail=0 AND NOT EXISTS(SELECT 1 FROM sticker_positions_v1 a
           WHERE a.principal=?1 AND a.deployment=?2 AND a.pack_id=k.pack_id)",
        (p, d),
    )?;
    tx.execute(
        "DELETE FROM sticker_items_v1 AS i WHERE principal=?1 AND deployment=?2 AND lane='cover'
         AND NOT EXISTS(SELECT 1 FROM sticker_packs_v1 k WHERE k.principal=?1 AND k.deployment=?2
           AND k.pack_id=i.pack_id AND k.installed=1)
         AND NOT EXISTS(SELECT 1 FROM sticker_positions_v1 a
           WHERE a.principal=?1 AND a.deployment=?2 AND a.pack_id=i.pack_id)",
        (p, d),
    )?;
    Ok(())
}

#[derive(Debug, Eq, PartialEq)]
pub struct LocalStickerPackPreview {
    pub id: i64,
    pub owner_id: i64,
    pub kind: i32,
    pub name: String,
    pub short_name: String,
    pub pack_revision: u64,
    pub published: bool,
    pub sticker_count: i32,
    pub archived_at_millis: Option<i64>,
    pub covers: Vec<LocalSticker>,
}

pub struct StickerPackWindow {
    pub collection: StickerPackCollection,
    pub kind: Option<i32>,
    pub after: Option<i64>,
    pub limit: u32,
}

/// A bounded slice and the last local ordinal if more rows matched.
pub type StickerPackRows = (Vec<LocalStickerPackPreview>, Option<i64>);

pub enum StickerPackSearch {
    Library(String),
    Published([u8; 32]),
}

pub struct StickerSearchWindow {
    pub source: StickerPackSearch,
    pub kind: Option<i32>,
    pub after: Option<i64>,
    pub limit: u32,
}

pub struct StickerSearchRows {
    pub complete: bool,
    pub packs: Vec<LocalStickerPackPreview>,
    pub next: Option<i64>,
}

fn preview(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    row: &rusqlite::Row<'_>,
    collection: Option<StickerPackCollection>,
) -> Result<LocalStickerPackPreview, StorageError> {
    let pack = snapshot::summary(row)?;
    let archived_at_millis: Option<i64> = row.get("archived_ms")?;
    let owner = p == format!("user:{}", pack.owner_id);
    if pack.id <= 0
        || pack.owner_id <= 0
        || pack.pack_revision == 0
        || !matches!(pack.kind, 1 | 2)
        || !(0..=100).contains(&pack.sticker_count)
        || (pack.published && pack.sticker_count == 0)
        || !owner && (!pack.published || collection == Some(StickerPackCollection::Owned))
        || archived_at_millis.is_some() != (collection == Some(StickerPackCollection::Archived))
        || archived_at_millis.is_some_and(|t| t < 0)
    {
        return Err(IntentConflict);
    }
    let covers = snapshot::display_items(tx, p, d, "cover", Some(&pack), 5)?;
    Ok(LocalStickerPackPreview {
        id: pack.id,
        owner_id: pack.owner_id,
        kind: pack.kind,
        name: pack.name,
        short_name: pack.short_name,
        pack_revision: pack.pack_revision,
        published: pack.published,
        sticker_count: pack.sticker_count,
        archived_at_millis,
        covers,
    })
}

impl Storage {
    /// Returns no projection if the collection has never been disclosed or was withdrawn.
    /// The returned key is a local ordinal and is bound to this revision by the client.
    pub fn local_sticker_packs(
        &self,
        p: &str,
        d: &str,
        account: &str,
        revision: i64,
        window: StickerPackWindow,
    ) -> Result<Option<StickerPackRows>, StorageError> {
        check_account_principal(p)?;
        if !(1..=100).contains(&window.limit)
            || window.kind.is_some_and(|k| !matches!(k, 1 | 2))
            || window.after.is_some_and(|n| !(0..512).contains(&n))
        {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if crate::chat_queries::observation_revision(&tx, p)? != revision {
            return Err(StorageError::CacheScopeChanged);
        }
        let key = window.collection.name();
        if snapshot::serial(&tx, p, d, Some(account))? == 0
            || !tx.table_exists(None, "sticker_collections_v1")?
            || !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sticker_collections_v1 l
                 WHERE principal=?1 AND deployment=?2 AND collection=?3
                   AND total=(SELECT count(*) FROM sticker_positions_v1
                      WHERE principal=?1 AND deployment=?2 AND collection=?3))
                 AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1
                     WHERE principal=?1 AND deployment=?2 AND pending=1)",
                (p, d, key),
                |r| r.get::<_, bool>(0),
            )?
        {
            return Ok(None);
        }
        let mut stmt = tx.prepare(
            "SELECT k.*,a.ordinal AS position,a.archived_ms FROM sticker_positions_v1 a
             JOIN sticker_packs_v1 k USING(principal,deployment,pack_id)
             WHERE a.principal=?1 AND a.deployment=?2 AND a.collection=?3 AND a.ordinal>?4
              AND (?5 IS NULL OR k.kind=?5) ORDER BY a.ordinal LIMIT ?6",
        )?;
        let mut rows = stmt.query((
            p,
            d,
            key,
            window.after.unwrap_or(-1),
            window.kind,
            window.limit + 1,
        ))?;
        let mut packs = Vec::new();
        let mut last = None;
        while let Some(row) = rows.next()? {
            if packs.len() == window.limit as usize {
                return Ok(Some((packs, last)));
            }
            last = Some(row.get("position")?);
            packs.push(preview(&tx, p, d, row, Some(window.collection))?);
        }
        Ok(Some((packs, None)))
    }

    /// Search authorized library records or page the last explicitly requested ranking.
    pub fn search_sticker_packs(
        &self,
        p: &str,
        d: &str,
        account: &str,
        revision: i64,
        window: StickerSearchWindow,
    ) -> Result<Option<StickerSearchRows>, StorageError> {
        if !(1..=100).contains(&window.limit) || window.kind.is_some_and(|k| !matches!(k, 1 | 2)) {
            return Err(IntentConflict);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if !details::admitted(&tx, p, d, account, revision)?
            || !tx.table_exists(None, "sticker_search_v1")?
        {
            return Ok(None);
        }
        let (sql, needle, complete) = match window.source {
            StickerPackSearch::Library(query) => {
                if query.trim().is_empty() || query.len() > 512 {
                    return Err(IntentConflict);
                }
                let known = tx.query_row(
                    "SELECT installed AND (SELECT count(*) FROM sticker_collections_v1
                     WHERE principal=?1 AND deployment=?2 AND collection IN ('owned','archived'))=2
                     FROM sticker_lists_v1 WHERE principal=?1 AND deployment=?2",
                    (p, d),
                    |row| row.get::<_, bool>(0),
                )?;
                (
                    "SELECT k.*,k.pack_id AS position,NULL AS archived_ms FROM sticker_packs_v1 k
                  WHERE principal=?1 AND deployment=?2 AND pack_id>?3 AND (?4 IS NULL OR kind=?4)
                  AND (ordinal IS NOT NULL OR EXISTS(SELECT 1 FROM sticker_positions_v1 a
                     WHERE a.principal=?1 AND a.deployment=?2 AND a.pack_id=k.pack_id
                     AND a.collection IN ('owned','archived'))) ORDER BY pack_id LIMIT 1536",
                    Some(query.to_lowercase()),
                    known,
                )
            }
            StickerPackSearch::Published(key) => {
                let Some(complete) = tx.query_row(
                    "SELECT complete FROM sticker_search_v1 WHERE principal=? AND deployment=? AND selection=?",
                    (p,d,key), |row|row.get::<_,bool>(0)).optional()? else {return Ok(None);};
                ("SELECT k.*,a.ordinal AS position,a.archived_ms FROM sticker_positions_v1 a
                  JOIN sticker_packs_v1 k USING(principal,deployment,pack_id)
                  WHERE a.principal=?1 AND a.deployment=?2 AND a.collection='search' AND a.ordinal>?3
                   AND (?4 IS NULL OR k.kind=?4) AND k.published=1 ORDER BY a.ordinal LIMIT 512",None,complete)
            }
        };
        let mut stmt = tx.prepare(sql)?;
        let mut rows = stmt.query((p, d, window.after.unwrap_or(-1), window.kind))?;
        let mut packs = Vec::new();
        let mut last = None;
        while let Some(row) = rows.next()? {
            if let Some(needle) = &needle {
                if !row
                    .get::<_, String>("name")?
                    .to_lowercase()
                    .contains(needle)
                    && !row
                        .get::<_, String>("short_name")?
                        .to_ascii_lowercase()
                        .contains(needle)
                {
                    continue;
                }
            }
            if packs.len() == window.limit as usize {
                return Ok(Some(StickerSearchRows {
                    complete,
                    packs,
                    next: last,
                }));
            }
            last = Some(row.get("position")?);
            packs.push(preview(&tx, p, d, row, None)?);
        }
        Ok(Some(StickerSearchRows {
            complete,
            packs,
            next: None,
        }))
    }
}
