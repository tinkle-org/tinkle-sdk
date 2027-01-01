//! Installation-local catalog projections. These IDs never enter file membership.
use super::*;
use std::collections::HashSet;
use tinkle_sdk_schema::proto as p;
use StorageError::IntentConflict;

#[path = "stickers/clocks.rs"]
mod clocks;
pub(super) use clocks::migrate as migrate_clocks;
#[path = "stickers/collections.rs"]
mod collections;
pub use collections::{
    LocalStickerPackPreview, StickerCollectionRead, StickerPackCollection, StickerPackRows,
    StickerPackSearch, StickerPackWindow, StickerSearchRows, StickerSearchWindow,
};
#[path = "stickers/details.rs"]
mod details;
pub use details::{LocalOwnedSticker, StickerPackDetails};
#[path = "stickers/discovery.rs"]
mod discovery;
#[path = "stickers/snapshot.rs"]
mod snapshot;
pub(super) use snapshot::catalog_clock;
pub use snapshot::{LocalSticker, LocalStickerLibrary, LocalStickerPack};

// Ordinary foreground discovery has no recipient position. Both an initial cut
// and a reset retire the old collections, including confirmed empty ones.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sticker_lists_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    installed INTEGER NOT NULL DEFAULT 0, recent INTEGER NOT NULL DEFAULT 0,
    favorite INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(principal,deployment));
CREATE TABLE IF NOT EXISTS sticker_scope_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, account TEXT, database_id TEXT NOT NULL,
    serial INTEGER NOT NULL CHECK(typeof(serial)='integer' AND serial>0),
    PRIMARY KEY(principal,deployment),
    FOREIGN KEY(principal,deployment) REFERENCES sticker_lists_v1 ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS sticker_cut_v1 AFTER INSERT ON recipient_updates_v1
    WHEN NEW.pending=1 BEGIN
    DELETE FROM sticker_lists_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS sticker_reset_v1 AFTER UPDATE OF pending ON recipient_updates_v1
    WHEN NEW.pending=1 BEGIN
    DELETE FROM sticker_lists_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS sticker_revision_v1 AFTER UPDATE ON sticker_lists_v1 BEGIN
    INSERT INTO chat_revisions VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS sticker_withdrawal_v1 AFTER DELETE ON sticker_lists_v1 BEGIN
    INSERT INTO chat_revisions VALUES(OLD.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS sticker_publish_v1 AFTER UPDATE OF pending ON recipient_updates_v1
    WHEN OLD.pending=1 AND NEW.pending<>1 AND EXISTS(
        SELECT 1 FROM sticker_lists_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment)
    BEGIN
    INSERT INTO chat_revisions VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TABLE IF NOT EXISTS sticker_packs_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, pack_id INTEGER NOT NULL,
    kind INTEGER NOT NULL, owner INTEGER NOT NULL, published INTEGER NOT NULL,
    revision BLOB NOT NULL, name TEXT NOT NULL, short_name TEXT NOT NULL,
    total INTEGER NOT NULL, ordinal INTEGER, installed INTEGER NOT NULL, detail INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment,pack_id), UNIQUE(principal,deployment,ordinal),
    FOREIGN KEY(principal,deployment) REFERENCES sticker_lists_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS sticker_items_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    lane TEXT NOT NULL CHECK(lane IN ('cover','member','head','exact','recent','favorite')),
    pack_id INTEGER NOT NULL, ordinal INTEGER NOT NULL,
    asset_id INTEGER NOT NULL, version BLOB NOT NULL, kind INTEGER NOT NULL,
    owner INTEGER NOT NULL, main INTEGER NOT NULL, fallback TEXT NOT NULL, premium INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment,lane,pack_id,asset_id,version),
    FOREIGN KEY(principal,deployment) REFERENCES sticker_lists_v1 ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS sticker_identity_v1 ON sticker_items_v1(principal,deployment,asset_id,version);
CREATE TRIGGER IF NOT EXISTS sticker_pack_eviction_v1 AFTER DELETE ON sticker_packs_v1 BEGIN
    DELETE FROM sticker_items_v1 WHERE principal=OLD.principal AND deployment=OLD.deployment
        AND pack_id=OLD.pack_id;
END;";

/// Upgrade an existing catalog or install one with the first accepted disclosure.
pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch(SCHEMA)?;
    tx.execute_batch(collections::SCHEMA)?;
    tx.execute_batch(snapshot::MEDIA)?;
    tx.execute_batch(discovery::SCHEMA)?;
    clocks::install(tx)
}

/// A page's typed disclosures. None for a list means no read, not an empty list.
pub struct StickerRefresh {
    pass: Pass,
    deployment: String,
    revision: i64,
    proof: DialogCacheFence,
    account: Option<String>,
    serial: i64,
    /// Both kinds in shared display order.
    pub installed: Option<Vec<p::InstalledPackEntry>>,
    /// An exact pack or a definitive not-found result.
    pub packs: Vec<(i64, Option<p::StickerPackDetail>)>,
    /// ID, optional requested immutable version, and independently disclosed result.
    pub assets: Vec<(i64, Option<u64>, Option<p::StickerView>)>,
    /// Most recent first.
    pub recent: Option<Vec<p::StickerView>>,
    /// Complete favorites in response order.
    pub favorite: Option<Vec<p::StickerView>>,
    /// A completed independent traversal or withdrawal, never a partial network page.
    pub collection: Option<StickerCollectionRead>,
    /// An exact short-name result can retire a previous mapping, not the old pack itself.
    pub lookup: Option<(String, Option<i64>)>,
}

/// One bounded discovery turn. A missing detail is never filled from covers.
pub enum StickerDiscovery {
    Collections,
    Pack(i64, u64),
    Exact(Vec<p::AssetReference>),
    Heads(Vec<i64>),
    Complete,
}

impl Position {
    /// Bind catalog reads to the pre-list pass, installation and projection proof.
    pub fn sticker_refresh(
        &self,
        db: &Storage,
        pass: &Pass,
        deployment: &str,
    ) -> Result<StickerRefresh, StorageError> {
        check_account_principal(&pass.principal)?;
        self.check_sender_scope(db, pass, deployment)?;
        self.catalog_read(db, self.installation.as_ref().map(|v| v.account.clone()))
    }

    /// Ordinary discovery and an interrupted build do not have a pollable token.
    pub fn foreground_stickers(
        &self,
        db: &Storage,
        account: String,
    ) -> Result<StickerRefresh, StorageError> {
        if !valid_account_scope_key(&account)
            || self
                .installation
                .as_ref()
                .is_some_and(|view| view.account != account)
        {
            return Err(StorageError::CacheScopeChanged);
        }
        self.catalog_read(db, Some(account))
    }

    fn catalog_read(
        &self,
        db: &Storage,
        account: Option<String>,
    ) -> Result<StickerRefresh, StorageError> {
        let pass = &self.pass;
        let deployment = &self.deployment;
        check_account_principal(&pass.principal)?;
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        let serial = snapshot::serial(&tx, &pass.principal, deployment, account.as_deref())?;
        if serial != self.sticker_serial {
            return Err(StorageError::CacheScopeChanged);
        }
        discovery::check_scope(&tx, &pass.principal, deployment, account.as_deref())?;
        Ok(StickerRefresh {
            pass: pass.clone(),
            deployment: deployment.clone(),
            revision: self.revision,
            proof: self.proof.clone(),
            account,
            serial,
            installed: None,
            packs: Vec::new(),
            assets: Vec::new(),
            recent: None,
            favorite: None,
            collection: None,
            lookup: None,
        })
    }

    /// A discovery read changes only the presentation cache, never recipient progress.
    pub fn commit_foreground_stickers(
        &self,
        db: &Storage,
        views: &StickerRefresh,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.commit_sticker_turn(db, views, current).map(|_| ())
    }

    /// Return the committed serial and whether an empty order also has no
    /// retained work. A competing writer invalidates the sweep's continuation.
    pub fn commit_sticker_turn(
        &self,
        db: &Storage,
        views: &StickerRefresh,
        current: impl FnOnce() -> bool,
    ) -> Result<(i64, bool), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        if views.account.is_none() {
            return Err(StorageError::CacheScopeChanged);
        }
        views.commit(&tx, self)?;
        let serial = catalog_clock(&tx, &self.pass.principal, &self.deployment)?;
        let empty = views.installed.as_ref().is_some_and(Vec::is_empty)
            && matches!(
                discovery::next(&tx, views, 0, (0, 0))?,
                StickerDiscovery::Complete
            );
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok((serial, empty))
    }
}

impl StickerRefresh {
    /// Terminal refusal withdraws private disclosures without fabricating empty
    /// collections, touching message pins or acknowledging the denied page.
    pub fn withdraw_catalog(
        self,
        db: &Storage,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.pass.check(&tx)?;
        let p = &self.pass.principal;
        let revision = tx
            .query_row(
                "SELECT revision FROM recipient_updates_v1 WHERE principal=? AND deployment=?",
                (p, &self.deployment),
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or_default();
        if Storage::cache_incarnation(&tx, p)? != self.pass.incarnation
            || revision != self.revision
            || snapshot::serial(&tx, p, &self.deployment, self.account.as_deref())? != self.serial
        {
            return Err(StorageError::CacheScopeChanged);
        }
        discovery::check_scope(&tx, p, &self.deployment, self.account.as_deref())?;
        if self.serial != 0 {
            tx.execute(
                "DELETE FROM sticker_lists_v1 WHERE principal=? AND deployment=?",
                (p, &self.deployment),
            )?;
        }
        discovery::forget(&tx, p, &self.deployment)?;
        if tx.table_exists(None, "sticker_head_recheck_v1")? {
            tx.execute(
                "DELETE FROM sticker_head_recheck_v1 WHERE principal=? AND deployment=?",
                (p, &self.deployment),
            )?;
        }
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Every disclosed asset, including previews and exact pack members.
    pub fn items(&self) -> impl Iterator<Item = &p::StickerView> {
        let members = self.packs.iter().filter_map(|x| x.1.as_ref());
        let covers = self
            .installed
            .iter()
            .flatten()
            .filter_map(|x| x.pack.as_ref());
        self.recent
            .iter()
            .chain(&self.favorite)
            .flatten()
            .chain(self.assets.iter().filter_map(|x| x.2.as_ref()))
            .chain(members.flat_map(|v| &v.stickers))
            .chain(covers.flat_map(|v| &v.covers))
            .chain(
                self.collection
                    .iter()
                    .flat_map(StickerCollectionRead::covers),
            )
    }

    pub(super) fn commit(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        if self.pass != pos.pass
            || self.deployment != pos.deployment
            || self.revision != pos.revision
            || self.proof != pos.proof
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let p = &self.pass.principal;
        let d = &self.deployment;
        if self.packs.len() + self.assets.len() > 32
            || self.installed.as_ref().is_some_and(|v| v.len() > 512)
            || self.recent.as_ref().is_some_and(|v| v.len() > 200)
            || self.favorite.as_ref().is_some_and(|v| v.len() > 100)
        {
            return Err(IntentConflict);
        }
        install(tx)?;
        if snapshot::serial(tx, p, d, self.account.as_deref())? != self.serial {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.execute(
            "INSERT INTO sticker_lists_v1(principal,deployment) VALUES(?,?) ON CONFLICT DO NOTHING",
            (p, d),
        )?;
        let database = Storage::authored_database_id(tx)?;
        tx.execute(
            "INSERT INTO sticker_scope_v1 VALUES(?1,?2,?3,?4,
                coalesce((SELECT revision FROM chat_revisions WHERE principal=?1),0)+1)
             ON CONFLICT(principal,deployment) DO UPDATE SET serial=serial+1",
            params![p, d, self.account, database],
        )?;
        // Compare against the old snapshot before any list replacement can
        // discard the last copy of an immutable identity.
        for item in self.items() {
            self.check_identity(tx, item, false)?;
            discovery::check_retained(tx, self, item)?;
            clocks::observe(tx, self, &database, item)?;
            snapshot::merge(tx, p, d, item)?;
        }
        if let Some((name, result)) = &self.lookup {
            if !result.is_none_or(|id| {
                self.packs.iter().any(|(found, detail)| {
                    id == *found
                        && detail
                            .as_ref()
                            .is_some_and(|pack| pack.short_name.eq_ignore_ascii_case(name))
                })
            }) {
                return Err(IntentConflict);
            }
            details::withdraw_alias(tx, p, d, name, *result)?;
        }
        if let Some(installed) = &self.installed {
            tx.execute(
                "DELETE FROM sticker_collections_v1 WHERE principal=? AND deployment=? AND collection='search'",
                (p,d),
            )?;
            tx.execute(
                "UPDATE sticker_packs_v1 SET ordinal=NULL,installed=0 WHERE principal=? AND deployment=?",
                (p, d),
            )?;
            let mut seen = HashSet::new();
            for (ordinal, entry) in (0i64..).zip(installed) {
                let v = entry.pack.as_ref().ok_or(IntentConflict)?;
                if !seen.insert(v.id) || !v.published || v.covers.len() > 5 {
                    return Err(IntentConflict);
                }
                self.pack(tx, v, Some(ordinal), true, None)?;
            }
        }
        if let Some(list) = &self.collection {
            list.replace(tx, self)?;
        }
        for (id, detail) in &self.packs {
            discovery::finish_pack(tx, self, *id, detail.as_ref())?;
            let ordinal: Option<i64> = tx.query_row(
                "SELECT ordinal FROM sticker_packs_v1 WHERE principal=? AND deployment=? AND pack_id=?",
                (p, d, id), |r| r.get(0),
            ).optional()?.flatten();
            let installed = detail.as_ref().is_some_and(|v| v.is_installed);
            if *id <= 0 || self.installed.is_some() && installed != ordinal.is_some() {
                return Err(IntentConflict);
            }
            if let Some(v) = detail {
                if v.id != *id
                    || installed && !v.published
                    || v.sticker_count as usize != v.stickers.len()
                    || self.installed.iter().flatten().any(|entry| {
                        entry.pack.as_ref().is_some_and(|preview| {
                            preview.id == *id && preview.pack_revision != v.pack_revision
                        })
                    })
                {
                    return Err(IntentConflict);
                }
                if installed != ordinal.is_some() {
                    // Neither a join nor a departure establishes the resulting shared order.
                    tx.execute(
                        "UPDATE sticker_lists_v1 SET installed=0 WHERE principal=? AND deployment=?",
                        (p, d),
                    )?;
                }
                let summary = p::StickerPackPreview {
                    id: *id,
                    owner_id: v.owner_id,
                    kind: v.kind,
                    name: v.name.clone(),
                    short_name: v.short_name.clone(),
                    sticker_count: v.sticker_count,
                    published: v.published,
                    pack_revision: v.pack_revision,
                    covers: vec![],
                };
                self.pack(
                    tx,
                    &summary,
                    ordinal.filter(|_| installed),
                    installed,
                    Some(&v.stickers),
                )?;
            } else {
                if ordinal.is_some() {
                    tx.execute(
                        "UPDATE sticker_lists_v1 SET installed=0 WHERE principal=? AND deployment=?",
                        (p,d),
                    )?;
                }
                tx.execute(
                    "DELETE FROM sticker_packs_v1 WHERE principal=? AND deployment=? AND pack_id=?",
                    (p, d, id),
                )?;
            }
        }
        for (lane, list) in [("recent", &self.recent), ("favorite", &self.favorite)] {
            if let Some(list) = list {
                tx.execute(
                    "DELETE FROM sticker_items_v1 WHERE principal=? AND deployment=? AND lane=?",
                    (p, d, lane),
                )?;
                self.write_items(tx, lane, None, list)?;
            }
        }
        for (id, pin, item) in &self.assets {
            let lane = if pin.is_some() { "exact" } else { "head" };
            let version = pin.map(u64::to_be_bytes);
            if *id <= 0 || *pin == Some(0) {
                return Err(IntentConflict);
            }
            if let Some(v) = item {
                if v.id != *id || pin.is_some_and(|n| n != v.asset_version) {
                    return Err(IntentConflict);
                }
                if pin.is_none() {
                    self.check_identity(tx, v, true)?;
                }
            }
            if let Some(version) = version {
                discovery::retire_legacy(tx, pos, *id, version)?;
            }
            tx.execute(
                "DELETE FROM sticker_items_v1 WHERE principal=?1 AND deployment=?2 AND lane=?3
                 AND asset_id=?4 AND (?5 IS NULL OR version=?5)",
                params![p, d, lane, id, version],
            )?;
            if let Some(v) = item {
                self.write_items(tx, lane, None, std::slice::from_ref(v))?;
            } else if let Some(version) = version {
                self.withdraw(tx, *id, version)?;
            }
            if let Some(version) = version {
                discovery::finish_asset(tx, self, *id, version)?;
            } else {
                tx.execute(
                    "DELETE FROM sticker_head_recheck_v1 WHERE principal=? AND deployment=?
                    AND account=? AND database_id=? AND asset_id=?",
                    params![p, d, self.account, database, id],
                )?;
            }
        }
        collections::prune(tx, p, d)?;
        if tx.execute(
            "UPDATE sticker_lists_v1 SET installed=installed OR ?, recent=recent OR ?,
             favorite=favorite OR ? WHERE principal=? AND deployment=?",
            params![
                self.installed.is_some(),
                self.recent.is_some(),
                self.favorite.is_some(),
                p,
                d
            ],
        )? != 1
        {
            return Err(IntentConflict);
        }
        // An output set is not a disclosure lane. Drop the last copy with its
        // last authorized selector, including on pack/list replacement.
        tx.execute(
            "DELETE FROM sticker_media_v1 AS m WHERE principal=? AND deployment=?
             AND NOT EXISTS(SELECT 1 FROM sticker_items_v1 i WHERE i.principal=m.principal
             AND i.deployment=m.deployment AND i.asset_id=m.asset_id AND i.version=m.version)",
            (p, d),
        )?;
        Ok(())
    }

    fn pack(
        &self,
        tx: &Transaction<'_>,
        v: &p::StickerPackPreview,
        ordinal: Option<i64>,
        installed: bool,
        members: Option<&[p::StickerView]>,
    ) -> Result<(), StorageError> {
        let p = &self.pass.principal;
        let d = &self.deployment;
        if v.id <= 0
            || v.owner_id <= 0
            || !matches!(v.kind, 1 | 2)
            || v.pack_revision == 0
            || !(0..=100).contains(&v.sticker_count)
            || v.covers.len() > v.sticker_count as usize
            || v.published && v.sticker_count == 0
            || !v.published && *p != format!("user:{}", v.owner_id)
            || !(1..=100).contains(&v.name.chars().count())
            || !(5..=32).contains(&v.short_name.len())
            || !v.short_name.as_bytes()[0].is_ascii_alphabetic()
            || !v
                .short_name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(IntentConflict);
        }
        // Equal revisions can change viewer placement, never pack metadata or pins.
        let rev = v.pack_revision.to_be_bytes();
        let old = tx.query_row(
            "SELECT revision,detail FROM sticker_packs_v1 WHERE principal=? AND deployment=? AND pack_id=?",
            (p,d,v.id), |r| Ok((r.get::<_, [u8;8]>(0)?,r.get::<_,bool>(1)?)),
        ).optional()?;
        let same = old.is_some_and(|(n, _)| n == rev);
        let retain = same && old.is_some_and(|(_, detail)| detail);
        if tx.execute(
            "INSERT INTO sticker_packs_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(principal,deployment,pack_id) DO UPDATE SET
             published=excluded.published, revision=excluded.revision, name=excluded.name,
             short_name=excluded.short_name,total=excluded.total,ordinal=excluded.ordinal,
             installed=excluded.installed,detail=excluded.detail
             WHERE owner=excluded.owner AND kind=excluded.kind AND (revision<excluded.revision OR
             (revision=excluded.revision AND name=excluded.name AND short_name=excluded.short_name
              AND total=excluded.total AND published=excluded.published))",
            params![
                p,
                d,
                v.id,
                v.kind,
                v.owner_id,
                v.published,
                rev,
                v.name,
                v.short_name,
                v.sticker_count,
                ordinal,
                installed,
                retain || members.is_some()
            ],
        )? != 1
        {
            return Err(IntentConflict);
        }
        if !same {
            tx.execute(
                "DELETE FROM sticker_items_v1 WHERE principal=? AND deployment=? AND pack_id=?",
                (p, d, v.id),
            )?;
        }
        let (lane, items) = match members {
            Some(items) => ("member", items),
            None => ("cover", v.covers.as_slice()),
        };
        if retain {
            for (i, item) in (0i64..).zip(items) {
                let matches: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sticker_items_v1 WHERE principal=? AND deployment=?
                     AND pack_id=? AND lane='member' AND asset_id=? AND version=? AND (? OR ordinal=?))",
                    params![p,d,v.id,item.id,item.asset_version.to_be_bytes(),members.is_none(),i],|r| r.get(0),
                )?;
                if !matches {
                    return Err(IntentConflict);
                }
            }
        }
        tx.execute(
            "DELETE FROM sticker_items_v1 WHERE principal=? AND deployment=? AND pack_id=? AND lane=?",
            (p, d, v.id, lane),
        )?;
        self.write_items(tx, lane, Some(v), items)?;
        if members.is_some()
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sticker_items_v1 c WHERE principal=? AND deployment=?
             AND pack_id=? AND lane='cover' AND NOT EXISTS(SELECT 1 FROM sticker_items_v1 m
             WHERE m.principal=c.principal AND m.deployment=c.deployment AND m.pack_id=c.pack_id
             AND m.lane='member' AND m.asset_id=c.asset_id AND m.version=c.version))",
                (p, d, v.id),
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(IntentConflict);
        }
        Ok(())
    }

    fn check_identity(
        &self,
        tx: &Transaction<'_>,
        v: &p::StickerView,
        head: bool,
    ) -> Result<(), StorageError> {
        let conflict: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sticker_items_v1 WHERE principal=? AND deployment=? AND asset_id=?
             AND (owner<>? OR kind<>? OR (version=? AND (main<>? OR fallback<>?))
             OR (lane='head' AND version>? AND ?)))",
            params![self.pass.principal,self.deployment,v.id,v.owner_id,v.kind,v.asset_version.to_be_bytes(),
                v.file_id,v.fallback_text,v.asset_version.to_be_bytes(),head], |r| r.get(0),
        )?;
        if conflict {
            return Err(IntentConflict);
        }
        Ok(())
    }

    fn write_items(
        &self,
        tx: &Transaction<'_>,
        lane: &str,
        pack: Option<&p::StickerPackPreview>,
        items: &[p::StickerView],
    ) -> Result<(), StorageError> {
        let mut seen = HashSet::new();
        let mut insert =
            tx.prepare("INSERT INTO sticker_items_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)")?;
        for (ordinal, v) in (0i64..).zip(items) {
            if v.id <= 0
                || v.file_id <= 0
                || v.owner_id <= 0
                || v.asset_version == 0
                || v.representation_revision == Some(0)
                || !seen.insert(v.id)
                || pack.is_some_and(|x| x.kind != v.kind || x.owner_id != v.owner_id)
                || !matches!((v.kind, v.fallback_text.len()), (1, 0) | (2, 1..=64))
            {
                return Err(IntentConflict);
            }
            self.check_identity(tx, v, false)?;
            if insert.execute(params![
                self.pass.principal,
                self.deployment,
                lane,
                pack.map_or(0, |x| x.id),
                ordinal,
                v.id,
                v.asset_version.to_be_bytes(),
                v.kind,
                v.owner_id,
                v.file_id,
                v.fallback_text,
                v.is_premium
            ])? != 1
            {
                return Err(IntentConflict);
            }
        }
        Ok(())
    }

    fn withdraw(
        &self,
        tx: &Transaction<'_>,
        id: i64,
        version: [u8; 8],
    ) -> Result<(), StorageError> {
        let p = &self.pass.principal;
        let d = &self.deployment;
        // Never commit contradictory disclosures or leave a pack with a hole.
        let mut stmt = tx.prepare(
            "SELECT lane,pack_id FROM sticker_items_v1
            WHERE principal=? AND deployment=? AND asset_id=? AND version=?",
        )?;
        let mut rows = stmt.query((p, d, id, version))?;
        while let Some(row) = rows.next()? {
            let pack = row.get::<_, i64>(1)?;
            let lane = row.get::<_, String>(0)?;
            let fresh = match lane.as_str() {
                "head" => self.assets.iter().any(|x| x.0 == id && x.1.is_none()),
                "recent" => self.recent.is_some(),
                "favorite" => self.favorite.is_some(),
                "cover" => self.installed.is_some(),
                _ => {
                    self.packs.iter().any(|x| x.0 == pack)
                        || self.installed.as_ref().is_some_and(|list| {
                            list.iter()
                                .any(|x| x.pack.as_ref().is_some_and(|v| v.id == pack))
                        })
                }
            };
            if fresh {
                return Err(IntentConflict);
            }
            if matches!(lane.as_str(), "recent" | "favorite") {
                // Pruning a pin is not a complete private collection read.
                tx.execute(
                    "UPDATE sticker_lists_v1 SET recent=recent AND ?1<>'recent',
                     favorite=favorite AND ?1<>'favorite' WHERE principal=?2 AND deployment=?3",
                    (&lane, p, d),
                )?;
            } else if pack != 0 {
                tx.execute(
                    "UPDATE sticker_lists_v1 SET installed=0 WHERE principal=?1 AND deployment=?2
                     AND EXISTS(SELECT 1 FROM sticker_packs_v1 WHERE principal=?1 AND deployment=?2
                     AND pack_id=?3 AND ordinal IS NOT NULL)",
                    (p, d, pack),
                )?;
            }
        }
        tx.execute("DELETE FROM sticker_packs_v1 WHERE principal=?1 AND deployment=?2 AND pack_id IN
            (SELECT pack_id FROM sticker_items_v1 WHERE principal=?1 AND deployment=?2 AND asset_id=?3 AND version=?4)",
            (p,d,id,version))?;
        tx.execute("DELETE FROM sticker_items_v1 WHERE principal=? AND deployment=? AND asset_id=? AND version=?",
            (p,d,id,version))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "stickers_tests.rs"]
mod tests;
