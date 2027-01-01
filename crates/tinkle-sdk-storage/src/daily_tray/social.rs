//! Viewer-relative bodies. These rows never authorize a file transfer.
use super::*;
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug)]
pub enum Collection {
    Active(i64),
    Archive,
    Profile(i64),
    Feed,
}

pub struct Body {
    pub item: i64,
    pub revision: u64,
    pub media: [u8; 32],
    pub bytes: Vec<u8>,
    pub seen: bool,
}

impl Collection {
    fn kind(self) -> i64 {
        match self {
            Self::Active(_) | Self::Archive => 1,
            _ => 2,
        }
    }
}

impl DailyTrayScope {
    pub(super) fn replace_social(
        &self,
        tx: &Transaction<'_>,
        session: u128,
        lists: Vec<(Collection, Vec<Body>)>,
    ) -> Result<(), StorageError> {
        let (p, d) = self.keys();
        tx.execute(
            "DELETE FROM social_lists_v1 WHERE principal=? AND deployment=?",
            self.keys(),
        )?;
        let recipient = tx.table_exists(None, "publication_views_v1")?;
        let mut disclosed = std::collections::HashMap::new();
        for (collection, rows) in lists {
            let key = format!("{collection:?}");
            let kind = collection.kind();
            tx.execute(
                "INSERT INTO social_lists_v1 VALUES(?,?,?,?,?,?,?)",
                params![
                    p,
                    d,
                    key,
                    sql_count(rows.len())?,
                    self.runtime,
                    session.to_be_bytes(),
                    kind == 2
                ],
            )?;
            for (ordinal, row) in rows.into_iter().enumerate() {
                let revision = row.revision.to_be_bytes();
                let digest: [u8; 32] = Sha256::digest(&row.bytes).into();
                let id = row.item;
                if disclosed
                    .insert((kind, id), (revision, digest))
                    .is_some_and(|prior| prior != (revision, digest))
                {
                    return Err(CacheScopeChanged);
                }
                let stale = recipient && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM publication_views_v1 v
                     LEFT JOIN publication_identity_v1 i USING(principal,deployment,kind,item)
                     LEFT JOIN publication_withheld_v1 w USING(principal,deployment,kind,item)
                     WHERE v.principal=? AND v.deployment=? AND v.kind=? AND v.item=?
                     AND (v.removed>=?5 OR v.revision>?5 OR w.revision>?5 OR (i.revision=?5 AND i.digest<>?6)))",
                    params![p,d,kind,id,revision,digest],
                    |r|r.get::<_,bool>(0),
                )?;
                if stale || row.revision == 0 || id <= 0 {
                    return Err(CacheScopeChanged);
                }
                let proof = params![p, d, kind, id, revision, digest, row.media];
                tx.execute("INSERT INTO publication_access_v1(principal,deployment,kind,item,revision,digest,media)
                    VALUES(?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET revision=excluded.revision,
                    digest=excluded.digest,media=excluded.media WHERE excluded.revision>revision
                    AND excluded.revision>removed AND (media IS NULL OR media=excluded.media)",proof)?;
                if !tx.query_row("SELECT EXISTS(SELECT 1 FROM publication_access_v1 WHERE principal=? AND deployment=?
                    AND kind=? AND item=? AND revision=? AND digest=? AND media=? AND revision>removed)",proof,|r|r.get::<_,bool>(0))? {
                    return Err(CacheScopeChanged)
                }
                let seen=row.seen || kind==1 && recipient && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM publication_views_v1 WHERE principal=? AND deployment=? AND kind=1 AND item=? AND seen=1)",
                    params![p,d,id],|r|r.get::<_,bool>(0))?;
                if seen && kind == 1 {
                    tx.execute(
                        "INSERT OR IGNORE INTO social_seen_v1 VALUES(?,?,?)",
                        params![p, d, id],
                    )?;
                }
                tx.execute(
                    "INSERT INTO social_rows_v1 VALUES(?,?,?,?,?,?,?,?,?)",
                    params![
                        p,
                        d,
                        key,
                        sql_count(ordinal)?,
                        kind,
                        id,
                        revision,
                        digest,
                        row.bytes
                    ],
                )?;
            }
        }
        Ok(())
    }
}

pub struct LocalRows {
    pub total: usize,
    pub rows: Vec<(Vec<u8>, bool)>,
}

/// A removed item breaks completeness in every collection that contained it.
/// Retire those rows in the negative transaction, not after the repair RPC.
pub(crate) fn withdraw_item(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    kind: i64,
    id: i64,
    floor: Option<u64>,
) -> Result<(), StorageError> {
    let removed=tx.execute(
        "DELETE FROM social_lists_v1 WHERE principal=?1 AND deployment=?2 AND collection IN (
            SELECT collection FROM social_rows_v1 WHERE principal=?1 AND deployment=?2 AND kind=?3 AND item=?4
            AND (?5 IS NULL OR revision<=?5))",
        params![p,d,kind,id,floor.map(u64::to_be_bytes)])?;
    if removed != 0 {
        if kind == 1 {
            withdraw_tx(tx, p, d)?;
        } else {
            tx.execute("UPDATE daily_tray_v1 SET version=version+1,epoch=epoch+1 WHERE principal=? AND deployment=?",(p,d))?;
        }
    }
    Ok(())
}

impl Storage {
    pub fn social_rows(
        &self,
        viewer: (&str, &str, &str, u128),
        revision: i64,
        collection: Collection,
        offset: usize,
        limit: usize,
    ) -> Result<Option<LocalRows>, StorageError> {
        let (p, d, account, session) = viewer;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let scope = DailyTrayScope::identify(&tx, p, d, account)?;
        expire(&tx, p)?;
        if chat_queries::observation_revision(&tx, p)? != revision
            || scope.pending(&tx)?
            || collection.kind() == 1 && scope.rows(&tx, session)?.is_none()
        {
            tx.commit()?;
            return Ok(None);
        }
        let key = format!("{collection:?}");
        let Some(total)=tx.query_row("SELECT size FROM social_lists_v1 WHERE principal=? AND deployment=? AND collection=? AND runtime=? AND session=?",
            params![p,d,key,scope.runtime,session.to_be_bytes()],|r|r.get::<_,usize>(0)).optional()? else {return Ok(None)};
        let mut stmt=tx.prepare("SELECT r.ordinal,r.body,r.digest,s.item IS NOT NULL FROM social_rows_v1 r
            JOIN publication_access_v1 a USING(principal,deployment,kind,item)
            LEFT JOIN social_seen_v1 s ON r.kind=1 AND r.principal=s.principal AND r.deployment=s.deployment AND r.item=s.item
            WHERE r.principal=? AND r.deployment=? AND r.collection=? AND r.revision=a.revision
            AND r.revision>a.removed AND r.digest=a.digest ORDER BY r.ordinal")?;
        let mut rows = stmt.query(params![p, d, key])?;
        let mut result = Vec::new();
        for n in 0..total {
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            if row.get::<_, usize>(0)? != n {
                return Err(CacheScopeChanged);
            }
            if n >= offset && result.len() < limit {
                let bytes: Vec<u8> = row.get(1)?;
                if Sha256::digest(&bytes)[..] != row.get::<_, [u8; 32]>(2)? {
                    return Err(CacheScopeChanged);
                }
                result.push((bytes, row.get(3)?));
            }
        }
        if rows.next()?.is_some() || offset > total {
            return Err(CacheScopeChanged);
        }
        Ok(Some(LocalRows {
            total,
            rows: result,
        }))
    }
}
