//! Private recipient metadata. No captions, media, audience lists or read grants.
use super::*;
use StorageError::CacheScopeChanged;

/// Exact reads and live removals exist even without a recipient checkpoint.
/// Only equality evidence and revision floors survive, never a file grant.
pub(crate) const ACCESS_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS publication_access_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, kind INTEGER NOT NULL CHECK(kind IN (1,2)),
    item INTEGER NOT NULL CHECK(item>0),
    revision BLOB NOT NULL DEFAULT X'0000000000000000' CHECK(typeof(revision)='blob' AND length(revision)=8),
    removed BLOB NOT NULL DEFAULT X'0000000000000000' CHECK(typeof(removed)='blob' AND length(removed)=8),
    digest BLOB CHECK(length(digest)=32), media BLOB CHECK(length(media)=32),
    PRIMARY KEY(principal,deployment,kind,item));";

// Installed lazily by the experimental writer only. Fixed-width big-endian blobs
// preserve the entire unsigned revision/count range and SQLite sort order.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS publication_fences_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, epoch INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment), CHECK(typeof(epoch)='integer' AND epoch>0),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS publication_views_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, kind INTEGER NOT NULL,
    item INTEGER NOT NULL CHECK(item>0), clock INTEGER NOT NULL DEFAULT 1,
    revision BLOB NOT NULL DEFAULT X'0000000000000000' CHECK(typeof(revision)='blob' AND length(revision)=8),
    removed BLOB NOT NULL DEFAULT X'0000000000000000' CHECK(typeof(removed)='blob' AND length(removed)=8),
    seen INTEGER NOT NULL DEFAULT 0, author INTEGER, published INTEGER,
    expires INTEGER, likes BLOB, liked INTEGER, unseen INTEGER, session BLOB,
    PRIMARY KEY(principal,deployment,kind,item), CHECK(typeof(clock)='integer' AND clock>0),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS publication_identity_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, kind INTEGER NOT NULL, item INTEGER NOT NULL,
    revision BLOB NOT NULL, digest BLOB NOT NULL CHECK(length(digest)=32),
    PRIMARY KEY(principal,deployment,kind,item),
    FOREIGN KEY(principal,deployment,kind,item) REFERENCES publication_views_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS publication_withheld_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, kind INTEGER NOT NULL, item INTEGER NOT NULL,
    revision BLOB NOT NULL, session BLOB NOT NULL,
    PRIMARY KEY(principal,deployment,kind,item),
    FOREIGN KEY(principal,deployment,kind,item) REFERENCES publication_views_v1 ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS publication_retry_after_reset_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE publication_withheld_v1 SET session=X'' WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TABLE IF NOT EXISTS publication_expired_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, kind INTEGER NOT NULL, item INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment,kind,item),
    FOREIGN KEY(principal,deployment,kind,item) REFERENCES publication_views_v1 ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS publication_expiry_v1 AFTER UPDATE OF session ON publication_views_v1
WHEN OLD.kind=1 AND OLD.session IS NOT NULL AND NEW.session IS NULL
    AND OLD.expires<=unixepoch() BEGIN
    INSERT OR IGNORE INTO publication_expired_v1 VALUES(OLD.principal,OLD.deployment,1,OLD.item);
END;
CREATE TRIGGER IF NOT EXISTS publication_reset_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE publication_views_v1 SET session=NULL,likes=NULL,liked=NULL,unseen=NULL,
        expires=NULL,clock=clock+1 WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;";

/// Item and author selectors never share a revision namespace.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Daily(i64),
    Post(i64),
    Availability(i64),
}

impl Scope {
    fn key(self) -> Result<(i64, i64), StorageError> {
        let pair = match self {
            Self::Daily(id) => (1, id),
            Self::Post(id) => (2, id),
            Self::Availability(id) => (3, id),
        };
        (pair.1 > 0).then_some(pair).ok_or(CacheScopeChanged)
    }
}

/// Current metadata only. None means withheld or unknown, not deletion.
/// An inactive ring is distinct from an unconfirmed author.
#[derive(Debug, PartialEq, Eq)]
pub enum Observation {
    Daily {
        revision: u64,
        seen: bool,
        expires: i64,
    },
    Post {
        revision: u64,
        likes: u64,
        liked: bool,
    },
    Availability {
        expires: Option<i64>,
        unseen: bool,
    },
}

impl Storage {
    /// Commit negative evidence without creating, fencing or moving a recipient cut.
    #[doc(hidden)]
    pub fn record_publication_removals(
        &self,
        principal: &str,
        incarnation: u64,
        deployment: &str,
        removals: &[(Scope, u64)],
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        check_account_principal(principal)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if Self::cache_incarnation(&tx, principal)? != incarnation || deployment.is_empty() {
            return Err(CacheScopeChanged);
        }
        let recipient = tx.table_exists(None, "publication_views_v1")?;
        for &(scope, revision) in removals {
            let (kind, id) = scope.key()?;
            if revision == 0 || kind == 3 {
                return Err(CacheScopeChanged);
            }
            let key = params![principal, deployment, kind, id, revision.to_be_bytes()];
            crate::daily_tray::social::withdraw_item(
                &tx,
                principal,
                deployment,
                kind,
                id,
                Some(revision),
            )?;
            tx.execute(
                "INSERT INTO publication_access_v1(principal,deployment,kind,item,removed)
                 VALUES(?,?,?,?,?) ON CONFLICT DO UPDATE SET removed=excluded.removed
                 WHERE removed<excluded.removed",
                key,
            )?;
            if recipient {
                tx.execute(
                    "UPDATE publication_views_v1 SET removed=?5,clock=clock+1
                     WHERE principal=?1 AND deployment=?2 AND kind=?3 AND item=?4 AND removed<?5",
                    key,
                )?;
            }
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Check both sources of revision evidence. Only a new exact disclosure
    /// may establish identity; delivery checks cannot refresh or recreate it.
    #[doc(hidden)]
    pub fn check_publication_file(
        &self,
        access: &FileAccess,
        exact: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let p = &access.principal;
        let d = &access.deployment;
        check_account_principal(p)?;
        let (kind, id) = access.scope.key()?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = now_seconds()?;
        if Self::cache_incarnation(&tx, p)? != access.incarnation
            || d.is_empty()
            || kind == 3
            || access.revision == 0
            || access.expires_at.is_some_and(|expires| expires <= now)
        {
            return Err(CacheScopeChanged);
        }
        let rev = access.revision.to_be_bytes();
        if tx.table_exists(None, "publication_views_v1")?
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM publication_views_v1 v
             LEFT JOIN publication_identity_v1 i USING(principal,deployment,kind,item)
             LEFT JOIN publication_withheld_v1 w USING(principal,deployment,kind,item)
             LEFT JOIN publication_expired_v1 e USING(principal,deployment,kind,item)
             WHERE v.principal=?1 AND v.deployment=?2 AND v.kind=?3 AND v.item=?4
             AND (v.removed>=?5 OR v.revision>?5 OR w.revision>?5
             OR (i.revision=?5 AND i.digest<>?6 AND i.digest IS NOT ?7)
             OR (?8 AND e.item IS NOT NULL)
             OR (v.author IS NOT NULL AND (v.author IS NOT ?9 OR v.published IS NOT ?10))))",
                params![
                    p,
                    d,
                    kind,
                    id,
                    rev,
                    access.digest,
                    access.legacy_seen_digest,
                    access.expires_at.is_some(),
                    access.author,
                    access.published,
                ],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(CacheScopeChanged);
        }
        let key = params![p, d, kind, id, rev, access.digest, access.media];
        if exact {
            tx.execute(
                "INSERT INTO publication_access_v1(principal,deployment,kind,item,revision,digest,media)
                 VALUES(?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET
                 revision=excluded.revision,digest=excluded.digest,media=excluded.media
                 WHERE excluded.revision>revision AND excluded.revision>removed
                 AND (media IS NULL OR media=excluded.media)",
                key,
            )?;
        }
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM publication_access_v1 WHERE principal=? AND deployment=?
             AND kind=? AND item=? AND revision=? AND digest=? AND media=? AND revision>removed)",
            key,
            |r| r.get::<_, bool>(0),
        )? || !current()
        {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// The caller must capture and recheck the active Returning owner and session.
    /// This observation grants neither a body nor file access.
    #[doc(hidden)]
    pub fn recipient_publication_observation(
        &self,
        principal: &str,
        incarnation: u64,
        deployment: &str,
        session: u128,
        scope: Scope,
    ) -> Result<Option<Observation>, StorageError> {
        check_account_principal(principal)?;
        let (kind, id) = scope.key()?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        if !tx.table_exists(None, "publication_views_v1")? {
            return Ok(None);
        }
        let now = now_seconds()?;
        if kind != 2 {
            tx.execute(
                "UPDATE publication_views_v1 SET session=NULL,expires=NULL,unseen=NULL,clock=clock+1
                 WHERE principal=? AND deployment=? AND kind=? AND item=? AND session=? AND expires<=?",
                params![principal,deployment,kind,id,session.to_be_bytes(),now],
            )?;
        }
        let value = tx
            .query_row(
                "SELECT revision,seen,expires,likes,liked,unseen FROM publication_views_v1
             WHERE principal=? AND deployment=? AND kind=? AND item=? AND session=?
             AND (kind=3 OR revision>removed) AND (kind<>1 OR expires>?)",
                params![principal, deployment, kind, id, session.to_be_bytes(), now],
                |r| {
                    Ok(match scope {
                        Scope::Daily(_) => Observation::Daily {
                            revision: u64::from_be_bytes(r.get(0)?),
                            seen: r.get(1)?,
                            expires: r.get(2)?,
                        },
                        Scope::Post(_) => Observation::Post {
                            revision: u64::from_be_bytes(r.get(0)?),
                            likes: u64::from_be_bytes(r.get(3)?),
                            liked: r.get(4)?,
                        },
                        Scope::Availability(_) => Observation::Availability {
                            expires: r.get(2)?,
                            unseen: r.get(5)?,
                        },
                    })
                },
            )
            .optional()?;
        tx.commit()?;
        Ok(value)
    }
}

/// Session-local evidence for an exact file read, not an authorization cache.
#[derive(Clone)]
pub struct FileAccess {
    pub principal: String,
    pub deployment: String,
    pub incarnation: u64,
    pub scope: Scope,
    pub author: i64,
    pub published: i64,
    pub revision: u64,
    pub digest: [u8; 32],
    pub legacy_seen_digest: Option<[u8; 32]>,
    pub media: [u8; 32],
    pub expires_at: Option<i64>,
}

/// Only reduced facts from validated disclosures enter a page.
pub struct Snapshot {
    /// Equality evidence survives redaction without keeping the disclosure.
    pub digest: [u8; 32],
    /// Before seen was normalized, a seen Daily's hash included that bit.
    /// Accept only the same disclosure with that single bit set.
    pub legacy_seen_digest: Option<[u8; 32]>,
    pub scope: Scope,
    pub author: i64,
    pub published: i64,
    pub revision: u64,
    pub seen: bool,
    pub likes: Option<(u64, bool)>,
    pub exact: bool,
}

/// A seen marker does not imply that the Daily is still visible.
pub enum Fact {
    Item(Snapshot),
    Seen(i64),
    Availability {
        author: i64,
        expires: Option<i64>,
        unseen: bool,
    },
}

pub(super) struct Batch {
    epoch: i64,
    session: [u8; 16],
    facts: Vec<Fact>,
    due: Vec<i64>,
    items: Vec<Scope>,
    withdrawn: bool,
}

fn now_seconds() -> Result<i64, StorageError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|v| v.as_secs() as i64)
        .map_err(|_| CacheScopeChanged)
}

impl Position {
    fn publication_epoch(&self, tx: &Transaction<'_>) -> Result<i64, StorageError> {
        if !tx.table_exists(None, "publication_fences_v1")? {
            return Ok(0);
        }
        Ok(tx
            .query_row(
                "SELECT epoch FROM publication_fences_v1 WHERE principal=? AND deployment=?",
                params![self.pass.principal, self.deployment],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_default())
    }

    /// Capture before listing. A repeated withdrawal must retire held replies
    /// without moving the checkpoint or resetting resumable thread work.
    #[doc(hidden)]
    pub fn fence_publications(
        mut self,
        db: &Storage,
        session: u128,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        check_account_principal(&self.pass.principal)?;
        if self.checkpoint().is_none() || self.publications.is_some() {
            return Err(CacheScopeChanged);
        }
        let session = session.to_be_bytes();
        let epoch = self.publication_epoch(&tx)?;
        let mut due = Vec::new();
        let mut items = Vec::new();
        if tx.table_exists(None, "publication_views_v1")? {
            tx.execute_batch(SCHEMA)?;
            let now = now_seconds()?;
            // A previous Returning session is never current, even while a
            // replacement read is blocked, malformed or denied.
            tx.execute(
                "UPDATE publication_views_v1 SET session=NULL,likes=NULL,liked=NULL,
                 expires=NULL,unseen=NULL,clock=clock+1 WHERE principal=? AND deployment=?
                 AND session IS NOT NULL AND (session<>? OR expires<=?)",
                params![self.pass.principal, self.deployment, session, now],
            )?;
            let mut stmt = tx.prepare(
                "SELECT item FROM publication_views_v1 WHERE principal=? AND deployment=? AND kind=3
                 AND (session IS NOT ? OR expires<=?) ORDER BY item LIMIT 32",
            )?;
            let rows = stmt.query_map(
                params![
                    self.pass.principal,
                    self.deployment,
                    session,
                    now_seconds()?
                ],
                |r| r.get(0),
            )?;
            due = rows.collect::<Result<_, _>>()?;
            // Neither a seen marker, a removal, nor a ring identifies a
            // previously authorized body. Require independent item evidence.
            let mut stmt = tx.prepare(
                "SELECT v.kind,v.item FROM publication_views_v1 v
                 JOIN publication_identity_v1 i USING(principal,deployment,kind,item)
                 LEFT JOIN publication_withheld_v1 w USING(principal,deployment,kind,item)
                 LEFT JOIN publication_expired_v1 e USING(principal,deployment,kind,item)
                 WHERE v.principal=? AND v.deployment=? AND v.session IS NULL
                 AND e.item IS NULL
                 AND v.revision>v.removed AND i.revision=v.revision
                 AND (w.session IS NOT ? OR w.revision<v.revision)
                 AND (v.kind=2 OR (v.kind=1 AND v.published+86400>?))
                 ORDER BY v.kind,v.item LIMIT 32",
            )?;
            let rows = stmt.query_map(
                params![self.pass.principal, self.deployment, session, now],
                |r| {
                    Ok(if r.get::<_, i64>(0)? == 1 {
                        Scope::Daily(r.get(1)?)
                    } else {
                        Scope::Post(r.get(1)?)
                    })
                },
            )?;
            items = rows.collect::<Result<_, _>>()?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        self.publications = Some(Box::new(Batch {
            epoch,
            session,
            facts: Vec::new(),
            due,
            items,
            withdrawn: false,
        }));
        Ok(self)
    }

    /// None invalidates unversioned data; Some also installs a removal floor.
    /// Daily changes and seen markers invalidate the tray without inventing
    /// a removal or withdrawing an independently observed Post.
    #[doc(hidden)]
    pub fn withdraw_publications(
        mut self,
        db: &Storage,
        items: &[(Scope, Option<u64>)],
        all: bool,
        daily_changed: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let prior = self.publication_epoch(&tx)?;
        let batch = self.publications.as_mut().ok_or(CacheScopeChanged)?;
        if items.len() > 32 || !batch.facts.is_empty() {
            return Err(CacheScopeChanged);
        }
        let p = &self.pass.principal;
        let d = &self.deployment;
        if all
            || daily_changed
            || items
                .iter()
                .any(|(scope, _)| matches!(scope, Scope::Daily(_) | Scope::Availability(_)))
        {
            crate::daily_tray::withdraw_tx(&tx, p, d)?;
        }
        tx.execute_batch(SCHEMA)?;
        tx.execute(
            "INSERT INTO publication_fences_v1 VALUES(?,?,1)
            ON CONFLICT DO UPDATE SET epoch=epoch+1",
            params![p, d],
        )?;
        if all {
            tx.execute("UPDATE publication_views_v1 SET session=NULL,likes=NULL,liked=NULL,
                expires=NULL,unseen=NULL,clock=clock+1 WHERE principal=? AND deployment=? AND session IS NOT NULL",
                params![p,d])?;
        }
        for &(scope, floor) in items {
            let (kind, id) = scope.key()?;
            crate::daily_tray::social::withdraw_item(&tx, p, d, kind, id, floor)?;
            if let Some(rev) = floor {
                if rev == 0 || kind == 3 {
                    return Err(CacheScopeChanged);
                }
                tx.execute("INSERT INTO publication_views_v1(principal,deployment,kind,item,removed)
                    VALUES(?,?,?,?,?) ON CONFLICT DO UPDATE SET removed=excluded.removed,clock=clock+1
                    WHERE excluded.removed>removed", params![p,d,kind,id,rev.to_be_bytes()])?;
            }
            if kind == 1 {
                tx.execute("UPDATE publication_views_v1 SET session=NULL,expires=NULL,unseen=NULL,clock=clock+1
                    WHERE principal=?1 AND deployment=?2 AND kind=3 AND session IS NOT NULL AND item=(
                    SELECT author FROM publication_views_v1 WHERE principal=?1 AND deployment=?2 AND kind=1 AND item=?3 AND revision<=removed)",params![p,d,id])?;
            }
            tx.execute(
                "UPDATE publication_views_v1 SET session=NULL,likes=NULL,liked=NULL,
                expires=NULL,unseen=NULL,clock=clock+1 WHERE principal=? AND deployment=?
                AND kind=? AND item=? AND session IS NOT NULL AND (? OR revision<=removed)",
                params![p, d, kind, id, floor.is_none()],
            )?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        batch.withdrawn = true;
        if all {
            batch.due.clear();
        }
        // Never refresh an already stale proof, even while accepting negatives.
        if batch.epoch == prior {
            batch.epoch += 1;
        }
        Ok(self)
    }

    /// A definitive miss has no server revision. Suppress all already witnessed
    /// snapshots without claiming any particular remote removal revision.
    #[doc(hidden)]
    pub fn withhold_publication(
        mut self,
        db: &Storage,
        scope: Scope,
        minimum: u64,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let prior = self.publication_epoch(&tx)?;
        let batch = self.publications.as_mut().ok_or(CacheScopeChanged)?;
        let (kind, id) = scope.key()?;
        if kind == 3 || prior == 0 || !batch.facts.is_empty() || batch.epoch != prior {
            return Err(CacheScopeChanged);
        }
        if kind == 1 {
            crate::daily_tray::withdraw_tx(&tx, &self.pass.principal, &self.deployment)?;
        } else {
            crate::daily_tray::social::withdraw_item(
                &tx,
                &self.pass.principal,
                &self.deployment,
                kind,
                id,
                None,
            )?;
        }
        tx.execute(
            "UPDATE publication_fences_v1 SET epoch=epoch+1 WHERE principal=? AND deployment=?",
            params![self.pass.principal, self.deployment],
        )?;
        tx.execute(
            "INSERT INTO publication_views_v1(principal,deployment,kind,item)
             VALUES(?,?,?,?) ON CONFLICT DO UPDATE SET
             session=NULL,expires=NULL,likes=NULL,liked=NULL,clock=clock+1
             WHERE session IS NOT NULL",
            params![self.pass.principal, self.deployment, kind, id],
        )?;
        tx.execute(
            "INSERT INTO publication_withheld_v1
             SELECT principal,deployment,kind,item,max(revision,?),? FROM publication_views_v1
             WHERE principal=? AND deployment=? AND kind=? AND item=?
             ON CONFLICT DO UPDATE SET revision=max(revision,excluded.revision),session=excluded.session",
            params![
                minimum.to_be_bytes(),
                batch.session,
                self.pass.principal,
                self.deployment,
                kind,
                id
            ],
        )?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        batch.epoch += 1;
        Ok(self)
    }

    /// Bind positive changes to this exact position, never a replacement pass.
    #[doc(hidden)]
    pub fn stage_publications(&mut self, mut facts: Vec<Fact>) -> Result<(), StorageError> {
        let batch = self.publications.as_mut().ok_or(CacheScopeChanged)?;
        if facts.len() > 32 || !batch.facts.is_empty() {
            return Err(CacheScopeChanged);
        }
        // A newer sibling can make both conflicting snapshots stale by the
        // time they merge. Reject the inconsistent page regardless of order.
        for (index, fact) in facts.iter().enumerate() {
            let Fact::Item(item) = fact else { continue };
            if item.exact && facts.iter().any(|other| {
                matches!(other, Fact::Item(v) if v.scope == item.scope && v.revision > item.revision)
            }) {
                return Err(CacheScopeChanged);
            }
            if facts[..index].iter().any(|prior| {
                matches!(prior, Fact::Item(v) if v.scope == item.scope
                    && v.revision == item.revision && v.digest != item.digest)
            }) {
                return Err(CacheScopeChanged);
            }
        }
        // Compare against the retained digest before a newer sibling replaces it.
        facts.sort_by_key(|fact| match fact {
            Fact::Item(v) => v.revision,
            _ => 0,
        });
        batch.facts = facts;
        Ok(())
    }

    /// Recover previously requested rings after a reset, a new Returning session
    /// or the earliest expiry. The flag permits independent refresh only when
    /// this position has not processed any social withdrawals.
    #[doc(hidden)]
    pub fn due_availability(&self) -> Result<(&[i64], bool), StorageError> {
        let batch = self.publications.as_ref().ok_or(CacheScopeChanged)?;
        Ok((&batch.due, !batch.withdrawn))
    }

    /// Prior independently disclosed identities, never inferred from hints.
    #[doc(hidden)]
    pub fn due_publications(&self) -> Result<&[Scope], StorageError> {
        Ok(&self.publications.as_ref().ok_or(CacheScopeChanged)?.items)
    }

    /// A quiet poll can be `Unchanged`, which has no projection write. Repair
    /// only previously due selectors, never page facts or the recipient checkpoint.
    #[doc(hidden)]
    pub fn refresh_publications(
        &mut self,
        db: &Storage,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let batch = self.publications.as_ref().ok_or(CacheScopeChanged)?;
        if batch.withdrawn || batch.facts.is_empty() || self.checkpoint().is_none() {
            return Err(CacheScopeChanged);
        }
        for fact in &batch.facts {
            if let Fact::Item(item) = fact {
                let (kind, id) = item.scope.key()?;
                if !item.exact || !batch.items.contains(&item.scope) || !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM publication_views_v1 WHERE principal=? AND deployment=?
                     AND kind=? AND item=? AND session IS NULL AND revision>removed)",
                    params![self.pass.principal,self.deployment,kind,id],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Err(CacheScopeChanged);
                }
                continue;
            }
            let Fact::Availability { author, .. } = fact else {
                return Err(CacheScopeChanged);
            };
            if !batch.due.contains(author) || !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM publication_views_v1 WHERE principal=? AND deployment=?
                 AND kind=3 AND item=? AND (session IS NOT ? OR expires<=?))",
                params![self.pass.principal, self.deployment, author, batch.session, now_seconds()?],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(CacheScopeChanged);
            }
        }
        batch.commit(&tx, self)?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        self.publications
            .as_mut()
            .ok_or(CacheScopeChanged)?
            .facts
            .clear();
        Ok(())
    }

    /// Only a local invalidation clock, not the observation's contents or permission.
    #[doc(hidden)]
    pub fn publication_clock(&self, db: &Storage, scope: Scope) -> Result<i64, StorageError> {
        let (kind, id) = scope.key()?;
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if !tx.table_exists(None, "publication_views_v1")? {
            return Ok(0);
        }
        // A clock waiter must observe expiry without another update or an
        // expiry notification. Persist withdrawal so clock rollback cannot undo it.
        if kind != 2 {
            tx.execute(
                "UPDATE publication_views_v1 SET session=NULL,expires=NULL,unseen=NULL,clock=clock+1
                 WHERE principal=? AND deployment=? AND kind=? AND item=? AND session IS NOT NULL
                 AND expires<=?",
                params![self.pass.principal, self.deployment, kind, id, now_seconds()?],
            )?;
        }
        let clock = tx
            .query_row(
                "SELECT clock FROM publication_views_v1
                 WHERE principal=? AND deployment=? AND kind=? AND item=?",
                params![self.pass.principal, self.deployment, kind, id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_default();
        tx.commit()?;
        Ok(clock)
    }
}

impl Batch {
    pub(super) fn commit(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        if pos.publication_epoch(tx)? != self.epoch {
            return Err(CacheScopeChanged);
        }
        if self.facts.is_empty() {
            return Ok(());
        }
        tx.execute_batch(SCHEMA)?;
        let p = &pos.pass.principal;
        let d = &pos.deployment;
        let now = now_seconds()?;
        for fact in &self.facts {
            match *fact {
                Fact::Seen(id) => {
                    tx.execute("INSERT INTO publication_views_v1(principal,deployment,kind,item,seen)
                        VALUES(?,?,1,?,1) ON CONFLICT DO UPDATE SET seen=1,clock=clock+1 WHERE seen=0",
                        params![p,d,id])?;
                }
                Fact::Availability {
                    author,
                    expires,
                    unseen,
                } => {
                    if expires.is_some_and(|v| v <= now || v > now + 86400)
                        || unseen && expires.is_none()
                    {
                        return Err(CacheScopeChanged);
                    }
                    tx.execute("INSERT INTO publication_views_v1(principal,deployment,kind,item,expires,unseen,session)
                        VALUES(?,?,3,?,?,?,?) ON CONFLICT DO UPDATE SET expires=excluded.expires,
                        unseen=excluded.unseen,session=excluded.session,clock=clock+1",
                        params![p,d,author,expires,unseen,self.session])?;
                }
                Fact::Item(ref item) => item.merge(tx, p, d, now, self.session)?,
            }
        }
        Ok(())
    }
}

impl Snapshot {
    fn merge(
        &self,
        tx: &Transaction<'_>,
        p: &str,
        d: &str,
        now: i64,
        session: [u8; 16],
    ) -> Result<(), StorageError> {
        let (kind, id) = self.scope.key()?;
        if self.revision == 0
            || self.author <= 0
            || !(1..=now).contains(&self.published)
            || kind == 3
            || (kind == 2) != self.likes.is_some()
            || self.likes == Some((0, true))
            || kind == 2 && (self.seen || self.legacy_seen_digest.is_some())
        {
            return Err(CacheScopeChanged);
        }
        let expires = (kind == 1).then_some(self.published + 86400);
        let revision = self.revision.to_be_bytes();
        let (stale, conflict): (bool, bool) = tx.query_row(
            "SELECT COALESCE(max(removed>=?5 OR revision>?5),0),
             COALESCE(max(revision=?5 AND digest<>?6),0) FROM publication_access_v1
             WHERE principal=?1 AND deployment=?2 AND kind=?3 AND item=?4",
            params![p, d, kind, id, revision, self.digest],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if conflict || stale && self.exact {
            return Err(CacheScopeChanged);
        }
        if stale {
            return Ok(());
        }
        let likes = self.likes.map(|v| v.0.to_be_bytes());
        let liked = self.likes.map(|v| v.1);
        tx.execute(
            "INSERT INTO publication_views_v1(principal,deployment,kind,item)
             VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
            params![p, d, kind, id],
        )?;
        // A miss is not a versioned removal: block replay through the observed
        // revision, but allow a newly fenced exact read at that revision.
        // The publication epoch already rejects replies held across the miss.
        let (stale, equal, conflict, withheld): (bool, bool, bool, bool) = tx.query_row(
            "SELECT ?5<revision OR ?5<=removed OR EXISTS(
             SELECT 1 FROM publication_withheld_v1 WHERE principal=?1 AND deployment=?2
             AND kind=?3 AND item=?4 AND revision>?5), ?5=revision,
             (author IS NOT NULL AND (author IS NOT ?6 OR published IS NOT ?7)) OR
             (?5=revision AND likes IS NOT NULL AND (likes IS NOT ?8 OR liked IS NOT ?9)),
             NOT ?10 AND EXISTS(SELECT 1 FROM publication_withheld_v1 WHERE principal=?1
                 AND deployment=?2 AND kind=?3 AND item=?4 AND revision=?5)
             FROM publication_views_v1 WHERE principal=?1 AND deployment=?2 AND kind=?3 AND item=?4",
            params![p,d,kind,id,revision,self.author,self.published,likes,liked,self.exact],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        if conflict || stale && self.exact {
            return Err(CacheScopeChanged);
        }
        if equal && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM publication_identity_v1 WHERE principal=? AND deployment=?
             AND kind=? AND item=? AND revision=? AND digest<>? AND digest IS NOT ?)",
            params![p,d,kind,id,revision,self.digest,self.legacy_seen_digest],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(CacheScopeChanged);
        }
        // Seen is monotonic independently of delivery order. Never restore
        // withdrawn metadata just to retain an older positive seen marker.
        if self.seen && (stale || equal) {
            tx.execute(
                "UPDATE publication_views_v1 SET seen=1,clock=clock+1
                 WHERE principal=? AND deployment=? AND kind=1 AND item=? AND seen=0 AND removed<?",
                params![p, d, id, revision],
            )?;
        }
        if stale || equal && !self.exact {
            return Ok(());
        }
        // Retain equality evidence for a complete same-page disclosure even
        // if a definitive miss withheld it. Never retain its count or grant.
        if !withheld {
            tx.execute(
                "DELETE FROM publication_withheld_v1 WHERE principal=? AND deployment=?
                 AND kind=? AND item=?",
                params![p, d, kind, id],
            )?;
        }
        if expires.is_some_and(|v| v <= now) {
            tx.execute(
                "INSERT OR IGNORE INTO publication_expired_v1 VALUES(?,?,?,?)",
                params![p, d, kind, id],
            )?;
        }
        let expired = kind == 1 && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM publication_expired_v1 WHERE principal=? AND deployment=?
             AND kind=? AND item=?)",
            params![p,d,kind,id],
            |r| r.get::<_,bool>(0),
        )?;
        let session = (!expired && !withheld).then_some(session);
        tx.execute(
            "INSERT INTO publication_identity_v1 VALUES(?,?,?,?,?,?)
             ON CONFLICT DO UPDATE SET revision=excluded.revision,digest=excluded.digest",
            params![p, d, kind, id, revision, self.digest],
        )?;
        tx.execute(
            "UPDATE publication_views_v1 SET revision=?,author=?,published=?,expires=?,
             seen=max(seen,?),likes=?,liked=?,session=?,clock=clock+1
             WHERE principal=? AND deployment=? AND kind=? AND item=?",
            params![
                revision,
                self.author,
                self.published,
                expires,
                self.seen,
                likes.filter(|_| !withheld),
                liked.filter(|_| !withheld),
                session,
                p,
                d,
                kind,
                id
            ],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_checks_respect_recipient_floors_and_rollback_without_moving_progress() {
        let db = Storage::open_in_memory().unwrap();
        let pass = Pass {
            principal: "user:42".into(),
            incarnation: db.principal_cache_incarnation("user:42").unwrap(),
            id: 1,
        };
        pass.begin(&db).unwrap();
        for t in [Transition::Cut(b"original"), Transition::Scanned] {
            pass.position(&db, "a")
                .unwrap()
                .commit(&db, t, || true)
                .unwrap();
        }
        let mut file = FileAccess {
            principal: pass.principal.clone(),
            deployment: "a".into(),
            incarnation: pass.incarnation,
            scope: Scope::Post(8),
            author: 7,
            published: 1700000000,
            revision: 5,
            digest: [1; 32],
            legacy_seen_digest: None,
            media: [2; 32],
            expires_at: None,
        };
        let check = |file: &FileAccess| db.check_publication_file(file, true, || true);
        check(&file).unwrap();
        pass.position(&db, "a")
            .unwrap()
            .fence_publications(&db, 1, || true)
            .unwrap()
            .withdraw_publications(&db, &[(file.scope, Some(5))], false, false, || true)
            .unwrap();
        assert!(db.check_publication_file(&file, false, || true).is_err());
        assert!(check(&file).is_err());
        file.revision = 6;
        let remove = |current| {
            db.record_publication_removals(
                &pass.principal,
                pass.incarnation,
                "a",
                &[(Scope::Post(8), 6)],
                || current,
            )
        };
        assert!(remove(false).is_err());
        check(&file).unwrap();
        file.digest = [3; 32];
        assert!(check(&file).is_err());
        file.revision = 7;
        file.media = [4; 32];
        assert!(check(&file).is_err());
        remove(true).unwrap();
        file.revision = 6;
        file.digest = [1; 32];
        file.media = [2; 32];
        assert!(check(&file).is_err());
        file.deployment = "b".into();
        check(&file).unwrap();
        file.deployment = "a".into();
        file.principal = "user:43".into();
        check(&file).unwrap();
        assert_eq!(
            pass.position(&db, "a").unwrap().checkpoint(),
            Some(b"original".as_slice())
        );
    }

    #[test]
    fn withdrawal_and_recovery_selectors_never_cross_viewers() {
        let db = Storage::open_in_memory().unwrap();
        let open = |principal: &str| {
            let pass = Pass {
                principal: principal.into(),
                incarnation: db.principal_cache_incarnation(principal).unwrap(),
                id: 1,
            };
            pass.begin(&db).unwrap();
            for transition in [Transition::Cut(b"cut"), Transition::Scanned] {
                pass.position(&db, "a")
                    .unwrap()
                    .commit(&db, transition, || true)
                    .unwrap();
            }
            pass
        };
        let a = open("user:42");
        let b = open("user:43");
        let capture = |pass: &Pass, session| {
            pass.position(&db, "a")
                .unwrap()
                .fence_publications(&db, session, || true)
                .unwrap()
        };
        let mut first = capture(&a, 1)
            .withdraw_publications(&db, &[(Scope::Post(7), Some(9))], false, false, || true)
            .unwrap();
        first
            .stage_publications(vec![Fact::Availability {
                author: 8,
                expires: None,
                unseen: false,
            }])
            .unwrap();
        first
            .commit(
                &db,
                Transition::Page {
                    next: b"next",
                    partial: false,
                    applied: &Applied::default(),
                },
                || true,
            )
            .unwrap();
        let other = capture(&b, 2);
        assert_eq!(other.publication_clock(&db, Scope::Post(7)).unwrap(), 0);
        assert!(other.due_availability().unwrap().0.is_empty());
        db.clear_principal("user:43").unwrap();
        let resumed = capture(&a, 2);
        assert_eq!(resumed.due_availability().unwrap().0, &[8]);
        assert_eq!(resumed.publication_clock(&db, Scope::Post(7)).unwrap(), 1);
    }

    #[test]
    fn withdrawal_fences_even_repeated_misses_and_expiry_never_creates_a_grant() {
        let db = Storage::open_in_memory().unwrap();
        let pass = Pass {
            principal: "user:42".into(),
            incarnation: db.principal_cache_incarnation("user:42").unwrap(),
            id: 1,
        };
        pass.begin(&db).unwrap();
        for d in ["a", "b"] {
            for t in [Transition::Cut(b"start"), Transition::Scanned] {
                pass.position(&db, d)
                    .unwrap()
                    .commit(&db, t, || true)
                    .unwrap();
            }
        }
        let capture = || {
            pass.position(&db, "a")
                .unwrap()
                .fence_publications(&db, 9, || true)
                .unwrap()
        };
        let scope = Scope::Daily(7);
        let retract = || {
            capture()
                .withdraw_publications(&db, &[(scope, Some(5))], false, false, || true)
                .unwrap()
        };
        let mut held = retract();
        let mut fresh = retract();
        let page = |pos: &mut Position, current| {
            pos.stage_publications(vec![Fact::Item(Snapshot {
                digest: [1; 32],
                legacy_seen_digest: None,
                scope,
                author: 8,
                published: 1700000000,
                revision: 6,
                likes: None,
                exact: false,
                seen: true,
            })])
            .unwrap();
            pos.commit(
                &db,
                Transition::Page {
                    next: b"end",
                    partial: false,
                    applied: &Applied::default(),
                },
                || current,
            )
        };
        assert!(page(&mut held, true).is_err());
        assert!(page(&mut fresh, false).is_err());
        assert_eq!(capture().checkpoint(), Some(b"start".as_slice()));
        page(&mut capture(), true).unwrap();
        assert_eq!(capture().checkpoint(), Some(b"end".as_slice()));
        assert!(db
            .lock()
            .unwrap()
            .query_row(
                "SELECT session IS NULL AND seen AND removed=X'0000000000000005'
             FROM publication_views_v1 WHERE kind=1 AND item=7",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap());
        assert_eq!(
            pass.position(&db, "b")
                .unwrap()
                .publication_clock(&db, scope)
                .unwrap(),
            0
        );
        db.clear_principal("user:42").unwrap();
        assert!(fresh.publication_clock(&db, scope).is_err());
    }
}
