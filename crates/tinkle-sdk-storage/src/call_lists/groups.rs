//! Independent room and private inbox observations. Zero selects the inbox;
//! positive and negative keys distinguish groups and channels.
use super::*;

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    let complete: bool = tx.query_row(
        "SELECT (SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN
         ('group_directory_v1','group_directory_ids_v1','group_display_floor_v1')) =
         3 * EXISTS(SELECT 1 FROM meta WHERE key='group_directory_v1' AND value='1')",
        [],
        |r| r.get(0),
    )?;
    if !complete {
        return Err(StorageError::Corrupt(
            "incomplete room call directory".into(),
        ));
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS group_directory_v1(
            principal TEXT NOT NULL, deployment TEXT NOT NULL, source INTEGER NOT NULL,
            epoch INTEGER NOT NULL DEFAULT 0, revision BLOB, digest BLOB,
            body BLOB, expires INTEGER, PRIMARY KEY(principal,deployment,source),
            FOREIGN KEY(principal,deployment) REFERENCES call_lists_v1 ON DELETE CASCADE);
         CREATE TABLE IF NOT EXISTS group_directory_ids_v1(
            principal TEXT NOT NULL, deployment TEXT NOT NULL, source INTEGER NOT NULL, call INTEGER NOT NULL,
            PRIMARY KEY(principal,deployment,source,call),
            FOREIGN KEY(principal,deployment,source) REFERENCES group_directory_v1 ON DELETE CASCADE);
         CREATE TABLE IF NOT EXISTS group_display_floor_v1(
            principal TEXT NOT NULL, deployment TEXT NOT NULL, kind INTEGER NOT NULL,
            id INTEGER NOT NULL, revision BLOB NOT NULL, digest BLOB NOT NULL, binding BLOB NOT NULL,
            terminal INTEGER NOT NULL, roster BLOB NOT NULL, phase INTEGER NOT NULL, PRIMARY KEY(principal,deployment,kind,id),
            FOREIGN KEY(principal,deployment) REFERENCES call_lists_v1 ON DELETE CASCADE);
         DROP TRIGGER IF EXISTS group_directory_revision_v1;
         CREATE TRIGGER group_directory_revision_v1 AFTER UPDATE OF body ON group_directory_v1
         WHEN OLD.body IS NOT NEW.body BEGIN
            INSERT INTO display_revisions_v1 VALUES(NEW.principal,1)
            ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
            DELETE FROM group_directory_ids_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment
              AND source=NEW.source AND NEW.body IS NULL;
         END;
         CREATE TRIGGER IF NOT EXISTS group_directory_reset_v1 AFTER UPDATE OF pending ON recipient_updates_v1
         WHEN NEW.pending=1 AND OLD.pending<>1 BEGIN
            UPDATE group_directory_v1 SET epoch=epoch+1,body=NULL
            WHERE principal=NEW.principal AND deployment=NEW.deployment;
         END;
         CREATE TRIGGER IF NOT EXISTS group_directory_cut_v1 AFTER INSERT ON recipient_updates_v1
         WHEN NEW.pending=1 BEGIN
            UPDATE group_directory_v1 SET epoch=epoch+1,body=NULL
            WHERE principal=NEW.principal AND deployment=NEW.deployment;
         END;
         CREATE TRIGGER IF NOT EXISTS group_directory_room_v1 AFTER DELETE ON chats BEGIN
            UPDATE group_directory_v1 SET epoch=epoch+1,body=NULL
            WHERE principal=OLD.principal AND source IN (0,OLD.chat_id,-OLD.chat_id);
         END;
         INSERT OR IGNORE INTO meta VALUES('group_directory_v1','1');",
    )?;
    Ok(())
}

pub(crate) fn withdraw(tx: &Transaction<'_>, p: &str, d: &str) -> Result<(), StorageError> {
    tx.execute(
        "UPDATE group_directory_v1 SET epoch=epoch+1,body=NULL WHERE principal=? AND deployment=?",
        (p, d),
    )?;
    Ok(())
}

pub(crate) fn withdraw_call(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    id: i64,
) -> Result<(), StorageError> {
    // Fence an overlapping traversal even when it has not published the ID yet.
    tx.execute(
        "UPDATE group_directory_v1 SET epoch=epoch+1,
            body=CASE WHEN (?3=0 AND source=0) OR EXISTS(
                SELECT 1 FROM group_directory_ids_v1 i WHERE i.principal=?1 AND i.deployment=?2
                AND i.source=group_directory_v1.source AND i.call=?3
            ) THEN NULL ELSE body END
         WHERE principal=?1 AND deployment=?2",
        (p, d, id),
    )?;
    Ok(())
}

pub(super) fn expire(tx: &Transaction<'_>, p: &str, at: i64) -> Result<(), StorageError> {
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM group_directory_v1 WHERE principal=? AND body IS NOT NULL AND expires<=?)",
        (p,at),|r|r.get::<_,bool>(0),
    )? {
        tx.execute("UPDATE group_directory_v1 SET epoch=epoch+1,body=NULL WHERE principal=? AND body IS NOT NULL AND expires<=?", (p,at))?;
    }
    Ok(())
}

pub struct Directory {
    scope: CallListScope,
    source: i64,
    epoch: i64,
}

pub struct Collection {
    pub revision: u64,
    pub digest: [u8; 32],
    pub facts: Vec<Fact>,
    pub body: Vec<u8>,
    pub expires: i64,
}

impl CallListScope {
    pub fn withdraw_groups(
        &self,
        db: &Storage,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.write(db, current, |tx, s, _| {
            withdraw(tx, &s.principal, &s.deployment)
        })
    }
    pub fn next_room(
        &self,
        db: &Storage,
        after: i64,
    ) -> Result<Option<(i64, Vec<u8>)>, StorageError> {
        let conn = db.lock()?;
        Ok(conn
            .query_row(
                "SELECT c.chat_id,substr(c.proto,1,65537) FROM visible_dialog_heads d
             JOIN chats c ON c.principal=d.principal AND c.chat_id=d.peer_id
             WHERE d.principal=? AND d.kind='room' AND d.peer_id>?
             AND NOT EXISTS(SELECT 1 FROM stream_state WHERE principal=d.principal
                 AND stream IN (d.origin_stream,d.target) AND valid=0)
             ORDER BY d.peer_id LIMIT 1",
                (&self.principal, after),
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }

    pub fn directory(&self, db: &Storage, source: i64) -> Result<Directory, StorageError> {
        let mut epoch = 0;
        self.write(
            db,
            || true,
            |tx, scope, _| {
                let key = (&scope.principal, &scope.deployment, source);
                tx.execute(
                    "INSERT OR IGNORE INTO group_directory_v1(principal,deployment,source) VALUES(?,?,?)",
                    key,
                )?;
                epoch = tx.query_row(
                    "SELECT epoch FROM group_directory_v1 WHERE principal=? AND deployment=? AND source=?",
                    key, |r| r.get(0),
                )?;
                Ok(())
            },
        )?;
        Ok(Directory {
            scope: self.clone(),
            source,
            epoch,
        })
    }
}

fn observe(tx: &Transaction<'_>, p: &str, d: &str, f: &Fact) -> Result<(), StorageError> {
    use crate::updates::calls::{Resource, Scope};
    let (kind, id) = match (f.scope, &f.resource) {
        (Scope::Group(id), Resource::Snapshot) => (1, id),
        (Scope::Group(id), Resource::Reminder) => (2, id),
        (Scope::Group(_), Resource::Invitation(id)) => (3, *id),
        _ => return Err(CacheScopeChanged),
    };
    let advanced = tx.execute(
        "INSERT INTO group_display_floor_v1 VALUES(?,?,?,?,?,?,?,?,?,?)
         ON CONFLICT DO UPDATE SET revision=excluded.revision,digest=excluded.digest,
            terminal=excluded.terminal,roster=excluded.roster,phase=excluded.phase
         WHERE binding=excluded.binding AND roster<=excluded.roster
            AND (kind<>1 OR (phase<=excluded.phase AND NOT(phase=2 AND excluded.phase=4)))
            AND ((revision<excluded.revision AND NOT terminal)
              OR (revision=excluded.revision AND digest=excluded.digest))",
        params![
            p,
            d,
            kind,
            id,
            f.revision.to_be_bytes(),
            f.digest,
            f.binding,
            f.terminal,
            f.roster_floor.to_be_bytes(),
            f.value
        ],
    )?;
    if advanced != 1 {
        return Err(CacheScopeChanged);
    }
    Ok(())
}

pub(crate) fn observe_recipient(
    tx: &Transaction<'_>,
    p: &str,
    d: &str,
    f: &Fact,
) -> Result<(), StorageError> {
    use crate::updates::calls::Resource;
    if matches!(
        f.resource,
        Resource::Snapshot | Resource::Reminder | Resource::Invitation(_)
    ) && tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM call_lists_v1 WHERE principal=? AND deployment=?)",
        (p, d),
        |r| r.get::<_, bool>(0),
    )? {
        observe(tx, p, d, f)?;
    }
    Ok(())
}

impl Directory {
    pub fn replace(
        &self,
        db: &Storage,
        collection: Option<Collection>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.scope.write(db, current, |tx, s, _| {
            let (p, d) = s.keys();
            let key = (p, d, self.source, self.epoch);
            if tx.execute(
                "UPDATE group_directory_v1 SET epoch=epoch+1 WHERE principal=? AND deployment=? AND source=? AND epoch=?",
                key,
            )? != 1 {
                return Err(CacheScopeChanged);
            }
            let Some(c) = collection else {
                tx.execute("UPDATE group_directory_v1 SET body=NULL WHERE principal=? AND deployment=? AND source=?", (p,d,self.source))?;
                return Ok(());
            };
            if c.revision == 0 || c.expires <= now()? || c.body.len() > 1024*1024 ||
                tx.query_row("SELECT EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=? AND deployment=? AND pending=1)",
                             (p,d), |r| r.get::<_,bool>(0))? {
                return Err(CacheScopeChanged);
            }
            tx.execute("DELETE FROM group_directory_ids_v1 WHERE principal=? AND deployment=? AND source=?",(p,d,self.source))?;
            for f in c.facts {
                observe(tx,p,d,&f)?;
                use crate::updates::calls::{Resource,Scope};
                if let (Scope::Group(id),Resource::Snapshot)=(f.scope,f.resource){
                    tx.execute("INSERT INTO group_directory_ids_v1 VALUES(?,?,?,?)",(p,d,self.source,id))?;
                }
            }
            if tx.execute("UPDATE group_directory_v1 SET revision=?4,digest=?5,body=?6,expires=?7
                WHERE principal=?1 AND deployment=?2 AND source=?3 AND
                (revision IS NULL OR revision<?4 OR (revision=?4 AND digest=?5))",
                params![p,d,self.source,c.revision.to_be_bytes(),c.digest,c.body,c.expires])? != 1 {
                return Err(CacheScopeChanged)
            }
            Ok(())
        })
    }
}

impl Storage {
    pub fn local_group_directory(
        &self,
        p: &str,
        d: &str,
        account: &str,
        source: i64,
        revision: i64,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        let mut s = CallListScope::identify(&tx, p, d, account)?;
        if s.load(&tx)?.is_none() {
            return Ok(None);
        }
        if chat_queries::observation_revision(&tx, p)? != revision {
            return Err(CacheScopeChanged);
        }
        Ok(tx.query_row("SELECT body FROM group_directory_v1 WHERE principal=?1 AND deployment=?2
            AND source=?3 AND expires>?4 AND body IS NOT NULL
            AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=?1 AND deployment=?2 AND pending=1)
            AND (?3=0 OR EXISTS(SELECT 1 FROM visible_dialog_heads d WHERE d.principal=?1 AND d.kind='room'
             AND d.peer_id=abs(?3) AND NOT EXISTS(SELECT 1 FROM stream_state WHERE principal=?1
             AND stream IN (d.origin_stream,d.target) AND valid=0)))",params![p,d,source,now()?],|r|r.get(0)).optional()?)
    }
}
