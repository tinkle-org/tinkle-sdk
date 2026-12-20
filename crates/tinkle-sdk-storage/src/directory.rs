//! Private viewer directory. The scope digest includes deployment and protected enrollment.
use crate::{check_principal, Storage, StorageError as E};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

// Row zero owns the revision and complete-list projections. Positive rows survive
// withdrawal as ID-only repair obligations, never as a source of profile fields.
pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS directory_v1(
 principal TEXT NOT NULL, scope TEXT NOT NULL, user_id INTEGER NOT NULL CHECK(user_id>=0),
 revision INTEGER NOT NULL DEFAULT 0 CHECK(typeof(revision)='integer' AND revision>=0),
 contacts BLOB, saved BLOB, blocked BLOB, basic BLOB, extended BLOB,
 CHECK((user_id=0 AND basic IS NULL AND extended IS NULL) OR
       (user_id>0 AND contacts IS NULL AND saved IS NULL AND blocked IS NULL)),
 PRIMARY KEY(principal,scope,user_id));
CREATE TRIGGER IF NOT EXISTS directory_clear_insert AFTER INSERT ON cache_incarnations
 BEGIN DELETE FROM directory_v1 WHERE principal=NEW.principal; END;
CREATE TRIGGER IF NOT EXISTS directory_clear_update AFTER UPDATE OF incarnation ON cache_incarnations
 WHEN OLD.incarnation != NEW.incarnation
 BEGIN DELETE FROM directory_v1 WHERE principal=NEW.principal; END;";

/// Single viewer snapshot identity, including cross-connection wipe protection.
#[derive(Clone, PartialEq, Eq)]
pub struct DirectoryFence {
    principal: String,
    scope: String,
    database: String,
    incarnation: u64,
    revision: i64,
}

impl DirectoryFence {
    pub fn revision(&self) -> i64 {
        self.revision
    }
}

/// NULL means unknown. Present, zero-length lists are complete empty results.
#[derive(Default)]
pub struct DirectoryLists {
    pub contacts: Option<Vec<u8>>,
    pub saved: Option<Vec<u8>>,
    pub blocked: Option<Vec<u8>>,
}

/// NULL means unknown; a zero-length profile records explicit unavailability.
pub struct DirectoryPeer {
    pub id: i64,
    pub basic: Option<Vec<u8>>,
    pub extended: Option<Vec<u8>>,
}

/// Each change and its revision commit in the same transaction.
pub enum DirectoryChange {
    Withdraw {
        contacts: bool,
        blocked: bool,
        all_users: bool,
        ids: Vec<i64>,
    },
    Contacts(Option<Vec<u8>>, Vec<i64>),
    Saved(Option<Vec<u8>>),
    Blocked(Option<Vec<u8>>, Vec<i64>),
    Users(Vec<DirectoryPeer>),
}

fn fence(conn: &Connection, principal: &str, scope: &str) -> Result<DirectoryFence, E> {
    check_principal(principal)?;
    if scope.is_empty() || scope.len() > 256 {
        return Err(E::InvalidInput("directory scope".into()));
    }
    let revision = conn
        .query_row(
            "SELECT revision FROM directory_v1 WHERE principal=? AND scope=? AND user_id=0",
            (principal, scope),
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    Ok(DirectoryFence {
        principal: principal.into(),
        scope: scope.into(),
        database: Storage::search_snapshot(conn, principal)?.database_id,
        incarnation: Storage::cache_incarnation(conn, principal)?,
        revision,
    })
}

impl Storage {
    /// Final delivery check without waiting for this handle's writer mutex.
    pub fn try_check_directory(&self, key: &DirectoryFence) -> Result<(), E> {
        let mut conn = self.inner.try_lock().map_err(|_| E::CacheScopeChanged)?;
        let tx = conn.transaction()?;
        if fence(&tx, &key.principal, &key.scope)? != *key {
            return Err(E::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Capture before remote work; compare again before delivering local data.
    pub fn directory_fence(&self, principal: &str, scope: &str) -> Result<DirectoryFence, E> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let value = fence(&tx, principal, scope)?;
        tx.commit()?;
        Ok(value)
    }

    /// Local observer clock, zero before first commit in this incarnation.
    pub fn directory_revision(&self, principal: &str, scope: &str) -> Result<i64, E> {
        Ok(self.directory_fence(principal, scope)?.revision)
    }

    /// Read list coverage together. Caller checks the fence again after projection.
    pub fn directory_lists(&self, key: &DirectoryFence) -> Result<DirectoryLists, E> {
        let conn = self.lock()?;
        let lists = conn
            .query_row(
                "SELECT contacts,saved,blocked FROM directory_v1
             WHERE principal=? AND scope=? AND user_id=0
             AND length(coalesce(contacts,x''))<=1048576
             AND length(coalesce(saved,x''))<=1048576
             AND length(coalesce(blocked,x''))<=1048576",
                (&key.principal, &key.scope),
                |r| {
                    Ok(DirectoryLists {
                        contacts: r.get(0)?,
                        saved: r.get(1)?,
                        blocked: r.get(2)?,
                    })
                },
            )
            .optional()?;
        Ok(lists.unwrap_or_default())
    }

    /// Preserve duplicates and positions, including misses. No fallback to shared users.
    pub fn directory_peers(
        &self,
        key: &DirectoryFence,
        ids: &[i64],
    ) -> Result<Vec<DirectoryPeer>, E> {
        if ids.len() > 100 || ids.iter().any(|id| *id <= 0) {
            return Err(E::InvalidInput("directory batch".into()));
        }
        let conn = self.lock()?;
        let mut stmt=conn.prepare("SELECT basic,extended FROM directory_v1 WHERE principal=? AND scope=? AND user_id=? AND length(coalesce(basic,x''))<=65536 AND length(coalesce(extended,x''))<=65536")?;
        ids.iter()
            .map(|&id| {
                let (basic, extended) = stmt
                    .query_row((&key.principal, &key.scope, id), |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })
                    .optional()?
                    .unwrap_or_default();
                Ok(DirectoryPeer {
                    id,
                    basic,
                    extended,
                })
            })
            .collect()
    }

    /// Bounded keyset discovery, including invalidated IDs.
    pub fn directory_ids(&self, key: &DirectoryFence, after: i64) -> Result<Vec<i64>, E> {
        let conn = self.lock()?;
        let mut stmt=conn.prepare("SELECT user_id FROM directory_v1 WHERE principal=? AND scope=? AND user_id>max(0,?) ORDER BY user_id LIMIT 100")?;
        let rows = stmt.query_map((&key.principal, &key.scope, after), |r| r.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Bootstrap walks IDs. Repair rotates the oldest unfinished peers first;
    /// positive rows use revision for queue order, not the observer clock.
    #[doc(hidden)]
    pub fn directory_refresh_ids(
        &self,
        key: &DirectoryFence,
        after: i64,
        full: bool,
    ) -> Result<Vec<i64>, E> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if fence(&tx, &key.principal, &key.scope)? != *key {
            return Err(E::CacheScopeChanged);
        }
        let mut stmt = tx.prepare(
            "SELECT user_id, CASE WHEN ?4 THEN 0 ELSE revision END FROM directory_v1
             WHERE principal=?1 AND scope=?2 AND user_id>?3
               AND (?4 OR basic IS NULL OR extended IS NULL)
             UNION ALL
             SELECT d.peer_id, CASE WHEN ?4 THEN 0 ELSE ?5 END FROM dialogs d
             WHERE d.principal=?1 AND d.peer_kind='user' AND d.peer_id>?3
               AND 'user:'||d.peer_id<>?1
               AND NOT EXISTS (SELECT 1 FROM directory_v1 u WHERE u.principal=?1
                   AND u.scope=?2 AND u.user_id=d.peer_id)
               AND NOT EXISTS (SELECT 1 FROM dialog_absences a WHERE a.principal=?1
                   AND a.peer_kind='user' AND a.peer_id=d.peer_id)
               AND NOT EXISTS (SELECT 1 FROM message_tombstones t WHERE t.principal=?1
                   AND t.conversation_key='target:user:'||d.peer_id AND t.message_id=d.top_message)
               AND NOT EXISTS (SELECT 1 FROM stream_state s WHERE s.principal=?1
                   AND s.stream='target:user:'||d.peer_id AND s.valid<>1)
             ORDER BY 2,1 LIMIT 100",
        )?;
        let rows = stmt.query_map(
            (&key.principal, &key.scope, after.max(0), full, key.revision),
            |r| r.get(0),
        )?;
        let ids = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        tx.commit()?;
        Ok(ids)
    }

    /// A withdrawal supersedes racing writes, but never crosses a wipe. Other
    /// changes consume the exact preceding revision, including on a cache miss.
    pub fn commit_directory(
        &self,
        key: DirectoryFence,
        change: DirectoryChange,
    ) -> Result<DirectoryFence, E> {
        self.write_directory(key, change, true)
    }

    /// A repair can continue past its own peer withdrawals only if no other writer intervened.
    pub fn withdraw_during_scan(
        &self,
        key: DirectoryFence,
        ids: Vec<i64>,
    ) -> Result<DirectoryFence, E> {
        self.write_directory(
            key,
            DirectoryChange::Withdraw {
                contacts: false,
                blocked: false,
                all_users: false,
                ids,
            },
            false,
        )
    }

    fn write_directory(
        &self,
        mut key: DirectoryFence,
        change: DirectoryChange,
        supersede: bool,
    ) -> Result<DirectoryFence, E> {
        use DirectoryChange::*;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let p = &key.principal;
        let s = &key.scope;
        let current = fence(&tx, p, s)?;
        if supersede && matches!(change, Withdraw { .. }) {
            key.revision = current.revision;
        }
        if current != key {
            return Err(E::CacheScopeChanged);
        }
        key.revision = key.revision.checked_add(1).ok_or(E::CacheScopeChanged)?;
        tx.execute("INSERT INTO directory_v1(principal,scope,user_id,revision) VALUES(?,?,0,?) ON CONFLICT(principal,scope,user_id) DO UPDATE SET revision=excluded.revision",(p,s,key.revision))?;
        match change {
            Withdraw {
                contacts,
                blocked,
                all_users,
                ids,
            } => {
                if contacts {
                    tx.execute("UPDATE directory_v1 SET contacts=NULL,saved=NULL WHERE principal=? AND scope=? AND user_id=0",(p,s))?;
                }
                if blocked {
                    tx.execute("UPDATE directory_v1 SET blocked=NULL WHERE principal=? AND scope=? AND user_id=0",(p,s))?;
                }
                if all_users {
                    tx.execute("UPDATE directory_v1 SET basic=NULL,extended=NULL WHERE principal=? AND scope=? AND user_id>0",(p,s))?;
                }
                for id in ids {
                    if id <= 0 {
                        return Err(E::InvalidInput("directory ID".into()));
                    }
                    tx.execute("INSERT INTO directory_v1(principal,scope,user_id,revision) VALUES(?,?,?,?)
                        ON CONFLICT(principal,scope,user_id) DO UPDATE SET basic=NULL,extended=NULL,revision=excluded.revision",
                        (p,s,id,key.revision))?;
                }
            }
            Users(rows) => {
                for row in rows {
                    if row.id <= 0
                        || [&row.basic, &row.extended]
                            .iter()
                            .any(|v| v.as_ref().is_some_and(|b| b.len() > 65536))
                    {
                        return Err(E::InvalidInput("directory profile".into()));
                    }
                    tx.execute(
                        "INSERT INTO directory_v1(principal,scope,user_id,basic,extended,revision)
                        VALUES(?,?,?,?,?,?) ON CONFLICT(principal,scope,user_id) DO UPDATE SET
                        basic=excluded.basic,extended=excluded.extended,revision=excluded.revision",
                        (p, s, row.id, row.basic, row.extended, key.revision),
                    )?;
                }
            }
            list => {
                let (column, value, ids) = match list {
                    Contacts(v, ids) => ("contacts", v, ids),
                    Saved(v) => ("saved", v, vec![]),
                    Blocked(v, ids) => ("blocked", v, ids),
                    _ => return Err(E::InvalidInput("directory list".into())),
                };
                if value.as_ref().is_some_and(|v| v.len() > 1048576) {
                    return Err(E::InvalidInput("directory list size".into()));
                }
                // Reconnect can discover a removal without a ContactsChanged hint.
                // Treat any changed roster as a possible disclosure change. Keep
                // ID-only repair obligations even if the next peer read fails.
                if column == "contacts" || column == "blocked" {
                    tx.execute(
                        &format!("UPDATE directory_v1 SET basic=NULL,extended=NULL
                         WHERE principal=?1 AND scope=?2 AND user_id>0
                           AND EXISTS (SELECT 1 FROM directory_v1 WHERE principal=?1
                             AND scope=?2 AND user_id=0 AND (?4 OR {column} IS NOT NULL) AND {column} IS NOT ?3)"),
                        (p, s, &value, column == "contacts"),
                    )?;
                }
                tx.execute(&format!("UPDATE directory_v1 SET {column}=? WHERE principal=? AND scope=? AND user_id=0"),(value,p,s))?;
                // Publish the repair obligations with the list, even if the scan is interrupted.
                let mut seed = tx.prepare(
                    "INSERT INTO directory_v1(principal,scope,user_id,revision)
                    VALUES(?,?,?,?) ON CONFLICT(principal,scope,user_id) DO NOTHING",
                )?;
                for id in ids {
                    if id <= 0 {
                        return Err(E::InvalidInput("directory ID".into()));
                    }
                    seed.execute((p, s, id, key.revision))?;
                }
            }
        }
        tx.commit()?;
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::{DirectoryChange::*, *};

    #[test]
    fn final_delivery_rechecks_a_completed_fence_after_cross_handle_withdrawal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("directory.db");
        let reader = Storage::open(path.to_str().unwrap()).unwrap();
        let writer = Storage::open(path.to_str().unwrap()).unwrap();
        let key = reader.directory_fence("user:1", "a").unwrap();
        let key = reader
            .commit_directory(key, Contacts(Some(vec![1]), vec![7]))
            .unwrap();
        let key = reader
            .commit_directory(
                key,
                Users(vec![DirectoryPeer {
                    id: 7,
                    basic: Some(vec![2]),
                    extended: Some(vec![3]),
                }]),
            )
            .unwrap();
        let captured = reader.directory_peers(&key, &[7]).unwrap();
        // Model the async worker having completed, before its caller resumes.
        assert!(reader.directory_fence("user:1", "a").unwrap() == key);
        reader.try_check_directory(&key).unwrap();
        for (p, s) in [("user:2", "a"), ("user:1", "b")] {
            let unrelated = writer.directory_fence(p, s).unwrap();
            writer
                .commit_directory(unrelated, Saved(Some(vec![])))
                .unwrap();
            reader.try_check_directory(&key).unwrap();
        }
        let withdrawn = writer
            .commit_directory(
                key.clone(),
                Withdraw {
                    contacts: true,
                    blocked: true,
                    all_users: true,
                    ids: vec![],
                },
            )
            .unwrap();
        assert_eq!(captured[0].extended, Some(vec![3]));
        assert!(reader.directory_peers(&withdrawn, &[7]).unwrap()[0]
            .extended
            .is_none());
        assert!(matches!(
            reader.try_check_directory(&key),
            Err(E::CacheScopeChanged)
        ));
        reader.try_check_directory(&withdrawn).unwrap();
    }

    #[test]
    fn final_delivery_rejects_wipe_and_another_database_at_the_same_revision() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("directory.db");
        let reader = Storage::open(path.to_str().unwrap()).unwrap();
        let writer = Storage::open(path.to_str().unwrap()).unwrap();
        let key = reader.directory_fence("user:1", "a").unwrap();
        reader.try_check_directory(&key).unwrap();
        let other = Storage::open_in_memory().unwrap();
        assert!(matches!(
            other.try_check_directory(&key),
            Err(E::CacheScopeChanged)
        ));
        writer.clear_principal("user:1").unwrap();
        assert_eq!(
            reader.directory_revision("user:1", "a").unwrap(),
            key.revision()
        );
        assert!(matches!(
            reader.try_check_directory(&key),
            Err(E::CacheScopeChanged)
        ));
    }

    #[test]
    fn final_delivery_rejects_a_busy_handle_without_waiting() {
        let db = Storage::open_in_memory().unwrap();
        let key = db.directory_fence("user:1", "a").unwrap();
        std::thread::scope(|threads| {
            let held = db.lock().unwrap();
            let (send, receive) = std::sync::mpsc::channel();
            let db = &db;
            let key = &key;
            let worker = threads.spawn(move || send.send(db.try_check_directory(key)).unwrap());
            let result = receive.recv_timeout(std::time::Duration::from_secs(1));
            // Release and join even if a blocking regression missed the deadline.
            drop(held);
            worker.join().unwrap();
            assert!(
                matches!(result, Ok(Err(E::CacheScopeChanged))),
                "delivery waited for the writer mutex"
            );
        });
        db.try_check_directory(&key).unwrap();
    }

    #[test]
    fn churn_on_a_full_page_does_not_hide_the_next_peer_or_bypass_a_write() {
        let db = Storage::open_in_memory().unwrap();
        let key = db.directory_fence("user:42", "viewer").unwrap();
        let key = db
            .commit_directory(key, Contacts(Some(vec![]), (100..=200).collect()))
            .unwrap();
        let first = db.directory_refresh_ids(&key, 0, false).unwrap();
        assert_eq!(first.len(), 100);
        let next = db.withdraw_during_scan(key.clone(), first).unwrap();
        assert_eq!(db.directory_refresh_ids(&next, 0, false).unwrap()[0], 200);
        assert!(matches!(
            db.withdraw_during_scan(key, vec![200]),
            Err(E::CacheScopeChanged)
        ));
    }

    #[test]
    fn chat_discovery_uses_only_visible_direct_peer_ids() {
        let db = Storage::open_in_memory().unwrap();
        let key = db.directory_fence("user:42", "viewer").unwrap();
        db.lock().unwrap().execute_batch(
            "INSERT INTO dialogs(principal,peer_kind,peer_id,top_message,proto) VALUES
             ('user:42','user',7,3,x'ff'),('user:42','user',8,3,x'ff'),
             ('user:42','user',9,3,x'ff'),('user:42','user',10,3,x'ff'),
             ('user:42','user',42,3,x'ff'),('user:42','room',11,3,x'ff'),
             ('user:43','user',12,3,x'ff');
             INSERT INTO dialog_absences VALUES('user:42','user',8);
             INSERT INTO message_tombstones(principal,conversation_key,message_id)
                 VALUES('user:42','target:user:9',3);
             INSERT INTO stream_state(principal,stream,valid) VALUES('user:42','target:user:10',0);
             INSERT INTO users(principal,user_id,proto) VALUES('user:42',7,x'ff'),('user:42',13,x'ff');"
        ).unwrap();
        assert_eq!(db.directory_refresh_ids(&key, 0, false).unwrap(), [7]);
        assert!(db.directory_ids(&key, 0).unwrap().is_empty());
        let row = db.directory_peers(&key, &[7]).unwrap().pop().unwrap();
        assert!(row.basic.is_none() && row.extended.is_none());
        db.clear_principal("user:42").unwrap();
        assert!(matches!(
            db.directory_refresh_ids(&key, 0, true),
            Err(E::CacheScopeChanged)
        ));
    }

    #[test]
    fn targeted_repair_excludes_covered_peers_and_resumes_partial_batches() {
        let db = Storage::open_in_memory().unwrap();
        let key = db.directory_fence("user:42", "first").unwrap();
        let key = db
            .commit_directory(key, Contacts(Some(vec![1]), (1..=101).collect()))
            .unwrap();
        assert_eq!(db.directory_refresh_ids(&key, 0, false).unwrap().len(), 100);
        assert_eq!(db.directory_refresh_ids(&key, 100, false).unwrap(), [101]);
        let key = db
            .commit_directory(
                key,
                Users(
                    (1..=101)
                        .map(|id| DirectoryPeer {
                            id,
                            basic: Some(vec![]),
                            extended: Some(vec![]),
                        })
                        .collect(),
                ),
            )
            .unwrap();
        let key = db
            .commit_directory(
                key,
                Withdraw {
                    contacts: false,
                    blocked: false,
                    all_users: false,
                    ids: vec![7],
                },
            )
            .unwrap();
        assert_eq!(db.directory_refresh_ids(&key, 0, false).unwrap(), [7]);
        let key = db
            .commit_directory(
                key,
                Users(vec![DirectoryPeer {
                    id: 7,
                    basic: Some(vec![1]),
                    extended: None,
                }]),
            )
            .unwrap();
        assert_eq!(db.directory_refresh_ids(&key, 0, false).unwrap(), [7]);
        assert_eq!(db.directory_refresh_ids(&key, 0, true).unwrap().len(), 100);
        let other = db.directory_fence("user:42", "replacement").unwrap();
        assert!(db
            .directory_refresh_ids(&other, 0, true)
            .unwrap()
            .is_empty());
        assert!(db.directory_lists(&other).unwrap().contacts.is_none());
    }
    #[test]
    fn restart_withdrawal_rollback_and_wipe() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("directory.db");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let key = db.directory_fence("user:1", "a").unwrap();
        let key = db
            .commit_directory(key, Contacts(Some(vec![]), vec![]))
            .unwrap();
        drop(db);
        let db = open();
        assert_eq!(db.directory_lists(&key).unwrap().contacts, Some(vec![]));
        for (p, s) in [("user:1", "b"), ("user:2", "a")] {
            assert_eq!(db.directory_revision(p, s).unwrap(), 0);
        }
        let withdraw = |ids| Withdraw {
            contacts: true,
            blocked: false,
            all_users: false,
            ids,
        };
        assert!(db
            .commit_directory(key.clone(), withdraw(vec![7, 0]))
            .is_err());
        assert_eq!(db.directory_revision("user:1", "a").unwrap(), 1);
        assert!(db.directory_ids(&key, 0).unwrap().is_empty());
        let newer = open()
            .commit_directory(key.clone(), withdraw(vec![7]))
            .unwrap();
        assert!(db.directory_lists(&newer).unwrap().contacts.is_none());
        assert_eq!(db.directory_ids(&newer, 0).unwrap(), [7]);
        assert!(matches!(
            db.commit_directory(key, Contacts(Some(vec![]), vec![])),
            Err(E::CacheScopeChanged)
        ));
        db.clear_principal("user:1").unwrap();
        assert!(matches!(
            db.commit_directory(newer, withdraw(vec![])),
            Err(E::CacheScopeChanged)
        ));
        assert_eq!(db.directory_revision("user:1", "a").unwrap(), 0);
    }
}
