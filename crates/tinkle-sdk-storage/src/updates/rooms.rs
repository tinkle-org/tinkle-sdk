//! Private read evidence, never permission to use a room or any of its files.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use StorageError::CacheScopeChanged;

// Only the experimental writer installs these. Preserve routing through a failed
// basic refresh without keeping the withdrawn entity or accepting old sidecars.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS recipient_rooms_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, room INTEGER NOT NULL CHECK(room>0),
    route INTEGER CHECK(route BETWEEN 1 AND 3), hidden INTEGER NOT NULL CHECK(hidden IN (0,1)),
    PRIMARY KEY(principal,deployment,room),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_room_reads_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, room INTEGER NOT NULL,
    domain INTEGER NOT NULL, selector BLOB NOT NULL CHECK(length(selector)=32),
    digest BLOB NOT NULL CHECK(length(digest)=32), items INTEGER NOT NULL CHECK(items BETWEEN 0 AND 400),
    PRIMARY KEY(principal,deployment,room,domain,selector),
    FOREIGN KEY(principal,deployment,room) REFERENCES recipient_rooms_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_room_values_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, room INTEGER NOT NULL,
    domain INTEGER NOT NULL, selector BLOB NOT NULL, subject BLOB,
    value BLOB NOT NULL CHECK(length(value) BETWEEN 28 AND 65564),
    CHECK((domain=3 AND subject IS NOT NULL AND length(subject)=36) OR (domain<>3 AND subject IS NULL)),
    PRIMARY KEY(principal,deployment,room,domain,selector),
    FOREIGN KEY(principal,deployment,room,domain,selector) REFERENCES recipient_room_reads_v1 ON DELETE CASCADE);
-- A selector is not its last observation. Losing the latter (including a
-- failed lookup just before reset) cannot erase the obligation to recheck it.
CREATE TABLE IF NOT EXISTS recipient_room_watches_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, room INTEGER NOT NULL,
    domain INTEGER NOT NULL, selector BLOB NOT NULL, subject BLOB,
    PRIMARY KEY(principal,deployment,room,domain,selector),
    FOREIGN KEY(principal,deployment,room) REFERENCES recipient_rooms_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_room_rebuild_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, room INTEGER NOT NULL,
    route INTEGER NOT NULL, domain INTEGER NOT NULL, selector BLOB NOT NULL, subject BLOB,
    PRIMARY KEY(principal,deployment,room,domain,selector),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
-- Never join scratch from the observation path. Only a complete scan can
-- publish it. The basic row is the sanitized chat, not the raw RPC response.
CREATE TABLE IF NOT EXISTS recipient_room_scratch_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, room INTEGER NOT NULL,
    domain INTEGER NOT NULL, selector BLOB NOT NULL, digest BLOB, items INTEGER,
    value BLOB, chat BLOB,
    CHECK((domain=1 AND chat IS NOT NULL AND length(chat) BETWEEN 1 AND 65536) OR (domain<>1 AND chat IS NULL)),
    CHECK((value IS NOT NULL AND length(value) BETWEEN 28 AND 65564) OR (domain IN (2,5) AND value IS NULL)),
    PRIMARY KEY(principal,deployment,room,domain,selector),
    FOREIGN KEY(principal,deployment,room) REFERENCES recipient_rooms_v1 ON DELETE CASCADE);
-- Both generation changes and independent withdrawals use INSERT ... ON
-- CONFLICT UPDATE. They must also fence batches committed by an earlier pass.
CREATE TRIGGER IF NOT EXISTS supersede_room_scratch_v1 BEFORE INSERT ON projection_generations BEGIN
    DELETE FROM recipient_room_scratch_v1 WHERE principal=NEW.principal;
END;
CREATE TRIGGER IF NOT EXISTS withdraw_room_scratch_v1 BEFORE INSERT ON entity_read_epochs BEGIN
    DELETE FROM recipient_room_scratch_v1 WHERE principal=NEW.principal;
END;
CREATE TRIGGER IF NOT EXISTS watch_room_v1 AFTER INSERT ON recipient_room_values_v1 BEGIN
    INSERT INTO recipient_room_watches_v1 VALUES(NEW.principal,NEW.deployment,NEW.room,NEW.domain,NEW.selector,NEW.subject)
    ON CONFLICT DO UPDATE SET subject=excluded.subject;
END;
CREATE TRIGGER IF NOT EXISTS retire_room_build_v1 AFTER INSERT ON conversation_quarantine BEGIN
    DELETE FROM recipient_room_rebuild_v1 WHERE principal=NEW.principal AND 'target:room:'||room=NEW.target;
    DELETE FROM recipient_room_watches_v1 WHERE principal=NEW.principal AND 'target:room:'||room=NEW.target;
END;
CREATE TRIGGER IF NOT EXISTS observe_room_insert_v1 AFTER INSERT ON recipient_room_values_v1 BEGIN
    INSERT INTO chat_revisions VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS observe_room_delete_v1 AFTER DELETE ON recipient_room_values_v1 BEGIN
    INSERT INTO chat_revisions VALUES(OLD.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS reset_rooms_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 AND OLD.pending<>1 BEGIN
    UPDATE recipient_rooms_v1 SET hidden=1 WHERE principal=NEW.principal AND deployment=NEW.deployment;
    DELETE FROM recipient_room_reads_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment;
    INSERT INTO recipient_room_rebuild_v1
    SELECT principal,deployment,room,route,domain,selector,subject
    FROM recipient_room_watches_v1 JOIN recipient_rooms_v1 USING(principal,deployment,room)
    WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS retire_room_reads_v1 AFTER INSERT ON conversation_quarantine BEGIN
    UPDATE recipient_rooms_v1 SET hidden=1 WHERE principal=NEW.principal AND 'target:room:'||room=NEW.target;
    DELETE FROM recipient_room_reads_v1 WHERE principal=NEW.principal AND 'target:room:'||room=NEW.target;
END;
-- A command reply can also withdraw the shared entity. Retire its dependent
-- observations across installations without erasing routing or removal fences.
CREATE TRIGGER IF NOT EXISTS withdraw_room_reads_v1 AFTER DELETE ON chats BEGIN
    DELETE FROM recipient_room_reads_v1 WHERE principal=OLD.principal AND room=OLD.chat_id;
END;
CREATE TRIGGER IF NOT EXISTS hidden_room_v1 BEFORE INSERT ON chats
WHEN EXISTS(SELECT 1 FROM recipient_rooms_v1 WHERE principal=NEW.principal AND room=NEW.chat_id AND hidden=1)
BEGIN SELECT RAISE(ABORT,'room requires current read'); END;
CREATE TRIGGER IF NOT EXISTS hidden_room_file_v1 BEFORE INSERT ON entity_files
WHEN NEW.kind='chat' AND EXISTS(SELECT 1 FROM recipient_rooms_v1 WHERE principal=NEW.principal AND room=NEW.entity_id AND hidden=1)
BEGIN SELECT RAISE(ABORT,'room requires current read'); END;";

/// Hydration is opportunistic: skip a fenced chat and its provenance without
/// rejecting the discovery page whose completion is needed to recheck it.
pub(crate) fn hidden(
    tx: &Transaction<'_>,
    principal: &str,
    room: i64,
) -> Result<bool, StorageError> {
    if !tx.table_exists(None, "recipient_rooms_v1")? {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM recipient_rooms_v1 WHERE principal=? AND room=? AND hidden=1)",
        params![principal, room],
        |row| row.get(0),
    )?)
}

/// Private member selectors are fingerprints, not retained user records.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scope {
    Basic,
    Removed,
    Members,
    Permission([u8; 32]),
    Settings,
    Requests,
}

impl Scope {
    /// Stable domain and selector used to authenticate private cache entries.
    pub fn key(self) -> (i32, [u8; 32]) {
        match self {
            Self::Basic => (1, [0; 32]),
            Self::Removed => (0, [0; 32]),
            Self::Members => (2, [0; 32]),
            Self::Permission(key) => (3, key),
            Self::Settings => (4, [0; 32]),
            Self::Requests => (5, [0; 32]),
        }
    }
}

/// Only a current basic read may supply a shared entity.
pub struct Fact {
    pub digest: [u8; 32],
    pub items: u32,
    pub chat: Option<ChatRow>,
    /// Installation-sealed reduced observation. Never used as a routing hint.
    pub value: Vec<u8>,
    /// Separately sealed exact permission selector, never a prior roster.
    pub subject: Option<Vec<u8>>,
}

/// An original read selector retained only while a reset is pending.
#[derive(Clone, PartialEq, Eq)]
pub struct Selection {
    pub room: i64,
    pub route: i32,
    pub scope: Scope,
    pub subject: Option<Vec<u8>>,
}

#[derive(Default)]
pub(super) struct Batch {
    routes: BTreeMap<i64, i32>,
    required: BTreeSet<(i64, Scope)>,
    facts: BTreeMap<(i64, Scope), Fact>,
    withheld: BTreeSet<(i64, Scope)>,
    rebuild: Vec<Selection>,
}

mod recovery;

impl Position {
    /// Withdraw even on a stale projection, but never adopt the intervening proof.
    #[doc(hidden)]
    pub fn withdraw_rooms(
        mut self,
        db: &Storage,
        required: BTreeSet<(i64, Scope)>,
        page: &[u8; 32],
        classify: fn(i64, &[u8]) -> Option<i32>,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let p = &self.pass.principal;
        let d = &self.deployment;
        check_account_principal(p)?;
        if self.rooms.is_some()
            || self.checkpoint().is_none()
            || !(1..=32).contains(&required.len())
        {
            return Err(CacheScopeChanged);
        }
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let unchanged = Storage::dialog_scope_tx(&tx, p)? == self.proof;
        tx.execute_batch(SCHEMA)?;
        let mut routes = BTreeMap::new();
        let mut evict = Vec::new();
        for id in required.iter().map(|v| v.0).collect::<BTreeSet<_>>() {
            crate::room_state::withdraw(&tx, p, id)?;
            let cached: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT substr(proto,1,65537) FROM chats WHERE principal=? AND chat_id=?",
                    (p, id),
                    |r| r.get(0),
                )
                .optional()?;
            let route = cached.as_deref().and_then(|bytes| classify(id, bytes));
            let basic = required.contains(&(id, Scope::Basic));
            let removed = required.contains(&(id, Scope::Removed));
            let kind: Option<i32> = tx.query_row(
                "INSERT INTO recipient_rooms_v1 VALUES(?,?,?,?,?) ON CONFLICT DO UPDATE SET
                 route=coalesce(route,excluded.route), hidden=max(hidden,excluded.hidden)
                 RETURNING route",
                params![p, d, id, route, removed || basic],
                |r| r.get(0),
            )?;
            if let Some(kind) = kind
                .filter(|k| (basic || cached.is_some()) && (cached.is_none() || Some(*k) == route))
            {
                routes.insert(id, kind);
            }
            if removed {
                tx.execute(
                    "DELETE FROM recipient_room_watches_v1 WHERE principal=? AND deployment=? AND room=?",
                    params![p, d, id],
                )?;
            } else if basic && kind.is_some() {
                tx.execute(
                    "INSERT OR IGNORE INTO recipient_room_watches_v1 VALUES(?,?,?,1,zeroblob(32),NULL)",
                    params![p, d, id],
                )?;
            }
            if basic || removed {
                evict.push(Representation::WithdrawChat(id));
            }
        }
        for &(id, scope) in &required {
            let (domain, selector) = scope.key();
            tx.execute(
                "DELETE FROM recipient_room_reads_v1 WHERE principal=?1 AND deployment=?2 AND room=?3
                 AND (?4 IN (0,1) OR (domain=?4 AND selector=?5) OR (?4=2 AND domain=3))",
                params![p, d, id, domain, selector],
            )?;
        }
        if evict.is_empty() {
            Storage::bump_search_revision(&tx, p)?;
        } else {
            representations::commit(&tx, &self, &evict)?;
        }
        if unchanged {
            let proof = Storage::dialog_scope_tx(&tx, p)?;
            self.quarantine_threads(&tx, Some(page), &proof)?;
            self.proof = proof;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        self.rooms = Some(Box::new(Batch {
            routes,
            required,
            ..Default::default()
        }));
        Ok(self)
    }

    /// A route selects an RPC only. A new room still needs exact readback.
    #[doc(hidden)]
    pub fn room_route(&self, id: i64) -> Option<i32> {
        self.rooms.as_ref()?.routes.get(&id).copied()
    }

    /// Bind a reduced result to its exact pre-read withdrawal.
    #[doc(hidden)]
    pub fn stage_room(
        &mut self,
        id: i64,
        kind: i32,
        scope: Scope,
        fact: Fact,
    ) -> Result<(), StorageError> {
        let batch = self.rooms.as_mut().ok_or(CacheScopeChanged)?;
        if !batch.required.contains(&(id, scope))
            || batch.facts.contains_key(&(id, scope))
            || batch.withheld.contains(&(id, scope))
            || batch.required.contains(&(id, Scope::Removed))
            || !(1..=3).contains(&kind)
            || batch.routes.get(&id).is_some_and(|&route| route != kind)
            || (scope != Scope::Basic && !batch.routes.contains_key(&id))
            || (scope == Scope::Requests && kind == 1)
            || (scope == Scope::Basic) != fact.chat.is_some()
            || fact
                .chat
                .as_ref()
                .is_some_and(|row| row.chat_id != id || row.proto.len() > 65536)
        {
            return Err(CacheScopeChanged);
        }
        batch.routes.insert(id, kind);
        batch.facts.insert((id, scope), fact);
        Ok(())
    }
}

impl Batch {
    pub(super) fn commit(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        if !self.rebuild.is_empty() {
            return self.publish_build(tx, pos);
        }
        let p = &pos.pass.principal;
        let d = &pos.deployment;
        for &(id, scope) in &self.required {
            if scope == Scope::Removed || self.withheld.contains(&(id, scope)) {
                continue;
            }
            let fact = self.facts.get(&(id, scope)).ok_or(CacheScopeChanged)?;
            let route = self.routes.get(&id).ok_or(CacheScopeChanged)?;
            if tx.execute(
                "UPDATE recipient_rooms_v1 SET route=?1,hidden=0 WHERE principal=?2 AND deployment=?3 AND room=?4
                 AND (route IS NULL OR route=?1) AND (hidden=0 OR ?5) AND NOT EXISTS(SELECT 1 FROM conversation_quarantine
                 WHERE principal=?2 AND target='target:room:'||?4)",
                params![route, p, d, id, scope == Scope::Basic],
            )? != 1 {
                return Err(CacheScopeChanged);
            }
            if let Some(row) = &fact.chat {
                if hidden(tx, p, id)? {
                    return Err(CacheScopeChanged);
                }
                let mut ops = CacheOps::default();
                ops.chats.push(row.clone());
                Storage::hydrate_entity_snapshot_tx(tx, p, &ops)?;
            }
            let (domain, selector) = scope.key();
            tx.execute(
                "INSERT INTO recipient_room_reads_v1 VALUES(?,?,?,?,?,?,?)",
                params![p, d, id, domain, selector, fact.digest, fact.items],
            )?;
            tx.execute(
                "INSERT INTO recipient_room_values_v1 VALUES(?,?,?,?,?,?,?)",
                params![p, d, id, domain, selector, fact.subject, fact.value],
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rooms_require_current_owner_and_exact_staging_across_deployments() {
        let db = Storage::open_in_memory().unwrap();
        let p = "user:42";
        let pass = Pass {
            principal: p.into(),
            incarnation: db.principal_cache_incarnation(p).unwrap(),
            id: 1,
        };
        pass.begin(&db).unwrap();
        let read = |d| pass.position(&db, d).unwrap();
        for d in ["a", "b"] {
            for change in [Transition::Cut(b"cut"), Transition::Scanned] {
                read(d).commit(&db, change, || true).unwrap();
            }
        }
        let row = ChatRow {
            chat_id: 9,
            proto: vec![8, 9, 40, 1],
        };
        db.upsert_chat(p, &row).unwrap();
        let withdraw = |d, current| {
            read(d).withdraw_rooms(
                &db,
                [(9, Scope::Basic)].into(),
                &[1; 32],
                |_, _| Some(1),
                || current,
            )
        };
        assert!(withdraw("a", false).is_err());
        assert!(db.get_chat(p, 9).unwrap().is_some());
        let mut pos = withdraw("a", true).unwrap();
        assert!(db.get_chat(p, 9).unwrap().is_none());
        assert_eq!(pos.room_route(9), Some(1));
        let applied = Applied::default();
        let commit = |pos: &Position| {
            pos.commit(
                &db,
                Transition::Page {
                    next: b"next",
                    partial: false,
                    applied: &applied,
                },
                || true,
            )
        };
        assert!(commit(&pos).is_err());
        let fact = || Fact {
            digest: [3; 32],
            items: 1,
            chat: Some(row.clone()),
            value: vec![1; 28],
            subject: None,
        };
        assert!(pos.stage_room(9, 2, Scope::Basic, fact()).is_err());
        pos.stage_room(9, 1, Scope::Basic, fact()).unwrap();
        assert!(pos.stage_room(9, 1, Scope::Basic, fact()).is_err());
        assert_eq!(withdraw("b", true).unwrap().room_route(9), None);
        assert!(commit(&pos).is_err());
        assert_eq!(read("a").checkpoint(), Some(b"cut".as_slice()));
    }
}
