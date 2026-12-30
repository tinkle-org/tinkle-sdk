//! Disposable, installation-scoped room disclosures. SQLite sees neither list
//! positions nor subjects. A missing row is work, not an empty collection.
use super::*;
use crate::cloud::Pass;
use rusqlite::TransactionBehavior::Immediate;
use StorageError::CacheScopeChanged;

pub(super) fn now() -> Result<i64, StorageError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| CacheScopeChanged)?
        .as_millis()
        .try_into()
        .map_err(|_| CacheScopeChanged)
}

pub(super) fn install(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS room_state_v1(
           principal TEXT NOT NULL, deployment TEXT NOT NULL, room INTEGER NOT NULL CHECK(room>0),
           session BLOB NOT NULL CHECK(length(session)=16), ticket BLOB NOT NULL CHECK(length(ticket)=16),
           -- Negative due means no read before fresh dialog discovery.
           due INTEGER NOT NULL, expires INTEGER NOT NULL, value BLOB CHECK(length(value) BETWEEN 28 AND 2097152),
           route INTEGER CHECK(route BETWEEN 0 AND 3),
           PRIMARY KEY(principal,deployment,room));
         DROP TRIGGER IF EXISTS room_state_change;
         DROP TRIGGER IF EXISTS room_state_delete;
         DROP TRIGGER IF EXISTS room_state_dialog;
         DROP TRIGGER IF EXISTS room_state_discovered;
         DROP TRIGGER IF EXISTS room_state_absence;
         DROP TRIGGER IF EXISTS room_state_stream;
         DROP TRIGGER IF EXISTS room_state_chat;
         DROP TRIGGER IF EXISTS room_state_route;
         DROP TRIGGER IF EXISTS room_state_quarantine;
         CREATE TRIGGER room_state_change AFTER UPDATE OF value,expires ON room_state_v1
         WHEN OLD.value IS NOT NEW.value
              OR (NEW.value IS NOT NULL AND OLD.expires IS NOT NEW.expires) BEGIN
           INSERT INTO display_revisions_v1 VALUES(NEW.principal,1)
           ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
         END;
         CREATE TRIGGER IF NOT EXISTS room_state_delete AFTER DELETE ON room_state_v1
         WHEN OLD.value IS NOT NULL BEGIN
           INSERT INTO display_revisions_v1 VALUES(OLD.principal,1)
           ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
         END;
         CREATE TRIGGER IF NOT EXISTS room_state_dialog AFTER DELETE ON dialogs
         WHEN OLD.peer_kind IN ('room','chat') BEGIN
           DELETE FROM room_state_v1 WHERE principal=OLD.principal AND room=OLD.peer_id AND route IS NOT 0 AND due>=0;
         END;
         -- Only unfiltered foreground discovery, not a sidecar or a dialog
         -- delete/reinsert, can supersede a withheld route.
         CREATE TRIGGER room_state_discovered AFTER INSERT ON dialog_scan_members BEGIN
           DELETE FROM room_state_v1 WHERE principal=NEW.principal
             AND NEW.target='target:room:'||room AND (route=0 OR due<0);
         END;
         CREATE TRIGGER IF NOT EXISTS room_state_absence AFTER INSERT ON dialog_absences
         WHEN NEW.peer_kind IN ('room','chat') BEGIN
           DELETE FROM room_state_v1 WHERE principal=NEW.principal AND room=NEW.peer_id AND route IS NOT 0 AND due>=0;
         END;
         CREATE TRIGGER IF NOT EXISTS room_state_stream AFTER UPDATE OF valid,generation ON stream_state
         WHEN OLD.valid<>NEW.valid OR OLD.generation<>NEW.generation BEGIN
           DELETE FROM room_state_v1 WHERE principal=NEW.principal AND NEW.stream='target:room:'||room AND route IS NOT 0 AND due>=0;
         END;
         CREATE TRIGGER IF NOT EXISTS room_state_chat AFTER DELETE ON chats BEGIN
           DELETE FROM room_state_v1 WHERE principal=OLD.principal AND room=OLD.chat_id AND route IS NOT 0 AND due>=0;
         END;
         CREATE TRIGGER IF NOT EXISTS room_state_route AFTER UPDATE OF proto ON chats
         WHEN OLD.proto IS NOT NEW.proto BEGIN
           DELETE FROM room_state_v1 WHERE principal=OLD.principal AND room=OLD.chat_id AND route IS NOT 0 AND due>=0;
         END;
         CREATE TRIGGER IF NOT EXISTS room_state_quarantine AFTER INSERT ON conversation_quarantine BEGIN
           DELETE FROM room_state_v1 WHERE principal=NEW.principal AND NEW.target='target:room:'||room AND route IS NOT 0 AND due>=0;
         END;",
    )?;
    Ok(())
}

/// Captured before dispatch. Reclaim, withdrawal and pass replacement all
/// invalidate a held response, including delete/reinsert of the same dialog.
pub struct Read {
    pass: Pass,
    deployment: String,
    ticket: [u8; 16],
    pub id: i64,
    pub dialog: Vec<u8>,
    pub chat: Vec<u8>,
    pub previous: Option<Vec<u8>>,
    pub route: Option<i32>,
}

impl Storage {
    /// Offline display can reuse the same basic row as a visible chat list,
    /// but never the sealed payload or an expired, negative or withdrawn observation.
    pub fn basic_room(
        &self,
        principal: &str,
        deployment: &str,
        id: i64,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let conn = self.lock()?;
        let now = now()?;
        Ok(conn
            .query_row(
                "SELECT substr(c.proto,1,65537) FROM visible_dialog_heads d
             JOIN chats c ON c.principal=d.principal AND c.chat_id=d.peer_id
             JOIN room_state_v1 s ON s.principal=d.principal AND s.room=d.peer_id
             WHERE d.principal=?1 AND d.kind='room' AND d.peer_id=?2 AND s.deployment=?3
             AND s.value IS NOT NULL AND s.expires>?4
             AND NOT EXISTS(SELECT 1 FROM stream_state WHERE principal=?1
                    AND stream IN (d.origin_stream,d.target) AND valid=0)",
                params![principal, id, deployment, now],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Withdraw a bounded set, or the entire principal after hint overflow.
    pub fn withdraw_room_state(
        &self,
        pass: &Pass,
        rooms: Option<&[i64]>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        self.apply_room_hints(pass, rooms, None, false, current)
    }

    /// Only an explicit addition supplies a missing route. A zero route
    /// vetoes fresh reads against a stale dialog until rediscovery.
    pub fn apply_room_hints(
        &self,
        pass: &Pass,
        rooms: Option<&[i64]>,
        hints: Option<(&str, [u8; 16], &std::collections::BTreeMap<i64, i32>)>,
        overflow: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        pass.check(&tx)?;
        let p = &pass.principal;
        if let Some(ids) = rooms {
            for id in ids {
                withdraw(&tx, p, *id)?;
            }
        } else {
            tx.execute(
                "UPDATE room_state_v1 SET value=NULL,ticket=randomblob(16),
                 due=min(due,0) WHERE principal=?",
                [p],
            )?;
        }
        if let Some((deployment, session, routes)) = hints {
            for (id, kind) in routes {
                tx.execute(
                    "INSERT INTO room_state_v1 VALUES(?,?,?,?,randomblob(16),0,?,NULL,?)
                     ON CONFLICT DO UPDATE SET session=excluded.session,ticket=excluded.ticket,
                        due=0,expires=excluded.expires,value=NULL,route=excluded.route",
                    params![p, deployment, id, session, i64::MAX, kind],
                )?;
            }
            if overflow {
                // A dropped selector could have been a veto. Block even
                // dialogs not yet visited by this sweep until rediscovered.
                tx.execute(
                    "INSERT OR IGNORE INTO room_state_v1
                     SELECT principal,?2,peer_id,?3,randomblob(16),0,?4,NULL,0
                     FROM dialogs WHERE principal=?1 AND peer_kind IN ('chat','room') AND peer_id>0",
                    params![p,deployment,session,i64::MAX],
                )?;
                tx.execute(
                    "UPDATE room_state_v1 SET due=-1,expires=?1,value=NULL,
                     session=?2,ticket=randomblob(16),route=coalesce(route,0)
                     WHERE principal=?3 AND deployment=?4",
                    params![i64::MAX, session, p, deployment],
                )?;
            }
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Round-robin across authorized dialog routes; the cursor is never a
    /// roster cursor. A failed claimant cannot starve a later dialog.
    pub fn claim_room(
        &self,
        pass: &Pass,
        deployment: String,
        session: [u8; 16],
        after: i64,
        now: i64,
        current: impl FnOnce() -> bool,
    ) -> Result<Option<Read>, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        pass.check(&tx)?;
        let p = &pass.principal;
        tx.execute(
            "DELETE FROM room_state_v1 WHERE principal=? AND (deployment<>? OR (route IS NULL AND (session<>? OR expires<=?)))",
            params![p,deployment,session,now],
        )?;
        tx.execute(
            "UPDATE room_state_v1 SET session=?1,value=NULL,ticket=randomblob(16),
             due=min(due,0)
             WHERE principal=?2 AND session<>?1 AND route IS NOT NULL",
            params![session, p],
        )?;
        tx.execute(
            "UPDATE room_state_v1 SET value=NULL,due=0,expires=?,ticket=randomblob(16)
             WHERE principal=? AND route>0 AND expires<=?",
            params![i64::MAX, p, now],
        )?;
        let selected = tx.query_row(
            "WITH candidates(id,route) AS (
             SELECT d.peer_id,NULL
             FROM visible_dialog_heads d JOIN chats c ON c.principal=d.principal AND c.chat_id=d.peer_id
             LEFT JOIN room_state_v1 s ON s.principal=d.principal AND s.room=d.peer_id AND s.deployment=?2
             WHERE d.principal=?1 AND d.kind='room' AND d.peer_id>0
             AND s.route IS NULL AND (s.due IS NULL OR s.due<=?3)
             AND NOT EXISTS(SELECT 1 FROM stream_state WHERE principal=?1 AND valid=0
                 AND stream IN (d.origin_stream,d.target))
             UNION ALL SELECT room,route FROM room_state_v1 WHERE principal=?1 AND deployment=?2
             AND route>0 AND due BETWEEN 0 AND ?3
             AND NOT EXISTS(SELECT 1 FROM conversation_quarantine WHERE principal=?1 AND target='target:room:'||room)
             AND NOT EXISTS(SELECT 1 FROM stream_state WHERE principal=?1 AND valid=0 AND stream='target:room:'||room)
             ), pick AS (SELECT * FROM candidates ORDER BY id<=?4,id LIMIT 1)
             SELECT id,coalesce(substr(d.proto,1,65537),x''),coalesce(substr(c.proto,1,65537),x''),s.value,randomblob(16),pick.route
             FROM pick LEFT JOIN visible_dialog_heads d ON d.principal=?1 AND d.kind='room' AND d.peer_id=id
             LEFT JOIN chats c ON c.principal=?1 AND c.chat_id=id
             LEFT JOIN room_state_v1 s ON s.principal=?1 AND s.room=id AND s.deployment=?2",
            params![p,deployment,now,after],
            |r| Ok(Read {pass:pass.clone(),deployment:deployment.clone(),id:r.get(0)?,dialog:r.get(1)?,
                         chat:r.get(2)?,previous:r.get(3)?,ticket:r.get(4)?,route:r.get(5)?}),
        ).optional()?;
        if let Some(r) = &selected {
            tx.execute(
                "INSERT INTO room_state_v1 VALUES(?,?,?,?,?,0,?,NULL,NULL)
                 ON CONFLICT DO UPDATE SET ticket=excluded.ticket",
                params![
                    p,
                    deployment,
                    r.id,
                    session,
                    r.ticket,
                    now.checked_add(30_000).ok_or(CacheScopeChanged)?
                ],
            )?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(selected)
    }

    /// Session and incarnation must match even on an offline miss.
    pub fn room_state(
        &self,
        principal: &str,
        deployment: &str,
        incarnation: u64,
        session: [u8; 16],
        id: i64,
        now: i64,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if Self::cache_incarnation(&tx, principal)? != incarnation {
            return Err(CacheScopeChanged);
        }
        if session == [0; 16] {
            return Ok(None);
        }
        Ok(tx.query_row(
            "SELECT value FROM room_state_v1 WHERE principal=?1 AND deployment=?2 AND session=?3
             AND room=?4 AND expires>?5 AND value IS NOT NULL
             AND (route>0 OR EXISTS(SELECT 1 FROM visible_dialog_heads d WHERE d.principal=?1 AND d.kind='room'
                AND d.peer_id=?4 AND NOT EXISTS(SELECT 1 FROM stream_state WHERE principal=?1
                    AND stream IN (d.origin_stream,d.target) AND valid=0)))",
            params![principal,deployment,session,id,now], |r| r.get(0),
        ).optional()?)
    }
}

pub(crate) fn withdraw(tx: &Transaction<'_>, principal: &str, id: i64) -> Result<(), StorageError> {
    tx.execute(
        "UPDATE room_state_v1 SET value=NULL,ticket=randomblob(16),
         due=min(due,0) WHERE principal=? AND room=?",
        params![principal, id],
    )?;
    Ok(())
}

impl Read {
    /// Install a sealed projection or explicit negative evidence, atomically
    /// with the observer revision and the next foreground deadline.
    pub fn finish(
        self,
        db: &Storage,
        value: Option<Vec<u8>>,
        due: i64,
        expires: i64,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        self.pass.check(&tx)?;
        if tx.execute(
            "UPDATE room_state_v1 SET value=?1,due=?2,expires=?3,ticket=randomblob(16)
             WHERE principal=?4 AND deployment=?5 AND room=?6 AND ticket=?7",
            params![
                value,
                due,
                expires,
                self.pass.principal,
                self.deployment,
                self.id,
                self.ticket
            ],
        )? != 1
            || !current()
        {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const P: &str = "user:42";

    fn fixture(db: &Storage) -> Pass {
        let pass = Pass {
            principal: P.into(),
            incarnation: db.principal_cache_incarnation(P).unwrap(),
            id: 1,
        };
        pass.begin(db).unwrap();
        db.upsert_chat(
            P,
            &ChatRow {
                chat_id: 7,
                proto: vec![1],
            },
        )
        .unwrap();
        db.upsert_dialog(
            P,
            &DialogRow {
                peer_kind: "room".into(),
                peer_id: 7,
                top_message: 0,
                unread_count: 0,
                read_inbox_max_id: 0,
                read_outbox_max_id: 0,
                pinned: false,
                proto: vec![1],
                origin_stream: String::new(),
                read_state_pending: false,
            },
        )
        .unwrap();
        pass
    }

    fn claim(db: &Storage, p: &Pass) -> Read {
        db.claim_room(p, "a".into(), [1; 16], 0, 1, || true)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn room_state_reopen_hides_old_session_and_reclaims_interrupted_work() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("room.sqlite");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let p = fixture(&db);
        claim(&db, &p)
            .finish(&db, Some(vec![9; 40]), 0, 20, || true)
            .unwrap();
        let held = claim(&db, &p);
        drop(db);
        let db = open();
        for (deployment, session, at) in [("b", 1, 1), ("a", 2, 1), ("a", 1, 20)] {
            assert!(db
                .room_state(P, deployment, p.incarnation, [session; 16], 7, at)
                .unwrap()
                .is_none());
        }
        let fresh = db
            .claim_room(&p, "a".into(), [2; 16], 0, 2, || true)
            .unwrap()
            .unwrap();
        assert!(fresh.previous.is_none());
        assert!(held.finish(&db, Some(vec![8; 40]), 0, 20, || true).is_err());
        fresh
            .finish(&db, Some(vec![7; 40]), 0, 20, || true)
            .unwrap();
        db.clear_principal(P).unwrap();
        assert!(db.room_state(P, "a", p.incarnation, [2; 16], 7, 3).is_err());
    }

    #[test]
    fn room_state_withdrawal_fences_held_page_and_rolls_back_revision() {
        let db = Storage::open_in_memory().unwrap();
        let p = fixture(&db);
        let dialog = db.capture_dialog_scope(P).unwrap();
        let revision = || db.chat_revision(P, p.incarnation, None).unwrap().unwrap();
        let before = revision();
        assert!(claim(&db, &p)
            .finish(&db, Some(vec![9; 40]), 0, i64::MAX, || false)
            .is_err());
        assert_eq!(revision(), before);
        claim(&db, &p)
            .finish(&db, Some(vec![9; 40]), 0, i64::MAX, || true)
            .unwrap();
        let visible = revision();
        assert!(visible > before);
        let held = claim(&db, &p);
        db.withdraw_room_state(&p, Some(&[7]), || true).unwrap();
        assert!(revision() > visible);
        assert!(held
            .finish(&db, Some(vec![9; 40]), 0, i64::MAX, || true)
            .is_err());
        assert_eq!(db.capture_dialog_scope(P).unwrap(), dialog);
        assert!(db
            .room_state(P, "a", p.incarnation, [1; 16], 7, 2)
            .unwrap()
            .is_none());
    }

    #[test]
    fn room_state_display_clock_retires_session_but_keeps_basic_metadata() {
        let db = Storage::open_in_memory().unwrap();
        let pass = fixture(&db);
        let revision = || {
            db.chat_revision(P, pass.incarnation, None)
                .unwrap()
                .unwrap()
        };
        let dialog = db.capture_dialog_scope(P).unwrap();
        claim(&db, &pass)
            .finish(&db, Some(vec![9; 40]), 0, i64::MAX, || true)
            .unwrap();
        let before = revision();
        let held = claim(&db, &pass);
        db.retire_community_session(P, u128::from_be_bytes([1; 16]))
            .unwrap();
        let retired = revision();
        assert_eq!(retired, before + 1);
        for session in [[1; 16], [0; 16]] {
            assert!(db
                .room_state(P, "a", pass.incarnation, session, 7, 1)
                .unwrap()
                .is_none());
        }
        assert!(held
            .finish(&db, Some(vec![8; 40]), 0, i64::MAX, || true)
            .is_err());
        assert!(db.basic_room(P, "a", 7).unwrap().is_some());
        db.retire_community_session(P, u128::from_be_bytes([1; 16]))
            .unwrap();
        assert_eq!(revision(), retired);
        assert_eq!(db.capture_dialog_scope(P).unwrap(), dialog);
    }

    #[test]
    fn room_state_display_clock_counts_expiry_changes_only_for_populated_rows() {
        let db = Storage::open_in_memory().unwrap();
        let pass = fixture(&db);
        let revision = || {
            db.chat_revision(P, pass.incarnation, None)
                .unwrap()
                .unwrap()
        };
        let finish = |value, expires| {
            claim(&db, &pass)
                .finish(&db, value, 0, expires, || true)
                .unwrap()
        };

        let before = revision();
        finish(None, i64::MAX);
        assert_eq!(revision(), before);

        finish(Some(vec![9; 40]), i64::MAX);
        assert_eq!(revision(), before + 1);
        finish(Some(vec![9; 40]), i64::MAX - 1);
        assert_eq!(revision(), before + 2);
        finish(Some(vec![9; 40]), i64::MAX - 1);
        assert_eq!(revision(), before + 2);

        // Changing both fields still describes one new observation.
        finish(Some(vec![8; 40]), i64::MAX);
        assert_eq!(revision(), before + 3);
    }

    #[test]
    fn room_state_expiry_hides_basic_metadata_before_sweep_and_bumps_once() {
        let db = Storage::open_in_memory().unwrap();
        let pass = fixture(&db);
        let dialog = db.capture_dialog_scope(P).unwrap();
        claim(&db, &pass)
            .finish(&db, Some(vec![9; 40]), 0, 2, || true)
            .unwrap();
        let held = claim(&db, &pass);
        let before = {
            let conn = db.lock().unwrap();
            crate::chat_queries::observation_revision(&conn, P).unwrap()
        };

        assert!(db.basic_room(P, "a", 7).unwrap().is_none());
        assert_eq!(
            db.chat_revision(P, pass.incarnation, Some(before)).unwrap(),
            Some(before + 1)
        );
        assert_eq!(
            db.chat_revision(P, pass.incarnation, Some(before + 1))
                .unwrap(),
            None
        );
        assert!(held
            .finish(&db, Some(vec![8; 40]), 0, i64::MAX, || true)
            .is_err());
        assert_eq!(db.capture_dialog_scope(P).unwrap(), dialog);
    }

    #[test]
    fn room_state_reset_preserves_explicit_routes_and_dialog_removal_cannot_lift_a_veto() {
        let db = Storage::open_in_memory().unwrap();
        let pass = fixture(&db);
        let routes = [(7, 0), (8, 2)].into_iter().collect();
        db.apply_room_hints(&pass, None, Some(("a", [1; 16], &routes)), false, || true)
            .unwrap();
        db.withdraw_room_state(&pass, None, || true).unwrap();
        {
            let conn = db.lock().unwrap();
            conn.execute_batch(
                "CREATE TEMP TABLE old AS SELECT * FROM dialogs;
                DELETE FROM dialogs; INSERT INTO dialogs SELECT * FROM old;",
            )
            .unwrap();
        }
        let next = claim(&db, &pass);
        assert_eq!((next.id, next.route), (8, Some(2)));
        next.finish(&db, None, 50, 50, || true).unwrap();
        assert!(db
            .claim_room(&pass, "a".into(), [1; 16], 0, 2, || true)
            .unwrap()
            .is_none());
        pass.discover_dialogs(&db, "test", &[("target:room:7".into(), 0)], true, false, 1)
            .unwrap();
        assert_eq!(claim(&db, &pass).id, 7);
    }

    #[test]
    fn room_state_overflow_requires_fresh_discovery_even_for_unswept_dialogs() {
        let db = Storage::open_in_memory().unwrap();
        let pass = fixture(&db);
        let routes = [(8, 2)].into_iter().collect();
        db.apply_room_hints(&pass, None, Some(("a", [1; 16], &routes)), true, || true)
            .unwrap();
        db.withdraw_room_state(&pass, None, || true).unwrap();
        assert!(db
            .claim_room(&pass, "a".into(), [1; 16], 0, 1, || true)
            .unwrap()
            .is_none());
        pass.discover_dialogs(&db, "test", &[("target:room:7".into(), 0)], true, false, 1)
            .unwrap();
        assert_eq!(claim(&db, &pass).id, 7);
    }
}
