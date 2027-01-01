use super::*;

const P: &str = "user:42";
const S: &str = "deployment";
const OLD: Room = Room::Group(7);
const NEW: Room = Room::Channel(7);

fn scan(db: &Storage) -> Pass {
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(db).unwrap();
    pass
}

#[test]
fn boost_move_is_atomic_and_a_late_read_cannot_discharge_a_release() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let begin = |live| db.begin_boost(P, S, 0, "move", b"original", Some(OLD), 100, || live);
    let initial = db.chat_revision(P, 0, None).unwrap();
    assert!(begin(false).is_err());
    assert_eq!(db.chat_revision(P, 0, initial).unwrap(), None);
    assert!(db.pending_boost(P, S, 0).unwrap().is_none());
    begin(true).unwrap();
    assert!(begin(true).is_err());
    assert!(db.pending_boost(P, "other", 0).unwrap().is_none());
    drop(db);
    let db = open();
    let pass = scan(&db);
    let pending_revision = db.chat_revision(P, 0, None).unwrap();
    let mut round = 0;
    let mut next = || {
        round += 1;
        pass.next_boost_repair(&db, S.into(), round).unwrap()
    };
    let accept =
        |body: &[u8], live| db.accept_boost(P, S, 0, "move", body, Some(NEW), true, None, || live);
    assert!(db
        .accept_boost(P, S, 0, "move", b"original", Some(NEW), false, None, || {
            true
        })
        .is_err());
    assert!(accept(b"different", true).is_err());
    assert!(accept(b"original", false).is_err());
    db.lock()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_destination BEFORE INSERT ON boost_repair_v1 WHEN NEW.channel=1
         BEGIN SELECT RAISE(ABORT,'held'); END;",
        )
        .unwrap();
    assert!(accept(b"original", true).is_err());
    assert_eq!(db.chat_revision(P, 0, pending_revision).unwrap(), None);
    assert_eq!(db.pending_boost(P, S, 0).unwrap().unwrap().1, b"original");
    assert!(next().is_none());
    db.lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_destination")
        .unwrap();
    accept(b"original", true).unwrap();
    assert_eq!(
        db.chat_revision(P, 0, pending_revision).unwrap(),
        pending_revision.map(|r| r + 1)
    );
    assert!(db.pending_boost(P, S, 0).unwrap().is_none());
    assert!(pass
        .next_boost_repair(&db, "other".into(), 1)
        .unwrap()
        .is_none());
    let first = next().unwrap();
    assert_eq!(first.room, OLD);
    first.finish(&db, [1; 32], None, || true).unwrap();
    let held = next().unwrap();
    assert_eq!(held.room, NEW);
    db.begin_boost(P, S, 0, "release", b"release", Some(NEW), 100, || true)
        .unwrap();
    db.accept_boost(P, S, 0, "release", b"release", None, true, None, || true)
        .unwrap();
    assert!(held.finish(&db, [2; 32], None, || true).is_err());
    assert!(next()
        .unwrap()
        .finish(&db, [2; 32], None, || false)
        .is_err());
    next()
        .unwrap()
        .finish(&db, [2; 32], Some((u64::MAX, [3; 32])), || true)
        .unwrap();
    assert!(next().is_none());
    // Assigning the current room needs only one read. Equal revision must agree.
    db.begin_boost(P, S, 0, "same", b"same", Some(NEW), 100, || true)
        .unwrap();
    assert!(db
        .accept_boost(
            P,
            S,
            0,
            "same",
            b"same",
            Some(NEW),
            false,
            Some(101),
            || true
        )
        .is_err());
    assert!(db
        .accept_boost(P, S, 0, "same", b"same", Some(NEW), true, None, || true)
        .is_err());
    db.accept_boost(
        P,
        S,
        0,
        "same",
        b"same",
        Some(NEW),
        false,
        Some(100),
        || true,
    )
    .unwrap();
    for outcome in [(1, [3; 32]), (u64::MAX, [4; 32])] {
        assert!(next()
            .unwrap()
            .finish(&db, [2; 32], Some(outcome), || true)
            .is_err());
    }
    let held = next().unwrap();
    db.begin_boost(P, S, 0, "held", b"release", Some(NEW), 100, || true)
        .unwrap();
    db.clear_principal(P).unwrap();
    assert!(held.finish(&db, [2; 32], None, || true).is_err());
    for table in [
        "community_intent_v1",
        "boost_policy_clock_v1",
        "boost_origin_v1",
        "boost_repair_v1",
        "boost_evidence_v1",
    ] {
        assert_eq!(
            db.lock()
                .unwrap()
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}

#[test]
fn boost_free_slot_is_known_even_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    db.begin_boost(P, S, 0, "release", b"release", None, 100, || true)
        .unwrap();
    drop(db);
    let db = open();
    let release = |advanced, expiry| {
        db.accept_boost(
            P,
            S,
            0,
            "release",
            b"release",
            None,
            advanced,
            expiry,
            || true,
        )
    };
    assert!(release(true, None).is_err());
    assert!(release(false, Some(101)).is_err());
    release(false, Some(100)).unwrap();
    assert!(scan(&db)
        .next_boost_repair(&db, S.into(), 1)
        .unwrap()
        .is_none());
}

#[test]
fn boost_upgrade_keeps_legacy_key_without_inventing_a_previous_room() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    db.lock()
        .unwrap()
        .execute_batch(
            "DROP TRIGGER boost_started; DROP TRIGGER boost_settled;
             DROP TABLE boost_origin_v1; DROP TABLE boost_repair_v1; DROP TABLE boost_evidence_v1;
             DROP TABLE boost_policy_v1;
             UPDATE meta SET value='16' WHERE key='schema_version';",
        )
        .unwrap();
    db.retain_community(P, S, 0, "boost", "legacy", b"original")
        .unwrap();
    drop(db);
    let db = open();
    assert_eq!(db.local_boost_allowance(P, S).unwrap(), None);
    let before = db.chat_revision(P, 0, None).unwrap().unwrap();
    assert_eq!(
        db.pending_boost(P, S, 0).unwrap(),
        Some(("legacy".into(), b"original".to_vec()))
    );
    db.accept_boost(
        P,
        S,
        0,
        "legacy",
        b"original",
        Some(NEW),
        true,
        None,
        || true,
    )
    .unwrap();
    assert_eq!(db.chat_revision(P, 0, None).unwrap(), Some(before + 1));
    let pass = scan(&db);
    assert_eq!(
        pass.next_boost_repair(&db, S.into(), 1)
            .unwrap()
            .unwrap()
            .room,
        NEW
    );
    assert!(pass.next_boost_repair(&db, S.into(), 1).unwrap().is_none());
}
