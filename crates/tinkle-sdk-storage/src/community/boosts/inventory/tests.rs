use super::*;
use crate::{cloud::Pass, updates::Transition};

const P: &str = "user:42";
const S: &str = "trust";
const FREE: InventorySlot = InventorySlot {
    expires_at: i64::MAX,
    target: None,
};
const GROUP: InventorySlot = InventorySlot {
    target: Some(Room::Group(7)),
    ..FREE
};
const CHANNEL: InventorySlot = InventorySlot {
    target: Some(Room::Channel(7)),
    ..FREE
};

fn pair(revision: u64, coverage_revision: u64, slot: Option<InventorySlot>) -> Inventory {
    Inventory {
        revision,
        coverage_revision,
        slot,
    }
}

fn capture(db: &Storage) -> InventoryRead {
    db.boost_inventory_read(P, S).unwrap()
}

fn publish(db: &Storage, value: Inventory) -> Result<(), StorageError> {
    capture(db).commit(db, value, || true)
}

fn local(db: &Storage) -> Option<Inventory> {
    db.local_boost_inventory(P, S).unwrap()
}

#[test]
fn denial_withdraws_only_the_generation_that_started_the_read() {
    let db = Storage::open_in_memory().unwrap();
    publish(&db, pair(3, 4, Some(GROUP))).unwrap();
    let held = capture(&db);
    let replacement = pair(4, 4, Some(CHANNEL));
    publish(&db, replacement).unwrap();
    assert!(matches!(
        held.withdraw_if_current(&db),
        Err(CacheScopeChanged)
    ));
    assert_eq!(local(&db), Some(replacement));
    capture(&db).withdraw_if_current(&db).unwrap();
    assert_eq!(local(&db), None);
    assert!(publish(&db, pair(3, 4, Some(GROUP))).is_err());
}

#[test]
fn coverage_read_withdraws_before_inventory_and_cannot_recapture_a_newer_hint() {
    let db = Storage::open_in_memory().unwrap();
    let value = pair(3, 4, Some(FREE));
    publish(&db, value).unwrap();
    let held = capture(&db);
    let newer = capture(&db).observe_coverage(&db, 5, None).unwrap();
    assert_eq!(local(&db), None);
    assert!(held.observe_coverage(&db, 4, Some(i64::MAX)).is_err());
    assert!(publish(&db, value).is_err());
    newer.commit(&db, pair(4, 5, None), || true).unwrap();
    assert!(capture(&db)
        .observe_coverage(&db, 5, Some(i64::MAX))
        .is_err());
    assert_eq!(local(&db), None);
    publish(&db, pair(4, 5, None)).unwrap();
    db.invalidate_boost_inventory(P, S, 0, 4, 5, true).unwrap();
    assert_eq!(local(&db), None);
    assert!(publish(&db, value).is_err());
}

#[test]
fn eligibility_assignment_and_coverage_have_distinct_identities() {
    let db = Storage::open_in_memory().unwrap();
    let dialog = db.capture_dialog_scope(P).unwrap();
    let clock = || db.chat_revision(P, 0, None).unwrap().unwrap();
    let start = clock();
    assert_eq!(local(&db), None);
    for (i, value) in [
        pair(1, 4, None),
        pair(2, 5, Some(FREE)),
        pair(3, 5, Some(GROUP)),
        pair(4, 5, Some(CHANNEL)),
        pair(4, 6, Some(CHANNEL)),
    ]
    .into_iter()
    .enumerate()
    {
        publish(&db, value).unwrap();
        publish(&db, value).unwrap();
        assert_eq!(local(&db), Some(value));
        assert_eq!(clock(), start + i as i64 + 1);
    }
    let changed = InventorySlot {
        expires_at: i64::MAX - 1,
        ..CHANNEL
    };
    db.withdraw_boost_inventory(P, S, 0, 0, 0).unwrap();
    for conflict in [
        pair(3, 7, Some(CHANNEL)),
        pair(5, 5, Some(CHANNEL)),
        pair(4, 7, Some(GROUP)),
        pair(4, 7, Some(changed)),
        pair(5, 6, Some(changed)),
        pair(5, 6, None),
    ] {
        assert!(matches!(publish(&db, conflict), Err(IntentConflict)));
    }
    assert_eq!(local(&db), None);
    assert_eq!(clock(), start + 6);
    publish(&db, pair(4, 6, Some(CHANNEL))).unwrap();
    publish(&db, pair(5, 7, None)).unwrap();
    assert_eq!(db.capture_dialog_scope(P).unwrap(), dialog);
}

#[test]
fn hidden_unsigned_floors_survive_reopen_and_weaker_hints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inventory");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let max = u64::MAX;
    let value = pair(max - 1, max - 1, Some(GROUP));
    publish(&db, value).unwrap();
    let held = capture(&db);
    let seen = db.chat_revision(P, 0, None).unwrap();
    db.withdraw_boost_inventory(P, S, 0, max - 1, 1).unwrap();
    assert_eq!(local(&db), Some(value));
    assert_eq!(db.chat_revision(P, 0, seen).unwrap(), None);
    assert!(matches!(
        held.commit(&db, value, || true),
        Err(CacheScopeChanged)
    ));
    db.withdraw_boost_inventory(P, S, 0, 0, max).unwrap();
    assert_eq!(local(&db), None);
    assert!(publish(&db, pair(max - 1, max, Some(CHANNEL))).is_err());
    publish(&db, pair(max - 1, max, Some(GROUP))).unwrap();
    db.withdraw_boost_inventory(P, S, 0, max, 0).unwrap();
    assert_eq!(local(&db), None);
    db.withdraw_boost_inventory(P, S, 0, 1, 1).unwrap();
    db.withdraw_boost_inventory(P, S, 0, 0, 0).unwrap();
    drop(db);
    let db = open();
    assert_eq!(local(&db), None);
    for stale in [
        pair(max - 1, max, Some(GROUP)),
        pair(max, max - 1, Some(GROUP)),
        pair(max, max, None),
    ] {
        assert!(matches!(publish(&db, stale), Err(IntentConflict)));
    }
    let latest = pair(max, max, Some(CHANNEL));
    publish(&db, latest).unwrap();
    assert_eq!(local(&open()), Some(latest));
}

#[test]
fn concurrent_slots_cannot_cross_commits_scope_changes_or_wipes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inventory");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let other = Storage::open(path.to_str().unwrap()).unwrap();
    let value = pair(4, 5, Some(FREE));
    let foreign = Storage::open_in_memory().unwrap();
    assert!(capture(&foreign).commit(&db, value, || true).is_err());
    let first = capture(&db);
    assert_eq!(first.incarnation(), 0);
    other.withdraw_boost_inventory(P, S, 0, 0, 0).unwrap();
    assert!(first.commit(&db, value, || true).is_err());
    let held = capture(&db);
    let before = db.chat_revision(P, 0, None).unwrap();
    assert!(capture(&other).commit(&other, value, || false).is_err());
    assert_eq!(db.chat_revision(P, 0, None).unwrap(), before);
    assert_eq!(local(&db), None);
    let late = capture(&other);
    held.commit(&other, value, || true).unwrap();
    assert!(late.commit(&db, pair(6, 7, None), || true).is_err());
    assert_eq!(local(&db), Some(value));
    let pending = db.boost_inventory_read(P, "new").unwrap();
    other.forget_config(P, "new").unwrap();
    assert!(pending.commit(&db, value, || true).is_err());
    for (owner, source) in [(P, "other"), ("user:43", S)] {
        assert_eq!(db.local_boost_inventory(owner, source).unwrap(), None);
        db.boost_inventory_read(owner, source)
            .unwrap()
            .commit(&db, value, || true)
            .unwrap();
    }
    let pending = capture(&db);
    other.forget_config(P, S).unwrap();
    assert_eq!(local(&db), None);
    assert!(pending.commit(&db, value, || true).is_err());
    assert!(publish(&db, pair(1, 1, None)).is_err());
    assert_eq!(db.local_boost_inventory(P, "other").unwrap(), Some(value));
    let pending = capture(&db);
    other.clear_principal(P).unwrap();
    assert!(pending.commit(&db, value, || true).is_err());
    assert!(db.withdraw_boost_inventory(P, S, 0, 0, 0).is_err());
    assert_eq!(db.local_boost_inventory(P, "other").unwrap(), None);
    assert_eq!(db.local_boost_inventory("user:43", S).unwrap(), Some(value));
    publish(&db, pair(1, 1, None)).unwrap();
}

#[test]
fn post_expiry_refresh_survives_a_concurrent_display_observation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inventory");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let observer = Storage::open(path.to_str().unwrap()).unwrap();
    publish(&db, pair(7, 2, Some(GROUP))).unwrap();
    let stale = capture(&db);
    db.lock()
        .unwrap()
        .execute(
            "UPDATE boost_inventory_v1 SET expires=? WHERE principal=? AND source=?",
            (now().unwrap(), P, S),
        )
        .unwrap();
    let fresh = capture(&db);
    assert_eq!(local(&observer), None);
    assert!(matches!(
        stale.observe_coverage(&db, 3, None),
        Err(CacheScopeChanged)
    ));
    fresh
        .observe_coverage(&db, 3, None)
        .unwrap()
        .commit(&db, pair(8, 3, None), || true)
        .unwrap();
    assert_eq!(local(&observer), Some(pair(8, 3, None)));
}

#[test]
fn expiry_is_persistent_and_unchanged_observation_is_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inventory");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let expired = InventorySlot {
        expires_at: now().unwrap(),
        ..GROUP
    };
    assert!(publish(&db, pair(1, 1, Some(expired))).is_err());
    let dialog = db.capture_dialog_scope(P).unwrap();
    for n in [1, 2] {
        let value = pair(n, n, Some(GROUP));
        publish(&db, value).unwrap();
        let seen = db.chat_revision(P, 0, None).unwrap().unwrap();
        let held = capture(&db);
        let changes = || db.lock().unwrap().total_changes();
        let before = changes();
        assert_eq!(local(&db), Some(value));
        assert_eq!(db.chat_revision(P, 0, Some(seen)).unwrap(), None);
        assert_eq!(changes(), before);
        // Move the deadline to the exclusive boundary without sleeping.
        db.lock()
            .unwrap()
            .execute("UPDATE boost_inventory_v1 SET expires=?", [now().unwrap()])
            .unwrap();
        if n == 1 {
            assert_eq!(local(&db), None);
        }
        assert_eq!(db.chat_revision(P, 0, Some(seen)).unwrap(), Some(seen + 1));
        assert!(held.commit(&db, pair(9, 9, None), || true).is_err());
        let after = changes();
        assert_eq!(db.chat_revision(P, 0, Some(seen + 1)).unwrap(), None);
        assert_eq!(local(&db), None);
        assert_eq!(changes(), after);
        // A wall-clock rollback must not redisclose the slot after reopen.
        db.lock()
            .unwrap()
            .execute("UPDATE boost_inventory_v1 SET expires=?", [i64::MAX])
            .unwrap();
        assert_eq!(local(&open()), None);
    }
    assert_eq!(db.capture_dialog_scope(P).unwrap(), dialog);
}

#[test]
fn reset_preserves_comparison_evidence_and_fences_even_an_absent_slot() {
    let db = Storage::open_in_memory().unwrap();
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let read = || pass.position(&db, "installation").unwrap();
    read()
        .commit(&db, Transition::Cut(b"cut"), || true)
        .unwrap();
    read().commit(&db, Transition::Scanned, || true).unwrap();
    let value = pair(3, 4, Some(FREE));
    publish(&db, value).unwrap();
    let absent = db.boost_inventory_read(P, "other").unwrap();
    let reset = read();
    assert!(reset
        .commit(&db, Transition::Reset(b"reset"), || false)
        .is_err());
    assert_eq!(local(&db), Some(value));
    reset
        .commit(&db, Transition::Reset(b"reset"), || true)
        .unwrap();
    assert!(absent.commit(&db, value, || true).is_err());
    assert_eq!(local(&db), None);
    assert!(publish(&db, pair(3, 4, Some(GROUP))).is_err());
    publish(&db, value).unwrap();
}

#[test]
fn migration_never_infers_inventory_from_a_pending_command_or_repairs_lost_floors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inventory");
    let path = path.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let identity = db.authored_cache_identity().unwrap();
    db.begin_boost(
        P,
        S,
        0,
        "move",
        b"request",
        Some(Room::Group(7)),
        100,
        || true,
    )
    .unwrap();
    db.lock()
        .unwrap()
        .execute_batch(
            "DROP TRIGGER boost_inventory_clear_insert;
             DROP TRIGGER boost_inventory_clear_update;
             DROP TRIGGER boost_inventory_reset_insert;
             DROP TRIGGER boost_inventory_reset_update;
             DROP TABLE boost_inventory_v1;
             UPDATE meta SET value='16' WHERE key='schema_version';",
        )
        .unwrap();
    drop(db);
    let db = Storage::open_existing(path, &identity).unwrap();
    assert_eq!(local(&db), None);
    publish(&db, pair(1, 1, None)).unwrap();
    db.forget_config(P, S).unwrap();
    assert_eq!(db.pending_boost(P, S, 0).unwrap().unwrap().1, b"request");
    db.lock()
        .unwrap()
        .execute_batch("DROP TABLE boost_inventory_v1")
        .unwrap();
    drop(db);
    assert!(matches!(Storage::open(path), Err(StorageError::Corrupt(_))));
}
