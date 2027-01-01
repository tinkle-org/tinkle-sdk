use super::*;
use crate::{boosts::Inventory, cloud::Pass, updates::Transition};

const P: &str = "user:42";
const S: &str = "trust";
const GROUP: Room = Room::Group(7);
const CHANNEL: Room = Room::Channel(7);
const KEY: &str = "target:room:7";
const A: [u8; 16] = [1; 16];
const B: [u8; 16] = [2; 16];
const VALUE: RoomStatus = RoomStatus {
    revision: u64::MAX - 1,
    active_boost_count: u64::MAX,
    shared_pin_limit: u32::MAX,
    stream_generation: 0,
};

fn capture(db: &Storage) -> StatusRead {
    db.boost_status_read(P, S, GROUP).unwrap()
}

fn publish(db: &Storage, value: RoomStatus, lease: [u8; 16]) -> Result<(), StorageError> {
    capture(db).commit(db, value, lease, i64::MAX, || true)
}

fn local(db: &Storage, lease: [u8; 16]) -> Option<RoomStatus> {
    db.local_boost_status(P, S, GROUP, lease).unwrap()
}

fn clock(db: &Storage) -> i64 {
    db.chat_revision(P, 0, None).unwrap().unwrap()
}

fn queue_repair(db: &Storage, uuid: &str) {
    let dialog = db.capture_dialog_scope(P).unwrap();
    let before = clock(db);
    db.begin_boost(P, S, 0, uuid, b"move", None, 100, || true)
        .unwrap();
    assert_eq!(clock(db), before + 1);
    db.accept_boost(P, S, 0, uuid, b"move", Some(GROUP), true, None, || true)
        .unwrap();
    assert_eq!(clock(db), before + 2);
    assert_eq!(db.capture_dialog_scope(P).unwrap(), dialog);
}

#[test]
fn competing_repairs_fence_held_reads_and_never_authorize_display() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repair");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let next = |sweep| {
        pass.next_boost_repair(&db, S.into(), sweep)
            .unwrap()
            .unwrap()
    };
    queue_repair(&db, "first");
    let first = capture(&db);
    let lost = next(1);
    let winner = next(2);
    let observed = (VALUE.revision, [4; 32], u64::MAX, u32::MAX);
    let before = clock(&db);
    assert!(matches!(
        lost.finish_observed(&db, [3; 32], Some((u64::MAX, [5; 32], 0, 1)), || true),
        Err(IntentConflict)
    ));
    winner
        .finish_observed(&db, [3; 32], Some(observed), || true)
        .unwrap();
    assert!(first.commit(&db, VALUE, A, i64::MAX, || true).is_err());
    assert_eq!(clock(&db), before);
    assert_eq!(local(&db, A), None);
    let conflict = RoomStatus {
        active_boost_count: 0,
        ..VALUE
    };
    assert!(matches!(publish(&db, conflict, A), Err(IntentConflict)));
    publish(&db, VALUE, A).unwrap();
    queue_repair(&db, "same");
    let seen = clock(&db);
    next(3)
        .finish_observed(&db, [3; 32], Some(observed), || true)
        .unwrap();
    assert_eq!(local(&db, A), Some(VALUE));
    assert_eq!(clock(&db), seen);
    let held = capture(&db);
    queue_repair(&db, "newer");
    let seen = clock(&db);
    next(4)
        .finish_observed(&db, [3; 32], Some((u64::MAX, [5; 32], 0, 1)), || true)
        .unwrap();
    assert_eq!(clock(&db), seen + 1);
    assert_eq!(local(&db, A), None);
    assert!(matches!(publish(&db, VALUE, A), Err(IntentConflict)));
    let latest = RoomStatus {
        revision: u64::MAX,
        active_boost_count: 0,
        shared_pin_limit: 1,
        ..VALUE
    };
    assert!(held.commit(&db, latest, A, i64::MAX, || true).is_err());
    publish(&db, latest, B).unwrap();
    db.boost_status_read(P, S, CHANNEL)
        .unwrap()
        .commit(&db, VALUE, B, i64::MAX, || true)
        .unwrap();
    queue_repair(&db, "absent");
    let held = capture(&db);
    next(5)
        .finish_observed(&db, [3; 32], None, || true)
        .unwrap();
    assert_eq!(local(&db, B), None);
    assert_eq!(
        db.local_boost_status(P, S, CHANNEL, B).unwrap(),
        Some(VALUE)
    );
    assert!(held.commit(&db, latest, B, i64::MAX, || true).is_err());
    assert!(matches!(publish(&db, VALUE, B), Err(IntentConflict)));
}

#[test]
fn repair_conflict_or_disconnect_rolls_back_both_identities_and_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repair");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let next = |sweep| {
        pass.next_boost_repair(&db, S.into(), sweep)
            .unwrap()
            .unwrap()
    };
    queue_repair(&db, "move");
    publish(&db, VALUE, A).unwrap();
    let seen = clock(&db);
    let held = capture(&db);
    for (sweep, count, limit) in [(1, 0, u32::MAX), (2, u64::MAX, 1), (3, u64::MAX, 0)] {
        let conflicting = (VALUE.revision, [5; 32], count, limit);
        assert!(matches!(
            next(sweep).finish_observed(&db, [3; 32], Some(conflicting), || true),
            Err(IntentConflict)
        ));
    }
    let newer = (u64::MAX, [6; 32], 0, 1);
    assert!(matches!(
        next(4).finish_observed(&db, [3; 32], Some(newer), || false),
        Err(CacheScopeChanged)
    ));
    assert_eq!(clock(&db), seen);
    assert_eq!(local(&db, A), Some(VALUE));
    held.commit(&db, VALUE, A, i64::MAX, || true).unwrap();
    // A different digest and lower revision than the aborted attempts can
    // still settle the same work, without resurrecting a disconnected lease.
    let pending = next(5);
    db.retire_boost_status(P, S, 0, A).unwrap();
    let observed = (VALUE.revision, [4; 32], u64::MAX, u32::MAX);
    pending
        .finish_observed(&db, [3; 32], Some(observed), || true)
        .unwrap();
    assert_eq!(local(&db, A), None);
    assert!(pass.next_boost_repair(&db, S.into(), 6).unwrap().is_none());
    queue_repair(&db, "digest");
    let changed = (VALUE.revision, [5; 32], u64::MAX, u32::MAX);
    assert!(matches!(
        next(7).finish_observed(&db, [3; 32], Some(changed), || true),
        Err(IntentConflict)
    ));
}

#[test]
fn equal_revision_binds_counts_not_lease_or_fresh_deadline() {
    let db = Storage::open_in_memory().unwrap();
    let dialog = db.capture_dialog_scope(P).unwrap();
    let start = clock(&db);
    capture(&db)
        .commit(&db, VALUE, A, i64::MAX - 1, || true)
        .unwrap();
    publish(&db, VALUE, A).unwrap();
    assert_eq!(clock(&db), start + 1);
    assert_eq!(local(&db, A), Some(VALUE));
    assert_eq!(local(&db, B), None);
    assert_eq!(db.local_boost_status(P, S, CHANNEL, A).unwrap(), None);
    publish(&db, VALUE, B).unwrap();
    assert_eq!(clock(&db), start + 2);
    assert_eq!(local(&db, A), None);
    db.withdraw_leased_boost_status(P, S, 0, Some(GROUP), 0, A)
        .unwrap();
    db.retire_boost_status(P, S, 0, A).unwrap();
    assert_eq!(local(&db, B), Some(VALUE));
    assert_eq!(clock(&db), start + 2);
    db.withdraw_leased_boost_status(P, S, 0, Some(GROUP), 0, B)
        .unwrap();
    assert_eq!(local(&db, B), None);
    for conflict in [
        RoomStatus {
            revision: 1,
            ..VALUE
        },
        RoomStatus {
            active_boost_count: 0,
            ..VALUE
        },
        RoomStatus {
            shared_pin_limit: 1,
            ..VALUE
        },
    ] {
        assert!(matches!(publish(&db, conflict, A), Err(IntentConflict)));
    }
    assert_eq!(clock(&db), start + 3);
    publish(&db, VALUE, B).unwrap();
    let next = RoomStatus {
        revision: u64::MAX,
        active_boost_count: 0,
        ..VALUE
    };
    publish(&db, next, B).unwrap();
    assert_eq!(clock(&db), start + 5);
    assert_eq!(local(&db, B), Some(next));
    assert_eq!(db.capture_dialog_scope(P).unwrap(), dialog);
}

#[test]
fn denial_fences_first_read_and_unsigned_hints_survive_disconnect_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("status");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let first = capture(&db);
    db.withdraw_leased_boost_status(P, S, 0, Some(GROUP), 0, A)
        .unwrap();
    assert!(matches!(
        first.commit(&db, VALUE, A, i64::MAX, || true),
        Err(CacheScopeChanged)
    ));
    publish(&db, VALUE, B).unwrap();
    let seen = clock(&db);
    db.withdraw_boost_status(P, S, 0, Some(GROUP), VALUE.revision)
        .unwrap();
    assert_eq!(clock(&db), seen);
    assert_eq!(local(&db, B), Some(VALUE));
    db.withdraw_leased_boost_status(P, S, 0, Some(GROUP), u64::MAX, A)
        .unwrap();
    assert_eq!(clock(&db), seen + 1);
    assert_eq!(local(&db, B), None);
    db.withdraw_boost_status(P, S, 0, Some(GROUP), 1).unwrap();
    db.withdraw_boost_status(P, S, 0, None, 0).unwrap();
    drop(db);
    let db = open();
    assert!(matches!(publish(&db, VALUE, B), Err(IntentConflict)));
    let latest = RoomStatus {
        revision: u64::MAX,
        ..VALUE
    };
    publish(&db, latest, B).unwrap();
    assert_eq!(local(&open(), A), None);
    assert_eq!(local(&open(), B), Some(latest));
    db.retire_boost_status(P, S, 0, B).unwrap();
    assert_eq!(local(&open(), B), None);
    assert!(matches!(publish(&db, VALUE, A), Err(IntentConflict)));
}

#[test]
fn late_disconnect_only_hides_its_own_rooms_and_global_withdrawal_fences_absence() {
    let db = Storage::open_in_memory().unwrap();
    publish(&db, VALUE, B).unwrap();
    db.boost_status_read(P, S, CHANNEL)
        .unwrap()
        .commit(&db, VALUE, A, i64::MAX, || true)
        .unwrap();
    let successor = capture(&db);
    db.retire_boost_status(P, S, 0, A).unwrap();
    assert_eq!(db.local_boost_status(P, S, CHANNEL, A).unwrap(), None);
    assert_eq!(local(&db, B), Some(VALUE));
    successor.commit(&db, VALUE, B, i64::MAX, || true).unwrap();
    let absent = db.boost_status_read(P, S, Room::Group(8)).unwrap();
    db.withdraw_boost_status(P, S, 0, None, 0).unwrap();
    assert_eq!(local(&db, B), None);
    assert!(absent.commit(&db, VALUE, B, i64::MAX, || true).is_err());
}

#[test]
fn failed_publication_rolls_back_row_generation_floor_and_clock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("status");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let other = Storage::open(path.to_str().unwrap()).unwrap();
    let foreign = Storage::open_in_memory().unwrap();
    let held = capture(&db);
    assert_eq!(held.incarnation(), 0);
    let start = clock(&db);
    assert!(capture(&foreign)
        .commit(&db, VALUE, A, i64::MAX, || true)
        .is_err());
    assert!(db.boost_status_read(P, S, Room::Group(0)).is_err());
    for invalid in [
        RoomStatus {
            revision: 0,
            ..VALUE
        },
        RoomStatus {
            shared_pin_limit: 0,
            ..VALUE
        },
        RoomStatus {
            stream_generation: 1,
            ..VALUE
        },
    ] {
        assert!(publish(&db, invalid, A).is_err());
    }
    assert!(capture(&db)
        .commit(&db, VALUE, A, now().unwrap(), || true)
        .is_err());
    assert!(capture(&other)
        .commit(&other, VALUE, A, i64::MAX, || false)
        .is_err());
    assert_eq!(clock(&db), start);
    assert_eq!(local(&db, A), None);
    let late = capture(&other);
    held.commit(&other, VALUE, B, i64::MAX, || true).unwrap();
    assert!(late.commit(&db, VALUE, A, i64::MAX, || true).is_err());
    assert_eq!(local(&db, B), Some(VALUE));
}

#[test]
fn local_and_poll_expiry_are_durable_and_renewing_after_expiry_notifies() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("status");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let expire = || {
        db.lock()
            .unwrap()
            .execute("UPDATE boost_status_v1 SET expires=?", [now().unwrap()])
            .unwrap();
    };
    for read_local_first in [true, false] {
        publish(&db, VALUE, A).unwrap();
        let before = clock(&db);
        let held = capture(&db);
        expire();
        if read_local_first {
            assert_eq!(local(&db, A), None);
        }
        assert_eq!(clock(&db), before + 1);
        assert!(held.commit(&db, VALUE, A, i64::MAX, || true).is_err());
        // Simulate a clock rollback after pruning.
        db.lock()
            .unwrap()
            .execute("UPDATE boost_status_v1 SET expires=?", [i64::MAX])
            .unwrap();
        assert_eq!(local(&open(), A), None);
        assert_eq!(clock(&db), before + 1);
    }
    publish(&db, VALUE, A).unwrap();
    let before = clock(&db);
    expire();
    publish(&db, VALUE, A).unwrap();
    assert_eq!(clock(&db), before + 1);
}

#[test]
fn stream_recreation_requires_a_fresh_read_even_at_equal_revision() {
    let db = Storage::open_in_memory().unwrap();
    publish(&db, VALUE, A).unwrap();
    let held = capture(&db);
    db.mark_rebuild(P, KEY).unwrap();
    assert_eq!(local(&db, A), None);
    let next = RoomStatus {
        stream_generation: db.install_snapshot(P, KEY, 1, 0, Some(1)).unwrap(),
        ..VALUE
    };
    assert_eq!(local(&db, A), None);
    assert!(held.commit(&db, next, A, i64::MAX, || true).is_err());
    assert!(publish(&db, VALUE, A).is_err());
    let seen = clock(&db);
    publish(&db, next, A).unwrap();
    assert_eq!(clock(&db), seen + 1);
    assert_eq!(local(&db, A), Some(next));
}

#[test]
fn reset_forget_and_wipe_fence_reads_without_crossing_owners() {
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
    let after_cut = RoomStatus {
        stream_generation: db.stream_state(P, KEY).unwrap().generation,
        ..VALUE
    };
    publish(&db, after_cut, A).unwrap();
    assert_eq!(local(&db, A), Some(after_cut));
    let first = db.boost_status_read(P, S, CHANNEL).unwrap();
    read()
        .commit(&db, Transition::Reset(b"reset"), || true)
        .unwrap();
    assert_eq!(local(&db, A), None);
    let current = RoomStatus {
        stream_generation: db.stream_state(P, KEY).unwrap().generation,
        ..VALUE
    };
    assert!(current.stream_generation > after_cut.stream_generation);
    assert!(first.commit(&db, current, A, i64::MAX, || true).is_err());
    publish(&db, current, A).unwrap();
    for (p, s, value) in [(P, "other", current), ("user:43", S, VALUE)] {
        assert_eq!(db.local_boost_status(p, s, GROUP, A).unwrap(), None);
        db.boost_status_read(p, s, GROUP)
            .unwrap()
            .commit(&db, value, A, i64::MAX, || true)
            .unwrap();
    }
    let absent = db.boost_status_read(P, S, CHANNEL).unwrap();
    db.forget_config(P, S).unwrap();
    assert!(absent.commit(&db, current, A, i64::MAX, || true).is_err());
    assert_eq!(local(&db, A), None);
    let stale = RoomStatus {
        revision: 1,
        ..current
    };
    assert!(matches!(publish(&db, stale, A), Err(IntentConflict)));
    assert_eq!(
        db.local_boost_status(P, "other", GROUP, A).unwrap(),
        Some(current)
    );
    let held = capture(&db);
    db.clear_principal(P).unwrap();
    assert!(held.commit(&db, current, A, i64::MAX, || true).is_err());
    assert!(db.retire_boost_status(P, S, 0, A).is_err());
    assert_eq!(db.local_boost_status(P, "other", GROUP, A).unwrap(), None);
    assert_eq!(
        db.local_boost_status("user:43", S, GROUP, A).unwrap(),
        Some(VALUE)
    );
    let fresh = RoomStatus {
        stream_generation: db.stream_state(P, KEY).unwrap().generation,
        ..stale
    };
    publish(&db, fresh, B).unwrap();
}

#[test]
fn additive_migration_preserves_inventory_and_rejects_lost_status_floors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("status");
    let path = path.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let identity = db.authored_cache_identity().unwrap();
    let inventory = Inventory {
        revision: 1,
        coverage_revision: 2,
        slot: None,
    };
    db.boost_inventory_read(P, S)
        .unwrap()
        .commit(&db, inventory, || true)
        .unwrap();
    let before = clock(&db);
    db.lock()
        .unwrap()
        .execute_batch(
            "DROP TRIGGER boost_status_clear_insert;
             DROP TRIGGER boost_status_clear_update;
             DROP TRIGGER boost_status_reset_insert;
             DROP TRIGGER boost_status_reset_update;
             DROP TABLE boost_status_v1;
             DROP TABLE boost_status_epoch_v1;
             UPDATE meta SET value='16' WHERE key='schema_version';",
        )
        .unwrap();
    drop(db);
    let db = Storage::open_existing(path, &identity).unwrap();
    assert_eq!(local(&db, A), None);
    assert_eq!(db.local_boost_inventory(P, S).unwrap(), Some(inventory));
    assert_eq!(clock(&db), before);
    publish(&db, VALUE, A).unwrap();
    db.lock()
        .unwrap()
        .execute_batch("DROP TABLE boost_status_v1")
        .unwrap();
    drop(db);
    assert!(matches!(Storage::open(path), Err(StorageError::Corrupt(_))));
}
