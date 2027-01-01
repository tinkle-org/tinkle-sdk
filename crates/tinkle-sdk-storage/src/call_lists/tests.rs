use super::*;
use crate::updates::calls::{Resource, Scope};
use crate::{cloud::Pass, updates::Transition};

mod highwater;

#[test]
fn room_directory_upgrade_keeps_other_observations_and_rejects_missing_floors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls.sqlite");
    let open = || Storage::open(path.to_str().unwrap());
    let db = open().unwrap();
    scope(&db)
        .commit_observed(&db, Some(&[history(false, 17)]), None, || true)
        .unwrap();
    db.lock()
        .unwrap()
        .execute_batch(
            "DROP TRIGGER group_directory_revision_v1;
         DROP TRIGGER group_directory_room_v1;
         DROP TRIGGER group_directory_cut_v1;
         DROP TRIGGER group_directory_reset_v1;
         DROP TABLE group_directory_ids_v1;
         DROP TABLE group_directory_v1;
         DROP TABLE group_display_floor_v1;
         DELETE FROM meta WHERE key='group_directory_v1';
         UPDATE meta SET value='16' WHERE key='schema_version';",
        )
        .unwrap();
    drop(db);
    let upgraded = open().unwrap();
    assert_eq!(read(&upgraded, None).history.unwrap(), [history(false, 17)]);
    upgraded
        .lock()
        .unwrap()
        .execute_batch("DROP TABLE group_display_floor_v1")
        .unwrap();
    drop(upgraded);
    assert!(open().is_err());
}

#[test]
fn private_group_directory_is_fenced_across_expiry_reopen_and_withdrawal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let read = |db: &Storage| {
        let revision = db.chat_revision(P, 0, None).unwrap().unwrap();
        db.local_group_directory(P, D, A, 0, revision).unwrap()
    };
    let collection = |revision| groups::Collection {
        revision,
        digest: [1; 32],
        body: vec![1, 2],
        expires: now().unwrap() + 60_000,
        facts: vec![],
    };
    let first = scope(&db).directory(&db, 0).unwrap();
    let held = scope(&db).directory(&db, 0).unwrap();
    assert!(first.replace(&db, Some(collection(1)), || false).is_err());
    assert!(read(&db).is_none());
    first
        .replace(&db, Some(collection(u64::MAX)), || true)
        .unwrap();
    assert!(held.replace(&db, Some(collection(1)), || true).is_err());
    assert_eq!(read(&db), Some(vec![1, 2]));
    drop(db);
    let db = open();
    assert_eq!(read(&db), Some(vec![1, 2]));
    let fresh = scope(&db).directory(&db, 0).unwrap();
    assert!(fresh.replace(&db, Some(collection(1)), || true).is_err());
    db.lock()
        .unwrap()
        .execute("UPDATE group_directory_v1 SET expires=1", [])
        .unwrap();
    assert!(read(&db).is_none());
    let ticket = scope(&db).directory(&db, 0).unwrap();
    let access = crate::updates::calls::LiveAccess::default();
    access.flush(&db, P, D, 0, || true).unwrap();
    assert!(ticket
        .replace(&db, Some(collection(u64::MAX)), || true)
        .is_err());
    assert!(read(&db).is_none());
}

const P: &str = "user:42";
const D: &str = "deployment";
const A: &str = "digest";
const SESSION: u128 = u128::MAX;

fn scope(db: &Storage) -> CallListScope {
    db.call_list_scope(P, D, A, 0).unwrap()
}

fn read(db: &Storage, session: Option<u128>) -> LocalCallLists {
    let cache = db.principal_cache_incarnation(P).unwrap();
    let revision = db.chat_revision(P, cache, None).unwrap().unwrap();
    db.local_call_lists(P, D, A, session, revision).unwrap()
}

fn history(group: bool, id: i64) -> LocalCallHistoryEntry {
    LocalCallHistoryEntry {
        id,
        group,
        peer_id: 3,
        event: if group { "group" } else { "incoming" }.into(),
        ended_at_millis: 100,
        duration_seconds: Some(2),
    }
}

fn active(id: i64) -> LocalActiveCall {
    LocalActiveCall {
        id,
        peer_id: 3,
        incoming: true,
        state: "active".into(),
        expires_at_millis: None,
        video: true,
        relay_supported: false,
    }
}

fn fact(id: i64, phase: u32, revision: u64) -> Fact {
    Fact {
        scope: Scope::Direct(id),
        resource: Resource::Snapshot,
        revision,
        roster_floor: 0,
        expires_ms: (phase < 3).then_some(i64::MAX),
        binding: [1; 32],
        digest: [2; 32],
        terminal: phase == 4,
        value: phase,
    }
}

impl CallListScope {
    // Only reduced-row fixtures may synthesize evidence. Production callers
    // supply the original validated facts, not reconstructed clocks.
    fn commit(
        &self,
        db: &Storage,
        history: Option<&[LocalCallHistoryEntry]>,
        active: Option<(u128, &[LocalActiveCall])>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let facts: Vec<_> = active
            .map_or(&[][..], |(_, rows)| rows)
            .iter()
            .map(|r| {
                let phase = match r.state.as_str() {
                    "ringing" => 1,
                    "connecting" => 2,
                    _ => 3,
                };
                Fact {
                    expires_ms: r.expires_at_millis,
                    ..fact(r.id, phase, u64::from(phase))
                }
            })
            .collect();
        self.commit_observed(
            db,
            history,
            active.map(|(s, rows)| (s, rows, facts.as_slice())),
            current,
        )
    }
}

#[test]
fn legacy_count_upgrade_retains_rows_and_deletion_floors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let rows = [history(false, 1), history(true, 1)];
    scope(&db).commit(&db, Some(&rows), None, || true).unwrap();
    scope(&db).remove(&db, &[(true, 1)], || true).unwrap();
    db.lock()
        .unwrap()
        .execute_batch(
            "ALTER TABLE call_lists_v1 DROP COLUMN history_extra;
             UPDATE meta SET value='16' WHERE key='schema_version';",
        )
        .unwrap();
    drop(db);
    let db = open();
    assert_eq!(read(&db, None).history.unwrap(), rows[..1]);
    scope(&db).commit(&db, Some(&rows), None, || true).unwrap();
    assert_eq!(read(&db, None).history.unwrap(), rows[..1]);
}

#[test]
fn overlapping_withdrawal_only_floors_confirmed_ids_across_rebuild() {
    let db = Storage::open_in_memory().unwrap();
    let rows: Vec<_> = (1..=1001)
        .map(|id| history(false, id))
        .chain([history(true, 1)])
        .collect();
    scope(&db).commit(&db, Some(&rows), None, || true).unwrap();
    let held = scope(&db);
    assert!(held
        .partition(&db, &[(false, 1)], &[(false, 1)], || true)
        .is_err());
    assert!(held
        .partition(&db, &[(false, 1)], &[(true, 1)], || false)
        .is_err());
    assert_eq!(read(&db, None).history.as_ref(), Some(&rows));
    held.partition(&db, &[(false, 1)], &[(true, 1)], || true)
        .unwrap();
    assert_eq!(read(&db, None).history.unwrap(), rows[1..1001]);
    assert!(held.commit(&db, Some(&rows), None, || true).is_err());
    scope(&db).withdraw(&db, true, false, || true).unwrap();
    scope(&db).commit(&db, Some(&rows), None, || true).unwrap();
    assert_eq!(read(&db, None).history.unwrap(), rows[1..]);
}

#[test]
fn confirmed_removals_win_across_reopen_and_equal_millis_keep_wire_order() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("calls");
    let open = || Storage::open(file.to_str().unwrap()).unwrap();
    let db = open();
    let rows = [history(true, 1), history(false, 1), history(false, 2)];
    let command = scope(&db);
    scope(&db)
        .commit(&db, Some(&rows), Some((SESSION, &[active(7)])), || true)
        .unwrap();
    let saved = read(&db, Some(SESSION));
    assert_eq!(saved.history.as_deref(), Some(rows.as_slice()));
    let held = scope(&db);
    assert!(command.remove(&db, &[(false, 1)], || false).is_err());
    assert_eq!(saved, read(&db, Some(SESSION)));
    command.remove(&db, &[(false, 1)], || true).unwrap();
    drop(db);
    let db = open();
    assert!(held.commit(&db, Some(&rows), None, || true).is_err());
    scope(&db).commit(&db, Some(&rows), None, || true).unwrap();
    let after = read(&db, None);
    assert_eq!(
        after.history,
        Some(vec![history(true, 1), history(false, 2)])
    );
    assert!(after.revision > saved.revision);
    assert_eq!(after.active, None);
    assert_eq!(read(&db, Some(1)).active, None);
    assert_eq!(read(&db, Some(SESSION)).active, saved.active);
    assert!(db.call_list_scope(P, D, "other", 0).is_err());
    assert!(db.call_list_scope(P, D, A, 1).is_err());
    assert!(db.local_call_lists(P, D, A, None, saved.revision).is_err());
    assert!(db
        .local_call_lists(P, "other", A, None, after.revision)
        .unwrap()
        .history
        .is_none());
    let other = Storage::open_in_memory().unwrap();
    scope(&other);
    assert!(scope(&db).remove(&other, &[(true, 1)], || true).is_err());
    let old = scope(&db);
    db.clear_principal(P).unwrap();
    assert!(old.commit(&db, Some(&rows), None, || true).is_err());
    assert_eq!(read(&db, Some(SESSION)).history, None);
}

#[test]
fn independent_denial_unchanged_and_equal_count_clocks() {
    let db = Storage::open_in_memory().unwrap();
    let first = scope(&db);
    let before = read(&db, Some(SESSION));
    assert_eq!((before.history, before.active), (None, None));
    first.commit(&db, Some(&[]), None, || true).unwrap();
    first
        .commit(&db, None, Some((SESSION, &[])), || true)
        .unwrap();
    let empty = read(&db, Some(SESSION));
    assert_eq!(empty.active, Some(vec![]));
    assert_eq!(empty.history, Some(vec![]));
    assert!(empty.revision > before.revision);
    scope(&db)
        .commit(&db, Some(&[]), Some((SESSION, &[])), || true)
        .unwrap();
    assert_eq!(read(&db, Some(SESSION)), empty);
    let mut revision = empty.revision;
    for id in [1, 2] {
        scope(&db)
            .commit(&db, Some(&[history(false, id)]), None, || true)
            .unwrap();
        let next = read(&db, Some(SESSION));
        assert!(next.revision > revision);
        revision = next.revision;
    }
    let held = scope(&db);
    held.withdraw(&db, true, false, || true).unwrap();
    assert!(held.commit(&db, Some(&[]), None, || true).is_err());
    assert_eq!(read(&db, Some(SESSION)).history, None);
    assert_eq!(read(&db, Some(SESSION)).active, Some(vec![]));
    held.withdraw(&db, false, true, || true).unwrap();
    assert!(held
        .commit(&db, None, Some((SESSION, &[])), || true)
        .is_err());
    assert_eq!(read(&db, Some(SESSION)).active, None);
}

#[test]
fn chat_revision_commits_last_expiry_without_a_snapshot_read() {
    let db = Storage::open_in_memory().unwrap();
    let ringing = LocalActiveCall {
        state: "ringing".into(),
        expires_at_millis: Some(i64::MAX),
        ..active(1)
    };
    scope(&db)
        .commit(&db, None, Some((SESSION, &[ringing])), || true)
        .unwrap();
    let before = db.chat_revision(P, 0, None).unwrap().unwrap();
    assert_eq!(
        db.chat_observation(P, 0, Some(before)).unwrap(),
        (None, Some(i64::MAX))
    );
    let held = scope(&db);
    db.lock()
        .unwrap()
        .execute("UPDATE call_active_v1 SET expires=1 WHERE principal=?", [P])
        .unwrap();
    let after = db.chat_revision(P, 0, Some(before)).unwrap().unwrap();
    assert!(after > before);
    assert!(held
        .commit(&db, None, Some((SESSION, &[])), || true)
        .is_err());
    assert_eq!(db.chat_revision(P, 0, Some(after)).unwrap(), None);
    assert_eq!(
        db.chat_observation(P, 0, Some(after)).unwrap(),
        (None, None)
    );
    assert_eq!(read(&db, Some(SESSION)).active, None);
}

#[test]
fn timed_withdrawal_fences_held_reads_and_survives_clock_rollback() {
    let db = Storage::open_in_memory().unwrap();
    let deadline = now().unwrap() + 60_000;
    let ringing = LocalActiveCall {
        state: "ringing".into(),
        expires_at_millis: Some(deadline),
        ..active(1)
    };
    let rows = [ringing.clone(), active(2)];
    scope(&db)
        .commit(&db, None, Some((SESSION, &rows)), || true)
        .unwrap();
    let before = read(&db, Some(SESSION));
    let held = scope(&db);
    {
        let mut conn = db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        expire_at(&tx, P, deadline).unwrap();
        tx.commit().unwrap();
    }
    let after = read(&db, Some(SESSION));
    assert!(after.revision > before.revision);
    assert_eq!(after.active, Some(vec![active(2)]));
    assert!(held
        .commit(&db, None, Some((SESSION, &rows)), || true)
        .is_err());
    scope(&db)
        .commit(&db, None, Some((SESSION, &[ringing])), || true)
        .unwrap();
    assert_eq!(read(&db, Some(SESSION)).active, None);
    scope(&db)
        .commit(&db, None, Some((SESSION, &[active(1)])), || true)
        .unwrap();
    assert_eq!(read(&db, Some(SESSION)).active, Some(vec![active(1)]));
}

#[test]
fn recipient_negatives_and_reset_hide_lists_even_when_a_page_fails() {
    let db = Storage::open_in_memory().unwrap();
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 7,
    };
    pass.begin(&db).unwrap();
    let position = || pass.position(&db, D).unwrap();
    for change in [Transition::Cut(b"first"), Transition::Scanned] {
        position().commit(&db, change, || true).unwrap();
    }
    let save = || {
        scope(&db)
            .commit(
                &db,
                Some(&[history(true, 1)]),
                Some((SESSION, &[active(1)])),
                || true,
            )
            .unwrap()
    };
    save();
    for hint in [Scope::Direct(1), Scope::History] {
        let held = scope(&db);
        position()
            .fence_calls(&db)
            .unwrap()
            .withdraw_calls(&db, vec![hint], || true)
            .unwrap();
        let got = read(&db, Some(SESSION));
        assert_eq!(got.history.is_none(), hint == Scope::History);
        assert_eq!(got.active.is_none(), hint == Scope::Direct(1));
        assert!(held
            .commit(&db, Some(&[]), Some((SESSION, &[])), || true)
            .is_err());
        save();
    }
    let held = scope(&db);
    position()
        .commit(&db, Transition::Reset(b"reset"), || true)
        .unwrap();
    assert!(held.commit(&db, Some(&[]), None, || true).is_err());
    assert_eq!(read(&db, Some(SESSION)).history, None);
    save();
    let pending = read(&db, Some(SESSION));
    assert_eq!((pending.history, pending.active), (None, None));
    position()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    let done = read(&db, Some(SESSION));
    assert!(done.history.is_some() && done.active.is_some());
    assert!(done.revision > pending.revision);
}

#[test]
fn malformed_or_oversized_snapshots_do_not_partially_replace_lists() {
    let db = Storage::open_in_memory().unwrap();
    let guard = scope(&db);
    let history_rows: Vec<_> = (1..=3101).map(|id| history(false, id)).collect();
    let active_rows: Vec<_> = (1002..=1102).map(active).collect();
    for rows in [
        active_rows.as_slice(),
        &[active(1), active(1)],
        &[LocalActiveCall {
            state: "connecting".into(),
            ..active(1)
        }],
        &[LocalActiveCall {
            expires_at_millis: Some(1),
            ..active(2)
        }],
    ] {
        assert!(guard
            .commit(&db, Some(&[]), Some((SESSION, rows)), || true)
            .is_err());
    }
    for rows in [
        history_rows.as_slice(),
        &[history(true, 1), history(true, 1)],
        &[
            history(false, 1),
            LocalCallHistoryEntry {
                ended_at_millis: 101,
                ..history(false, 2)
            },
        ],
    ] {
        assert!(guard.commit(&db, Some(rows), None, || true).is_err());
    }
    assert_eq!(read(&db, Some(SESSION)).history, None);
    guard
        .commit(
            &db,
            Some(&history_rows[..1000]),
            Some((SESSION, &active_rows[..100])),
            || true,
        )
        .unwrap();
}
