use super::*;
use crate::updates::{Applied, Position};

fn commit(db: &Storage, observation: Fact) -> Result<(), StorageError> {
    scope(db).commit_observed(
        db,
        None,
        Some((SESSION, &[active(7)], &[observation])),
        || true,
    )
}

fn start(db: &Storage) -> Pass {
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(db).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        pass.position(db, D)
            .unwrap()
            .commit(db, change, || true)
            .unwrap();
    }
    pass
}

fn withdraw(db: &Storage, pass: &Pass) -> Position {
    pass.position(db, D)
        .unwrap()
        .fence_calls(db)
        .unwrap()
        .withdraw_calls(db, vec![Scope::Direct(7)], || true)
        .unwrap()
}

fn publish(db: &Storage, mut pos: Position, observation: Fact) -> Result<(), StorageError> {
    pos.stage_calls(vec![observation])?;
    pos.commit(
        db,
        Transition::Page {
            next: b"next",
            partial: false,
            applied: &Applied::default(),
        },
        || true,
    )
}

#[test]
fn recipient_terminal_beats_overlapping_active_and_survives_reset_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let pass = start(&db);
    let pos = withdraw(&db, &pass);
    commit(&db, fact(7, 3, 8)).unwrap();
    let before = read(&db, Some(SESSION));
    assert_eq!(before.active, Some(vec![active(7)]));
    // The intervening call display revision invalidates the held call proof.
    // A newly fenced recipient retry must then win permanently.
    assert!(publish(&db, pos, fact(7, 4, 9)).is_err());
    publish(&db, withdraw(&db, &pass), fact(7, 4, 9)).unwrap();
    let after = read(&db, Some(SESSION));
    assert!(after.revision > before.revision);
    assert_eq!(after.active, None);
    pass.position(&db, D)
        .unwrap()
        .commit(&db, Transition::Reset(b"reset"), || true)
        .unwrap();
    drop(db);
    let db = open();
    for revision in [8, 9, u64::MAX] {
        assert!(commit(&db, fact(7, 3, revision)).is_err());
    }
    assert_eq!(read(&db, Some(SESSION)).active, None);
}

#[test]
fn unrelated_display_expiry_does_not_block_a_terminal_call() {
    let db = Storage::open_in_memory().unwrap();
    let pass = start(&db);
    let pos = withdraw(&db, &pass);
    let tray = db.daily_tray_scope(P, D, A, 0).unwrap();
    tray.commit_and_publish(&db, SESSION, &[], || true, || {})
        .unwrap();
    db.retire_daily_session(P, SESSION).unwrap();
    publish(&db, pos, fact(7, 4, 9)).unwrap();
    assert!(commit(&db, fact(7, 3, 10)).is_err());
}

#[test]
fn duplicate_is_stable_and_foreground_fences_older_recipient_and_phase_regression() {
    let db = Storage::open_in_memory().unwrap();
    let pass = start(&db);
    let rev = u64::MAX - 1;
    commit(&db, fact(7, 3, rev)).unwrap();
    let saved = read(&db, Some(SESSION));
    commit(&db, fact(7, 3, rev)).unwrap();
    assert_eq!(read(&db, Some(SESSION)), saved);
    scope(&db).withdraw(&db, false, true, || true).unwrap();
    for invalid in [
        fact(7, 3, 0),
        fact(8, 3, rev),
        fact(7, 3, rev - 1),
        Fact {
            binding: [9; 32],
            ..fact(7, 3, rev + 1)
        },
        Fact {
            digest: [9; 32],
            ..fact(7, 3, rev)
        },
        Fact {
            resource: Resource::Presentations,
            ..fact(7, 3, rev)
        },
        Fact {
            scope: Scope::Group(7),
            ..fact(7, 3, rev)
        },
    ] {
        assert!(commit(&db, invalid).is_err());
    }
    for invalid in [fact(7, 3, rev - 1), fact(7, 2, rev + 1)] {
        assert!(publish(&db, withdraw(&db, &pass), invalid).is_err());
    }
    commit(&db, fact(7, 3, rev)).unwrap();
    assert_eq!(
        db.lock()
            .unwrap()
            .query_row("SELECT count(*) FROM call_direct_floors_v1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn direct_history_retires_only_its_id_and_never_synthesizes_a_revision() {
    let db = Storage::open_in_memory().unwrap();
    let pass = start(&db);
    let active_rows = [active(7), active(8)];
    scope(&db)
        .commit(
            &db,
            Some(&[history(true, 7)]),
            Some((SESSION, &active_rows)),
            || true,
        )
        .unwrap();
    assert_eq!(
        read(&db, Some(SESSION)).active.as_deref(),
        Some(active_rows.as_slice())
    );
    scope(&db)
        .commit_observed(&db, Some(&[history(false, 7)]), None, || true)
        .unwrap();
    assert_eq!(read(&db, Some(SESSION)).active, Some(vec![active(8)]));
    scope(&db).remove(&db, &[(false, 7)], || true).unwrap();
    assert!(commit(&db, fact(7, 3, 4)).is_err());
    assert!(publish(&db, withdraw(&db, &pass), fact(7, 3, 4)).is_err());
    publish(&db, withdraw(&db, &pass), fact(7, 4, 4)).unwrap();
}

#[test]
fn recipient_history_end_is_atomic_with_its_checkpoint() {
    let db = Storage::open_in_memory().unwrap();
    let pass = start(&db);
    commit(&db, fact(7, 3, 4)).unwrap();
    let mut pos = pass
        .position(&db, D)
        .unwrap()
        .fence_calls(&db)
        .unwrap()
        .withdraw_calls(&db, vec![Scope::History], || true)
        .unwrap();
    pos.stage_calls(vec![Fact {
        scope: Scope::History,
        value: 2,
        ..fact(7, 3, 0)
    }])
    .unwrap();
    assert!(pos.stage_call_history_ends(vec![7, 7]).is_err());
    pos.stage_call_history_ends(vec![7]).unwrap();
    let applied = Applied::default();
    let change = || Transition::Page {
        next: b"next",
        partial: false,
        applied: &applied,
    };
    assert!(pos.commit(&db, change(), || false).is_err());
    assert_eq!(read(&db, Some(SESSION)).active, Some(vec![active(7)]));
    pos.commit(&db, change(), || true).unwrap();
    assert_eq!(read(&db, Some(SESSION)).active, None);
    assert!(commit(&db, fact(7, 3, 5)).is_err());
}

#[test]
fn retirement_is_exact_and_fences_the_original_waiter() {
    let db = Storage::open_in_memory().unwrap();
    let history = [history(true, 7)];
    scope(&db)
        .commit(&db, Some(&history), Some((SESSION, &[active(7)])), || true)
        .unwrap();
    let held = scope(&db);
    let before = read(&db, Some(SESSION));
    db.retire_call_session(P, SESSION).unwrap();
    let retired = read(&db, Some(SESSION));
    assert!(retired.revision > before.revision);
    assert_eq!(retired.history, before.history);
    assert_eq!(retired.active, None);
    assert!(held
        .commit(&db, None, Some((SESSION, &[active(7)])), || true)
        .is_err());
    scope(&db)
        .commit(&db, None, Some((2, &[active(7)])), || true)
        .unwrap();
    let newer = read(&db, Some(2));
    db.retire_call_session(P, SESSION).unwrap();
    assert_eq!(read(&db, Some(2)), newer);
}
