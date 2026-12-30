use super::*;
use crate::tests::{dlg, msg};
use crate::updates::{Applied, Pending, Position, Transition};

const INSTALL: &str = "installation";
const SOURCE: &str = "trust";

fn pass(id: i64) -> Pass {
    Pass {
        principal: OWNER.into(),
        incarnation: 0,
        id,
    }
}

fn position(db: &Storage) -> Position {
    pass(1)
        .position(db, INSTALL)
        .unwrap()
        .require_discovery(SOURCE.into())
}

fn build(db: &Storage, explicit: bool) {
    let q = pass(1);
    q.begin(db).unwrap();
    position(db)
        .commit(db, Transition::Cut(b"cut"), || true)
        .unwrap();
    db.install_snapshot(OWNER, TARGET, 17, 0, Some(17)).unwrap();
    let mut head = dlg(7, 4);
    head.origin_stream.clear();
    head.proto = vec![10, 2, 16, 7, 16, 4, 56, 2];
    db.upsert_dialog(OWNER, &head).unwrap();
    q.discover_dialogs(db, SOURCE, &[(TARGET.into(), 2)], true, false, 0)
        .unwrap();
    let journal = selected(db, &q, INSTALL);
    q.advance(db, &journal, Progress::Complete, None, 0, None)
        .unwrap();
    let history = selected(db, &q, INSTALL).with_history_report(2, explicit);
    let mut ops = CacheOps::default();
    for id in [4u8, 3] {
        let mut m = msg(id.into());
        m.proto = vec![8, id, 18, 2, 16, 7, 34, 2, 8, 42, 112, id];
        ops.messages.push(m);
        ops.message_body_revisions.push((id.into(), 6));
    }
    let proof = db.capture_message_scope(OWNER, TARGET).unwrap();
    q.advance(
        db,
        &history,
        Progress::Complete,
        None,
        0,
        Some((&ops, &proof)),
    )
    .unwrap();
    assert!(q.progress(db).unwrap() == Progress::Complete);
    assert_eq!(coverage(db), Some(true));
}

fn coverage(db: &Storage) -> Option<bool> {
    db.local_dialog_page(OWNER, SOURCE, DialogFilter::Space(None), None, None, 1)
        .unwrap()
        .complete
}

fn poll(db: &Storage, next: &[u8], partial: bool, applied: &Applied) {
    position(db)
        .commit(
            db,
            Transition::Page {
                next,
                partial,
                applied,
            },
            || true,
        )
        .unwrap();
}

fn settle(db: &Storage) {
    position(db)
        .retain_discovery_for_incremental()
        .commit(db, Transition::Scanned, || true)
        .unwrap();
    poll(db, b"done", false, &Applied::default());
}

fn refused(db: &Storage) {
    assert!(matches!(
        pass(2).begin_incremental(db, INSTALL, SOURCE, || true),
        Err(StorageError::CacheScopeChanged)
    ));
    assert!(pass(1).progress(db).is_ok());
}

#[test]
fn scoped_repair_claim_is_atomic_and_unfinished_or_evicted_history_forces_discovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    build(&db, true);
    settle(&db);
    let q = pass(2);
    q.begin_incremental(&db, INSTALL, SOURCE, || true).unwrap();
    let read = |db: &Storage| {
        q.position(db, INSTALL)
            .unwrap()
            .require_discovery(SOURCE.into())
            .retain_discovery_for_incremental()
    };
    let mut held = read(&db);
    let mut work = Applied {
        targets: vec![TARGET.into()],
        ..Default::default()
    };
    work.targets.push("target:room:99".into());
    assert!(!held.plan_history_repair(&db, &work).unwrap());
    work.targets.pop();
    work.refresh = true;
    assert!(!held.plan_history_repair(&db, &work).unwrap());
    work.refresh = false;
    assert!(held.plan_history_repair(&db, &work).unwrap());
    let commit = |current| {
        held.commit(
            &db,
            Transition::Page {
                next: b"narrow",
                partial: false,
                applied: &work,
            },
            || current,
        )
    };
    assert!(commit(false).is_err());
    assert_eq!(read(&db).checkpoint(), Some(b"done".as_slice()));
    assert!(q.next(&db, 0).unwrap().is_none());
    commit(true).unwrap();
    assert_eq!(read(&db).checkpoint(), Some(b"narrow".as_slice()));
    assert_eq!(read(&db).targets(&db).unwrap(), [TARGET]);
    read(&db)
        .commit(&db, Transition::Unchanged, || true)
        .unwrap();
    assert!(read(&db).pending() == Pending::Refresh);
    read(&db)
        .commit(
            &db,
            Transition::Page {
                next: b"filtered",
                partial: true,
                applied: &Applied::default(),
            },
            || true,
        )
        .unwrap();
    assert!(read(&db).pending() == Pending::Refresh && read(&db).partial());
    let journal = selected(&db, &q, INSTALL);
    assert!(!journal.history);
    q.advance(&db, &journal, Progress::Complete, None, 0, None)
        .unwrap();
    assert!(read(&db).commit(&db, Transition::Scanned, || true).is_err());
    drop(db);
    let db = open();
    assert!(pass(3)
        .begin_incremental(&db, INSTALL, SOURCE, || true)
        .is_err());
    assert!(read(&db).pending() == Pending::Refresh);
    let w = selected(&db, &q, INSTALL).with_history_report(0, true);
    assert!(w.history);
    let proof = db.capture_message_scope(OWNER, TARGET).unwrap();
    q.advance(
        &db,
        &w,
        Progress::Complete,
        None,
        0,
        Some((&CacheOps::default(), &proof)),
    )
    .unwrap();
    assert!(q.progress(&db).unwrap() == Progress::Complete);
    assert!(read(&db).requires_dialog_repair(&db).unwrap());
    assert!(read(&db).commit(&db, Transition::Scanned, || true).is_err());
    assert_eq!(read(&db).checkpoint(), Some(b"filtered".as_slice()));
    assert!(pass(3)
        .begin_incremental(&db, INSTALL, SOURCE, || true)
        .is_err());
}

#[test]
fn discovery_cannot_adopt_an_unbound_or_replaced_installation() {
    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    let database = db.authored_cache_identity().unwrap();
    let claim = |account: &str, id: &str| {
        pass(2).begin_protected_incremental(&db, INSTALL, SOURCE, account, id, || true)
    };
    assert!(claim("profile", &database).is_err());
    {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO recipient_account_scope_v1 VALUES(?,?,'profile',?,'enrollment')",
            (OWNER, INSTALL, SOURCE),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO recipient_installations_v1 VALUES(?,?,'profile',?,0)",
            (OWNER, INSTALL, &database),
        )
        .unwrap();
    }
    assert!(claim("other", &database).is_err());
    assert!(claim("profile", "different").is_err());
    assert!(pass(1).progress(&db).is_ok());
    claim("profile", &database).unwrap();
    assert_eq!(
        pass(2)
            .protected_position(&db, INSTALL, "profile", &database)
            .unwrap()
            .checkpoint(),
        Some(b"done".as_slice())
    );
}

#[test]
fn opted_in_baseline_survives_reopen_and_rotation_but_not_an_ordinary_pass() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    build(&db, true);
    settle(&db);
    drop(db);
    let db = open();
    let held = position(&db);
    for (deployment, source) in [(INSTALL, "other"), ("other", SOURCE)] {
        assert!(pass(2)
            .begin_incremental(&db, deployment, source, || true)
            .is_err());
    }
    for wrong in [
        pass(1),
        Pass {
            incarnation: 1,
            ..pass(2)
        },
        Pass {
            principal: "user:43".into(),
            ..pass(2)
        },
    ] {
        assert!(wrong
            .begin_incremental(&db, INSTALL, SOURCE, || true)
            .is_err());
    }
    assert!(pass(2)
        .begin_incremental(&db, INSTALL, SOURCE, || false)
        .is_err());
    assert!(pass(1).progress(&db).is_ok());
    let before = db.capture_dialog_scope(OWNER).unwrap();
    for id in [2, 3] {
        let q = pass(id);
        q.begin_incremental(&db, INSTALL, SOURCE, || true).unwrap();
        assert!(pass(id - 1).progress(&db).is_err());
        assert_eq!(before, db.capture_dialog_scope(OWNER).unwrap());
        assert_eq!(coverage(&db), Some(true));
        assert_eq!(db.history_coverage(OWNER, TARGET).unwrap(), Some(true));
        assert_eq!(db.load_journal(OWNER, TARGET).unwrap(), Some(17));
        let pos = q.position(&db, INSTALL).unwrap();
        assert_eq!(pos.checkpoint(), Some(b"done".as_slice()));
    }
    assert!(held
        .commit(&db, Transition::Reset(b"old"), || true)
        .is_err());
    pass(4).begin(&db).unwrap();
    assert_ne!(coverage(&db), Some(true));
    assert!(pass(5)
        .begin_incremental(&db, INSTALL, SOURCE, || true)
        .is_err());
}

#[test]
fn neither_exhaustion_nor_a_cut_or_partial_page_is_a_settled_baseline() {
    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    refused(&db);
    position(&db)
        .retain_discovery_for_incremental()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    refused(&db);
    poll(&db, b"more", true, &Applied::default());
    refused(&db);
    let applied = Applied {
        targets: vec![TARGET.into()],
        ..Default::default()
    };
    poll(&db, b"end", false, &applied);
    refused(&db);
    assert!(position(&db).pending() == Pending::Refresh);
    assert_eq!(position(&db).targets(&db).unwrap(), [TARGET]);

    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    position(&db)
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    poll(&db, b"done", false, &Applied::default());
    refused(&db);
}

#[test]
fn replacement_discovery_or_refresh_cannot_recycle_the_settled_scan() {
    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    let q = pass(1);
    q.discover_dialogs(&db, SOURCE, &[], true, true, 0).unwrap();
    refused(&db);
    q.discover_dialogs(&db, SOURCE, &[(TARGET.into(), 2)], false, false, 0)
        .unwrap();
    assert_eq!(coverage(&db), Some(true));
    refused(&db);

    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    poll(
        &db,
        b"refresh",
        false,
        &Applied {
            refresh: true,
            ..Default::default()
        },
    );
    position(&db)
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    assert!(position(&db).pending() == Pending::None);
    refused(&db);
}

#[test]
fn a_poll_during_replacement_discovery_cannot_release_or_erase_the_new_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replacement");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let q = pass(1);
    let read = |db: &Storage| position(db).retain_discovery_for_incremental();
    q.begin(&db).unwrap();
    read(&db)
        .commit(&db, Transition::Cut(b"cut"), || true)
        .unwrap();
    q.discover_dialogs(&db, SOURCE, &[], true, false, 0)
        .unwrap();
    settle(&db);
    poll(
        &db,
        b"new",
        false,
        &Applied {
            refresh: true,
            ..Default::default()
        },
    );
    read(&db).begin_rediscovery(&db, || true).unwrap();
    q.discover_dialogs(&db, SOURCE, &[], true, true, 0).unwrap();
    read(&db)
        .commit(&db, Transition::Unchanged, || true)
        .unwrap();
    assert!(read(&db).awaiting_discovery_poll(&db).unwrap());
    q.discover_dialogs(&db, SOURCE, &[], false, false, 0)
        .unwrap();
    read(&db)
        .commit(&db, Transition::Unchanged, || true)
        .unwrap();
    assert!(read(&db).pending() == Pending::Refresh);
    read(&db).commit(&db, Transition::Scanned, || true).unwrap();
    drop(db);

    let db = open();
    assert!(read(&db).awaiting_discovery_poll(&db).unwrap());
    refused(&db);
    assert!(read(&db)
        .commit(&db, Transition::Unchanged, || false)
        .is_err());
    refused(&db);
    read(&db)
        .commit(&db, Transition::Unchanged, || true)
        .unwrap();
    assert!(!read(&db).awaiting_discovery_poll(&db).unwrap());
    pass(2)
        .begin_incremental(&db, INSTALL, SOURCE, || true)
        .unwrap();
}

#[test]
fn unknown_history_evicted_body_or_lost_journal_prevents_reuse() {
    for explicit in [false, true] {
        let db = Storage::open_in_memory().unwrap();
        build(&db, explicit);
        settle(&db);
        if explicit {
            let proof = db.capture_message_scope(OWNER, TARGET).unwrap();
            let ops = CacheOps {
                body_invalidations: vec![(TARGET.into(), 3, 7)],
                ..Default::default()
            };
            db.apply_journal_page_with_scope(OWNER, TARGET, &ops, 18, &proof)
                .unwrap();
        }
        assert_eq!(coverage(&db), Some(true));
        assert_eq!(db.history_coverage(OWNER, TARGET).unwrap(), None);
        refused(&db);
    }
    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    db.remove_target(OWNER, TARGET).unwrap();
    refused(&db);
}

#[test]
fn empty_discovery_binds_the_current_generation_without_creating_or_rewinding_a_cursor() {
    for previous in [None, Some(17)] {
        let db = Storage::open_in_memory().unwrap();
        if let Some(after) = previous {
            db.save_journal(OWNER, TARGET, after).unwrap();
        }
        let old = db.capture_message_scope(OWNER, TARGET).unwrap();
        let q = pass(1);
        q.begin(&db).unwrap();
        position(&db)
            .commit(&db, Transition::Cut(b"cut"), || true)
            .unwrap();
        let mut dialog = dlg(7, 0);
        dialog.origin_stream.clear();
        dialog.proto = vec![10, 2, 16, 7];
        db.upsert_dialog_authoritative(OWNER, &dialog, true)
            .unwrap();
        assert_eq!(db.load_journal(OWNER, TARGET).unwrap(), previous);
        let proof = db.capture_message_scope(OWNER, TARGET).unwrap();
        assert!(proof.generation() > old.generation());
        q.discover_dialogs(&db, SOURCE, &[(TARGET.into(), 0)], true, false, 0)
            .unwrap();
        let journal = selected(&db, &q, INSTALL);
        let cursor = previous.unwrap_or(0);
        let ops = CacheOps::default();
        assert!(db
            .apply_journal_page_with_scope(OWNER, TARGET, &ops, cursor, &old)
            .is_err());
        db.apply_journal_page_with_scope(OWNER, TARGET, &ops, cursor, &proof)
            .unwrap();
        assert_eq!(coverage(&db), Some(true));
        q.advance(&db, &journal, Progress::Complete, None, 0, None)
            .unwrap();
        let history = selected(&db, &q, INSTALL).with_history_report(0, true);
        page(&db, &q, &history, None).unwrap();
        settle(&db);
        pass(2)
            .begin_incremental(&db, INSTALL, SOURCE, || true)
            .unwrap();
        assert_eq!(db.load_journal(OWNER, TARGET).unwrap(), Some(cursor));
    }
}

#[test]
fn hydration_and_cursor_recreation_cannot_recertify_a_lost_journal() {
    for lost in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        build(&db, true);
        settle(&db);
        if lost {
            db.remove_target(OWNER, TARGET).unwrap();
            let scope = db.capture_message_scope(OWNER, TARGET).unwrap();
            db.hydrate_messages_fenced(OWNER, TARGET, &CacheOps::default(), &scope)
                .unwrap();
        } else {
            db.save_journal(OWNER, TARGET, 0).unwrap();
        }
        // Even restoring the number does not prove a new journal scan.
        db.save_journal(OWNER, TARGET, 17).unwrap();
        drop(db);
        let db = open();
        assert_eq!(coverage(&db), Some(true));
        assert_eq!(db.history_coverage(OWNER, TARGET).unwrap(), Some(true));
        refused(&db);
        let journal = selected(&db, &pass(1), INSTALL);
        assert!(!journal.history);
        pass(1)
            .advance(&db, &journal, Progress::Complete, None, 0, None)
            .unwrap();
        pass(2)
            .begin_incremental(&db, INSTALL, SOURCE, || true)
            .unwrap();
    }
}

#[test]
fn live_repairs_withdrawal_and_reset_do_not_get_bypassed() {
    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    db.capture_dialog_scope(OWNER)
        .unwrap()
        .commit_message_updates(&db, INSTALL, &[], &[TARGET.into()], || true)
        .unwrap();
    refused(&db);
    assert!(db.message_repairs_pending(OWNER, INSTALL).unwrap());

    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    position(&db)
        .quarantine(&db, &[TARGET.into()], || true)
        .unwrap();
    refused(&db);
    assert!(db.cached_message_ids(OWNER, TARGET).unwrap().is_empty());

    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    position(&db)
        .commit(&db, Transition::Reset(b"replacement"), || true)
        .unwrap();
    refused(&db);
    assert!(position(&db).pending() == Pending::Build);
    assert!(position(&db).checkpoint().is_none());
    assert!(position(&db)
        .commit(&db, Transition::Scanned, || true)
        .is_err());
}

#[test]
fn delayed_work_or_an_unbound_checkpoint_advance_blocks_rotation() {
    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    pass(1)
        .discover(&db, &["target:room:8".into()], 100)
        .unwrap();
    assert!(pass(1).next(&db, 0).unwrap().is_none());
    refused(&db);
    assert!(pass(1).next(&db, 100).unwrap().is_some());

    let db = Storage::open_in_memory().unwrap();
    build(&db, true);
    settle(&db);
    pass(1)
        .position(&db, INSTALL)
        .unwrap()
        .commit(
            &db,
            Transition::Page {
                next: b"standalone",
                partial: false,
                applied: &Applied::default(),
            },
            || true,
        )
        .unwrap();
    refused(&db);
}
