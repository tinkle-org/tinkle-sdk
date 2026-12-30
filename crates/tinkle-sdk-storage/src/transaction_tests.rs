//! File-backed failures at the recipient page transaction boundary.
use super::*;
use crate::cloud::Pass;
use crate::tests::msg;
use crate::updates::{Applied, Demand, Pending, Transition};

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";
const SOURCE: &str = "local";

fn pass() -> Pass {
    Pass {
        principal: OWNER.into(),
        incarnation: 0,
        id: 1,
    }
}

fn seed(path: &str) -> Storage {
    let db = Storage::open(path).unwrap();
    pass().begin(&db).unwrap();
    for change in [Transition::Cut(b"start"), Transition::Scanned] {
        pass()
            .position(&db, SOURCE)
            .unwrap()
            .commit(&db, change, || true)
            .unwrap();
    }
    let scope = db.capture_message_scope(OWNER, ROOM).unwrap();
    let ops = CacheOps {
        messages: vec![msg(1)],
        message_body_revisions: vec![(1, 5)],
        ..Default::default()
    };
    db.apply_journal_page_with_scope(OWNER, ROOM, &ops, 39, &scope)
        .unwrap();
    db.reserve_account_deletion(OWNER, &[1; 32]).unwrap();
    db
}

fn page() -> Applied {
    let ops = CacheOps {
        messages: vec![msg(2)],
        remove_messages: vec![(ROOM.into(), 1)],
        body_invalidations: vec![(ROOM.into(), 3, 8)],
        ..Default::default()
    };
    Applied {
        messages: vec![(ROOM.into(), ops)],
        targets: vec![ROOM.into()],
        demand: Demand {
            config: true,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn change(applied: &Applied) -> Transition<'_> {
    Transition::Page {
        next: b"next",
        partial: true,
        applied,
    }
}

fn check_page(db: &Storage, committed: bool) {
    let pos = pass().position(db, SOURCE).unwrap();
    let (checkpoint, pending, targets, id) = if committed {
        (b"next".as_slice(), Pending::Refresh, vec![ROOM], 2)
    } else {
        (b"start".as_slice(), Pending::None, vec![], 1)
    };
    assert_eq!(pos.checkpoint(), Some(checkpoint));
    assert!(pos.pending() == pending);
    assert_eq!(pos.partial(), committed);
    assert_eq!(pos.demand().config, committed);
    assert_eq!(pos.targets(db).unwrap(), targets);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(39));
    assert!(db.account_deletion_pending(OWNER, &[1; 32]).unwrap());
    let rows = db.get_messages(OWNER, ROOM, 10, None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].message_id, id);
    let guards: (bool, bool, bool) = db.lock().unwrap().query_row(
        "SELECT EXISTS(SELECT 1 FROM message_tombstones WHERE principal=?1 AND conversation_key=?2
                    AND message_id=1 AND last_body_revision=5),
                EXISTS(SELECT 1 FROM message_body_floors WHERE principal=?1 AND conversation_key=?2
                    AND message_id=3 AND minimum_revision=8),
                EXISTS(SELECT 1 FROM body_read_epochs WHERE principal=?1 AND target=?2)",
        (OWNER, ROOM), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    assert_eq!(guards, (committed, committed, committed));
}

#[test]
fn process_exit_on_either_side_of_page_commit() {
    const PHASE: &str = "TINKLE_STORAGE_PAGE_EXIT";
    if let Ok(phase) = std::env::var(PHASE) {
        let identity = std::env::var("TINKLE_STORAGE_PAGE_ID").unwrap();
        let db = Storage::open_existing("fixture.db", &identity).unwrap();
        // Encourage dirty pages to spill before the last authority check.
        db.lock()
            .unwrap()
            .execute_batch("PRAGMA cache_size=2")
            .unwrap();
        pass()
            .position(&db, SOURCE)
            .unwrap()
            .commit(&db, change(&page()), || {
                if phase == "before" {
                    std::process::exit(71);
                }
                true
            })
            .unwrap();
        std::process::exit(72);
    }
    for (phase, code) in [("before", 71), ("after", 72)] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("fixture.db");
        let path = file.to_str().unwrap();
        let db = seed(path);
        let identity = db.authored_cache_identity().unwrap();
        let proof = db.capture_dialog_scope(OWNER).unwrap();
        drop(db);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .current_dir(dir.path())
            .args([
                "--exact",
                "transaction_tests::process_exit_on_either_side_of_page_commit",
            ])
            .env(PHASE, phase)
            .env("TINKLE_STORAGE_PAGE_ID", &identity)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(code));
        let db = Storage::open_existing(path, &identity).unwrap();
        check_page(&db, phase == "after");
        assert_eq!(
            proof == db.capture_dialog_scope(OWNER).unwrap(),
            phase == "before"
        );
    }
}

#[test]
fn process_exit_cannot_split_replacement_cut_from_populated_withdrawal() {
    const PHASE: &str = "TINKLE_STORAGE_RESET_EXIT";
    if let Ok(phase) = std::env::var(PHASE) {
        let identity = std::env::var("TINKLE_STORAGE_RESET_ID").unwrap();
        let db = Storage::open_existing("fixture.db", &identity).unwrap();
        db.lock()
            .unwrap()
            .execute_batch("PRAGMA cache_size=2")
            .unwrap();
        pass()
            .position(&db, SOURCE)
            .unwrap()
            .commit(&db, Transition::Reset(b"replacement"), || {
                if phase == "before" {
                    std::process::exit(71);
                }
                true
            })
            .unwrap();
        std::process::exit(72);
    }
    for (phase, code) in [("before", 71), ("after", 72)] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("fixture.db");
        let path = file.to_str().unwrap();
        let db = seed(path);
        pass()
            .position(&db, SOURCE)
            .unwrap()
            .commit(&db, change(&page()), || true)
            .unwrap();
        let identity = db.authored_cache_identity().unwrap();
        let scope = db.capture_dialog_scope(OWNER).unwrap();
        let tray = db.daily_tray_scope(OWNER, SOURCE, "binding", 0).unwrap();
        tray.commit_and_publish(
            &db,
            1,
            &[daily_tray::LocalDailyBadge {
                user_id: 7,
                unseen: true,
                expires_at_millis: 4_000_000_000_000,
            }],
            || true,
            || {},
        )
        .unwrap();
        check_page(&db, true);
        drop(db);
        let status=std::process::Command::new(std::env::current_exe().unwrap())
            .current_dir(dir.path())
            .args(["--exact","transaction_tests::process_exit_cannot_split_replacement_cut_from_populated_withdrawal"])
            .env(PHASE,phase).env("TINKLE_STORAGE_RESET_ID",&identity).status().unwrap();
        assert_eq!(status.code(), Some(code));
        let db = Storage::open_existing(path, &identity).unwrap();
        let before = phase == "before";
        let (cut,rings):(Vec<u8>,i64)=db.lock().unwrap().query_row(
            "SELECT checkpoint,(SELECT count(*) FROM daily_badges_v1 WHERE principal=?1 AND deployment=?2)
             FROM recipient_updates_v1 WHERE principal=?1 AND deployment=?2",
            (OWNER,SOURCE),|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_eq!(scope == db.capture_dialog_scope(OWNER).unwrap(), before);
        if before {
            check_page(&db, true);
            assert_eq!(cut, b"next");
            assert_eq!(rings, 1);
        } else {
            let pos = pass().position(&db, SOURCE).unwrap();
            assert!(
                pos.pending() == Pending::Build && pos.checkpoint().is_none() && !pos.partial()
            );
            assert_eq!(cut, b"replacement");
            assert_eq!(rings, 0);
            assert!(pos.targets(&db).unwrap().is_empty());
            assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
            assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(39));
            assert!(db.account_deletion_pending(OWNER, &[1; 32]).unwrap());
            let retained:bool=db.lock().unwrap().query_row(
                "SELECT EXISTS(SELECT 1 FROM message_tombstones WHERE principal=?1 AND conversation_key=?2 AND message_id=1)
                 AND EXISTS(SELECT 1 FROM message_body_floors WHERE principal=?1 AND conversation_key=?2 AND message_id=3 AND minimum_revision=8)",
                 (OWNER,ROOM),|r|r.get(0)).unwrap();
            assert!(retained && pos.demand().config);
            assert!(pos.commit(&db, Transition::Scanned, || true).is_err());
        }
    }
}

#[test]
fn independent_writer_blocks_page_then_fences_the_loser() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fixture.db");
    let path = file.to_str().unwrap();
    let writer = seed(path);
    let identity = writer.authored_cache_identity().unwrap();
    let other = Storage::open_existing(path, &identity).unwrap();
    other
        .lock()
        .unwrap()
        .execute_batch("PRAGMA busy_timeout=0")
        .unwrap();
    let stale = pass().position(&other, SOURCE).unwrap();
    let applied = page();
    let winner = pass().position(&writer, SOURCE).unwrap();
    winner
        .commit(&writer, change(&applied), || {
            // The independent WAL reader sees the old cut even after all writes are staged.
            check_page(&other, false);
            let lost = stale.commit(&other, change(&applied), || true);
            assert!(matches!(lost, Err(StorageError::Unavailable(e)) if e.contains("locked")));
            true
        })
        .unwrap();
    assert!(matches!(
        stale.commit(&other, change(&applied), || true),
        Err(StorageError::CacheScopeChanged)
    ));
    check_page(&other, true);
    drop(other);
    drop(writer);
    check_page(&Storage::open_existing(path, &identity).unwrap(), true);
}

#[test]
fn sqlite_full_at_checkpoint_rolls_back_effects_and_work_then_allows_retry() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fixture.db");
    let path = file.to_str().unwrap();
    let db = seed(path);
    let identity = db.authored_cache_identity().unwrap();
    let proof = db.capture_dialog_scope(OWNER).unwrap();
    let pos = pass().position(&db, SOURCE).unwrap();
    {
        let conn = db.lock().unwrap();
        // A single bounded allocation after the checkpoint update. No filesystem quota changes.
        conn.execute_batch(
            "CREATE TABLE pressure(payload BLOB);
             CREATE TEMP TRIGGER force_full AFTER UPDATE ON main.recipient_updates_v1
             BEGIN INSERT INTO pressure VALUES(zeroblob(262144)); END;",
        )
        .unwrap();
        let pages: i64 = conn
            .pragma_query_value(None, "page_count", |r| r.get(0))
            .unwrap();
        let size: i64 = conn
            .pragma_query_value(None, "page_size", |r| r.get(0))
            .unwrap();
        let free: i64 = conn
            .pragma_query_value(None, "freelist_count", |r| r.get(0))
            .unwrap();
        assert!((free + 8) * size < 262144);
        let cap = pages + 8;
        let limit: i64 = conn
            .query_row(&format!("PRAGMA max_page_count={cap}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(limit, cap);
    }
    let result = pos.commit(&db, change(&page()), || panic!("unexpected precommit"));
    assert!(matches!(result, Err(StorageError::Unavailable(e)) if e.contains("full")));
    check_page(&db, false);
    drop(db);
    let db = Storage::open_existing(path, &identity).unwrap();
    assert_eq!(proof, db.capture_dialog_scope(OWNER).unwrap());
    check_page(&db, false);
    pos.commit(&db, change(&page()), || true).unwrap();
    check_page(&db, true);
}

#[test]
fn profile_photo_settlement_compares_prior_receipt_and_evidence_even_without_a_write() {
    use OutgoingState as S;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.sqlite");
    let path = path.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let other = Storage::open(path).unwrap();
    other
        .lock()
        .unwrap()
        .execute_batch("PRAGMA busy_timeout=0")
        .unwrap();
    let prepared = OutgoingJob {
        job_id: "profile".into(),
        source: "a".repeat(64),
        target_key: format!("target:{OWNER}"),
        method: "/tinkle.v1.AccountService/SetProfilePhoto".into(),
        payload: vec![1],
        state: S::ActionPrepared,
        response: vec![],
        last_outcome: None,
        revision: 0,
        cache_generation: 0,
        cache_incarnation: 0,
    };
    let read = || {
        db.outgoing(OWNER, &prepared.source, &prepared.job_id)
            .unwrap()
            .unwrap()
    };
    let evidence = || {
        db.outgoing_action_evidence(OWNER, &prepared.source, &prepared.job_id)
            .unwrap()
    };
    db.insert_outgoing(OWNER, &prepared).unwrap();
    assert!(db
        .transition_outgoing_action(OWNER, &prepared, S::ActionDispatching, &[], None)
        .unwrap());
    let dispatching = read();
    let no_rivals = |_: &[u8]| -> bool { unreachable!("unexpected competing job") };
    db.settle_profile_photo_action(
        OWNER,
        &dispatching,
        None,
        Some((S::ActionSucceeded, &[2], &[3])),
        no_rivals,
        || true,
    )
    .unwrap();
    let prior = read();
    assert_eq!(prior.revision, dispatching.revision + 1);
    assert_eq!(prior.response, [2]);
    assert_eq!(evidence().as_deref(), Some([3].as_slice()));
    db.settle_profile_photo_action(OWNER, &prior, Some(&[3]), None, no_rivals, || {
        let rival = other.transition_outgoing_action(OWNER, &prior, S::ActionSucceeded, &[9], None);
        assert!(matches!(rival, Err(StorageError::Unavailable(e)) if e.contains("locked")));
        true
    })
    .unwrap();
    assert_eq!(read(), prior, "unchanged settlement wrote the job");
    assert!(matches!(
        db.settle_profile_photo_action(OWNER, &prior, Some(&[3]), None, no_rivals, || false),
        Err(StorageError::CacheScopeChanged)
    ));

    // Model an independent change to remembered disclosure without changing the job row.
    other.lock().unwrap().execute(
        "UPDATE outgoing_action_evidence_v1 SET evidence=?1 WHERE principal=?2 AND source=?3 AND job_id=?4",
        params![&[4_u8][..], OWNER, prior.source, prior.job_id],
    ).unwrap();
    assert_eq!(read(), prior);
    for next in [None, Some((S::ActionSucceeded, &[5_u8][..], &[6_u8][..]))] {
        assert!(matches!(
            db.settle_profile_photo_action(OWNER, &prior, Some(&[3]), next, no_rivals, || true),
            Err(StorageError::IntentConflict)
        ));
        assert!(matches!(
            db.settle_profile_photo_action(OWNER, &prior, None, next, no_rivals, || true),
            Err(StorageError::IntentConflict)
        ));
    }
    assert_eq!(read(), prior);
    assert_eq!(evidence().as_deref(), Some([4].as_slice()));

    // A matching revision and evidence do not excuse a different displayed receipt.
    let mut wrong_receipt = prior.clone();
    wrong_receipt.response = vec![9];
    assert!(matches!(
        db.settle_profile_photo_action(OWNER, &wrong_receipt, Some(&[4]), None, no_rivals, || true),
        Err(StorageError::IntentConflict)
    ));

    // A scope loss after staging the new receipt rolls both writes back.
    let next = Some((S::ActionSucceeded, &[5_u8][..], &[6_u8][..]));
    assert!(matches!(
        db.settle_profile_photo_action(OWNER, &prior, Some(&[4]), next, no_rivals, || false),
        Err(StorageError::CacheScopeChanged)
    ));
    assert_eq!(read(), prior);
    assert_eq!(evidence().as_deref(), Some([4].as_slice()));
    other
        .settle_profile_photo_action(OWNER, &prior, Some(&[4]), next, no_rivals, || true)
        .unwrap();
    assert_eq!(read().revision, prior.revision + 1);
    assert_eq!(read().response, [5]);
    assert_eq!(evidence().as_deref(), Some([6].as_slice()));
    assert!(matches!(
        db.settle_profile_photo_action(OWNER, &prior, Some(&[6]), None, no_rivals, || true),
        Err(StorageError::IntentConflict)
    ));
    let accepted = read();
    assert!(other
        .discard_outgoing(OWNER, &accepted.source, &accepted.job_id)
        .unwrap());
    assert!(matches!(
        db.settle_profile_photo_action(OWNER, &accepted, Some(&[6]), None, no_rivals, || true),
        Err(StorageError::IntentConflict)
    ));
}
