use super::*;
use crate::cloud::Progress;
use crate::tests::{msg, msg_file};

const OWNER: &str = "user:23";
const A: &str = "target:room:10";
const B: &str = "target:room:20";
const ROOM: &str = "target:room:7";

#[test]
fn reply_room_advances_only_across_its_own_committed_disjoint_batches() {
    let db = Storage::open_in_memory().unwrap();
    let original = db.try_capture_live_message_scope(OWNER).unwrap().unwrap();
    let mut tracked = original.clone();
    tracked.track_reply_room(7);
    let worker = tracked.clone().for_message_repair();
    let batch: Vec<_> = (8..=107).collect();
    assert!(worker.withdraw_reply_chats(&db, &batch, || false).is_err());
    tracked.check_reply_room(&db, 7).unwrap();
    worker.withdraw_reply_chats(&db, &batch, || true).unwrap();
    tracked.check_reply_room(&db, 7).unwrap();
    assert!(original.check_reply_room(&db, 7).is_err());
    assert!(tracked.check_reply_room(&db, 8).is_err());
    original.withdraw_reply_chats(&db, &[7], || true).unwrap();
    worker.withdraw_reply_chats(&db, &[108], || true).unwrap();
    assert!(tracked.check_reply_room(&db, 7).is_err());

    let mut next = db.try_capture_live_message_scope(OWNER).unwrap().unwrap();
    next.track_reply_room(7);
    next.withdraw_reply_chats(&db, &[8, 7], || true).unwrap();
    assert!(next.check_reply_room(&db, 7).is_err());
}

#[test]
fn negative_guards_coalesce_fence_wipes_and_reject_overflow_without_eviction() {
    let db = Storage::open_in_memory().unwrap();
    let fence = db.capture_dialog_scope(OWNER).unwrap();
    let targets: Vec<_> = (1..=201).map(|id| format!("target:room:{id}")).collect();
    let arm = |keys: &[String], active| fence.arm_negatives(&db, "scope", &[], keys, || active);
    let retained = || {
        db.lock()
            .unwrap()
            .query_row("SELECT count(*) FROM message_negative_v1", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    assert!(arm(&targets[..1], false).is_err());
    assert_eq!(retained(), 0);
    for _ in 0..2 {
        arm(&targets[..100], true).unwrap();
        arm(&targets[100..200], true).unwrap();
    }
    assert!(arm(&targets[200..], true).is_err());
    assert_eq!(retained(), 200);
    fence
        .persist_message_withdrawals(&db, "scope", &[], &targets[200..], || true)
        .unwrap();
    assert!(db.message_repairs_pending(OWNER, "scope").unwrap());
    assert_eq!(retained(), 200);
    db.clear_principal(OWNER).unwrap();
    assert!(arm(&targets[..1], true).is_err());
    assert_eq!(retained(), 0);
}

#[test]
fn interrupted_removal_cannot_restore_until_tombstone_and_claim_commit_together() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    db.apply_journal_page_fenced(OWNER, ROOM, &body(1, 4, 41), 10, 0)
        .unwrap();
    let fence = db.capture_dialog_scope(OWNER).unwrap();
    let mut negative = CacheOps::default();
    negative.remove_messages.push((ROOM.into(), 1));
    fence
        .arm_negatives(&db, "scope", &[(ROOM.into(), negative)], &[], || true)
        .unwrap();
    let id = db.authored_cache_identity().unwrap();
    drop(db);
    let db = Storage::open_existing(path.to_str().unwrap(), &id).unwrap();
    assert!(db.list_message_files(OWNER, ROOM, 1).unwrap().is_empty());
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    let snapshot = db.capture_search_snapshot(OWNER).unwrap();
    assert!(db.search_reference(&snapshot, ROOM, 1).unwrap().is_none());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(10));
    let q = Pass {
        principal: OWNER.into(),
        incarnation: fence.incarnation(),
        id: 41,
    };
    q.begin(&db).unwrap();
    q.claim_message_repairs(&db, "foreign", "").unwrap();
    db.lock()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_claim BEFORE INSERT ON message_repairs_v1
             BEGIN SELECT RAISE(ABORT,'blocked'); END;",
        )
        .unwrap();
    assert!(q.claim_message_repairs(&db, "scope", "").is_err());
    assert!(db.message_repairs_pending(OWNER, "scope").unwrap());
    assert!(db
        .lock()
        .unwrap()
        .execute("DELETE FROM conversation_quarantine", [])
        .is_err());
    db.lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_claim")
        .unwrap();
    q.claim_message_repairs(&db, "scope", "").unwrap();
    let proof = q.message_access_read(&db, "scope", ROOM).unwrap().unwrap();
    assert!(q
        .restore_message_access(&db, "scope", &proof, &body(1, 99, 42), || true)
        .is_err());
    q.restore_message_access(&db, "scope", &proof, &body(2, 5, 43), || true)
        .unwrap();
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [2]);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(10));
}

fn body(id: i64, revision: i64, file: i64) -> CacheOps {
    CacheOps {
        messages: vec![msg(id)],
        message_body_revisions: vec![(id, revision)],
        message_files: vec![msg_file(ROOM, id, "", file)],
        ..Default::default()
    }
}

#[test]
fn exact_omission_fences_absent_and_visible_bodies_without_a_tombstone_or_cursor_write() {
    let db = Storage::open_in_memory().unwrap();
    let pass = pass(&db, 91);
    let position = || pass.position(&db, "scope").unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        position().commit(&db, change, || true).unwrap();
    }
    let put = |id, rev| {
        let proof = db.capture_message_scope(OWNER, ROOM).unwrap();
        db.hydrate_messages_fenced(OWNER, ROOM, &body(id, rev, 40 + id), &proof)
            .unwrap();
    };
    db.save_journal(OWNER, ROOM, 37).unwrap();
    put(1, 4);
    let stale = position();
    put(2, 5);
    assert!(stale
        .withhold_exact_messages(&db, ROOM, &[2], || true)
        .is_err());
    assert!(position()
        .withhold_exact_messages(&db, ROOM, &[1, 3], || false)
        .is_err());
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [1, 2]);
    let live = db.try_capture_live_message_scope(OWNER).unwrap().unwrap();
    let read = db.capture_message_scope(OWNER, ROOM).unwrap();
    let now = position()
        .withhold_exact_messages(&db, ROOM, &[1, 3], || true)
        .unwrap();
    assert_eq!(now.checkpoint(), Some(b"cut".as_slice()));
    assert!(db.list_message_files(OWNER, ROOM, 1).unwrap().is_empty());
    assert!(db
        .hydrate_messages_fenced(OWNER, ROOM, &body(3, 7, 43), &read)
        .is_err());
    live.commit_message_updates(
        &db,
        "scope",
        &[(ROOM.into(), body(1, 7, 41)), (ROOM.into(), body(3, 7, 43))],
        &[],
        || true,
    )
    .unwrap();
    put(1, 3);
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [2]);
    put(1, 4);
    put(3, 1);
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [1, 2, 3]);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(37));
}

#[test]
fn queued_live_body_cannot_cross_an_independent_invalidation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let writer = open();
    db.apply_journal_page_fenced(OWNER, ROOM, &body(1, 4, 41), 10, 0)
        .unwrap();
    let live = db.try_capture_live_message_scope(OWNER).unwrap().unwrap();
    let marker = CacheOps {
        body_invalidations: vec![(ROOM.into(), 1, 4), (ROOM.into(), 2, 4)],
        ..Default::default()
    };
    writer
        .apply_journal_page_fenced(OWNER, ROOM, &marker, 11, 0)
        .unwrap();
    drop(writer);
    let queued = [(ROOM.into(), body(1, 4, 41)), (ROOM.into(), body(2, 4, 42))];
    live.persist_delivery(&db, "scope", &queued, &[], &[], || true)
        .unwrap();
    drop(db);

    let db = open();
    assert!(db.message_repairs_pending(OWNER, "scope").unwrap());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(11));
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    for id in [1, 2] {
        assert!(db.list_message_files(OWNER, ROOM, id).unwrap().is_empty());
    }
    let fresh = db.capture_message_scope(OWNER, ROOM).unwrap();
    db.hydrate_messages_fenced(OWNER, ROOM, &body(1, 4, 51), &fresh)
        .unwrap();
    let mut other = body(2, 4, 62);
    other.messages[0].conversation_key = A.into();
    other.messages[0].origin_stream = A.into();
    other.messages[0].peer_id = 10;
    other.message_files[0].conversation_key = A.into();
    let batch = [(ROOM.into(), body(2, 5, 52)), (A.into(), other)];
    live.commit_message_updates(&db, "scope", &batch, &[], || true)
        .unwrap();
    for (id, file) in [(1, 51), (2, 52)] {
        let refs = db.list_message_files(OWNER, ROOM, id).unwrap();
        assert_eq!(refs[0].file_id, file);
    }
    assert_eq!(db.cached_message_ids(OWNER, A).unwrap(), [2]);
}

fn reserve_channel(db: &Storage, ids: &[i64]) {
    db.upsert_chat(
        OWNER,
        &ChatRow {
            chat_id: 7,
            proto: vec![1],
        },
    )
    .unwrap();
    db.capture_dialog_scope(OWNER)
        .unwrap()
        .reserve_channel_reads(db, "scope", ROOM, ids, true, || true)
        .unwrap();
}

#[test]
fn queued_live_body_cannot_restore_a_channel_omission() {
    let db = Storage::open_in_memory().unwrap();
    db.apply_journal_page_fenced(OWNER, ROOM, &body(1, 4, 41), 10, 0)
        .unwrap();
    let live = db.try_capture_live_message_scope(OWNER).unwrap().unwrap();
    reserve_channel(&db, &[1, 2]);
    assert!(db
        .next_channel_repair(OWNER, "scope", 0)
        .unwrap()
        .unwrap()
        .finish(&db, None, || true)
        .is_err());
    db.next_channel_repair(OWNER, "scope", 0)
        .unwrap()
        .unwrap()
        .finish(&db, Some(CacheOps::default()), || true)
        .unwrap();
    let batch = [
        (ROOM.into(), body(1, 5, 41)),
        (ROOM.into(), body(2, 4, 42)),
        (ROOM.into(), body(3, 4, 43)),
    ];
    live.commit_message_updates(&db, "scope", &batch, &[], || true)
        .unwrap();
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [3]);
    for id in [1, 2] {
        assert!(db.list_message_files(OWNER, ROOM, id).unwrap().is_empty());
    }
    db.try_capture_live_message_scope(OWNER)
        .unwrap()
        .unwrap()
        .commit_message_updates(&db, "scope", &batch, &[], || true)
        .unwrap();
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [1, 2, 3]);
}

#[test]
fn queued_live_body_needs_a_known_clock_to_prove_it_is_newer() {
    let db = Storage::open_in_memory().unwrap();
    let before = db.try_capture_live_message_scope(OWNER).unwrap().unwrap();
    reserve_channel(&db, &[1, 2]);
    let read = || db.next_channel_repair(OWNER, "scope", 0).unwrap().unwrap();
    assert!(matches!(
        read().finish(&db, Some(CacheOps::default()), || false),
        Err(StorageError::CacheScopeChanged)
    ));
    let deliver = |live: &DialogCacheFence, id| {
        let batch = [(ROOM.into(), body(id, 5, 51))];
        live.commit_message_updates(&db, "scope", &batch, &[], || true)
            .unwrap();
    };
    deliver(&before, 1);
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [1]);
    // The retry discloses ID 1 but omits still-uncached ID 2.
    read().finish(&db, Some(body(1, 5, 51)), || true).unwrap();
    let after = db.try_capture_live_message_scope(OWNER).unwrap().unwrap();
    let marker = CacheOps {
        body_invalidations: vec![(ROOM.into(), 2, 4)],
        ..Default::default()
    };
    db.apply_journal_page_fenced(OWNER, ROOM, &marker, 11, 0)
        .unwrap();
    deliver(&before, 2);
    assert!(db.list_message_files(OWNER, ROOM, 2).unwrap().is_empty());
    deliver(&after, 2);
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [1, 2]);
    db.clear_principal(OWNER).unwrap();
    let retained: bool = db
        .lock()
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM message_body_access_v1)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!retained);
}

fn pass(db: &Storage, id: i64) -> Pass {
    let q = Pass {
        principal: OWNER.into(),
        incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
        id,
    };
    q.begin(db).unwrap();
    q.claim_message_repairs(db, "scope", "").unwrap();
    q
}

fn demand(db: &Storage, targets: &[&str]) {
    let keys = targets.iter().map(|t| t.to_string()).collect::<Vec<_>>();
    db.capture_dialog_scope(OWNER)
        .unwrap()
        .commit_message_updates(db, "scope", &[], &keys, || true)
        .unwrap();
}

#[test]
fn failed_lane_yields_and_late_completion_cannot_consume_new_demand() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    demand(&db, &[A, A, B]);
    let old = pass(&db, 1);
    let held = old.next(&db, 0).unwrap().unwrap();
    drop(db);
    let db = open();
    let q = pass(&db, 2);
    assert!(matches!(
        old.advance(&db, &held, Progress::Complete, None, 1, None),
        Err(StorageError::CacheScopeChanged)
    ));
    for target in [A, A, B] {
        let w = q
            .next(&db, 0)
            .unwrap()
            .unwrap()
            .with_repair_scope("scope".into());
        assert_eq!(w.target, target);
        let state = if target == A {
            Progress::Failed
        } else {
            Progress::Complete
        };
        q.advance(&db, &w, state, None, 10, None).unwrap();
    }
    let w = q
        .next(&db, 0)
        .unwrap()
        .unwrap()
        .with_repair_scope("scope".into());
    assert!(w.history && w.target == B);
    let fence = db.capture_message_scope(OWNER, B).unwrap();
    demand(&db, &[B]);
    q.advance(
        &db,
        &w,
        Progress::Complete,
        None,
        10,
        Some((&CacheOps::default(), &fence)),
    )
    .unwrap();
    assert!(q.next(&db, 0).unwrap().is_none());
    let next = pass(&db, 3);
    for target in [A, A, B, B] {
        let w = next.next(&db, 0).unwrap().unwrap();
        assert_eq!(w.target, target);
        next.advance(&db, &w, Progress::Failed, None, 10, None)
            .unwrap();
    }
    assert!(next.next(&db, 0).unwrap().is_none());
    db.clear_principal(OWNER).unwrap();
    assert!(!db.message_repairs_pending(OWNER, "scope").unwrap());
    assert!(next.claim_message_repairs(&db, "scope", "").is_err());
}

#[test]
fn authorization_loss_rolls_back_removal_and_work_and_wipe_fences_replay() {
    let db = Storage::open_in_memory().unwrap();
    let proof = db.capture_dialog_scope(OWNER).unwrap();
    let mut ops = CacheOps::default();
    ops.remove_messages.push((A.into(), 7));
    let batch = [(A.into(), ops)];
    let commit = |current| proof.commit_message_updates(&db, "scope", &batch, &[], || current);
    assert!(matches!(
        commit(false),
        Err(StorageError::CacheScopeChanged)
    ));
    assert!(!db.message_repairs_pending(OWNER, "scope").unwrap());
    let tombstones =
        || {
            db.lock().unwrap().query_row(
            "SELECT count(*) FROM message_tombstones WHERE principal=? AND conversation_key=?",
            params![OWNER, A], |row| row.get::<_, i64>(0),
        ).unwrap()
        };
    assert_eq!(tombstones(), 0);
    commit(true).unwrap();
    assert_eq!(tombstones(), 1);
    assert!(db.message_repairs_pending(OWNER, "scope").unwrap());
    db.clear_principal(OWNER).unwrap();
    assert!(matches!(commit(true), Err(StorageError::CacheScopeChanged)));
    assert_eq!(tombstones(), 0);
    assert!(!db.message_repairs_pending(OWNER, "scope").unwrap());
}

#[test]
fn reauthorization_during_history_read_rejects_old_body_proof_and_keeps_work() {
    let db = Storage::open_in_memory().unwrap();
    demand(&db, &[A]);
    let q = pass(&db, 1);
    let journal = q
        .next(&db, 0)
        .unwrap()
        .unwrap()
        .with_repair_scope("scope".into());
    q.advance(&db, &journal, Progress::Complete, None, 1, None)
        .unwrap();
    let history = q
        .next(&db, 0)
        .unwrap()
        .unwrap()
        .with_repair_scope("scope".into());
    let stale = db.capture_message_scope(OWNER, A).unwrap();
    db.mark_rebuild(OWNER, A).unwrap();
    db.save_journal(OWNER, A, 17).unwrap();
    let finish = |proof| {
        q.advance(
            &db,
            &history,
            Progress::Complete,
            None,
            1,
            Some((&CacheOps::default(), proof)),
        )
    };
    assert!(finish(&stale).is_err());
    assert!(db.message_repairs_pending(OWNER, "scope").unwrap());
    finish(&db.capture_message_scope(OWNER, A).unwrap()).unwrap();
    assert!(!db.message_repairs_pending(OWNER, "scope").unwrap());
    assert_eq!(db.load_journal(OWNER, A).unwrap(), Some(17));
}
