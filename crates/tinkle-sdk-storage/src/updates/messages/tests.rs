use super::*;
use crate::cloud::Progress;
use crate::tests::{msg, msg_file};

const OWNER: &str = "user:23";
const A: &str = "target:room:10";
const B: &str = "target:room:20";
const ROOM: &str = "target:room:7";

fn body(id: i64, revision: i64, file: i64) -> CacheOps {
    CacheOps {
        messages: vec![msg(id)],
        message_body_revisions: vec![(id, revision)],
        message_files: vec![msg_file(ROOM, id, "", file)],
        ..Default::default()
    }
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
    db.next_channel_repair(OWNER, "scope", 0)
        .unwrap()
        .unwrap()
        .finish(&db, Some(CacheOps::default()), || true)
        .unwrap();
    let batch = [
        (ROOM.into(), body(1, 4, 41)),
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
