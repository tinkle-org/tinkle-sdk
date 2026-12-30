use super::*;
use crate::tests::{dlg, msg};

const P: &str = "user:42";
const DM: &str = "target:user:7";
const ROOM: &str = "target:room:7";

fn human(db: &Storage, session: &str, fresh: bool) -> Result<Inbox, StorageError> {
    Inbox::claim(
        db,
        42,
        "trust",
        Consumer::Human {
            session,
            repairs: "installation",
        },
        db.cache_principal_incarnation(P)?,
        fresh,
        || true,
    )
}

fn install_cut(db: &Storage, inbox: &Inbox, cut: &[u8]) -> Position {
    let record = inbox.record(db).unwrap();
    let Phase::Setup(reason, attempt) = record.phase else {
        panic!("expected setup")
    };
    assert!(inbox
        .pin_offer(db, &record, u64::MAX, cut, || true)
        .unwrap());
    let next = Position {
        generation: u64::MAX,
        checkpoint: cut.into(),
        reason,
        baseline: cut.into(),
    };
    inbox
        .commit(
            db,
            record.position.as_ref(),
            &next,
            Delivery::Baseline(reason, attempt),
            || true,
        )
        .unwrap();
    next
}

fn added(id: i64, rev: i64) -> CacheOps {
    CacheOps {
        messages: vec![MessageRow {
            from_id: 7,
            peer_kind: "user".into(),
            origin_stream: DM.into(),
            conversation_key: DM.into(),
            body: format!("body {rev}"),
            ..msg(id)
        }],
        incoming_text: Some("trust".into()),
        message_body_revisions: vec![(id, rev)],
        ..Default::default()
    }
}

fn count(db: &Storage, table: &str) -> i64 {
    db.lock()
        .unwrap()
        .query_row(
            &format!("SELECT count(*) FROM {table} WHERE principal=?"),
            [P],
            |r| r.get(0),
        )
        .unwrap()
}

#[test]
fn first_setup_is_fixed_across_reopen_and_lost_state_needs_a_decision() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("db");
    let open = || Storage::open(file.to_str().unwrap()).unwrap();
    let db = open();
    let first = human(&db, "first", true).unwrap();
    let record = first.record(&db).unwrap();
    assert!(matches!(record.phase, Phase::Setup(Reason::Initial, _)));
    assert!(first
        .pin_offer(&db, &record, u64::MAX, b"original", || true)
        .unwrap());
    assert!(human(&db, "other-device", false).is_err());
    assert!(Inbox::claim(
        &db,
        42,
        "other",
        Consumer::Bot(Arc::new(|| true)),
        0,
        true,
        || true
    )
    .is_err());
    drop(db);
    let db = open();
    let worker = human(&db, "first", false).unwrap();
    assert!(first.record(&db).is_err());
    assert!(worker.record(&db).unwrap() == record);
    assert!(!worker
        .pin_offer(&db, &record, u64::MAX, b"new", || true)
        .unwrap());
    assert!(!worker
        .pin_offer(&db, &record, 1, b"original", || true)
        .unwrap());
    let cut = install_cut(&db, &worker, b"original");
    let resume = human(&db, "first", true).unwrap();
    assert!(resume.record(&db).unwrap().position == Some(cut));
    db.clear_principal(P).unwrap();
    assert!(resume.record(&db).is_err());
    let lost = human(&db, "first", false).unwrap();
    let Phase::Gap(id) = lost.record(&db).unwrap().phase else {
        panic!()
    };
    assert!(lost.accept_gap(&db, id + 1, || true).is_err());
    assert!(lost.accept_gap(&db, id, || false).is_err());
    lost.accept_gap(&db, id, || true).unwrap();
    assert!(lost.accept_gap(&db, id, || true).is_err());
    let pending = lost.record(&db).unwrap();
    drop(db);
    let db = open();
    let again = human(&db, "first", false).unwrap();
    assert!(again.record(&db).unwrap() == pending);
    assert!(install_cut(&db, &again, b"replacement").reason == Reason::Gap);
}

#[test]
fn gap_invalidates_only_direct_coverage_and_arms_authorized_repair_atomically() {
    let db = Storage::open_in_memory().unwrap();
    let inbox = human(&db, "first", true).unwrap();
    let old = install_cut(&db, &inbox, b"initial");
    db.save_journal(P, DM, 77).unwrap();
    db.save_journal(P, ROOM, 88).unwrap();
    db.hydrate_dialog_snapshot_fenced(
        P,
        &[
            dlg(7, 0),
            DialogRow {
                peer_kind: "user".into(),
                origin_stream: DM.into(),
                ..dlg(7, 0)
            },
        ],
        &[],
        &CacheOps::default(),
        &db.capture_dialog_scope(P).unwrap(),
    )
    .unwrap();
    let gap = inbox
        .require_gap(&db, &inbox.record(&db).unwrap(), || true)
        .unwrap();
    inbox.accept_gap(&db, gap, || true).unwrap();
    let record = inbox.record(&db).unwrap();
    let Phase::Setup(Reason::Gap, attempt) = record.phase else {
        panic!()
    };
    let next = Position {
        generation: 3,
        checkpoint: b"new".to_vec(),
        baseline: b"new".to_vec(),
        reason: Reason::Gap,
    };
    assert!(inbox.pin_offer(&db, &record, 3, b"new", || true).unwrap());
    assert!(inbox
        .commit(
            &db,
            Some(&old),
            &next,
            Delivery::Baseline(Reason::Initial, attempt),
            || true
        )
        .is_err());
    let commit = |allow| {
        inbox.commit(
            &db,
            Some(&old),
            &next,
            Delivery::Baseline(Reason::Gap, attempt),
            || allow,
        )
    };
    assert!(commit(false).is_err());
    assert_eq!(count(&db, "message_repairs_v1"), 0);
    assert!(inbox.record(&db).unwrap() == record);
    commit(true).unwrap();
    assert_eq!(count(&db, "message_repairs_v1"), 1);
    let rows = db.list_dialogs(P, 10).unwrap();
    assert_eq!(rows.len(), 2);
    for d in rows {
        assert_eq!(d.read_state_pending, d.peer_kind == "user");
    }
    assert_eq!(db.load_journal(P, DM).unwrap(), Some(77));
    assert_eq!(db.load_journal(P, ROOM).unwrap(), Some(88));
}

#[test]
fn projection_and_progress_rollback_together_and_advance_has_no_effect() {
    let db = Storage::open_in_memory().unwrap();
    let inbox = human(&db, "first", true).unwrap();
    let cut = install_cut(&db, &inbox, b"cut");
    let proof = db.try_capture_live_message_scope(P).unwrap().unwrap();
    let a = Position {
        checkpoint: b"after".into(),
        ..cut.clone()
    };
    let b = Position {
        checkpoint: b"end".into(),
        ..a.clone()
    };
    let ops = added(9, 1);
    let apply = |allow| inbox.commit(&db, Some(&cut), &a, Delivery::Human(&proof, &ops), || allow);
    assert!(apply(false).is_err());
    assert_eq!(count(&db, "incoming_arrivals_v1"), 0);
    assert!(db.cached_message_ids(P, DM).unwrap().is_empty());
    assert!(inbox.record(&db).unwrap().position.as_ref() == Some(&cut));
    apply(true).unwrap();
    assert!(apply(true).is_err());
    assert!(inbox
        .commit(&db, Some(&cut), &b, Delivery::Advance, || true)
        .is_err());
    assert!(inbox
        .commit(&db, Some(&a), &a, Delivery::Advance, || true)
        .is_err());
    let revision = db.chat_revision(P, 0, None).unwrap();
    inbox
        .commit(&db, Some(&a), &b, Delivery::Advance, || true)
        .unwrap();
    assert_eq!(db.chat_revision(P, 0, None).unwrap(), revision);
    assert_eq!(count(&db, "incoming_arrivals_v1"), 1);
    assert_eq!(db.cached_message_ids(P, DM).unwrap(), [9]);
    assert_eq!(db.load_journal(P, DM).unwrap(), None);
    assert_eq!(count(&db, "recipient_updates_v1"), 0);
    assert_eq!(count(&db, "bot_inbox_v1"), 0);
    db.clear_principal(P).unwrap();
    assert_eq!(count(&db, "incoming_arrivals_v1"), 0);
    assert_eq!(count(&db, "incoming_stream_v1"), 0);
}

#[test]
fn one_unread_invalidation_and_no_new_arrival_after_duplicate_or_edit() {
    let db = Storage::open_in_memory().unwrap();
    let inbox = human(&db, "first", true).unwrap();
    let mut pos = install_cut(&db, &inbox, b"cut");
    let apply_dialog = |unread_count| {
        let row = DialogRow {
            peer_kind: "user".into(),
            origin_stream: DM.into(),
            unread_count,
            ..dlg(7, 0)
        };
        db.hydrate_dialog_snapshot_fenced(
            P,
            &[row],
            &[],
            &CacheOps::default(),
            &db.capture_dialog_scope(P).unwrap(),
        )
        .unwrap();
    };
    apply_dialog(0);
    let proof = db.try_capture_live_message_scope(P).unwrap().unwrap();
    let mut apply = |id, rev| {
        let next = Position {
            checkpoint: vec![id],
            ..pos.clone()
        };
        let changed = inbox
            .commit(
                &db,
                Some(&pos),
                &next,
                Delivery::Human(&proof, &added(9, rev)),
                || true,
            )
            .unwrap();
        pos = next;
        changed
    };
    assert!(apply(1, 1));
    let dialog = db.list_dialogs(P, 1).unwrap().pop().unwrap();
    assert!(dialog.read_state_pending);
    assert_eq!(dialog.unread_count, 0);
    apply_dialog(1);
    let before = db.chat_revision(P, 0, None).unwrap();
    assert!(!apply(2, 1));
    assert_eq!(db.chat_revision(P, 0, None).unwrap(), before);
    assert!(apply(3, 2));
    let edited = db.chat_revision(P, 0, None).unwrap();
    assert_ne!(edited, before);
    assert!(!apply(4, 1));
    assert_eq!(db.chat_revision(P, 0, None).unwrap(), edited);
    let dialog = db.list_dialogs(P, 1).unwrap().pop().unwrap();
    assert_eq!(dialog.unread_count, 1);
    assert!(!dialog.read_state_pending);
    assert_eq!(count(&db, "incoming_arrivals_v1"), 1);
    assert_eq!(db.get_messages(P, DM, 2, None).unwrap()[0].body, "body 2");

    let next = Position {
        checkpoint: vec![5],
        ..pos.clone()
    };
    let mut conflicting = added(9, 3);
    conflicting.messages[0].accept_seq = Some(10);
    assert!(inbox
        .commit(
            &db,
            Some(&pos),
            &next,
            Delivery::Human(&proof, &conflicting),
            || true
        )
        .is_err());
    assert!(inbox.record(&db).unwrap().position == Some(pos));
    assert_eq!(db.chat_revision(P, 0, None).unwrap(), edited);
}

#[test]
fn withdrawal_wins_over_held_stream_and_identical_positions_are_not_shared() {
    let db = Storage::open_in_memory().unwrap();
    let first = human(&db, "enrolled", true).unwrap();
    let cut = install_cut(&db, &first, b"cut");
    let next = Position {
        checkpoint: b"next".into(),
        ..cut.clone()
    };
    let proof = db.try_capture_live_message_scope(P).unwrap().unwrap();
    let ops = added(9, 1);
    let other = Storage::open_in_memory().unwrap();
    let worker = human(&other, "second", true).unwrap();
    install_cut(&other, &worker, b"cut");
    assert!(first
        .commit(
            &other,
            Some(&cut),
            &next,
            Delivery::Human(&proof, &ops),
            || true
        )
        .is_err());
    assert!(worker
        .commit(
            &other,
            Some(&cut),
            &next,
            Delivery::Human(&proof, &ops),
            || true
        )
        .is_err());
    proof
        .persist_delivery(&db, "installation", &[], &[], &[DM.into()], || true)
        .unwrap();
    assert!(first
        .commit(
            &db,
            Some(&cut),
            &next,
            Delivery::Human(&proof, &ops),
            || true
        )
        .is_err());
    assert!(first.record(&db).unwrap().position == Some(cut));
    assert_eq!(count(&db, "messages"), 0);
    assert_eq!(count(&db, "incoming_arrivals_v1"), 0);
}

#[test]
fn migration_preserves_journals_and_refuses_missing_recovery_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let id = db.authored_cache_identity().unwrap();
    db.save_journal(P, ROOM, 19).unwrap();
    db.lock().unwrap().execute_batch(
        "DROP TABLE incoming_stream_v1; DROP TABLE incoming_arrivals_v1; DROP TABLE bot_inbox_v1;
         UPDATE meta SET value=14 WHERE key='schema_version';
         CREATE TRIGGER interrupt BEFORE UPDATE ON meta
         WHEN NEW.key='schema_version' AND CAST(NEW.value AS INTEGER)>14
         BEGIN SELECT RAISE(ABORT,'interrupted'); END;").unwrap();
    drop(db);
    assert!(Storage::open_existing(path, &id).is_err());
    let conn = Connection::open(path).unwrap();
    assert!(!conn.table_exists(None, "incoming_stream_v1").unwrap());
    conn.execute_batch("DROP TRIGGER interrupt").unwrap();
    drop(conn);
    let db = Storage::open_existing(path, &id).unwrap();
    assert_eq!(db.load_journal(P, ROOM).unwrap(), Some(19));
    assert_eq!(count(&db, "incoming_stream_v1"), 0);
    db.lock()
        .unwrap()
        .execute_batch("DROP TABLE bot_inbox_v1")
        .unwrap();
    drop(db);
    assert!(Storage::open_existing(path, &id).is_err());
}

#[test]
fn claims_reject_wrong_database_purpose_before_any_consumer_exists() {
    let cache = Storage::open_in_memory().unwrap();
    let (_dir, bot) = test_bot_db();
    let bot = bot.storage();
    assert!(matches!(
        Inbox::claim(
            &cache,
            42,
            "test",
            Consumer::Bot(Arc::new(|| true)),
            0,
            true,
            || true
        ),
        Err(StorageError::CacheScopeChanged)
    ));
    assert!(matches!(
        human(bot, "first", true),
        Err(StorageError::CacheScopeChanged)
    ));
    assert_eq!(count(&cache, "incoming_stream_v1"), 0);
    assert_eq!(count(bot, "incoming_stream_v1"), 0);
}

#[test]
fn a_position_without_its_wire_identity_cannot_reopen_as_empty() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inbox");
    let database = create_bot_inbox(&path).unwrap();
    let db = database.storage();
    let inbox = test_bot(db);
    install_cut(db, &inbox, b"empty-cut");
    db.lock()
        .unwrap()
        .execute("DELETE FROM meta WHERE key='media_encoding'", [])
        .unwrap();
    assert!(matches!(
        inbox.record(db),
        Err(StorageError::CacheScopeChanged)
    ));
    assert!(matches!(
        inbox.next_work(db),
        Err(StorageError::CacheScopeChanged)
    ));
    assert!(matches!(
        Inbox::claim(
            db,
            42,
            "test",
            Consumer::Bot(Arc::new(|| true)),
            0,
            false,
            || true
        ),
        Err(StorageError::CacheScopeChanged)
    ));
    drop(database);
    assert!(matches!(
        reopen_bot_inbox(&path),
        Err(StorageError::Corrupt(_))
    ));
    assert!(matches!(
        Storage::open(path.to_str().unwrap()),
        Err(StorageError::Corrupt(_))
    ));
}

#[test]
fn an_inbox_without_its_purpose_marker_cannot_be_used_or_reopened() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inbox");
    let database = create_bot_inbox(&path).unwrap();
    let db = database.storage();
    let inbox = test_bot(db);
    db.lock()
        .unwrap()
        .execute("DELETE FROM meta WHERE key='bot_inbox_purpose'", [])
        .unwrap();
    assert!(matches!(
        inbox.record(db),
        Err(StorageError::CacheScopeChanged)
    ));
    drop(database);
    assert!(matches!(
        reopen_bot_inbox(&path),
        Err(StorageError::Corrupt(_))
    ));
    assert!(matches!(
        Storage::open(path.to_str().unwrap()),
        Err(StorageError::Corrupt(_))
    ));
}

#[test]
fn rotation_reclaims_only_direct_repairs_for_the_same_session() {
    let db = Storage::open_in_memory().unwrap();
    let first = human(&db, "same", true).unwrap();
    let cut = install_cut(&db, &first, b"cut");
    let next = Position {
        checkpoint: b"next".to_vec(),
        ..cut.clone()
    };
    let proof = db.try_capture_live_message_scope(P).unwrap().unwrap();
    first
        .commit(
            &db,
            Some(&cut),
            &next,
            Delivery::Human(&proof, &added(1, 1)),
            || true,
        )
        .unwrap();
    db.lock()
        .unwrap()
        .execute(
            "INSERT INTO message_repairs_v1 VALUES(?,?,?,NULL)",
            params![P, "installation", ROOM],
        )
        .unwrap();
    let claim = |session| {
        Inbox::claim(
            &db,
            42,
            "trust",
            Consumer::Human {
                session,
                repairs: "rotated",
            },
            0,
            false,
            || true,
        )
    };
    assert!(claim("different").is_err());
    assert!(!db.message_repairs_pending(P, "rotated").unwrap());
    let rotated = claim("same").unwrap();
    assert!(first.record(&db).is_err());
    assert!(rotated.record(&db).unwrap().position == Some(next));
    let repaired: String=db.lock().unwrap().query_row(
        "SELECT group_concat(target) FROM message_repairs_v1 WHERE deployment='rotated' AND pass IS NULL",[],|r|r.get(0)
    ).unwrap();
    assert_eq!(repaired, DM);
}

#[test]
fn retirement_before_transaction_commit_cannot_acknowledge_or_settle_work() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (_dir, database) = test_bot_db();
    let db = database.storage();
    let live = Arc::new(AtomicBool::new(true));
    let guard = live.clone();
    let inbox = Inbox::claim(
        db,
        42,
        "test",
        Consumer::Bot(Arc::new(move || guard.load(Ordering::SeqCst))),
        0,
        true,
        || true,
    )
    .unwrap();
    let cut = install_cut(db, &inbox, b"cut");
    let next = Position {
        checkpoint: b"next".to_vec(),
        ..cut.clone()
    };
    let message = Message {
        from_id: 7,
        message_id: 8,
        accept_seq: Some(2),
        message: "inbox".into(),
        target: Some(tinkle_sdk_schema::sync::target_from_parts("user", 7).unwrap()),
        ..Default::default()
    };
    let result = inbox.commit(db, Some(&cut), &next, Delivery::Bot(&message), || {
        live.store(false, Ordering::SeqCst);
        true
    });
    assert!(matches!(result, Err(StorageError::CacheScopeChanged)));
    assert_eq!(count(db, "bot_inbox_v1"), 0);
    let replacement = test_bot(db);
    assert!(replacement.record(db).unwrap().position == Some(cut));
}

#[test]
fn process_exit_cannot_separate_bot_work_from_the_checkpoint() {
    const KEY: &str = "TINKLE_TEST_BOT_COMMIT_EXIT";
    if let Ok(phase) = std::env::var(KEY) {
        let database = create_bot_inbox(Path::new("bot.db")).unwrap();
        let db = database.storage();
        let inbox = test_bot(db);
        let cut = install_cut(db, &inbox, b"cut");
        let next = Position {
            checkpoint: b"end".into(),
            ..cut.clone()
        };
        let message = Message {
            message_id: 4,
            from_id: 7,
            target: Some(tinkle_sdk_schema::sync::target_from_parts("user", 7).unwrap()),
            message: "/start".into(),
            accept_seq: Some(1),
            ..Default::default()
        };
        inbox
            .commit(db, Some(&cut), &next, Delivery::Bot(&message), || {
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
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "incoming::tests::process_exit_cannot_separate_bot_work_from_the_checkpoint",
            ])
            .env(KEY, phase)
            .current_dir(dir.path())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(code));
        let database = reopen_bot_inbox(&dir.path().join("bot.db")).unwrap();
        let db = database.storage();
        let inbox = test_bot(db);
        let pos = inbox.record(db).unwrap().position.unwrap();
        assert_eq!(
            pos.checkpoint,
            if phase == "before" { b"cut" } else { b"end" }
        );
        assert_eq!(inbox.next_work(db).unwrap().is_some(), phase == "after");
        assert_eq!(count(db, "messages"), 0);
    }
}
