use super::{HistoryDeletionState::*, *};

const P: &str = "user:42";
const T: &str = "target:room:7";

#[test]
fn migration_preserves_exact_intent_and_unsigned_progress_through_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("history");
    let open = || Storage::open(file.to_str().unwrap()).unwrap();
    let db = open();
    db.lock()
        .unwrap()
        .execute_batch("DROP TRIGGER history_deletion_started; DROP TABLE history_deletion_v1;")
        .unwrap();
    db.retain_community(P, "s", 0, &format!("history/{T}"), "key", b"request")
        .unwrap();
    drop(db);
    let db = open();
    let mut row = db.history_deletion(P, "s", 0, T).unwrap().unwrap();
    assert_eq!(row.processed, None);
    assert_eq!(row.body, b"request");
    assert_eq!(row.uuid, "key");
    assert!(db.history_deletion(P, "other", 0, T).unwrap().is_none());
    assert!(db.history_deletion("user:43", "s", 0, T).unwrap().is_none());
    let revision = db.chat_revision(P, 0, None).unwrap();
    row.processed = Some(u64::MAX);
    db.record_history_deletion(P, "s", 0, T, "d", &row).unwrap();
    assert!(db.chat_revision(P, 0, revision).unwrap().is_some());
    drop(db);
    let db = open();
    assert_eq!(db.history_deletion(P, "s", 0, T).unwrap().unwrap(), row);
    assert!(db.message_repairs_pending(P, "d").unwrap());
    assert!(!db.message_repairs_pending(P, "other").unwrap());
    row.state = Rejected;
    assert!(db.record_history_deletion(P, "s", 0, T, "d", &row).is_err());
    assert!(db
        .begin_history_deletion(P, "s", 0, T, "new", b"new")
        .is_err());
    row.state = Completed;
    row.processed = Some(i64::MAX as u64);
    assert!(db.record_history_deletion(P, "s", 0, T, "d", &row).is_err());
    row.processed = Some(u64::MAX);
    db.record_history_deletion(P, "s", 0, T, "d", &row).unwrap();
    db.begin_history_deletion(P, "s", 0, T, "new", b"new")
        .unwrap();
    assert!(db.record_history_deletion(P, "s", 0, T, "d", &row).is_err());
    db.clear_principal(P).unwrap();
    assert!(db.history_deletion(P, "s", 0, T).is_err());
    assert!(db.history_deletion(P, "s", 1, T).unwrap().is_none());
    db.begin_history_deletion(P, "s", 1, T, "key", b"request")
        .unwrap();
    assert!(db.record_history_deletion(P, "s", 0, T, "d", &row).is_err());
}

#[test]
fn repair_failure_rolls_back_completion_and_revision() {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("db").to_str().unwrap()).unwrap();
    db.begin_history_deletion(P, "s", 0, T, "key", b"request")
        .unwrap();
    let row = db.history_deletion(P, "s", 0, T).unwrap().unwrap();
    let revision = db.chat_revision(P, 0, None).unwrap();
    db.lock().unwrap().execute_batch("CREATE TRIGGER reject BEFORE INSERT ON message_repairs_v1 BEGIN SELECT RAISE(ABORT,'reject'); END;").unwrap();
    let mut done = row.clone();
    done.state = Completed;
    done.processed = Some(0);
    assert!(db
        .record_history_deletion(P, "s", 0, T, "d", &done)
        .is_err());
    assert_eq!(db.history_deletion(P, "s", 0, T).unwrap().unwrap(), row);
    assert_eq!(db.chat_revision(P, 0, None).unwrap(), revision);
    assert!(!db.message_repairs_pending(P, "d").unwrap());
}
