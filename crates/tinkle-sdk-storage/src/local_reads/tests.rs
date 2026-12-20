use super::*;
use crate::{cloud::Pass, tests::dlg};

const OWNER: &str = "user:42";
const SOURCE: &str = "deployment";

fn row(space: u8) -> DialogRow {
    let mut row = dlg(7, 3);
    row.origin_stream.clear();
    row.proto = vec![10, 2, 16, 7, 16, 3, 56, space];
    row
}

fn read(db: &Storage, space: Option<i64>) -> LocalDialogPage {
    db.local_dialog_page(OWNER, SOURCE, DialogFilter::Space(space), None, None, 1)
        .unwrap()
}

#[test]
fn space_migration_is_atomic_for_both_retained_versions() {
    for version in [11, 12] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        let open = || Storage::open(path.to_str().unwrap());
        let db = open().unwrap();
        db.upsert_dialog(OWNER, &row(5)).unwrap();
        db.upsert_dialog("user:1", &row(3)).unwrap();
        let revision = db.chat_revision(OWNER, 0, None).unwrap();
        {
            let sql = db.lock().unwrap();
            sql.execute_batch(
                "DROP TRIGGER dialog_changed;
                DROP INDEX dialogs_by_space;
                ALTER TABLE dialogs DROP COLUMN space_id;
                CREATE TRIGGER interrupt BEFORE UPDATE OF space_id ON dialogs
                WHEN NEW.principal='user:1' BEGIN SELECT RAISE(ABORT,'stop'); END;",
            )
            .unwrap();
            sql.execute(
                "UPDATE meta SET value=? WHERE key='schema_version'",
                [version],
            )
            .unwrap();
        }
        drop(db);
        assert!(open().is_err());
        let sql = Connection::open(&path).unwrap();
        assert!(!Storage::has_column(&sql, "dialogs", "space_id").unwrap());
        sql.execute_batch("DROP TRIGGER interrupt").unwrap();
        drop(sql);
        for _ in 0..2 {
            let db = open().unwrap();
            assert_eq!(read(&db, Some(5)).heads.len(), 1);
            assert!(read(&db, Some(3)).heads.is_empty());
            assert_eq!(db.chat_revision(OWNER, 0, None).unwrap(), revision);
            assert!(db.lock().unwrap().query_row("SELECT EXISTS(SELECT 1 FROM dialogs INDEXED BY dialogs_by_space WHERE principal='user:1' AND space_id=3)", [], |r| r.get::<_, bool>(0)).unwrap());
        }
    }
}

#[test]
fn rollback_keeps_membership_and_proof_and_replacement_rejects_old_scan() {
    let db = Storage::open_in_memory().unwrap();
    let pass = Pass {
        principal: OWNER.into(),
        incarnation: 0,
        id: 1,
    };
    let members = [("target:room:7".into(), 5)];
    db.upsert_dialog(OWNER, &row(5)).unwrap();
    pass.begin(&db).unwrap();
    pass.discover_dialogs(&db, SOURCE, &members, true, true, 0)
        .unwrap();
    let fresh = Pass {
        id: 2,
        ..pass.clone()
    };
    fresh.begin(&db).unwrap();
    assert!(pass
        .discover_dialogs(&db, SOURCE, &[], false, false, 0)
        .is_err());
    assert!(fresh
        .discover_dialogs(&db, SOURCE, &[], false, false, 0)
        .is_err());
    let proof = db.capture_dialog_scope(OWNER).unwrap();
    db.lock()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER interrupt BEFORE UPDATE OF complete ON dialog_coverage
        BEGIN SELECT RAISE(ABORT,'stop'); END;",
        )
        .unwrap();
    assert!(fresh
        .discover_dialogs(&db, SOURCE, &members, true, false, 1)
        .is_err());
    assert_eq!(proof, db.capture_dialog_scope(OWNER).unwrap());
    assert!(fresh.next(&db, 1).unwrap().is_none());
    db.lock()
        .unwrap()
        .execute_batch("DROP TRIGGER interrupt")
        .unwrap();
    fresh
        .discover_dialogs(&db, SOURCE, &members, true, false, 1)
        .unwrap();
    assert_eq!(read(&db, None).complete, Some(true));
    assert_ne!(
        db.local_dialog_page(OWNER, "other", DialogFilter::Space(None), None, None, 1)
            .unwrap()
            .complete,
        Some(true)
    );
    let proof = db.capture_dialog_scope(OWNER).unwrap();
    db.lock()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER interrupt AFTER UPDATE ON dialogs
        BEGIN SELECT RAISE(ABORT,'stop'); END;",
        )
        .unwrap();
    assert!(db.upsert_dialog(OWNER, &row(0)).is_err());
    assert_eq!(proof, db.capture_dialog_scope(OWNER).unwrap());
    assert_eq!(read(&db, Some(5)).heads.len(), 1);
    assert!(read(&db, Some(0)).heads.is_empty());
    assert_eq!(read(&db, None).complete, Some(true));
    db.clear_principal(OWNER).unwrap();
    assert_eq!(read(&db, None).complete, None);
    assert!(fresh
        .discover_dialogs(&db, SOURCE, &[], true, false, 1)
        .is_err());
}
