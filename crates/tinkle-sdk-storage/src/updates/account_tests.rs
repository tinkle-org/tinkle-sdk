use super::*;
use crate::{
    directory::{DirectoryChange as D, DirectoryPeer},
    preferences::Value,
    self_profile::ProfileRow,
};

const P: &str = "user:42";

fn pass(db: &Storage, p: &str, id: i64) -> Pass {
    let pass = Pass {
        principal: p.into(),
        id,
        incarnation: db.principal_cache_incarnation(p).unwrap(),
    };
    pass.begin(db).unwrap();
    pass
}
fn cut(db: &Storage, pass: &Pass, deployment: &str) {
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        pass.position(db, deployment)
            .unwrap()
            .commit(db, change, || true)
            .unwrap();
    }
}
fn work(scope: &str) -> AccountWithdrawal {
    AccountWithdrawal {
        scope: scope.into(),
        profile_deployment: "trust".into(),
        enrollment: scope.into(),
        contacts: true,
        blocked: true,
        all_users: true,
        users: BTreeSet::from([7]),
        profile: true,
        slots: BTreeSet::from([4, 8, 10, 11, 12]),
    }
}

#[test]
fn protected_cut_reopens_only_for_its_original_store_and_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let database = db.authored_cache_identity().unwrap();
    let q = pass(&db, P, 1);
    let capture = || {
        q.protected_position(&db, "installation", "profile", &database)
            .unwrap()
    };
    let commit = |scope, accept| {
        let mut account = work(scope);
        account.slots = (1..=12).collect();
        capture().commit(
            &db,
            Transition::AccountCut {
                next: b"held",
                account: &account,
            },
            || accept,
        )
    };
    assert!(commit("another", true).is_err());
    assert!(commit("profile", false).is_err());
    assert!(capture().pending() == Pending::None);
    commit("profile", true).unwrap();
    drop(db);

    let db = open();
    let q = pass(&db, P, 2);
    let other = Storage::open_in_memory().unwrap();
    let replacement = other.authored_cache_identity().unwrap();
    let read = || q.protected_position(&db, "installation", "profile", &database);
    let held = read().unwrap();
    assert!(held.pending() == Pending::Build && held.checkpoint().is_none());
    assert!(q
        .protected_position(&db, "installation", "other", &database)
        .is_err());
    assert!(q
        .protected_position(&db, "installation", "profile", &replacement)
        .is_err());
    assert!(q
        .protected_position(&db, "other", "profile", &database)
        .is_err());
    let lost = pass(&other, P, 1);
    assert!(lost
        .protected_position(&other, "installation", "profile", &database)
        .is_err());
    db.lock()
        .unwrap()
        .execute(
            "UPDATE recipient_account_scope_v1 SET scope='replacement' WHERE principal=?",
            [P],
        )
        .unwrap();
    assert!(read().is_err());
    assert!(held
        .withdraw_account(&db, &work("replacement"), || true)
        .is_err());
    assert!(q.position(&db, "installation").unwrap().pending() == Pending::Build);
}

fn value(slot: u8) -> Value {
    Value {
        slot,
        payload: vec![1],
        gallery_revision: (slot == 11).then_some(9),
    }
}
fn seed(db: &Storage, p: &str, s: &str) {
    let mut key = db.directory_fence(p, s).unwrap();
    for change in [
        D::Contacts(Some(vec![]), vec![7]),
        D::Saved(Some(vec![])),
        D::Blocked(Some(vec![]), vec![]),
        D::Users(vec![DirectoryPeer {
            id: 7,
            basic: Some(vec![1]),
            extended: Some(vec![2]),
        }]),
    ] {
        key = db.commit_directory(key, change).unwrap();
    }
    db.commit_preferences(
        &db.preference_snapshot(p, s).unwrap(),
        "socket",
        &(1..=12).map(value).collect::<Vec<_>>(),
    )
    .unwrap();
    db.commit_profile(
        db.profile_slot(p, "trust", s).unwrap(),
        Some(ProfileRow {
            phone: "+12345678".into(),
            display_name: "Owner".into(),
            username: Some("owner".into()),
            about: Some("private".into()),
        }),
    )
    .unwrap();
}
fn page(db: &Storage, pass: &Pass, d: &str, s: &str) {
    pass.position(db, d)
        .unwrap()
        .commit(
            db,
            Transition::Page {
                next: b"next",
                partial: false,
                applied: &Applied {
                    account: Some(work(s)),
                    ..Default::default()
                },
            },
            || true,
        )
        .unwrap();
}
fn repair(db: &Storage, p: &str, s: &str) {
    let mut key = db.directory_fence(p, s).unwrap();
    for change in [
        D::Contacts(Some(vec![]), vec![]),
        D::Saved(Some(vec![])),
        D::Blocked(Some(vec![]), vec![]),
        D::Users(vec![DirectoryPeer {
            id: 7,
            basic: Some(vec![]),
            extended: Some(vec![]),
        }]),
    ] {
        key = db.commit_directory(key, change).unwrap();
    }
    db.commit_preferences(
        &db.preference_snapshot(p, s).unwrap(),
        "new",
        &[4, 8, 10, 11, 12].map(value),
    )
    .unwrap();
    db.commit_profile(
        db.profile_slot(p, "trust", s).unwrap(),
        Some(ProfileRow {
            phone: "+12345678".into(),
            display_name: "New".into(),
            username: None,
            about: None,
        }),
    )
    .unwrap();
}

#[test]
fn hidden_owner_read_survives_reopen_but_not_a_new_invalidation() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let open = || Storage::open(file.to_str().unwrap()).unwrap();
    let db = open();
    let a = pass(&db, P, 1);
    cut(&db, &a, "a");
    seed(&db, P, "scope");
    let request = AccountWithdrawal {
        scope: "scope".into(),
        profile_deployment: "trust".into(),
        enrollment: "scope".into(),
        profile: true,
        ..Default::default()
    };
    let slot = |db: &Storage| db.profile_slot(P, "trust", "scope").unwrap();
    let withdraw = |db: &Storage, a: &Pass| {
        a.position(db, "a")
            .unwrap()
            .withdraw_account(db, &request, || true)
            .unwrap();
    };
    let finish = |db: &Storage, a: &Pass| {
        a.position(db, "a")
            .unwrap()
            .commit(db, Transition::Scanned, || true)
    };
    let stale = slot(&db);
    withdraw(&db, &a);
    assert!(db.commit_profile_read(stale, None, || true).is_err());
    db.commit_profile(slot(&db), None).unwrap();
    db.commit_profile_read(db.profile_slot(P, "trust", "other").unwrap(), None, || true)
        .unwrap();
    assert!(finish(&db, &a).is_err());
    let before = slot(&db).revision;
    assert!(db.commit_profile_read(slot(&db), None, || false).is_err());
    assert_eq!(slot(&db).revision, before);
    assert!(finish(&db, &a).is_err());
    db.commit_profile_read(slot(&db), None, || true).unwrap();
    db.invalidate_profile(P, "trust", "scope").unwrap();
    assert!(finish(&db, &a).is_err());
    db.commit_profile_read(slot(&db), None, || true).unwrap();
    drop(db);
    let db = open();
    let a = pass(&db, P, 2);
    assert!(slot(&db).row.is_none());
    finish(&db, &a).unwrap();
    withdraw(&db, &a);
    assert!(finish(&db, &a).is_err());
    let late = slot(&db);
    db.clear_principal(P).unwrap();
    assert!(db.commit_profile_read(late, None, || true).is_err());
    let count: i64 = db
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM self_profile_hidden_v1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn recipient_account_restart_reset_repair_and_wipe_keep_scopes_and_journals_separate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let a = pass(&db, P, 1);
    let b = pass(&db, "user:43", 1);
    for (pass, d, s) in [
        (&a, "a", "scope-a"),
        (&a, "b", "scope-b"),
        (&b, "a", "scope-a"),
    ] {
        cut(&db, pass, d);
        seed(&db, &pass.principal, s);
        page(&db, pass, d, s);
    }
    db.save_journal(P, "target:user:7", 93).unwrap();
    drop(db);
    let db = open();
    let a = pass(&db, P, 2);
    let read = || a.position(&db, "a").unwrap();
    assert_eq!(read().checkpoint(), Some(b"next".as_slice()));
    assert_eq!(
        read().account_repair(&db).unwrap(),
        (true, true, true, true)
    );
    assert!(read().commit(&db, Transition::Scanned, || true).is_err());
    let old_profile = db.profile_slot(P, "trust", "scope-a").unwrap();
    assert!(old_profile.row.is_none());
    // An unrelated write cannot settle a withdrawn preference or profile.
    db.commit_preferences(
        &db.preference_snapshot(P, "scope-a").unwrap(),
        "unrelated",
        &[value(1)],
    )
    .unwrap();
    assert!(read().commit(&db, Transition::Scanned, || true).is_err());
    repair(&db, P, "scope-a");
    read().commit(&db, Transition::Scanned, || true).unwrap();
    repair(&db, P, "scope-b");
    repair(&db, "user:43", "scope-a");
    let other_revision = db.directory_revision(P, "scope-b").unwrap();
    assert_eq!(
        read().account_repair(&db).unwrap(),
        (false, false, false, false)
    );
    let stale = read();
    let directory = db.directory_fence(P, "scope-a").unwrap();
    let preferences = db.preference_snapshot(P, "scope-a").unwrap();
    let profile = db.profile_slot(P, "trust", "scope-a").unwrap();
    read()
        .commit(&db, Transition::Reset(b"reset"), || true)
        .unwrap();
    assert!(read().pending() == Pending::Build && read().checkpoint().is_none());
    assert!(read().commit(&db, Transition::Scanned, || true).is_err());
    assert!(stale
        .commit(&db, Transition::Reset(b"late"), || true)
        .is_err());
    assert!(db
        .commit_directory(directory, D::Saved(Some(vec![])))
        .is_err());
    assert!(db
        .commit_preferences(&preferences, "late", &[value(10)])
        .is_err());
    assert!(db
        .commit_profile(
            profile,
            Some(ProfileRow {
                phone: "late".into(),
                display_name: "late".into(),
                username: None,
                about: None
            })
        )
        .is_err());
    assert!(db
        .profile_slot(P, "trust", "scope-a")
        .unwrap()
        .row
        .is_none());
    assert_eq!(db.load_journal(P, "target:user:7").unwrap(), Some(93));
    assert_eq!(db.directory_revision(P, "scope-b").unwrap(), other_revision);
    assert!(db
        .preference_snapshot(P, "scope-b")
        .unwrap()
        .entry(10)
        .unwrap()
        .payload()
        .is_some());
    assert!(db
        .profile_slot(P, "trust", "scope-b")
        .unwrap()
        .row
        .is_some());
    assert!(db
        .profile_slot("user:43", "trust", "scope-a")
        .unwrap()
        .row
        .is_some());
    // Reset only touched enrollment a; both other progress domains retain their work.
    assert_eq!(
        a.position(&db, "b").unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    assert_eq!(
        b.position(&db, "a").unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    assert!(a.position(&db, "b").unwrap().account_repair(&db).unwrap().0);
    let held = a.position(&db, "b").unwrap();
    db.clear_principal(P).unwrap();
    assert!(held
        .commit(&db, Transition::Reset(b"late"), || true)
        .is_err());
    let fresh = pass(&db, P, 3);
    let pos = fresh.position(&db, "a").unwrap();
    assert_eq!(
        pos.account_repair(&db).unwrap(),
        (false, false, false, false)
    );
    assert!(pos.checkpoint().is_none());
    assert!(b.position(&db, "a").unwrap().account_repair(&db).unwrap().0);
}

#[test]
fn recipient_account_failures_and_stale_workers_cannot_publish_or_change_binding() {
    let db = Storage::open_in_memory().unwrap();
    let a = pass(&db, P, 1);
    cut(&db, &a, "a");
    seed(&db, P, "scope-a");
    let before = db.directory_revision(P, "scope-a").unwrap();
    db.lock().unwrap().execute_batch("CREATE TRIGGER fail_account_progress BEFORE UPDATE ON recipient_updates_v1 BEGIN SELECT RAISE(ABORT,'stop'); END;").unwrap();
    let applied = Applied {
        account: Some(work("scope-a")),
        ..Default::default()
    };
    let transition = || Transition::Page {
        next: b"next",
        partial: false,
        applied: &applied,
    };
    assert!(a
        .position(&db, "a")
        .unwrap()
        .commit(&db, transition(), || true)
        .is_err());
    assert_eq!(db.directory_revision(P, "scope-a").unwrap(), before);
    assert_eq!(
        a.position(&db, "a").unwrap().account_repair(&db).unwrap(),
        (false, false, false, false)
    );
    db.lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_account_progress")
        .unwrap();
    let held = a.position(&db, "a").unwrap();
    let newer = pass(&db, P, 2);
    assert!(held.commit(&db, transition(), || true).is_err());
    page(&db, &newer, "a", "scope-a");
    let replaced = Applied {
        account: Some(work("other-enrollment")),
        ..Default::default()
    };
    assert!(newer
        .position(&db, "a")
        .unwrap()
        .commit(
            &db,
            Transition::Page {
                next: b"stolen",
                partial: false,
                applied: &replaced
            },
            || true
        )
        .is_err());
    assert_eq!(db.directory_revision(P, "other-enrollment").unwrap(), 0);
    assert_eq!(
        newer.position(&db, "a").unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    assert!(newer
        .position(&db, "a")
        .unwrap()
        .commit(
            &db,
            Transition::Page {
                next: b"next",
                partial: true,
                applied: &applied
            },
            || true
        )
        .is_err());
}

#[test]
fn recipient_withdrawal_rejects_nul_in_profile_scope_keys() {
    let db = Storage::open_in_memory().unwrap();
    let pass = pass(&db, P, 1);
    cut(&db, &pass, "a");
    for (deployment, enrollment) in [("bad\0trust", "scope-a"), ("trust", "bad\0scope")] {
        let mut withdrawal = work("scope-a");
        withdrawal.profile_deployment = deployment.into();
        withdrawal.enrollment = enrollment.into();
        assert!(matches!(
            pass.position(&db, "a")
                .unwrap()
                .withdraw_account(&db, &withdrawal, || true),
            Err(StorageError::InvalidInput(_))
        ));
    }
    assert_eq!(db.directory_revision(P, "scope-a").unwrap(), 0);
}

#[test]
fn recipient_account_blocked_page_retry_survives_reopen_and_completed_repair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let a = pass(&db, P, 1);
    cut(&db, &a, "a");
    seed(&db, P, "scope-a");
    let pos = a
        .position(&db, "a")
        .unwrap()
        .withdraw_account(&db, &work("scope-a"), || true)
        .unwrap();
    assert!(pos.pending() == Pending::Refresh && pos.partial());
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    assert!(pos.commit(&db, Transition::Scanned, || true).is_err());
    drop(db);
    let db = open();
    let a = pass(&db, P, 2);
    let pos = a.position(&db, "a").unwrap();
    assert!(pos.pending() == Pending::Refresh && pos.partial());
    repair(&db, P, "scope-a");
    pos.commit(&db, Transition::Scanned, || true).unwrap();
    let pos = a.position(&db, "a").unwrap();
    assert!(pos.pending() == Pending::None && pos.partial());
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    assert_eq!(
        pos.account_repair(&db).unwrap(),
        (false, false, false, false)
    );
}

#[test]
fn recipient_account_negative_backlog_coalesces_without_losing_new_peers() {
    let db = Storage::open_in_memory().unwrap();
    let a = pass(&db, P, 1);
    cut(&db, &a, "a");
    for first in [100, 132, 164, 196, 228] {
        let mut work = work("scope-a");
        work.users = (first..first + 32).collect();
        a.position(&db, "a")
            .unwrap()
            .withdraw_account(&db, &work, || true)
            .unwrap();
    }
    let conn = db.lock().unwrap();
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM recipient_account_work_v1 WHERE principal=?",
            [P],
            |r| r.get(0),
        )
        .unwrap();
    assert!(count < 32);
    let count:i64 = conn.query_row("SELECT count(*) FROM directory_v1 WHERE principal=? AND user_id>0 AND basic IS NULL AND extended IS NULL",[P],|r|r.get(0)).unwrap();
    assert_eq!(count, 160);
    drop(conn);
    assert_eq!(
        a.position(&db, "a").unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
}

#[test]
fn recipient_account_initial_and_replacement_cuts_require_a_full_domain_rebuild() {
    let db = Storage::open_in_memory().unwrap();
    let a = pass(&db, P, 1);
    seed(&db, P, "scope-a");
    let mut work = work("scope-a");
    assert!(a
        .position(&db, "a")
        .unwrap()
        .commit(
            &db,
            Transition::AccountCut {
                next: b"initial",
                account: &work
            },
            || true
        )
        .is_err());
    work.slots = (1..=12).collect();
    a.position(&db, "a")
        .unwrap()
        .commit(
            &db,
            Transition::AccountCut {
                next: b"initial",
                account: &work,
            },
            || true,
        )
        .unwrap();
    let read = || a.position(&db, "a").unwrap();
    assert!(read().pending() == Pending::Build && read().checkpoint().is_none());
    assert!(db
        .profile_slot(P, "trust", "scope-a")
        .unwrap()
        .row
        .is_none());
    assert!((1..=12).all(|s| db
        .preference_snapshot(P, "scope-a")
        .unwrap()
        .entry(s)
        .unwrap()
        .payload()
        .is_none()));
    assert!(read().commit(&db, Transition::Scanned, || true).is_err());
    repair(&db, P, "scope-a");
    db.commit_preferences(
        &db.preference_snapshot(P, "scope-a").unwrap(),
        "rebuilt",
        &(1..=12).map(value).collect::<Vec<_>>(),
    )
    .unwrap();
    read().commit(&db, Transition::Scanned, || true).unwrap();
    assert_eq!(read().checkpoint(), Some(b"initial".as_slice()));
    let revision = db.directory_revision(P, "scope-a").unwrap();
    read()
        .commit(
            &db,
            Transition::AccountReset {
                next: b"replacement",
                account: &work,
            },
            || true,
        )
        .unwrap();
    assert_eq!(db.directory_revision(P, "scope-a").unwrap(), revision + 1);
    assert!(read().pending() == Pending::Build && read().checkpoint().is_none());
    assert!(read().commit(&db, Transition::Scanned, || true).is_err());
}

#[test]
fn recipient_account_process_exit_before_commit_recovers_the_prior_atomic_state() {
    const CHILD: &str = "TINKLE_RECIPIENT_ACCOUNT_CRASH_DB";
    if let Ok(path) = std::env::var(CHILD) {
        let db = Storage::open(&path).unwrap();
        let a = pass(&db, P, 2);
        a.position(&db, "a")
            .unwrap()
            .commit(
                &db,
                Transition::Page {
                    next: b"uncommitted",
                    partial: false,
                    applied: &Applied {
                        account: Some(work("scope-a")),
                        ..Default::default()
                    },
                },
                || std::process::exit(73),
            )
            .unwrap();
        panic!("child did not exit");
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let a = pass(&db, P, 1);
    cut(&db, &a, "a");
    seed(&db, P, "scope-a");
    let before = db.directory_revision(P, "scope-a").unwrap();
    drop(db);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["updates::account::tests::recipient_account_process_exit_before_commit_recovers_the_prior_atomic_state","--exact"])
        .env(CHILD,&path).status().unwrap();
    assert_eq!(status.code(), Some(73));
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let a = pass(&db, P, 3);
    assert_eq!(
        a.position(&db, "a").unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    assert_eq!(
        a.position(&db, "a").unwrap().account_repair(&db).unwrap(),
        (false, false, false, false)
    );
    assert_eq!(db.directory_revision(P, "scope-a").unwrap(), before);
    assert!(db
        .profile_slot(P, "trust", "scope-a")
        .unwrap()
        .row
        .is_some());
}
