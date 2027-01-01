use super::*;
use crate::{
    cloud::Pass,
    updates::{publications::Scope, Transition},
};

const P: &str = "user:42";
const D: &str = "deployment";
const A: &str = "digest";
const S: u128 = u128::MAX;

fn capture(db: &Storage) -> DailyTrayScope {
    db.daily_tray_scope(P, D, A, 0).unwrap()
}

fn read(db: &Storage, session: Option<u128>) -> LocalDailyTray {
    let cache = db.principal_cache_incarnation(P).unwrap();
    let revision = db.chat_revision(P, cache, None).unwrap().unwrap();
    db.local_daily_tray(P, D, A, session, revision).unwrap()
}

fn badge(user_id: i64) -> LocalDailyBadge {
    LocalDailyBadge {
        user_id,
        unseen: user_id == 2,
        expires_at_millis: now().unwrap() + 60_000,
    }
}

#[test]
fn post_floor_discards_cached_bodies_across_profile_and_feed_without_removing_the_daily() {
    use social::{Body, Collection::*};
    let db = Storage::open_in_memory().unwrap();
    let body = |revision| Body {
        item: 7,
        revision,
        media: [1; 32],
        bytes: vec![7],
        seen: false,
    };
    let commit = |revision| {
        capture(&db).commit_publications(
            &db,
            S,
            &[badge(7)],
            Some(vec![
                (Active(7), vec![body(1)]),
                (Feed, vec![body(revision)]),
                (Profile(7), vec![body(revision)]),
            ]),
            || true,
            || {},
        )
    };
    let page = |list| {
        db.social_rows((P, D, A, S), read(&db, Some(S)).revision, list, 0, 10)
            .unwrap()
    };
    commit(1).unwrap();
    let held = capture(&db);
    db.record_publication_removals(P, 0, D, &[(Scope::Post(7), 1)], || true)
        .unwrap();
    assert!(page(Feed).is_none() && page(Profile(7)).is_none());
    assert_eq!(page(Active(7)).unwrap().total, 1);
    assert!(held.commit(&db, S, &[], || true).is_err());
    assert!(commit(1).is_err());
    commit(2).unwrap();
    assert_eq!(page(Feed).unwrap().total, 1);
}

#[test]
fn social_commit_rolls_back_conflicts_and_preserves_seen_but_not_disclosure_across_restart() {
    use social::{Body, Collection::*};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("publications");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let author = badge(7);
    let body = |revision, seen, byte| Body {
        item: 9,
        revision,
        media: [8; 32],
        bytes: vec![byte],
        seen,
    };
    let commit = |db: &Storage, revision, seen, byte, current| {
        capture(db).commit_publications(
            db,
            S,
            std::slice::from_ref(&author),
            Some(vec![
                (Active(7), vec![body(revision, seen, byte)]),
                (Feed, vec![body(1, false, 42)]),
                (Archive, vec![]),
            ]),
            || current,
            || {},
        )
    };
    let page = |db: &Storage, list| {
        db.social_rows((P, D, A, S), read(db, Some(S)).revision, list, 0, 10)
            .unwrap()
    };
    commit(&db, 1, true, 7, true).unwrap();
    let before = read(&db, Some(S));
    assert!(commit(&db, 1, false, 8, true).is_err());
    assert!(commit(&db, 2, false, 8, false).is_err());
    assert_eq!(read(&db, Some(S)), before);
    assert_eq!(page(&db, Active(7)).unwrap().rows, [(vec![7], true)]);
    commit(&db, 2, false, 8, true).unwrap();
    assert_eq!(page(&db, Active(7)).unwrap().rows, [(vec![8], true)]);
    assert_eq!(page(&db, Feed).unwrap().rows, [(vec![42], false)]);
    assert!(page(&db, Profile(7)).is_none());
    assert_eq!(page(&db, Archive).unwrap().total, 0);
    {
        let mut conn = db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        expire_at(&tx, P, author.expires_at_millis).unwrap();
        tx.commit().unwrap();
    }
    assert!(page(&db, Active(7)).is_none());
    assert!(page(&db, Archive).is_none());
    assert_eq!(page(&db, Feed).unwrap().rows, [(vec![42], false)]);
    drop(db);
    let db = open();
    assert!(page(&db, Feed).is_none());
    assert!(commit(&db, 3, false, 9, true).is_err());
    db.clear_principal(P).unwrap();
    for table in ["social_lists_v1", "social_rows_v1", "social_seen_v1"] {
        assert_eq!(
            db.lock()
                .unwrap()
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}

#[test]
fn complete_order_empty_and_exact_revisions() {
    let db = Storage::open_in_memory().unwrap();
    let start = read(&db, Some(S));
    assert_eq!(start.authors, None);
    capture(&db).commit(&db, S, &[], || true).unwrap();
    let empty = read(&db, Some(S));
    assert_eq!(empty.authors, Some(vec![]));
    assert_eq!(empty.revision, start.revision + 1);
    let old = capture(&db);
    capture(&db).commit(&db, S, &[], || true).unwrap();
    assert_eq!(read(&db, Some(S)), empty);
    assert!(old.commit(&db, S, &[badge(1)], || true).is_err());
    let mut rows: Vec<_> = (1..=1000).rev().map(badge).collect();
    capture(&db).commit(&db, S, &rows, || true).unwrap();
    let saved = read(&db, Some(S));
    assert_eq!(saved.authors.as_deref(), Some(rows.as_slice()));
    assert_eq!(saved.revision, empty.revision + 1);
    assert!(db
        .local_daily_tray(P, D, A, Some(S), empty.revision)
        .is_err());
    rows.swap(0, 1);
    capture(&db).commit(&db, S, &rows, || true).unwrap();
    let reordered = read(&db, Some(S));
    assert_eq!(reordered.revision, saved.revision + 1);
    assert_eq!(reordered.authors.as_deref(), Some(rows.as_slice()));
    rows.push(badge(1001));
    let scope = capture(&db);
    for invalid in [
        &rows[..],
        &[badge(1), badge(1)],
        &[badge(0)],
        &[LocalDailyBadge {
            expires_at_millis: 1,
            ..badge(2)
        }],
    ] {
        assert!(scope.commit(&db, S, invalid, || true).is_err());
    }
    assert!(scope.commit(&db, S, &[], || false).is_err());
    assert!(scope.withdraw(&db, || false).is_err());
    assert_eq!(read(&db, Some(S)), reordered);
    scope.withdraw(&db, || true).unwrap();
    let hidden = read(&db, Some(S));
    let held = capture(&db);
    scope.withdraw(&db, || true).unwrap();
    assert!(held.commit(&db, S, &[], || true).is_err());
    assert_eq!(read(&db, Some(S)), hidden);
}

#[test]
fn withdrawing_a_tray_wakes_observers_without_rejecting_its_own_recipient_page() {
    let db = Storage::open_in_memory().unwrap();
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let position = || pass.position(&db, D).unwrap();
    for transition in [Transition::Cut(b"cut"), Transition::Scanned] {
        position().commit(&db, transition, || true).unwrap();
    }
    capture(&db).commit(&db, S, &[badge(7)], || true).unwrap();
    let old = read(&db, Some(S));
    let proof = db.capture_dialog_scope(P).unwrap();
    let pos = position()
        .fence_publications(&db, S, || true)
        .unwrap()
        .withdraw_publications(&db, &[], true, false, || true)
        .unwrap();
    assert!(db.capture_dialog_scope(P).unwrap() == proof);
    let hidden = read(&db, Some(S));
    assert!(hidden.revision > old.revision && hidden.authors.is_none());
    pos.commit(
        &db,
        Transition::Page {
            next: b"next",
            partial: false,
            applied: &Default::default(),
        },
        || true,
    )
    .unwrap();
    assert_eq!(position().checkpoint(), Some(b"next".as_slice()));
}

#[test]
fn only_live_session_on_original_database_can_observe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tray");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    capture(&db).commit(&db, S, &[badge(1)], || true).unwrap();
    assert!(read(&db, None).authors.is_none());
    assert!(read(&db, Some(1)).authors.is_none());
    assert!(db.daily_tray_scope(P, D, "wrong", 0).is_err());
    assert!(db.daily_tray_scope(P, D, A, u64::MAX).is_err());
    let held = capture(&db);
    drop(db);
    let db = open();
    assert!(read(&db, Some(S)).authors.is_none());
    assert!(held.commit(&db, S, &[], || true).is_err());
    capture(&db).commit(&db, 2, &[], || true).unwrap();
    let before = read(&db, Some(2));
    db.retire_daily_session(P, S).unwrap();
    assert_eq!(read(&db, Some(2)), before);
    let held = capture(&db);
    db.retire_daily_session(P, 2).unwrap();
    assert!(held.commit(&db, 2, &[], || true).is_err());
    assert!(read(&db, Some(2)).authors.is_none());
    let stale = capture(&db);
    stale.commit(&db, S, &[badge(3)], || true).unwrap();
    let late = capture(&db);
    db.clear_principal(P).unwrap();
    assert!(late.commit(&db, S, &[], || true).is_err());
    assert!(read(&db, Some(S)).authors.is_none());
    assert_eq!(
        db.lock()
            .unwrap()
            .query_row("SELECT count(*) FROM daily_badges_v1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn first_deadline_retires_whole_tray_and_fences_clock_rollback() {
    let db = Storage::open_in_memory().unwrap();
    let mut rows = [badge(2), badge(1)];
    rows[1].expires_at_millis += 30_000;
    capture(&db).commit(&db, S, &rows, || true).unwrap();
    let saved = read(&db, Some(S));
    let held = capture(&db);
    {
        let mut conn = db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        expire_at(&tx, P, rows[0].expires_at_millis).unwrap();
        tx.commit().unwrap();
    }
    let expired = read(&db, Some(S));
    assert_eq!(expired.revision, saved.revision + 1);
    assert!(expired.authors.is_none());
    assert!(held.commit(&db, S, &[], || true).is_err());
    assert!(capture(&db).commit(&db, S, &rows, || true).is_err());
    capture(&db).commit(&db, S, &rows[1..], || true).unwrap();
    let revision = read(&db, Some(S)).revision;
    db.lock()
        .unwrap()
        .execute("UPDATE daily_badges_v1 SET expires=1", [])
        .unwrap();
    assert_eq!(
        db.chat_revision(P, 0, Some(revision)).unwrap(),
        Some(revision + 1)
    );
    assert_eq!(db.chat_revision(P, 0, Some(revision + 1)).unwrap(), None);
    assert!(read(&db, Some(S)).authors.is_none());
}

#[test]
fn recipient_negatives_are_daily_specific_and_reset_fences_pending_reads() {
    let db = Storage::open_in_memory().unwrap();
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let position = || pass.position(&db, D).unwrap();
    for transition in [Transition::Cut(b"cut"), Transition::Scanned] {
        position().commit(&db, transition, || true).unwrap();
    }
    let save = || capture(&db).commit(&db, S, &[badge(7)], || true).unwrap();
    let withdraw = |items: &[(Scope, Option<u64>)], daily| {
        position()
            .fence_publications(&db, S, || true)
            .unwrap()
            .withdraw_publications(&db, items, false, daily, || true)
            .unwrap();
    };
    save();
    let before = read(&db, Some(S));
    withdraw(&[(Scope::Post(7), None), (Scope::Post(7), Some(3))], false);
    assert_eq!(read(&db, Some(S)), before);
    for (items, daily) in [
        (vec![], true),
        (vec![(Scope::Availability(7), None)], false),
        (vec![(Scope::Daily(7), Some(4))], false),
    ] {
        let held = capture(&db);
        withdraw(&items, daily);
        assert!(read(&db, Some(S)).authors.is_none());
        assert!(held.commit(&db, S, &[], || true).is_err());
        assert_eq!(position().checkpoint(), Some(b"cut".as_slice()));
        save();
    }
    let held = capture(&db);
    position()
        .commit(&db, Transition::Reset(b"new"), || true)
        .unwrap();
    assert!(held.commit(&db, S, &[], || true).is_err());
    save();
    let pending = read(&db, Some(S));
    assert!(pending.authors.is_none());
    position()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    let ready = read(&db, Some(S));
    assert!(ready.revision > pending.revision);
    assert!(ready.authors.is_some());
}
