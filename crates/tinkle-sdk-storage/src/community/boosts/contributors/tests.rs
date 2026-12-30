use super::*;
use crate::{boosts::RoomStatus, cloud::Pass, updates::Transition};
use ContributorRequest::{Lookup, Page};

const P: &str = "user:42";
const S: &str = "trust";
const ROOM: Room = Room::Group(7);
const A: [u8; 16] = [1; 16];
const B: [u8; 16] = [2; 16];
const END: i64 = i64::MAX;

fn read(db: &Storage, request: ContributorRequest) -> ContributorRead {
    db.contributor_read(P, S, ROOM, A, request).unwrap()
}

fn local(db: &Storage) -> Option<ContributorWindow> {
    db.local_contributors(P, S, ROOM, A).unwrap()
}

fn clock(db: &Storage) -> i64 {
    db.chat_revision(P, 0, None).unwrap().unwrap()
}

fn page(revision: u64, ids: &[i64], next: &str, basis: i64) -> ContributorReply {
    ContributorReply::Page {
        revision,
        user_ids: ids.to_vec(),
        next: next.into(),
        basis,
    }
}

fn lookup(revision: u64, boosting: bool) -> ContributorReply {
    ContributorReply::Lookup { revision, boosting }
}

fn publish(
    db: &Storage,
    request: ContributorRequest,
    reply: ContributorReply,
) -> Result<(), StorageError> {
    read(db, request).commit(db, reply, END, || true)
}

fn status(db: &Storage, revision: u64) -> Result<(), StorageError> {
    db.boost_status_read(P, S, ROOM)?.commit(
        db,
        RoomStatus {
            revision,
            active_boost_count: 4,
            shared_pin_limit: 1,
            stream_generation: 0,
        },
        A,
        END,
        || true,
    )
}

#[test]
fn continuation_requires_exact_live_basis_and_strictly_increasing_ids() {
    let db = Storage::open_in_memory().unwrap();
    for invalid in [Page(-1), Page(1), Lookup(0)] {
        assert!(db.contributor_read(P, S, ROOM, A, invalid).is_err());
    }
    for invalid in [
        page(1, &[2, 1], "", 1),
        page(1, &[1, 1], "", 1),
        page(1, &[0], "", 1),
        page(1, &[], "next", 1),
        page(1, &[1], "", 0),
        page(0, &[1], "", 1),
        page(1, &(1..=26).collect::<Vec<_>>(), "", 1),
        lookup(1, true),
    ] {
        assert!(publish(&db, Page(0), invalid).is_err());
    }
    assert_eq!(local(&db), None);
    let first = read(&db, Page(0));
    assert_eq!(first.next_token(), "");
    first
        .commit(&db, page(1, &[3, 7], "cursor", 5), END - 1, || true)
        .unwrap();
    let before = clock(&db);
    for invalid in [
        page(1, &[1, 2], "", 6), // Disjoint but behind the prior page.
        page(1, &[6, 8], "", 6),
        page(1, &[7, 8], "", 6),
        page(1, &[], "", 6),
        page(1, &[8], "cursor", 6),
        page(1, &[8], "", 5),
        page(2, &[8], "", 6),
    ] {
        assert!(publish(&db, Page(5), invalid).is_err());
    }
    assert_eq!(clock(&db), before);
    assert_eq!(read(&db, Page(0)).continuation_scope(), None);
    assert_eq!(read(&db, Lookup(9)).next_token(), "");
    assert_eq!(read(&db, Lookup(9)).continuation_scope(), None);
    publish(&db, Lookup(9), lookup(1, true)).unwrap();
    let losing = read(&db, Page(5));
    assert_eq!(losing.next_token(), "cursor");
    assert_eq!(losing.continuation_scope(), Some((1, END - 1)));
    publish(&db, Page(5), page(1, &[9, 12], "", 6)).unwrap();
    assert!(losing
        .commit(&db, page(1, &[9], "", 7), END, || true)
        .is_err());
    for basis in [5, 6] {
        assert!(db.contributor_read(P, S, ROOM, A, Page(basis)).is_err());
    }
    let current = local(&db).unwrap();
    assert_eq!(current.page.unwrap().user_ids, [9, 12]);
    assert_eq!(current.lookup, Some((9, true)));
    assert_eq!(current.expires_at, END - 1);
    assert!(publish(&db, Lookup(8), lookup(1, true)).is_err());
    assert!(publish(&db, Lookup(13), lookup(1, true)).is_err());
    // Earlier pages aren't retained; this ID is outside the current range.
    publish(&db, Lookup(3), lookup(1, true)).unwrap();
}

#[test]
fn same_revision_lookup_must_agree_with_covered_range_in_either_order() {
    let db = Storage::open_in_memory().unwrap();
    publish(&db, Page(0), page(1, &[], "", 1)).unwrap();
    assert_eq!(local(&db).unwrap().lookup, None);
    assert!(publish(&db, Lookup(6), lookup(1, true)).is_err());
    publish(&db, Lookup(6), lookup(2, true)).unwrap();
    assert_eq!(local(&db).unwrap().page, None);
    assert!(publish(&db, Page(0), page(2, &[], "", 2)).is_err());
    assert!(publish(&db, Page(0), page(2, &[2, 8], "more", 3)).is_err());
    assert!(publish(&db, Lookup(6), lookup(2, false)).is_err());
    publish(&db, Page(0), page(2, &[2, 4], "more", 4)).unwrap();
    assert!(publish(&db, Lookup(3), lookup(2, true)).is_err());
    assert!(publish(&db, Lookup(4), lookup(2, false)).is_err());
    assert!(publish(&db, Page(4), page(2, &[8], "", 5)).is_err());
    publish(&db, Lookup(8), lookup(2, false)).unwrap();
    assert!(publish(&db, Page(4), page(2, &[6, 8], "", 6)).is_err());
    publish(&db, Page(0), page(3, &[8], "", 7)).unwrap();
    assert_eq!(local(&db).unwrap().lookup, None);
}

#[test]
fn denial_and_retirement_fence_even_absent_rows_without_withdrawing_totals() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("contributors");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let other = open();
    let first = read(&db, Lookup(1));
    assert_eq!(first.incarnation(), 0);
    other.withdraw_contributors(P, S, 0, ROOM, A).unwrap();
    assert!(first.commit(&db, lookup(1, true), END, || true).is_err());
    let held = read(&db, Page(0));
    other.retire_boost_status(P, S, 0, A).unwrap();
    assert!(held
        .commit(&db, page(1, &[1], "", 1), END, || true)
        .is_err());
    status(&db, 1).unwrap();
    let start = clock(&db);
    publish(&db, Page(0), page(1, &[1], "private", 3)).unwrap();
    assert_eq!(clock(&other), start + 1);
    assert_eq!(local(&other), None);
    assert!(other.contributor_read(P, S, ROOM, A, Page(3)).is_err());
    let late = read(&db, Page(3));
    other.withdraw_contributors(P, S, 0, ROOM, A).unwrap();
    assert_eq!(clock(&db), start + 2);
    assert_eq!(local(&db), None);
    assert!(db.contributors.lock().unwrap().is_empty());
    assert!(late
        .commit(&db, page(1, &[2], "", 4), END, || true)
        .is_err());
    assert!(db.local_boost_status(P, S, ROOM, A).unwrap().is_some());
    publish(&db, Lookup(2), lookup(1, false)).unwrap();
    other.retire_boost_status(P, S, 0, B).unwrap();
    assert!(local(&db).is_some());
    other.retire_boost_status(P, S, 0, A).unwrap();
    assert_eq!(local(&db), None);
}

#[test]
fn late_denial_cannot_clear_a_replacement_or_cross_a_source_withdrawal() {
    let db = Storage::open_in_memory().unwrap();
    publish(&db, Lookup(1), lookup(1, true)).unwrap();
    let replacement = db.contributor_read(P, S, ROOM, B, Page(0)).unwrap();
    db.withdraw_contributors(P, S, 0, ROOM, A).unwrap();
    assert!(db.contributors.lock().unwrap().is_empty());
    replacement
        .commit(&db, page(1, &[1], "next", 4), END, || true)
        .unwrap();
    db.retire_boost_status(P, S, 0, A).unwrap();
    assert_eq!(local(&db), None);
    let next = db.contributor_read(P, S, ROOM, B, Page(4)).unwrap();
    assert_eq!(next.next_token(), "next");
    db.forget_config(P, S).unwrap();
    assert_eq!(db.local_contributors(P, S, ROOM, B).unwrap(), None);
    assert!(next
        .commit(&db, page(1, &[2], "", 5), END, || true)
        .is_err());
}

#[test]
fn unsigned_floor_survives_denials_repair_and_reopen_without_regranting_either_lane() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("floor");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let rev = u64::MAX - 2;
    status(&db, rev).unwrap();
    assert!(publish(&db, Lookup(1), lookup(1, true)).is_err());
    publish(&db, Lookup(1), lookup(rev + 1, true)).unwrap();
    assert_eq!(db.local_boost_status(P, S, ROOM, A).unwrap(), None);
    db.withdraw_contributors(P, S, 0, ROOM, A).unwrap();
    assert!(status(&db, rev).is_err());
    publish(&db, Lookup(1), lookup(rev + 1, true)).unwrap();
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    db.begin_boost(P, S, 0, "move", b"move", None, 100, || true)
        .unwrap();
    db.accept_boost(P, S, 0, "move", b"move", Some(ROOM), true, None, || true)
        .unwrap();
    let held = read(&db, Lookup(2));
    pass.next_boost_repair(&db, S.into(), 1)
        .unwrap()
        .unwrap()
        .finish_observed(&db, [1; 32], Some((u64::MAX, [2; 32], 4, 1)), || true)
        .unwrap();
    assert_eq!(local(&db), None);
    assert!(held
        .commit(&db, lookup(u64::MAX, true), END, || true)
        .is_err());
    publish(&db, Lookup(1), lookup(u64::MAX, true)).unwrap();
    db.withdraw_boost_status(P, S, 0, Some(ROOM), 0).unwrap();
    assert_eq!(local(&db), None);
    drop(db);
    let db = open();
    assert!(publish(&db, Lookup(1), lookup(rev + 1, true)).is_err());
    assert!(status(&db, rev + 1).is_err());
}

#[test]
fn expiry_and_lost_admission_do_not_extend_or_resurrect_a_window() {
    let db = Storage::open_in_memory().unwrap();
    status(&db, 1).unwrap();
    publish(&db, Page(0), page(1, &[2], "more", 1)).unwrap();
    db.lock()
        .unwrap()
        .execute("UPDATE boost_status_v1 SET expires=1", [])
        .unwrap();
    assert!(local(&db).is_some());
    let start = clock(&db);
    assert!(read(&db, Lookup(2))
        .commit(&db, lookup(2, false), END, || false)
        .is_err());
    assert!(read(&db, Lookup(2))
        .commit(&db, lookup(2, false), now().unwrap(), || true)
        .is_err());
    assert_eq!(clock(&db), start);
    let held = read(&db, Page(1));
    db.lock()
        .unwrap()
        .execute("UPDATE boost_contributors_v1 SET expires=1", [])
        .unwrap();
    assert_eq!(clock(&db), start + 1);
    assert_eq!(local(&db), None);
    assert!(db.contributors.lock().unwrap().is_empty());
    assert!(held
        .commit(&db, page(1, &[3], "", 2), END, || true)
        .is_err());
    publish(&db, Lookup(1), lookup(1, false)).unwrap();
    db.withdraw_boost_status(P, S, 0, Some(ROOM), 2).unwrap();
    assert_eq!(local(&db), None);
    assert!(publish(&db, Lookup(1), lookup(1, false)).is_err());
}

#[test]
fn reset_stream_rebuild_and_wipe_fence_held_reads_and_do_not_cross_scopes() {
    let db = Storage::open_in_memory().unwrap();
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let position = || pass.position(&db, "installation").unwrap();
    position()
        .commit(&db, Transition::Cut(b"cut"), || true)
        .unwrap();
    position()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    publish(&db, Lookup(1), lookup(2, true)).unwrap();
    for (p, s, r, l) in [
        (P, S, ROOM, B),
        (P, "other", ROOM, A),
        ("user:43", S, ROOM, A),
        (P, S, Room::Channel(7), A),
    ] {
        assert_eq!(db.local_contributors(p, s, r, l).unwrap(), None);
    }
    let held = read(&db, Page(0));
    position()
        .commit(&db, Transition::Reset(b"reset"), || true)
        .unwrap();
    assert_eq!(local(&db), None);
    assert!(held
        .commit(&db, page(2, &[1], "", 1), END, || true)
        .is_err());
    assert!(publish(&db, Lookup(1), lookup(1, true)).is_err());
    publish(&db, Lookup(1), lookup(2, true)).unwrap();
    let held = read(&db, Lookup(1));
    db.mark_rebuild(P, "target:room:7").unwrap();
    assert_eq!(local(&db), None);
    assert!(db.contributor_read(P, S, ROOM, A, Page(0)).is_err());
    db.install_snapshot(P, "target:room:7", 1, 0, Some(1))
        .unwrap();
    assert_eq!(local(&db), None);
    assert!(held.commit(&db, lookup(2, true), END, || true).is_err());
    publish(&db, Lookup(1), lookup(2, true)).unwrap();
    let held = read(&db, Lookup(1));
    db.clear_principal(P).unwrap();
    publish(&db, Lookup(2), lookup(1, false)).unwrap();
    assert!(held.commit(&db, lookup(2, true), END, || true).is_err());
    assert!(db.withdraw_contributors(P, S, 0, ROOM, A).is_err());
    assert_eq!(local(&db).unwrap().lookup, Some((2, false)));
}
