use super::*;
use crate::{cloud::Pass, updates::Transition};

const P: &str = "user:42";
const D: &str = "deployment";
const A: &str = "enrollment";
const S: (u128, u64) = (u128::MAX, u64::MAX - 1);

fn capture(db: &Storage) -> BillingSummaryScope {
    db.billing_summary_scope(P, D, A, 0).unwrap()
}

fn read(db: &Storage, session: Option<(u128, u64)>) -> LocalBillingSummary {
    let cache = db.principal_cache_incarnation(P).unwrap();
    let revision = db.chat_revision(P, cache, None).unwrap().unwrap();
    db.local_billing_summary(P, D, A, session, revision)
        .unwrap()
}

fn coverage(revision: u64) -> p::MyEntitlements {
    p::MyEntitlements {
        environment: p::PaymentEnvironment::Lab as i32,
        revision,
        ..Default::default()
    }
}

fn payment(n: u64) -> p::Payment {
    p::Payment {
        payment_id: n.to_string(),
        revision: u64::MAX,
        origin: p::PaymentOrigin::Play as i32,
        environment: p::PaymentEnvironment::Lab as i32,
        product_id: "premium".into(),
        state: p::PaymentState::Succeeded as i32,
        amount: Some(p::PaymentAmount {
            currency: "USD".into(),
            minor_units: 100,
        }),
        billing_source_id: Some("lineage".into()),
        invoice_id: Some("invoice".into()),
        refund_id: None,
    }
}

// Stand-ins for SDK fingerprints. Test only storage's treatment of these opaque values.
fn identity(row: BillingRecord<'_>) -> ([u8; 32], [u8; 32]) {
    match row {
        BillingRecord::Coverage(e) => {
            assert!(e
                .billing_sources
                .windows(2)
                .all(|w| w[0].billing_source_id < w[1].billing_source_id));
            ([0; 32], [u8::from(e.checkout_unresolved); 32])
        }
        BillingRecord::Payment(r) => {
            let mut selector = [1; 32];
            selector[..8].copy_from_slice(&r.payment_id.parse::<u64>().unwrap().to_be_bytes());
            (selector, [u8::from(r.product_id == "premium"); 32])
        }
        BillingRecord::Refund(r) => {
            let mut selector = [2; 32];
            selector[..8].copy_from_slice(&r.refund_id.parse::<u64>().unwrap().to_be_bytes());
            (selector, [u8::try_from(r.state).unwrap(); 32])
        }
    }
}

fn save(
    db: &Storage,
    e: &p::MyEntitlements,
    rows: Option<&[p::Payment]>,
) -> Result<(), StorageError> {
    capture(db).commit(db, S, e, false, rows, &[], &[], identity, || true)
}

#[test]
fn bounded_complete_order_unknown_empty_and_observation_only_clock() {
    let db = Storage::open_in_memory().unwrap();
    let dialog = || chat_queries::revision(&db.lock().unwrap(), P).unwrap();
    let baseline = dialog();
    let before = read(&db, Some(S));
    assert!(before.coverage.is_none() && before.payments.is_none());
    let e = coverage(u64::MAX);
    save(&db, &e, None).unwrap();
    let unknown = read(&db, Some(S));
    assert!(unknown.coverage.is_some() && unknown.payments.is_none());
    save(&db, &e, Some(&[])).unwrap();
    let empty = read(&db, Some(S));
    assert_eq!(empty.payments, Some(vec![]));
    assert_eq!(empty.revision, unknown.revision + 1);
    let held = capture(&db);
    save(&db, &e, Some(&[])).unwrap();
    assert_eq!(read(&db, Some(S)), empty);
    assert!(held
        .commit(&db, S, &e, false, None, &[], &[], identity, || true)
        .is_err());
    let mut rows: Vec<_> = (1..=1000).rev().map(payment).collect();
    save(&db, &e, Some(&rows)).unwrap();
    assert_eq!(capture(&db).known_payments(&db).unwrap().len(), 1000);
    assert!(save(&db, &e, Some(&[payment(1001)])).is_err());
    let saved = read(&db, Some(S));
    let mut expected = rows::snapshot(&e, false, Some(&rows), &[], &[]).unwrap();
    expected.revision = empty.revision + 1;
    assert_eq!(saved, expected);
    assert!(db
        .local_billing_summary(P, D, A, Some(S), empty.revision)
        .is_err());
    rows.push(payment(1001));
    assert!(save(&db, &e, Some(&rows)).is_err());
    assert!(save(&db, &e, Some(&[payment(1), payment(1)])).is_err());
    let mut invalid = payment(2);
    invalid.environment = 0;
    assert!(save(&db, &e, Some(&[invalid])).is_err());
    assert!(capture(&db)
        .commit(&db, S, &e, true, None, &[], &[], identity, || false)
        .is_err());
    assert!(capture(&db).withdraw(&db, || false).is_err());
    assert_eq!(read(&db, Some(S)), saved);
    save(&db, &e, None).unwrap();
    assert!(read(&db, Some(S)).payments.is_none());
    assert_eq!(dialog(), baseline);
}

#[test]
fn source_count_and_utf8_byte_bounds_apply_on_write_and_read() {
    let db = Storage::open_in_memory().unwrap();
    let mut e = coverage(1);
    let limit = "é".repeat(128);
    let over = format!("{limit}x");
    e.billing_sources = (0..100)
        .map(|n| p::PremiumBillingSource {
            billing_source_id: n.to_string(),
            product_id: limit.clone(),
            origin: p::PaymentOrigin::Play as i32,
            state: p::PremiumSourceState::NotCovered as i32,
            ..Default::default()
        })
        .collect();
    let mut r = payment(1);
    r.billing_source_id = Some(limit);
    save(&db, &e, Some(std::slice::from_ref(&r))).unwrap();
    let saved = read(&db, Some(S));
    assert_eq!(saved.coverage.as_ref().unwrap().sources.len(), 100);
    e.billing_sources.push(p::PremiumBillingSource {
        billing_source_id: "extra".into(),
        ..e.billing_sources[0].clone()
    });
    assert!(save(&db, &e, None).is_err());
    e.billing_sources.pop();
    r.refund_id = Some(over.clone());
    assert!(save(&db, &e, Some(&[r])).is_err());
    e.billing_sources[0].product_id = over.clone();
    assert!(save(&db, &e, None).is_err());
    assert_eq!(read(&db, Some(S)), saved);
    db.lock()
        .unwrap()
        .execute("UPDATE billing_payments_v1 SET source=?", [&over])
        .unwrap();
    assert!(db
        .local_billing_summary(P, D, A, Some(S), saved.revision)
        .is_err());
    db.lock()
        .unwrap()
        .execute("UPDATE billing_payments_v1 SET source=NULL", [])
        .unwrap();
    db.lock()
        .unwrap()
        .execute(
            "UPDATE billing_sources_v1 SET product=? WHERE ordinal=99",
            [&over],
        )
        .unwrap();
    assert!(db
        .local_billing_summary(P, D, A, Some(S), saved.revision)
        .is_err());
}

#[test]
fn withdrawal_is_precise_and_comparison_is_atomic_and_durable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("billing");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let e = coverage(4);
    let negative = capture(&db);
    save(&db, &e, Some(&[payment(1)])).unwrap();
    let held = capture(&db);
    negative.withdraw_parts(&db, true, false, || true).unwrap();
    let partial = read(&db, Some(S));
    assert!(partial.coverage.is_none() && partial.payments.is_some());
    assert!(held
        .commit(&db, S, &e, false, None, &[], &[], identity, || true)
        .is_err());
    negative.withdraw_parts(&db, false, true, || true).unwrap();
    let hidden = read(&db, Some(S));
    assert!(hidden.coverage.is_none() && hidden.payments.is_none());
    negative.withdraw(&db, || true).unwrap();
    assert_eq!(read(&db, Some(S)), hidden);
    drop(db);
    let db = open();
    assert!(save(&db, &coverage(3), None).is_err());
    let mut different = coverage(4);
    different.checkout_unresolved = true;
    assert!(save(&db, &different, None).is_err());
    let mut row = payment(1);
    row.product_id = "substituted".into();
    assert!(save(&db, &coverage(5), Some(&[row])).is_err());
    let mut older = payment(1);
    older.revision -= 1;
    assert!(save(&db, &e, Some(&[older])).is_err());
    save(&db, &e, Some(&[payment(1)])).unwrap();
    capture(&db)
        .withdraw_parts(&db, false, true, || true)
        .unwrap();
    let partial = read(&db, Some(S));
    assert!(partial.coverage.is_some() && partial.payments.is_none());
}

#[test]
fn proof_is_bound_to_database_connection_enrollment_cache_and_live_generation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("billing");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let e = coverage(1);
    save(&db, &e, Some(&[])).unwrap();
    for missing in [None, Some((1, S.1)), Some((S.0, 2)), Some((S.0, 1))] {
        let hidden = read(&db, missing);
        assert!(hidden.coverage.is_none() && hidden.payments.is_none());
    }
    assert!(db.billing_summary_scope(P, D, "wrong", 0).is_err());
    assert!(db.billing_summary_scope(P, D, A, 1).is_err());
    assert!(capture(&db)
        .commit(&db, (S.0, 1), &e, false, None, &[], &[], identity, || true)
        .is_err());
    assert!(capture(&db)
        .commit(&db, (S.0, 2), &e, false, None, &[], &[], identity, || true)
        .is_err());
    let held = capture(&db);
    let other = Storage::open_in_memory().unwrap();
    capture(&other);
    assert!(held.withdraw(&other, || true).is_err());
    drop(db);
    let db = open();
    assert!(read(&db, Some(S)).coverage.is_none());
    assert!(held
        .commit(&db, S, &e, false, None, &[], &[], identity, || true)
        .is_err());
    save(&db, &e, Some(&[])).unwrap();
    let held = capture(&db);
    db.retire_billing_session(P, 1).unwrap();
    assert!(read(&db, Some(S)).coverage.is_some());
    db.retire_billing_session(P, S.0).unwrap();
    assert!(read(&db, Some(S)).coverage.is_none());
    assert!(held
        .commit(&db, S, &e, false, None, &[], &[], identity, || true)
        .is_err());
    let held = capture(&db);
    db.clear_principal(P).unwrap();
    assert!(held.withdraw(&db, || true).is_err());
    assert_eq!(
        db.lock()
            .unwrap()
            .query_row("SELECT count(*) FROM billing_identity_v1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn earliest_source_and_quote_expire_once_without_clock_regrant() {
    let db = Storage::open_in_memory().unwrap();
    let first = now().unwrap() + 3600;
    let mut e = coverage(1);
    e.premium_until = Some(first + 60);
    e.billing_sources = [("b", first + 60), ("a", first)]
        .into_iter()
        .map(|(id, end)| p::PremiumBillingSource {
            billing_source_id: id.into(),
            product_id: id.into(),
            origin: p::PaymentOrigin::Apple as i32,
            state: p::PremiumSourceState::Covered as i32,
            covered_until: Some(end),
            auto_renews: Some(false),
        })
        .collect();
    let mut reserved = coverage(2);
    reserved.checkout_unresolved = true;
    reserved.reserved_checkout = Some(p::Invoice {
        invoice_id: "private-quote".into(),
        product_id: "premium".into(),
        expires_at: first + 90,
        environment: p::PaymentEnvironment::Lab as i32,
        origin: p::PaymentOrigin::Play as i32,
        ..Default::default()
    });
    for (row, deadline) in [(&e, first), (&reserved, first + 90)] {
        assert!(capture(&db)
            .commit(&db, S, row, true, None, &[], &[], identity, || true)
            .is_err());
        save(&db, row, Some(&[])).unwrap();
        let saved = read(&db, Some(S));
        if row.revision == 1 {
            assert_eq!(saved.coverage.unwrap().sources[0].product_id, "b");
        }
        let held = capture(&db);
        {
            let mut conn = db.lock().unwrap();
            let tx = conn.transaction().unwrap();
            expire_at(&tx, P, deadline).unwrap();
            tx.commit().unwrap();
        }
        let expired = read(&db, Some(S));
        assert_eq!(expired.revision, saved.revision + 1);
        assert!(expired.coverage.is_none());
        assert_eq!(expired.payments, Some(vec![]));
        assert!(held
            .commit(
                &db,
                S,
                &coverage(3),
                false,
                None,
                &[],
                &[],
                identity,
                || true
            )
            .is_err());
        assert!(save(&db, row, None).is_err());
        assert_eq!(read(&db, Some(S)), expired);
    }
}

fn ready(db: &Storage) -> Pass {
    let pass = Pass {
        principal: P.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(db).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        pass.position(db, D)
            .unwrap()
            .commit(db, change, || true)
            .unwrap();
    }
    pass
}

#[test]
fn pending_reset_hides_refresh_until_release_and_does_not_advance_checkpoint() {
    let db = Storage::open_in_memory().unwrap();
    let pass = ready(&db);
    let position = || pass.position(&db, D).unwrap();
    let e = coverage(1);
    save(&db, &e, Some(&[])).unwrap();
    assert_eq!(position().checkpoint(), Some(b"cut".as_slice()));
    let held = capture(&db);
    position()
        .commit(&db, Transition::Reset(b"new"), || true)
        .unwrap();
    assert!(held
        .commit(&db, S, &e, false, None, &[], &[], identity, || true)
        .is_err());
    let pending = read(&db, Some(S));
    assert!(!db.billing_summary_present(P, D, S).unwrap());
    save(&db, &e, Some(&[])).unwrap();
    assert!(db.billing_summary_present(P, D, S).unwrap());
    assert!(!db.billing_summary_present(P, D, (S.0, 0)).unwrap());
    assert_eq!(read(&db, Some(S)), pending);
    assert!(pending.coverage.is_none() && pending.payments.is_none());
    position()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    let released = read(&db, Some(S));
    assert!(released.revision > pending.revision && released.coverage.is_some());
    assert_eq!(released.payments, Some(vec![]));
    assert_eq!(position().checkpoint(), Some(b"new".as_slice()));
}

fn linked() -> (p::Payment, p::Refund) {
    let mut row = payment(1);
    row.refund_id = Some("8".into());
    row.revision = 10;
    let refund = p::Refund {
        refund_id: "8".into(),
        payment_id: row.payment_id.clone(),
        revision: u64::MAX - 1,
        state: p::RefundState::Pending as i32,
    };
    (row, refund)
}

#[test]
fn receipt_installation_is_additive_atomic_and_lease_scoped() {
    let db = Storage::open_in_memory().unwrap();
    save(&db, &coverage(1), Some(&[payment(1)])).unwrap();
    {
        let mut connection = db.lock().unwrap();
        connection
            .execute_batch("DROP TABLE billing_receipts_v1; DROP TABLE billing_occurrences_v1")
            .unwrap();
        let tx = connection.transaction().unwrap();
        install(&tx).unwrap();
        tx.rollback().unwrap();
        assert!(!connection
            .table_exists(None, "billing_receipts_v1")
            .unwrap());
        let tx = connection.transaction().unwrap();
        install(&tx).unwrap();
        install(&tx).unwrap();
        tx.commit().unwrap();
    }
    let details = || {
        db.local_billing_details(P, D, A, Some(S), read(&db, Some(S)).revision)
            .unwrap()
    };
    let before = details();
    assert!(before.receipts.is_empty());
    let selection = || db.refund_settlement(P, D, A, 0, S, "1");
    assert!(selection().is_err());
    let save_receipt = |id: &str, settled_at, current| {
        capture(&db).commit_details(
            &db,
            S,
            &coverage(1),
            false,
            Some(&[payment(1)]),
            &[],
            &[],
            &[],
            &[LocalSettlement {
                payment_id: id.into(),
                settled_at,
            }],
            identity,
            || current,
        )
    };
    assert!(save_receipt("2", 42, true).is_err());
    assert!(save_receipt("1", 42, false).is_err());
    assert_eq!(details(), before);
    save_receipt("1", 42, true).unwrap();
    let published = details();
    assert!(published.summary.revision > before.summary.revision);
    assert_eq!(published.receipts[0].settled_at, 42);
    let shown = selection().unwrap();
    assert_eq!(shown.settled_at, 42);
    assert!(db.refund_settlement(P, D, A, 0, S, "other").is_err());
    assert!(db.refund_settlement(P, D, A, 1, S, "1").is_err());
    assert!(db.refund_settlement(P, D, A, 0, (7, S.1), "1").is_err());
    assert!(save_receipt("1", 43, true).is_err());
    assert_eq!(details(), published);
    assert!(db
        .local_billing_details(P, D, A, None, published.summary.revision)
        .unwrap()
        .receipts
        .is_empty());
    capture(&db)
        .withdraw_parts(&db, false, true, || true)
        .unwrap();
    let withdrawn = details();
    assert!(selection().is_err());
    assert!(save_receipt("1", 43, true).is_err());
    assert!(
        withdrawn.summary.coverage.is_some()
            && withdrawn.summary.payments.is_none()
            && withdrawn.receipts.is_empty()
    );
    save_receipt("1", 42, true).unwrap();
    let replaced = selection().unwrap();
    assert_eq!(shown.payment, replaced.payment);
    assert!(shown != replaced);
}

#[test]
fn upgrade_does_not_treat_a_legacy_list_as_verified_exact_reads() {
    let db = Storage::open_in_memory().unwrap();
    save(&db, &coverage(1), Some(&[payment(1)])).unwrap();
    {
        let mut conn = db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        tx.execute_batch(
            "DROP TABLE billing_links_v1;
             DROP TABLE billing_refunds_v1;
             DROP TABLE billing_watches_v1;",
        )
        .unwrap();
        install(&tx).unwrap();
        install(&tx).unwrap();
        tx.commit().unwrap();
    }
    assert!(!db.billing_summary_present(P, D, S).unwrap());
    assert!(capture(&db).known_payments(&db).unwrap().is_empty());
    let mut stale = payment(1);
    stale.revision -= 1;
    assert!(save(&db, &coverage(1), Some(&[stale])).is_err());
    save(&db, &coverage(1), Some(&[payment(1)])).unwrap();
    assert_eq!(capture(&db).known_payments(&db).unwrap(), ["1"]);
}

#[test]
fn reciprocal_refunds_are_complete_and_atomic() {
    let db = Storage::open_in_memory().unwrap();
    let (row, refund) = linked();
    let publish = |rows: &[p::Payment], refunds: &[p::Refund]| {
        capture(&db).commit(
            &db,
            S,
            &coverage(1),
            false,
            Some(rows),
            refunds,
            &[],
            identity,
            || true,
        )
    };
    let list = [payment(2), row.clone()];
    let exact = std::slice::from_ref(&refund);
    assert!(publish(&list, &[]).is_err());
    assert!(publish(&list, &[refund.clone(), refund.clone()]).is_err());
    assert!(publish(&[payment(1)], exact).is_err());
    assert!(publish(&[], exact).is_err());
    for bad in [
        p::Refund {
            payment_id: "2".into(),
            ..refund.clone()
        },
        p::Refund {
            refund_id: "9".into(),
            ..refund.clone()
        },
        p::Refund {
            state: 0,
            ..refund.clone()
        },
        p::Refund {
            revision: 0,
            ..refund.clone()
        },
    ] {
        assert!(publish(&list, &[bad]).is_err());
    }
    assert!(capture(&db).known_payments(&db).unwrap().is_empty());
    publish(&list, exact).unwrap();
    let saved = read(&db, Some(S));
    let display = saved.payments.as_ref().unwrap();
    assert_eq!(display[0].refund_revision, None);
    assert_eq!(display[1].refund_revision, Some(refund.revision));
    assert_eq!(display[1].refund_state, Some(refund.state));
    let mut moved = row.clone();
    moved.revision += 1;
    moved.refund_id = Some("9".into());
    assert!(publish(
        &[moved],
        &[p::Refund {
            refund_id: "9".into(),
            ..refund.clone()
        }]
    )
    .is_err());
    let mut unlinked = row;
    unlinked.revision += 1;
    unlinked.refund_id = None;
    assert!(publish(&[unlinked], &[]).is_err());
    assert_eq!(read(&db, Some(S)), saved);
}

#[test]
fn detached_watches_survive_reopen_reset_and_exact_not_found_keeps_floors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let (row, mut refund) = linked();
    let e = coverage(3);
    let linked_row = std::slice::from_ref(&row);
    capture(&db)
        .commit(
            &db,
            S,
            &e,
            false,
            Some(linked_row),
            std::slice::from_ref(&refund),
            &[],
            identity,
            || true,
        )
        .unwrap();
    let old = capture(&db);
    db.retire_billing_session(P, S.0).unwrap();
    assert!(old.known_payments(&db).is_err());
    drop(db);
    let db = open();
    assert!(!db.billing_summary_present(P, D, S).unwrap());
    assert!(old.known_payments(&db).is_err());
    let known = || capture(&db).known_payments(&db).unwrap();
    assert_eq!(known(), ["1"]);
    let pass = ready(&db);
    pass.position(&db, D)
        .unwrap()
        .commit(&db, Transition::Reset(b"next"), || true)
        .unwrap();
    assert_eq!(known(), ["1"]);
    save(&db, &e, Some(&[])).unwrap();
    assert_eq!(known(), ["1"]);
    let listed = [payment(2)];
    refund.state = p::RefundState::Succeeded as i32;
    let detached = |r: &p::Refund| {
        capture(&db).commit_with_detached(
            &db,
            S,
            &e,
            false,
            Some(&listed),
            std::slice::from_ref(r),
            &[],
            linked_row,
            identity,
            || true,
        )
    };
    assert!(detached(&refund).is_err());
    refund.revision += 1;
    detached(&refund).unwrap();
    assert_eq!(known(), ["1", "2"]);
    pass.position(&db, D)
        .unwrap()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    let shown = read(&db, Some(S)).payments.unwrap();
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0].payment_id, "2");
    let retire = |rows: Option<&[p::Payment]>, missing: &[String], current| {
        capture(&db).commit(&db, S, &e, false, rows, &[], missing, identity, || current)
    };
    assert!(retire(None, &["1".into()], true).is_err());
    assert!(retire(Some(&listed), &["2".into()], true).is_err());
    assert!(retire(Some(&listed), &["1".into(), "1".into()], true).is_err());
    assert!(retire(Some(&listed), &["9".into()], true).is_err());
    assert!(retire(Some(&listed), &["1".into()], false).is_err());
    assert_eq!(known(), ["1", "2"]);
    retire(Some(&listed), &["1".into()], true).unwrap();
    assert_eq!(known(), ["2"]);
    assert!(detached(&refund).is_err());
    capture(&db).withdraw(&db, || true).unwrap();
    assert_eq!(known(), ["2"]);
    refund.revision -= 1;
    assert!(capture(&db)
        .commit(
            &db,
            S,
            &e,
            false,
            Some(linked_row),
            &[refund],
            &[],
            identity,
            || true
        )
        .is_err());
    assert_eq!(known(), ["2"]);
    let held = capture(&db);
    db.clear_principal(P).unwrap();
    assert!(held.known_payments(&db).is_err());
    assert_eq!(
        db.lock()
            .unwrap()
            .query_row("SELECT count(*) FROM billing_watches_v1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn exact_refund_negative_retires_display_but_not_its_watch() {
    let db = Storage::open_in_memory().unwrap();
    let pass = ready(&db);
    let (payment, mut refund) = linked();
    let rows = [payment];
    let save = |r: &p::Refund| {
        capture(&db).commit(
            &db,
            S,
            &coverage(1),
            false,
            Some(&rows),
            std::slice::from_ref(r),
            &[],
            identity,
            || true,
        )
    };
    save(&refund).unwrap();
    let (key, _) = identity(BillingRecord::Refund(&refund));
    let held = capture(&db);
    let mut pos = pass
        .position(&db, D)
        .unwrap()
        .withdraw_benefits(&db, [(key, (u64::MAX, None))].into(), &[], None, || true)
        .unwrap();
    assert!(held.known_payments(&db).is_err());
    assert!(!db.billing_summary_present(P, D, S).unwrap());
    assert_eq!(capture(&db).known_payments(&db).unwrap(), ["1"]);
    assert!(save(&refund).is_err());
    refund.revision = u64::MAX;
    let (_, digest) = identity(BillingRecord::Refund(&refund));
    pos.stage_benefit(key, refund.revision, digest, false, None)
        .unwrap();
    pos.commit(&db, Transition::Unchanged, || true).unwrap();
    let mut changed = refund.clone();
    changed.state = p::RefundState::Failed as i32;
    assert!(save(&changed).is_err());
    save(&refund).unwrap();
    assert!(db.billing_summary_present(P, D, S).unwrap());
}

#[test]
fn recipient_and_display_reject_each_others_regressions_and_substitutions() {
    let db = Storage::open_in_memory().unwrap();
    let pass = ready(&db);
    let request = |selector, minimum| {
        pass.position(&db, D)
            .unwrap()
            .withdraw_benefits(&db, [(selector, (minimum, None))].into(), &[], None, || {
                true
            })
            .unwrap()
    };
    let row = payment(1);
    let (key, digest) = identity(BillingRecord::Payment(&row));
    save(&db, &coverage(2), Some(&[row])).unwrap();
    let held = capture(&db);
    let mut pos = request(key, 1);
    let hidden = read(&db, Some(S));
    assert!(hidden.coverage.is_some() && hidden.payments.is_none());
    assert!(held
        .commit(
            &db,
            S,
            &coverage(2),
            false,
            None,
            &[],
            &[],
            identity,
            || true
        )
        .is_err());
    pos.stage_benefit(key, u64::MAX, [2; 32], false, None)
        .unwrap();
    assert!(pos.commit(&db, Transition::Unchanged, || true).is_err());
    let mut pos = request(key, 1);
    pos.stage_benefit(key, 1, digest, false, None).unwrap();
    assert!(pos.commit(&db, Transition::Unchanged, || true).is_err());
    let mut pos = request([0; 32], 4);
    // Unconfirmed evidence raises the minimum, not the verified content digest.
    assert!(save(&db, &coverage(3), None).is_err());
    pos.stage_benefit([0; 32], 4, [0; 32], false, None).unwrap();
    pos.commit(&db, Transition::Unchanged, || true).unwrap();
    let mut changed = coverage(4);
    changed.checkout_unresolved = true;
    assert!(save(&db, &changed, None).is_err());
    save(&db, &coverage(4), Some(&[payment(1)])).unwrap();
    // A rotating checkout fence is outside MyEntitlements identity; only
    // the observed eligibility bit, never the fence, reaches storage.
    capture(&db)
        .commit(
            &db,
            S,
            &coverage(4),
            true,
            Some(&[payment(1)]),
            &[],
            &[],
            identity,
            || true,
        )
        .unwrap();
    assert!(read(&db, Some(S)).coverage.unwrap().can_request_checkout);
    assert_eq!(
        pass.position(&db, D).unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
}
